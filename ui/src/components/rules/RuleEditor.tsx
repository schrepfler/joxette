import { useEffect, useId, useMemo, useReducer, useRef, useState, type ReactNode } from 'react'
import {
  isProblem, type ApiProblem, type PreviewRequestBody, type PreviewResponseBody, type PreviewSuggestion, type SuppliedMessage,
} from '../../api/ruleEditor'
import type { StreamSource } from '../../api/streamTimeline'
import { useIndexPreview } from '../../hooks/useIndexPreview'
import { matcherColourValue, messageViews, type MessageView } from '../../lib/previewModel'
import { readStreamColors } from '../stream/streamDraw'
import { previewColour } from './PreviewLanes'
import { LATEST_SAMPLE, WINDOW_SAMPLE, type PreviewMode } from '../../lib/previewRequest'
import {
  changeCount, clearDraft, draftReducer, isDirty, loadDraft, lockedFieldTypes, newDraft, newKey, rebaseOnto, saveDraft,
  type Draft, type DraftAction, type DraftRule, type NewRule,
} from '../../lib/ruleDraft'
import type { RuleIssue, RuleKind } from '../../lib/ruleKinds'
import { Badge, Button, Notice, Segmented } from '../../design/primitives'
import { ConfirmDialog } from '../ConfirmDialog'
import { selectedKeyOf, type EditorSearch } from './editorSearch'
import { RuleList } from './RuleList'
import { SaveSummaryDialog } from './SaveSummaryDialog'
import { RerouteDialog } from './RerouteDialog'
import { ActiveRerouteJob } from './RerouteProgress'
import { useRerouteJobs } from '../../lib/rerouteJobs'
import { setWindow, URL_SPAN_BOUNDS } from '../../stores/timeWindow'
import { MessageCard } from './MessageCard'
import { afterClose, MESSAGES_TAB, MessageTabs, openTab } from './MessageTabs'
import { SelectedMessagePanel, type PickTarget } from './SelectedMessagePanel'
import { SuggestionsPanel } from './SuggestionsPanel'
import { VersionConflictDialog } from './VersionConflictDialog'
import './rules.css'

export interface StoredList { version: string; rules: DraftRule[] }

export interface PreviewContext {
  preview: PreviewResponseBody | null
  stale: boolean
  draft: Draft
  /** The draft's rule names by position ('' when unnamed), as the preview model's `labels`. */
  labels: string[]
  search: EditorSearch
  onSearch(patch: Partial<EditorSearch>): void
  selectedKey: string | null
  onSelect(key: string | null): void
  mode: PreviewMode
  requested: number
  /** Selects a message and opens it in its own tab below the lanes. */
  onOpen(key: string): void
  /** The floating card for a lane mark's message (`<partition>:<offset>`); null when the key is not in the preview. */
  messageCard(key: string, onClose: () => void): ReactNode
  /** The lanes' view for the current sample: a window sample's window; null for the sample's own span. */
  lanesView: { t0: number; t1: number } | null
  /** Panning or zooming the lanes settled on a view: sample it (a window sample of that range). Absent for a supplied message. */
  onViewSettled?(view: { t0: number; t1: number }): void
  /** The preview's tables as the first tab ("Messages"), followed by the opened messages' tabs. */
  messagesTabs(tables: ReactNode, messagesLabel: string): ReactNode
}

export interface RuleEditorProps {
  kind: RuleKind
  topic: string
  /** Entity type for the entity editor; '' for topic-level lists. */
  scope: string
  storageKey: string
  title: ReactNode
  stored: StoredList | undefined
  storedError: Error | null
  save(rules: DraftRule[], ifMatch: string): Promise<StoredList>
  /** The stored list, fetched again (throws when it can't be read). */
  reload(): Promise<StoredList>
  suggest?: PreviewRequestBody['suggest']
  pick: Omit<PickTarget, 'takenNames'>
  recordSource: StreamSource
  valuePaths: string[]
  headerKeys(q: string, signal: AbortSignal): Promise<string[]>
  views: ('hits' | 'entity')[]
  search: EditorSearch
  onSearch(patch: Partial<EditorSearch>): void
  supplied: SuppliedMessage | null
  /** The `data=window` range (`useEditorWindow`); null while it is being resolved (no preview is sent until then). */
  window: { from: number; to: number } | null
  /** Refresh sample in window mode: recompute the window (a live window moves to now). */
  onRefreshWindow?(): void
  windowBar?: ReactNode
  /** Banners above the columns; `draft` for counters that follow the draft (the indexed fields' caps). */
  banners?(preview: PreviewResponseBody | null, draft: Draft): ReactNode
  emptyText: string
  /** The save dialog's content; null saves at once (no routing change worth a summary). */
  summary(ctx: { draft: Draft; preview: PreviewResponseBody | null; labels: string[] }):
    { title: string; lines: string[]; compareDetail: string | null } | null
  stats(preview: PreviewResponseBody | null, draft: Draft): { stats: Map<string, string>; conflicts: Map<string, number> }
  /** The selected message's verdict lines (spec 7.10); `labels` as in {@link PreviewContext}. */
  verdict(view: MessageView | null, preview: PreviewResponseBody | null, labels: string[]): string[]
  ruleFromSuggestion(s: PreviewSuggestion): NewRule
  /** Turns a picked field into this kind's rule, e.g. a tagging rule labelled from the value. */
  adaptPick?(rule: NewRule): NewRule
  renderPreview(ctx: PreviewContext): ReactNode
  /** Rows blocked by preview warnings (indexed fields' 409 conditions). */
  blocking?(preview: PreviewResponseBody | null, draft: Draft): RuleIssue[]
  onSaved(result: StoredList): void
  onDirtyChange(dirty: boolean): void
}

const ROW_FIELDS: Record<string, RuleIssue['field']> = {
  idExpression: 'expression', expression: 'expression', idSource: 'source', source: 'source', id: 'expression',
  name: 'name', messageType: 'name', type: 'type', labelFrom: 'labelFrom',
}

/** A problem field about the rule lists (`entities…`, `fields…`, `messageTypes…`), not the request (`from`, `sampleId`, …). */
export const isRuleField = (field: string | null): field is string => field != null && /^(entities|fields|messageTypes)(\.|\[|$)/.test(field)

/**
 * A preview or save problem's first `errors[].field` placed on the draft that was sent, by list position:
 * `entities.<type>[i].idExpression|idSource|id|messageType` (and `fields[i].…`, `messageTypes[i].…`) on that row's
 * field, `…[i]` without a sub-field on the row's source, anything without an index (`entities.<type>`) or past the
 * list's end above the list. Any other field (or none) is not a rule issue: [] (the caller shows it as an error).
 */
export function serverIssues(problem: ApiProblem | null, draft: Draft): RuleIssue[] {
  if (!problem || !isRuleField(problem.field)) return []
  const message = problem.fieldMessage ?? problem.message
  const m = /\[(\d+)\](?:\.(\w+))?$/.exec(problem.field)
  const rule = m ? draft.rules[Number(m[1])] : undefined
  if (!m || !rule) return [{ key: '', field: 'list', message, severity: 'error' }]
  const field = m[2] === undefined ? 'source' : ROW_FIELDS[m[2]] ?? 'expression'
  return [{ key: rule.key, field, message, severity: 'error' }]
}

/**
 * A save problem's issues: {@link serverIssues}, else a field the PUT names without a list position (`rules`,
 * `idSource`, `matchers`, …: the body is the list) above the list, so the same list isn't saved again unchanged.
 */
export function saveIssues(problem: ApiProblem, draft: Draft): RuleIssue[] {
  const placed = serverIssues(problem, draft)
  if (placed.length > 0 || problem.field == null) return placed
  return [{ key: '', field: 'list', message: `${problem.field}: ${problem.fieldMessage ?? problem.message}`, severity: 'error' }]
}

/** `restored`: a session draft on an old base found on open (Keep mine goes through the save summary); `save`: a 412. */
const cap = (s: string) => s.charAt(0).toUpperCase() + s.slice(1)

interface Conflict { theirs: StoredList; rebased: Draft; recreated: DraftRule[]; origin: 'restored' | 'save' }

/** Spec 4–8: one rule list's editor (list, suggestions, preview, save) for any {@link RuleKind}. */
export function RuleEditor(p: RuleEditorProps) {
  if (!p.stored) {
    return (
      <div className="rule-editor">
        <header className="re-header"><div>{p.title}</div></header>
        {p.storedError
          ? <div className="re-banner error" role="alert">Could not load the stored {p.kind.nounPlural}: {p.storedError.message}</div>
          : <div className="re-banner" role="status">Loading the stored {p.kind.nounPlural}…</div>}
      </div>
    )
  }
  // Keyed: another list (topic, type, kind) starts from its own stored list and session draft.
  return <LoadedRuleEditor key={p.storageKey} {...p} stored={p.stored} />
}

/** Spec 3.2 / 5.6: the session draft when it is based on the stored version; else the stored list, and the choice if dirty. */
function initialState(storageKey: string, theirs: StoredList): { draft: Draft; conflict: Conflict | null } {
  const saved = loadDraft(storageKey)
  if (saved && saved.baseVersion === theirs.version) return { draft: saved, conflict: null }
  const draft = newDraft(theirs.version, theirs.rules)
  if (!saved || !isDirty(saved)) return { draft, conflict: null }
  const r = rebaseOnto(saved, theirs.version, theirs.rules)
  return { draft, conflict: { theirs, rebased: r.draft, recreated: r.recreated, origin: 'restored' } }
}

function LoadedRuleEditor(p: RuleEditorProps & { stored: StoredList }) {
  const [init] = useState(() => initialState(p.storageKey, p.stored))
  const [draft, dispatchRaw] = useReducer(draftReducer, init.draft)
  const [conflict, setConflict] = useState<Conflict | null>(init.conflict)
  const [token, setToken] = useState(0)
  const [focusKey, setFocusKey] = useState<string | null>(null)
  const [addSeed, setAddSeed] = useState<NewRule | null>(null)
  const [readOnly, setReadOnly] = useState(false)
  const [dialog, setDialog] = useState<null | 'summary' | 'discard'>(null)
  const [rebased, setRebased] = useState(false)
  const [saving, setSaving] = useState(false)
  const [reroute, setReroute] = useState(false)
  const rerouteAfterSave = useRef(false)
  const rerouteJobs = useRerouteJobs(p.topic)
  /** The versions the editor saw (spec 11.12 `expected`): a stale one is a 412. */
  const expected = p.kind.id === 'entity' ? { matchersVersions: { [p.scope]: draft.baseVersion } }
    : p.kind.id === 'tagging' ? { rulesVersion: draft.baseVersion } : { fieldsVersion: draft.baseVersion }
  const canReroute = rerouteJobs.isSuccess && rerouteJobs.supported && p.topic !== ''
  // Opened message tabs (snapshots, so a tab outlives a new sample) and the shown tab; null: the default one.
  const [openTabs, setOpenTabs] = useState<MessageView[]>([])
  const [shownTab, setShownTab] = useState<string | null>(null)
  const savingRef = useRef(false)
  const idBase = useId()
  const [saveProblem, setSaveProblem] = useState<{ problem: ApiProblem; draft: Draft } | null>(null)
  const [persistFailed, setPersistFailed] = useState(false)
  const [notice, setNotice] = useState<{ tone: 'success' | 'info' | 'error'; text: string; retry: boolean } | null>(null)
  /** Keep mine on a restored draft: the summary opens once the rebased draft is in place. */
  const [saveAfterReplace, setSaveAfterReplace] = useState(false)

  const dirty = isDirty(draft)
  // The session draft follows the draft; while the conflict choice is open the stored one is left as it was.
  useEffect(() => {
    if (conflict) return
    if (dirty) setPersistFailed(!saveDraft(p.storageKey, draft))
    else {
      clearDraft(p.storageKey)
      setPersistFailed(false)
    }
  }, [draft, dirty, conflict, p.storageKey])
  const onDirtyChange = useRef(p.onDirtyChange)
  onDirtyChange.current = p.onDirtyChange
  useEffect(() => { onDirtyChange.current(dirty) }, [dirty])

  /** Spec 7.3: picks, accepts, reorders, deletes and adds preview at once; edits are debounced. */
  const dispatch = (a: DraftAction) => {
    dispatchRaw(a)
    setNotice(null)
    setSaveProblem(null)
    if (a.type !== 'edit') setToken(t => t + 1)
    // the add row submitted (RuleList sends no key): a suggestion's Edit seed is used up
    if (a.type === 'add' && a.key === undefined) setAddSeed(null)
  }
  /** Message-panel picks and accepted suggestions: added at once, focused. */
  const add = (rule: NewRule) => {
    const key = newKey()
    dispatch({ type: 'add', rule, key })
    setFocusKey(key)
  }

  const windowPending = p.search.data === 'window' && !p.window
  const mode: PreviewMode = p.search.data === 'message' && p.supplied ? { data: 'message', message: p.supplied }
    : p.search.data === 'window' && p.window ? { data: 'window', from: p.window.from, to: p.window.to } : { data: 'latest' }
  const requested = mode.data === 'window' ? WINDOW_SAMPLE : mode.data === 'latest' ? LATEST_SAMPLE : 1
  const candidate = useMemo(() => p.kind.candidate(draft.rules), [p.kind, draft.rules])
  const preview = useIndexPreview({
    topic: p.topic, kind: p.kind.id, scope: p.scope, candidate, candidateKey: JSON.stringify(candidate), mode, suggest: p.suggest,
    immediateToken: token, enabled: !readOnly && !windowPending,
  })
  useEffect(() => { if (preview.unauthorized) setReadOnly(true) }, [preview.unauthorized])

  const labels = draft.rules.map(r => (r.name ?? '').trim())
  const streamColors = useMemo(() => readStreamColors(), [])
  // Entity matchers: each row's colour is its lane / legend colour when the lanes are coloured by deciding matcher.
  const ruleColours = useMemo(() => p.kind.id !== 'entity' ? undefined
    : new Map(draft.rules.map((r, i) => [r.key, previewColour(matcherColourValue(labels, i), streamColors)])),
  // eslint-disable-next-line react-hooks/exhaustive-deps
  [p.kind.id, draft.rules, streamColors])
  // indexed fields: a stored field's type is locked while it keeps its name (spec 10)
  const lockedTypes = useMemo(() => (p.kind.id === 'fields' ? lockedFieldTypes(draft) : undefined), [p.kind.id, draft])
  // a preview 400 on the request itself (`from`, `sampleId`, …) is a preview error, not a row issue: it doesn't block Save
  const requestInvalid = preview.invalid && !isRuleField(preview.invalid.field) ? preview.invalid : null
  const issues = [
    ...p.kind.validate(draft.rules), ...serverIssues(preview.invalid, draft),
    ...(saveProblem ? saveIssues(saveProblem.problem, saveProblem.draft) : []), ...(p.blocking?.(preview.data, draft) ?? []),
  ]
  const { stats, conflicts } = p.stats(preview.data, draft)
  const hasErrors = issues.some(i => i.severity === 'error')
  const views = preview.data ? messageViews(preview.data, p.scope) : []
  const selectedKey = selectedKeyOf(p.search.sel) ?? (mode.data === 'message' ? views[0]?.key ?? null : null)
  const onSelect = (key: string | null) => {
    const v = key ? views.find(x => x.key === key) : null
    p.onSearch({ sel: v ? `${v.key}@${Date.parse(v.result.timestamp)}` : null })
  }
  // A supplied message (data=message) has its own tab, first and not closable, shown by default.
  const suppliedView = mode.data === 'message' ? views[0] ?? null : null
  const tabs = suppliedView && !openTabs.some(t => t.key === suppliedView.key) ? [suppliedView, ...openTabs] : openTabs
  const shown = shownTab !== null && (shownTab === MESSAGES_TAB || tabs.some(t => t.key === shownTab)) ? shownTab
    : suppliedView?.key ?? MESSAGES_TAB
  /** Selects a message and opens it in a tab (the card's "Open in a tab", a table's partition:offset button). */
  const onOpen = (key: string) => {
    const v = views.find(x => x.key === key)
    if (!v) return
    onSelect(key)
    setOpenTabs(t => openTab(t, v, key))
    setShownTab(key)
  }
  const onCloseTab = (key: string) => {
    setShownTab(afterClose(tabs, key, shown))
    setOpenTabs(t => t.filter(x => x.key !== key))
  }

  async function onSaveError(e: unknown, d: Draft) {
    if (isProblem(e, 412)) {
      const theirs = await p.reload()
      const r = rebaseOnto(d, theirs.version, theirs.rules)
      setConflict({ theirs, rebased: r.draft, recreated: r.recreated, origin: 'save' })
    } else if (isProblem(e, 401) || isProblem(e, 403)) {
      setReadOnly(true)
    } else if (isProblem(e, 503) && e.reason === 'stamp-not-registered') {
      const theirs = await p.reload()
      dispatchRaw({ type: 'reset', baseVersion: theirs.version, base: theirs.rules })
      clearDraft(p.storageKey)
      setRebased(false)
      p.onSaved(theirs)
      setNotice({ tone: 'info', text: 'Saved; this node records the topic without metadata until its next reload', retry: false })
    } else if (isProblem(e, 503)) {
      setNotice({ tone: 'error', text: 'Not saved: the service is unavailable', retry: true })
    } else if (isProblem(e, 400) || isProblem(e, 409)) {
      setSaveProblem({ problem: e, draft: d })
      // an issue placed in the list is announced there (role=alert): the status must not say it a second time
      const placed = saveIssues(e, d).length > 0
      setNotice({ tone: 'error', text: placed ? 'Not saved — see the list' : `Not saved: ${e.fieldMessage ?? e.message}`, retry: false })
    } else {
      setNotice({ tone: 'error', text: `Not saved: ${(e as Error).message}`, retry: false })
    }
  }

  async function doSave(d: Draft) {
    if (savingRef.current) return
    savingRef.current = true
    setSaving(true)
    setNotice(null)
    setSaveProblem(null)
    try {
      const result = await p.save(d.rules, d.baseVersion)
      dispatchRaw({ type: 'reset', baseVersion: result.version, base: result.rules })
      clearDraft(p.storageKey)
      setRebased(false)
      p.onSaved(result)
      setNotice({ tone: 'success', text: 'Saved. The rules apply to messages recorded from now on.', retry: false })
      if (rerouteAfterSave.current) setReroute(true)
    } catch (e) {
      try {
        await onSaveError(e, d)
      } catch (reloadError) {
        setNotice({ tone: 'error', text: `Not saved, and the stored ${p.kind.nounPlural} could not be read again: ${(reloadError as Error).message}`, retry: false })
      }
    } finally {
      rerouteAfterSave.current = false
      savingRef.current = false
      setSaving(false)
      setDialog(null)
    }
  }

  const startSave = () => {
    if (savingRef.current) return
    // Save is disabled in both cases, but Keep mine on a restored draft gets here without it: say why nothing happened
    if (readOnly) {
      setNotice({ tone: 'error', text: 'Not saved: changes need an API key on this deployment', retry: false })
      return
    }
    if (hasErrors) {
      setNotice({ tone: 'error', text: 'Not saved — see the list', retry: false })
      return
    }
    setToken(t => t + 1)   // a draft still in its debounce is previewed now: the summary waits for exactly this draft
    if (p.summary({ draft, preview: preview.data, labels })) setDialog('summary')
    else void doSave(draft)
  }
  useEffect(() => {
    if (!saveAfterReplace) return
    setSaveAfterReplace(false)
    startSave()
  // eslint-disable-next-line react-hooks/exhaustive-deps -- runs once, on the render that has the rebased draft
  }, [saveAfterReplace])
  const summary = dialog === 'summary' ? p.summary({ draft, preview: preview.data, labels }) : null
  const previewFailed = preview.error != null || preview.invalid != null
  const nounFor = (n: number) => (n === 1 ? p.kind.noun : p.kind.nounPlural)
  const previewError = preview.error
    ? isProblem(preview.error, 503)
      ? mode.data === 'window' ? 'The preview timed out reading the window: try a shorter window.' : 'The preview timed out.'
      : `The preview failed: ${preview.error.message}`
    : requestInvalid ? `The preview failed: ${requestInvalid.fieldMessage ?? requestInvalid.message}` : null
  const unsaved = (n: number) => `${n} unsaved ${n === 1 ? 'change' : 'changes'}`
  /** No edits while a save is in flight (Retry and Keep mine save with no dialog open). */
  const locked = readOnly || saving
  const ctx: PreviewContext = {
    preview: preview.data, stale: preview.stale, draft, labels, search: p.search, onSearch: p.onSearch, selectedKey, onSelect, mode,
    requested,
    onOpen,
    lanesView: mode.data === 'window' ? { t0: mode.from, t1: mode.to } : null,
    onViewSettled: mode.data === 'message' ? undefined : view => {
      // the app's window becomes the view (as panning the stream timeline does), and the preview samples it
      setWindow(Math.round(view.t0), Math.round(view.t1), URL_SPAN_BOUNDS)
      if (p.search.data !== 'window') p.onSearch({ data: 'window' })
    },
    messageCard: (key, onClose) => {
      const view = views.find(v => v.key === key)
      return view ? (
        <MessageCard topic={p.topic} source={p.recordSource} view={view} supplied={mode.data === 'message' ? p.supplied : null}
          verdict={p.verdict(view, preview.data, labels)} onClose={onClose} onOpen={() => { onClose(); onOpen(key) }} />
      ) : null
    },
    messagesTabs: (tables, messagesLabel) => (
      <MessageTabs messagesLabel={messagesLabel} tabs={tabs} shown={shown} closable={key => key !== suppliedView?.key}
        onShow={setShownTab} onClose={onCloseTab} renderMessage={tab => {
          // the current sample's copy when it still holds the message (fresh verdict), else the tab's snapshot
          const current = views.find(v => v.key === tab.key)
          return (
            <>
              {!current && <div className="re-banner">Not in the current sample: the draft's result is from when the tab was opened.</div>}
              <SelectedMessagePanel key={tab.key} topic={p.topic} source={p.recordSource} view={current ?? tab}
                supplied={tab.key === suppliedView?.key ? p.supplied : null} verdict={p.verdict(current ?? tab, current ? preview.data : null, labels)}
                pick={{ ...p.pick, takenNames: draft.rules.map(r => r.name ?? '').filter(Boolean) }}
                onPick={rule => add(p.adaptPick ? p.adaptPick(rule) : rule)} readOnly={locked} />
            </>
          )
        }}>
        {tables}
      </MessageTabs>
    ),
  }
  const positioned = (r: DraftRule, rules: DraftRule[]) => {
    const i = rules.indexOf(r)
    const label = p.kind.label(r, i)
    return label === `#${i + 1}` ? label : `#${i + 1} ${label}`
  }

  return (
    <div className="rule-editor">
      <header className="re-header">
        <div>{p.title}</div>
        <div className="re-actions">
          {dirty && <Badge tone="warn" dot={{ shape: 'filled', color: 'var(--signal-warn)' }}>{unsaved(changeCount(draft))}</Badge>}
          <Button variant="ghost" size="sm" disabled={!dirty || saving} onClick={() => setDialog('discard')}>Discard</Button>
          {canReroute && (
            <Button variant="ghost" size="sm" disabled={dirty || saving} onClick={() => setReroute(true)}>Re-route a window…</Button>
          )}
          <Button variant="primary" size="sm" disabled={!dirty || hasErrors || readOnly || saving} onClick={startSave}>
            Save {draft.rules.length} {nounFor(draft.rules.length)}
          </Button>
        </div>
      </header>
      {canReroute && <ActiveRerouteJob jobs={rerouteJobs.data} />}
      {readOnly && (
        <Notice tone="warn" role="status">
          Changes need an API key on this deployment. The stored {p.kind.nounPlural} are shown; Save and the preview are disabled.
        </Notice>
      )}
      {rebased && <Notice tone="warn">Your draft is now based on their list. Review it, then save again.</Notice>}
      {/* One live region, always mounted, so a screen reader announces the notices that appear in it. */}
      <div role="status" aria-live="polite" aria-label="Save status" className="re-notices">
        {notice && (
          <Notice tone={notice.tone} onDismiss={notice.tone === 'error' ? undefined : () => setNotice(null)}
            action={notice.retry ? <Button size="sm" disabled={saving} onClick={() => void doSave(draft)}>Retry</Button> : undefined}>
            {notice.text}
          </Notice>
        )}
        {dirty && persistFailed && (
          <div className="rl-stat">Draft not kept for a reload: this browser's session storage is unavailable or full.</div>
        )}
      </div>
      {p.storedError && <Notice tone="error" role="alert">Could not reload the stored {p.kind.nounPlural}: {p.storedError.message}</Notice>}
      {p.banners?.(preview.data, draft)}
      <div className="rule-editor-body">
        <section className="rl-column" aria-labelledby={`${idBase}-list`}>
          <div className="re-section-head">
            <h2 id={`${idBase}-list`} className="re-section-label">{cap(p.kind.nounPlural)}</h2>
            {p.kind.id !== 'fields' && <span className="re-section-hint">run in order · the first match decides</span>}
          </div>
          <RuleList kind={p.kind} draft={draft} dispatch={dispatch} issues={issues} stats={stats} conflicts={conflicts}
            readOnly={locked} form={{ valuePaths: p.valuePaths, headerKeys: p.headerKeys, scope: p.topic }} focusKey={focusKey}
            emptyText={p.emptyText} lockedTypes={lockedTypes} addSeed={addSeed} colours={ruleColours} />
          {p.suggest && !readOnly && (
            <SuggestionsPanel topic={p.topic} scope={p.scope || p.kind.id} suggestions={preview.data?.suggestions ?? []}
              truncated={preview.data?.suggestionsTruncated ?? false} capped={preview.data?.suggestionsCapped ?? false}
              readOnly={saving} onAccept={s => add(p.ruleFromSuggestion(s))} onEdit={s => setAddSeed(p.ruleFromSuggestion(s))} />
          )}
        </section>
        <section className={`re-preview${!readOnly && preview.stale && preview.data ? ' re-stale' : ''}`}
          aria-labelledby={`${idBase}-preview`} aria-busy={!readOnly && preview.loading}>
          <h2 id={`${idBase}-preview`} className="re-section-label">Preview</h2>
        {readOnly ? (
          <Notice tone="info">The preview needs an API key on this deployment.</Notice>
        ) : (
          <>
            <div className="re-toolbar">
              <Segmented label="Preview data" value={mode.data} onChange={data => p.onSearch({ data, sel: null })}
                options={[
                  { value: 'latest', label: `Latest ${LATEST_SAMPLE}` },
                  { value: 'window', label: 'Timeline window' },
                  ...(p.supplied ? [{ value: 'message' as const, label: 'This message' }] : []),
                ]} />
              {p.views.length > 1 && (
                <Segmented label="Preview view" value={p.search.view} onChange={view => p.onSearch({ view })}
                  options={[{ value: 'hits', label: 'Hits & misses' }, { value: 'entity', label: 'By entity' }]} />
              )}
              {mode.data !== 'message' && !windowPending && (
                <Button size="sm" variant="secondary" style={{ marginLeft: 'auto' }} onClick={() => {
                  preview.refreshSample()
                  if (mode.data === 'window') p.onRefreshWindow?.()
                }}>Refresh sample</Button>
              )}
            </div>
            {p.search.data === 'window' && p.windowBar}
            {windowPending && <Notice tone="info" role="status">Reading the recorded range…</Notice>}
            {preview.invalid && preview.data && <Notice tone="warn">Preview of an earlier draft</Notice>}
            {previewError && (
              <Notice tone="error" role="alert" action={<Button size="sm" onClick={preview.retry}>Retry</Button>}>{previewError}</Notice>
            )}
            {mode.data === 'window' && preview.data && preview.data.messages.length === 0 && (
              <Notice tone="info">Nothing recorded in this window: widen it in the window bar.</Notice>
            )}
            {p.renderPreview(ctx)}
          </>
        )}
        </section>
      </div>
      {summary && (
        <SaveSummaryDialog title={summary.title} lines={summary.lines} compareDetail={summary.compareDetail}
          waiting={!preview.current && !previewFailed} previewFailed={previewFailed} saving={saving}
          onCancel={() => setDialog(null)} onSave={() => void doSave(draft)}
          onSaveAndReroute={canReroute ? () => { rerouteAfterSave.current = true; void doSave(draft) } : undefined} />
      )}
      {reroute && <RerouteDialog topic={p.topic} onClose={() => setReroute(false)} expected={expected}
        from={p.window ? new Date(p.window.from).toISOString() : undefined} to={p.window ? new Date(p.window.to).toISOString() : undefined} />}
      {dialog === 'discard' && (
        <ConfirmDialog message={`Discard ${unsaved(changeCount(draft))}?`}
          onConfirm={() => { dispatch({ type: 'discard' }); setRebased(false); setDialog(null) }} onCancel={() => setDialog(null)} />
      )}
      {conflict && (
        <VersionConflictDialog noun={p.kind.noun} nounPlural={p.kind.nounPlural}
          theirs={conflict.theirs.rules.map((r, i) => p.kind.label(r, i))} mine={conflict.rebased.rules.map((r, i) => p.kind.label(r, i))}
          recreated={conflict.recreated.map(r => positioned(r, conflict.rebased.rules))}
          onLoadTheirs={() => {
            dispatch({ type: 'reset', baseVersion: conflict.theirs.version, base: conflict.theirs.rules })
            clearDraft(p.storageKey)
            setRebased(false)
            setConflict(null)
          }}
          keepMineDisabled={readOnly || p.kind.validate(conflict.rebased.rules).some(i => i.severity === 'error')}
          onKeepMine={() => {
            dispatch({ type: 'replace', draft: conflict.rebased })
            setConflict(null)
            // a restored draft was never summarised: it goes through the save summary; a 412's draft already was
            if (conflict.origin === 'restored') setSaveAfterReplace(true)
            else void doSave(conflict.rebased)
          }}
          onReview={() => {
            dispatch({ type: 'replace', draft: conflict.rebased })
            setRebased(true)
            setConflict(null)
          }} />
      )}
    </div>
  )
}
