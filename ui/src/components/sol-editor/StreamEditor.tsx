// The replay-stream editor: SOL text on the left with its sequence model, the live preview
// (ordinal sequence canvas + replay totals) on the right. Every behaviour change edits the SOL text.
import { useEffect, useMemo, useRef, useState } from 'react'
import { useNavigate } from '@tanstack/react-router'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  cassettesApi, streamsApi, type CreateStreamRequest, type SolSunburstNode, type StreamDefinition, type UpdateStreamRequest,
} from '../../api/client'
import { SolEditor, type SolEditorHandle } from '../SolEditor'
import { ModalDialog } from '../ModalDialog'
import { useToast } from '../Toast'
import { buildTagColors, extractPatternTags } from '../sol-colors'
import { SequenceCanvas, type SequenceCanvasHandle } from '../stream/SequenceCanvas'
import { SunburstCanvas } from '../stream/SunburstCanvas'
import type { SeqElement, SeqView } from '../stream/sequenceLayout'
import { findPath, revealNode } from '../stream/sunburstLayout'
import '../stream/stream.css'
import { ElementMenu } from './ElementMenu'
import { elementRefFor, isStale, menuItems, nodeForSegment, type MenuContext, type SunMenuItem } from './elementMenus'
import { PreviewFooter, nextScan } from './PreviewFooter'
import { ResultTabs, type ResultTab } from './ResultTabs'
import { SessionPanel } from './SessionPanel'
import { SequenceModelPanel } from './SequenceModelPanel'
import { isPatternEvent, isRefusal, renameTag, type ElementRef, type TimingRule, type TimingScope } from './solEdits'
import { StreamReplayDialog } from './StreamReplayDialog'
import { pathOf, sunburstMenuItems } from './sunburstMenus'
import { TimingPanel } from './TimingPanel'
import { useAutoquery } from './useAutoquery'
import { btn, btnCompact } from './buttonStyles'

export const PAGE_SIZE = 100
export const EXAMPLE_LIMIT = 25
export const SAVE_TO_REPLAY = 'Save the stream to replay it'
export const ID_HINT = 'Start with a letter; use lowercase letters, digits, _ -'
/** StreamController's `@Pattern` for a stream id. */
const ID_PATTERN = /^[a-z][a-z0-9_-]*$/

export const boundReason = (entityId: string) => `This stream replays only entity ${entityId}`

/** A new stream's SOL: the first two message types SOL can write as pattern events, else placeholders. */
export function defaultStreamSol(messageTypes: string[]): string {
  const usable = messageTypes.filter(isPatternEvent)
  const [a, b] = usable.length >= 2 ? usable : ['event_a', 'event_b']
  return `match ${a} >> * >> ${b}\nfilter MATCHED`
}

/** 1-based `line:col` of a character offset. */
function lineCol(text: string, position: number): string {
  const pos = Math.max(0, Math.min(position, text.length))
  const line = text.slice(0, pos).split('\n').length
  const col = pos - (text.lastIndexOf('\n', pos - 1) + 1) + 1
  return `${line}:${col}`
}

type StreamWithTransform = StreamDefinition & { transform?: unknown[] | null }

const EMPTY_TREE: SolSunburstNode = {
  id: 0, name: '', kind: 'root', element: null, count: 0, originalMsSum: 0, replayedMsSum: null, reaches: {}, children: [],
}
const hint = { fontSize: 12, color: 'var(--ink-secondary)' } as const

export function StreamEditor({ entityType, stream }: { entityType: string; stream: StreamDefinition | null }) {
  const navigate = useNavigate()
  const qc = useQueryClient()
  const { addToast } = useToast()
  const editorRef = useRef<SolEditorHandle | null>(null)
  const canvasRef = useRef<SequenceCanvasHandle | null>(null)

  const [savedStream, setSavedStream] = useState<StreamDefinition | null>(stream)
  const [text, setText] = useState<string | null>(stream ? stream.sol ?? '' : null)
  const [name, setName] = useState(stream?.name ?? '')
  const [id, setId] = useState('')
  const [scan, setScan] = useState(PAGE_SIZE)
  const [speed, setSpeed] = useState(1)
  const [folded, setFolded] = useState<ReadonlySet<number>>(() => new Set())
  const [selected, setSelectedRaw] = useState<SeqElement | null>(null)
  /** The session panel's row; null = the default (the first example with a replayed record). */
  const [sessionRow, setSessionRow] = useState<number | 'merged' | null>(null)
  const setSelected = (el: SeqElement | null) => {
    setSelectedRaw(el)
    if (el) setSessionRow(el.row)
  }
  const [menu, setMenu] = useState<{ el: SeqElement; anchor: DOMRect } | null>(null)
  /** `element` is the target's pattern element number, used to find it again in a newer result. */
  const [timing, setTiming] = useState<{
    target: ElementRef | 'PREFIX' | 'SUFFIX'; element: number | null; scope: TimingScope; rule?: TimingRule['kind']
  } | null>(null)
  const [rename, setRename] = useState<{ el: ElementRef; value: string } | null>(null)
  const [replay, setReplay] = useState<{ entityId?: string } | null>(null)
  const [tab, setTab] = useState<ResultTab>('examples')
  const [view, setView] = useState<SeqView>('replayed')
  /** The pattern element the Barcode tab draws in full colour (set by "Show its events in Barcode"). */
  const [highlight, setHighlight] = useState<number | null>(null)
  const [sunSelected, setSunSelected] = useState<number | null>(null)
  const [sunFocus, setSunFocus] = useState(0)
  const [sunMenu, setSunMenu] = useState<{ id: number; anchor: DOMRect } | null>(null)
  /** Examples/Barcode show only the examples whose path passes through this sunburst node. */
  const [pathFilter, setPathFilter] = useState<number | null>(null)
  const sunRef = useRef<{ focusNode(id: number | null): void } | null>(null)
  /** Set by a show-in pick: where keyboard focus goes once the menu has closed and the target view is shown. */
  const focusAfterShow = useRef<{ tab: 'barcode' | 'sunburst'; node: number | null; element: number | null; row: number; segment: number } | null>(null)

  const typesQuery = useQuery({
    queryKey: ['entity-message-types', entityType],
    queryFn: () => cassettesApi.getEntityMessageTypes(entityType),
  })
  const fieldsQuery = useQuery({
    queryKey: ['entity-fields', entityType],
    queryFn: () => cassettesApi.getEntityFields(entityType),
  })
  const indexFieldsQuery = useQuery({
    queryKey: ['entity-sol-fields', entityType],
    queryFn: () => cassettesApi.getEntitySolFields(entityType),
  })

  // A new stream starts from the entity type's message types once they are known (or failed to load).
  const typesSettled = typesQuery.isSuccess || typesQuery.isError
  useEffect(() => {
    if (text === null && typesSettled) setText(defaultStreamSol(typesQuery.data ?? []))
  }, [text, typesSettled, typesQuery.data])

  const query = text ?? ''
  const source = stream?.source ?? null

  // A new entity type, window or message-type set is a new entity list: start again at the first page.
  const scanKey = JSON.stringify([entityType, source?.from ?? null, source?.to ?? null, source?.messageTypes ?? null])
  useEffect(() => { setScan(PAGE_SIZE) }, [scanKey])
  const { result, resultQuery, pending, error, errorQuery, runNow } = useAutoquery({
    entityType, query, maxSequences: scan, exampleLimit: EXAMPLE_LIMIT, speed,
    messageTypes: source?.messageTypes, from: source?.from, to: source?.to,
  })

  const tagColors = useMemo(() => buildTagColors(extractPatternTags(query)), [query])
  const ctx: MenuContext | null = result ? { query, resultQuery, result, entityType } : null

  // A new result re-numbers rows and segments: an open menu or selection would silently point at another element.
  // An open Timing panel follows its pattern element instead, and closes when the element is gone.
  const shownResult = useRef(result)
  useEffect(() => {
    if (shownResult.current === result) return
    shownResult.current = result
    setMenu(null)
    setSunMenu(null)
    setSelected(null)
    setSessionRow(null)
    setHighlight(null)
    setPathFilter(null)
    // Node ids are renumbered per result.
    setSunSelected(null)
    setSunFocus(0)
    setTiming((t) => {
      if (!t || typeof t.target === 'string' || !result) return t
      const ref = t.element === null
        ? null : elementRefFor({ query: '', resultQuery: null, result, entityType }, t.element)
      return ref ? { ...t, target: ref } : null
    })
  }, [result, entityType])

  // Where keyboard focus goes back to once the menu and whatever it opened are closed.
  const returnTo = useRef<{ el?: SeqElement; node?: HTMLElement } | null>(null)
  const overlayOpen = menu !== null || sunMenu !== null || timing !== null || rename !== null || replay !== null
  useEffect(() => {
    if (overlayOpen) return
    const shown = focusAfterShow.current
    if (shown) {
      focusAfterShow.current = null
      returnTo.current = null
      if (shown.tab === 'sunburst') sunRef.current?.focusNode(shown.node)
      else {
        // The first highlighted item: the first shown example with a segment of that pattern element.
        const order = rows ?? result?.examples.map((_, i) => i) ?? []
        let target = { row: shown.row, segment: shown.segment }
        for (const row of order) {
          const segment = shown.element === null ? -1 : result?.examples[row]?.segments.findIndex((sg) => sg.element === shown.element) ?? -1
          if (segment >= 0) { target = { row, segment }; break }
        }
        canvasRef.current?.focusElement({ kind: 'bar', ...target })
      }
      return
    }
    const to = returnTo.current
    returnTo.current = null
    const active = document.activeElement
    if (!to || (active !== null && active !== document.body)) return
    if (to.node?.isConnected) to.node.focus()
    else if (to.el) canvasRef.current?.focusElement(to.el)
  }, [overlayOpen])

  const elementOf = (target: ElementRef | 'PREFIX' | 'SUFFIX'): number | null => typeof target === 'string' ? null
    : result?.model.find((r) => r.sourceStart === target.sourceStart && r.sourceEnd === target.sourceEnd)?.element ?? null

  const boundEntity = savedStream?.entityId ?? null
  const isNew = savedStream === null
  const idProblem = isNew && id !== '' && !ID_PATTERN.test(id) ? ID_HINT : null
  const replayBlocked = savedStream === null || query !== (savedStream.sol ?? '')

  const save = useMutation({
    mutationFn: async (): Promise<StreamDefinition> => {
      const base = { name: name.trim(), entityType, sol: query }
      if (savedStream === null) {
        return streamsApi.create({ id, ...base, solOutput: 'events', output: 'events' } satisfies CreateStreamRequest)
      }
      const prev = savedStream as StreamWithTransform
      // PUT replaces the whole definition: carry over what this editor does not show, as stored.
      const body = {
        ...base,
        ...(prev.solOutput ? { solOutput: prev.solOutput } : {}),
        ...(prev.output ? { output: prev.output } : {}),
        ...(prev.stateFold ? { stateFold: prev.stateFold } : {}),
        ...(prev.responseFormat ? { responseFormat: prev.responseFormat } : {}),
        ...(prev.entityId ? { entityId: prev.entityId } : {}),
        ...(prev.source ? { source: prev.source } : {}),
        ...(prev.transform && prev.transform.length > 0 ? { transform: prev.transform } : {}),
      } as UpdateStreamRequest
      return streamsApi.update(savedStream.id, body)
    },
    onSuccess: (s) => {
      const created = savedStream === null
      setSavedStream({ ...s, sol: s.sol ?? query })
      void qc.invalidateQueries({ queryKey: ['streams'] })
      addToast(created ? `Stream "${s.id}" created` : 'Stream saved', 'success')
      if (created) void navigate({ to: '/streams/$streamId/edit', params: { streamId: s.id }, replace: true })
    },
    onError: (e: Error) => addToast(e.message, 'error'),
  })
  const saveReason = save.isPending ? 'Saving…'
    : name.trim() === '' ? 'Enter a name'
    : isNew && id === '' ? 'Enter an id'
    : idProblem ?? (query.trim() === '' ? 'Write a query'
      // Only a parse error of this exact text: a run still pending for newer text does not block.
      : error?.code === 'ERR_SOL_PARSE' && errorQuery === query ? error.message : null)

  const items: SunMenuItem[] = sunMenu && ctx
    ? sunburstMenuItems(sunMenu.id, ctx, view, sunFocus)
    : menu && ctx
    ? menuItems(menu.el, ctx, folded).map((i): SunMenuItem => {
      if (i.action.type !== 'replay-entity') return i
      if (boundEntity !== null && i.action.entityId !== boundEntity) return { ...i, disabledReason: boundReason(boundEntity) }
      return replayBlocked ? { ...i, disabledReason: SAVE_TO_REPLAY } : i
    })
    : []

  // Radix commits a pick before the menu closes; a panel or dialog opened then would lose focus to the menu's
  // focus trap. So what a pick opens is held until the close, and both land in one render.
  const afterMenu = useRef<(() => void) | null>(null)
  const closeMenu = () => {
    const open = afterMenu.current
    afterMenu.current = null
    setMenu(null)
    setSunMenu(null)
    open?.()
  }

  const onPick = (item: SunMenuItem) => {
    const a = item.action
    switch (a.type) {
      case 'edit':
        if (a.edit.changes.length > 0) editorRef.current?.apply(a.edit.changes)
        break
      case 'timing':
        afterMenu.current = () => setTiming({ target: a.target, element: elementOf(a.target), scope: a.scope })
        break
      case 'rename':
        afterMenu.current = () => setRename({ el: a.el, value: a.el.label ?? '' })
        break
      case 'fold':
        setFolded((prev) => {
          const next = new Set(prev)
          if (a.folded) next.add(a.element)
          else next.delete(a.element)
          return next
        })
        break
      case 'open-message':
      case 'open-entity':
        // A new tab: the draft here is unsaved and must survive.
        window.open(`/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(a.entityId)}`, '_blank', 'noopener')
        break
      case 'show-in':
        {
          setTab(a.tab)
          setSelected(null)
          setHighlight(a.tab === 'barcode' ? a.element : null)
          const example = result?.examples[a.row]
          // A pruned path gives its deepest kept node; the zoom moves to wherever that node is drawn.
          const target = a.tab === 'sunburst' && example ? nodeForSegment(example, a.segment, view, { orAncestor: true }) : null
          const shown = target === null ? null : revealNode(tree, target, sunFocus)
          const node = shown?.node ?? null
          if (a.tab === 'sunburst') {
            setSunSelected(node)
            if (shown) setSunFocus(shown.focus)
          }
          focusAfterShow.current = { tab: a.tab, node, element: a.element, row: a.row, segment: a.segment }
        }
        break
      case 'zoom':
        setSunFocus(a.id)
        break
      case 'filter-examples':
        setPathFilter(a.id)
        setTab('examples')
        setSelected(null)
        setHighlight(null)
        break
      case 'replay-entity':
        if (!replayBlocked && (boundEntity === null || a.entityId === boundEntity)) {
          const entityId = a.entityId
          afterMenu.current = () => setReplay({ entityId })
        }
        break
    }
  }

  const timingRow = timing && result
    ? result.model.find((r) => typeof timing.target === 'string'
      ? r.kind === timing.target.toLowerCase()
      : r.sourceStart === timing.target.sourceStart && r.sourceEnd === timing.target.sourceEnd) ?? null
    : null

  const renameEdit = rename && rename.el.label ? renameTag(query, rename.el.label, rename.value.trim()) : null

  const tree = result?.sunburst[view] ?? EMPTY_TREE
  // Same array while nothing changes: SequenceCanvas relayouts whenever `rows` changes identity.
  const rows = useMemo(
    () => pathFilter === null || !result ? undefined
      : result.examples.flatMap((ex, i) => (pathOf(ex, view).includes(pathFilter) ? [i] : [])),
    [result, view, pathFilter])
  const filterName = pathFilter === null ? null : findPath(tree, pathFilter)?.at(-1)?.name ?? null

  const emptyText = result === null
    ? error ? 'Fix the query to see examples' : query.trim() === '' ? 'Write a query to see examples' : 'Loading preview…'
    : result.totalSequences === 0 ? 'No sequences in this window' : 'No sequence matched'
  // The same test as SunburstCanvas's `empty`. The replayed tree can be empty while the recorded one is not
  // (no element spans, or every reshaped event removed), so the toggle hides only when both are.
  const isEmptyTree = (t: SolSunburstNode) => t.count <= 0 || t.children.length === 0
  const bothEmpty = !result || (isEmptyTree(result.sunburst.replayed) && isEmptyTree(result.sunburst.recorded))
  const sunEmptyText = result === null || result.matchedSequences <= 0 || !isEmptyTree(tree) ? emptyText
    : view === 'replayed' && !bothEmpty ? 'Nothing to chart in the replayed sequences — switch to Recorded'
    : 'Matched sequences have no pattern elements to chart'

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 12, height: 'calc(100vh - 120px)', minHeight: 480 }}>
      <div style={{ display: 'flex', alignItems: 'flex-start', gap: 12, flexWrap: 'wrap' }}>
        <label style={{ display: 'grid', gap: 2 }}>
          <span style={hint}>Name</span>
          <input className="jx-input-box" aria-label="Name" value={name} onChange={(e) => setName(e.target.value)} style={{ minWidth: 220 }} />
        </label>
        {isNew && (
          <label style={{ display: 'grid', gap: 2 }}>
            <span style={hint}>Id</span>
            <input className="jx-input-box" aria-label="Id" value={id} onChange={(e) => setId(e.target.value)} aria-invalid={idProblem !== null}
              style={{ fontFamily: 'var(--font-mono)' }} />
            {idProblem && <span style={{ ...hint, color: 'var(--signal-error-ink)' }}>{idProblem}</span>}
          </label>
        )}
        <span style={{ ...hint, alignSelf: 'center' }}>{entityType}</span>
        <div style={{ marginLeft: 'auto', display: 'flex', gap: 8, alignItems: 'center' }}>
          <button type="button" style={btn} disabled={saveReason !== null} title={saveReason ?? undefined}
            onClick={() => save.mutate()}>Save</button>
          <button type="button" style={btn} disabled={replayBlocked} aria-describedby={replayBlocked ? 'stream-replay-hint' : undefined}
            onClick={() => setReplay({})}>Replay to topic</button>
          {replayBlocked && <span id="stream-replay-hint" style={hint}>{SAVE_TO_REPLAY}</span>}
        </div>
      </div>

      <div style={{ display: 'grid', gridTemplateColumns: 'minmax(320px, 2fr) minmax(0, 3fr)', gap: 16, flex: 1, minHeight: 0 }}>
        <div style={{ display: 'flex', flexDirection: 'column', gap: 8, minHeight: 0, overflow: 'auto' }}>
          {text === null
            ? <p style={hint}>Loading message types…</p>
            : <SolEditor editorRef={editorRef} value={text} onChange={setText} onRun={runNow}
                serverError={error && error.position !== null ? { message: error.message, position: error.position } : null}
                messageTypes={typesQuery.data ?? []} fieldPaths={fieldsQuery.data ?? []} indexFields={indexFieldsQuery.data} tagColors={tagColors} minHeight={160} />}
          {error && (
            <div role="alert" data-testid="sol-error"
              style={{ fontSize: 13, color: 'var(--signal-error-ink)', border: '1px solid var(--rule)', padding: '4px 8px' }}>
              {error.position !== null && <span style={{ fontFamily: 'var(--font-mono)' }}>{`${lineCol(query, error.position)} `}</span>}
              {error.message}
            </div>
          )}
          {timing && (
            <TimingPanel key={`${timing.scope}:${timing.rule ?? ''}:${typeof timing.target === 'string' ? timing.target : timing.element ?? timing.target.sourceStart}`}
              target={timing.target} scope={timing.scope} query={query} row={timingRow} initialKind={timing.rule}
              onApply={(edit) => { editorRef.current?.apply(edit.changes); setTiming(null) }}
              onCancel={() => setTiming(null)} />
          )}
          {ctx && (
            <div style={{ opacity: pending || error ? 0.6 : 1 }}>
              <SequenceModelPanel ctx={ctx} tagColors={tagColors}
                onEdit={(edit) => editorRef.current?.apply(edit.changes)}
                onTiming={(target, scope, rule) => {
                  if (document.activeElement instanceof HTMLElement) returnTo.current = { node: document.activeElement }
                  setTiming({ target, element: elementOf(target), scope, rule })
                }} />
            </div>
          )}
        </div>

        <div style={{ display: 'flex', flexDirection: 'column', gap: 8, minHeight: 0, minWidth: 0 }}>
          {boundEntity !== null && (
            <div data-testid="bound-entity" style={{ fontSize: 13, border: '1px solid var(--rule)', padding: '4px 8px' }}>
              {`Bound to entity ${boundEntity} — the replay sends only this entity`}
            </div>
          )}
          <ResultTabs tab={tab} view={view} showView={!(tab === 'sunburst' && bothEmpty)}
            onView={(v) => { setView(v); setPathFilter(null); setSunSelected(null); setSunFocus(0); setSelected(null); setHighlight(null) }}
            onTab={(t) => { setTab(t); setSelected(null); setHighlight(null) }}>
            {tab === 'sunburst' && (
              <SunburstCanvas handleRef={sunRef} root={tree} tagColors={tagColors} dimmed={pending || error !== null}
                selected={sunSelected} onSelect={setSunSelected} focus={sunFocus} onFocus={setSunFocus}
                onMenu={(id, anchor) => {
                  if (!ctx) return
                  const active = document.activeElement
                  returnTo.current = active instanceof HTMLElement && active !== document.body ? { node: active } : null
                  afterMenu.current = null
                  setSunMenu({ id, anchor })
                }} emptyText={sunEmptyText} />
            )}
            {tab !== 'sunburst' && rows !== undefined && filterName !== null && (
              <div data-testid="example-filter" style={{ ...hint, padding: '4px 8px', borderBottom: '1px solid var(--rule)' }}>
                {`${rows.length} of ${result?.examples.length ?? 0} examples pass through ${filterName} · `}
                <button type="button" style={btnCompact} onClick={() => setPathFilter(null)}>Show all</button>
              </div>
            )}
            {tab !== 'sunburst' && (
              <SequenceCanvas rows={rows} handleRef={canvasRef} examples={result?.examples ?? []} tagColors={tagColors} folded={folded}
                dimmed={pending || error !== null} selected={selected} onSelect={setSelected} view={view}
                density={tab === 'barcode' ? 'barcode' : 'chips'} highlight={tab === 'barcode' ? highlight : null}
                onMenu={(el, anchor) => {
                  if (!ctx) return
                  returnTo.current = { el }
                  afterMenu.current = null
                  setMenu({ el, anchor })
                }} emptyText={emptyText} />
            )}
          </ResultTabs>
          {result && result.examples.length > 0 && (
            <div style={{ maxHeight: '45%', overflow: 'auto', flexShrink: 0 }}>
              <SessionPanel examples={result.examples} tagColors={tagColors} speed={speed} dimmed={ctx !== null && isStale(ctx)}
                row={sessionRow ?? Math.max(0, result.examples.findIndex((ex) => ex.sources.some((s) => s !== null)))}
                onRow={setSessionRow} />
            </div>
          )}
          <PreviewFooter result={result} speed={speed} onSpeed={setSpeed} pending={pending} scan={scan} onLoadMore={() => setScan(nextScan)} />
        </div>
      </div>

      {(menu ?? sunMenu) && items.length > 0 && (
        <ElementMenu items={items} anchor={(menu ?? sunMenu)!.anchor} onPick={onPick} onClose={closeMenu} />
      )}

      {rename && (
        <ModalDialog title="Rename tag" onClose={() => setRename(null)}>
          <label style={{ display: 'grid', gap: 4 }}>
            <span>New name</span>
            <input className="jx-input-box" aria-label="New name" value={rename.value} style={{ fontFamily: 'var(--font-mono)' }}
              onChange={(e) => setRename({ ...rename, value: e.target.value })} />
          </label>
          {renameEdit && isRefusal(renameEdit) && (
            <p role="alert" style={{ ...hint, color: 'var(--signal-error-ink)' }}>{renameEdit.refused}</p>
          )}
          <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end', marginTop: 12 }}>
            <button type="button" style={btn} onClick={() => setRename(null)}>Cancel</button>
            <button type="button" style={btn} disabled={!renameEdit || isRefusal(renameEdit)}
              onClick={() => {
                if (renameEdit && !isRefusal(renameEdit) && renameEdit.changes.length > 0) editorRef.current?.apply(renameEdit.changes)
                setRename(null)
              }}>Rename</button>
          </div>
        </ModalDialog>
      )}

      {replay && savedStream && !replayBlocked && (
        <StreamReplayDialog stream={savedStream} entityId={replay.entityId} initialSpeed={speed} onClose={() => setReplay(null)} />
      )}
    </div>
  )
}
