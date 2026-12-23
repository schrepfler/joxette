// The replay-stream editor: SOL text on the left with its sequence model, the live preview
// (ordinal sequence canvas + replay totals) on the right. Every behaviour change edits the SOL text.
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useNavigate, useRouter } from '@tanstack/react-router'
import { hashKey, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  cassettesApi, solRecipesApi, streamsApi, type CreateStreamRequest, type SolHints, type SolRecipe, type SolSunburstNode, type StreamDefinition,
  type UpdateStreamRequest,
} from '../../api/client'
import { SolEditor, type SolEditorHandle } from '../SolEditor'
import { ModalDialog } from '../ModalDialog'
import { useToast } from '../Toast'
import { fmtUtcInstant } from '../../lib/utcInstant'
import { buildTagColors, extractPatternTags, SOL_TAG_PALETTE } from '../sol-colors'
import { SequenceCanvas, type SeqChip, type SequenceCanvasHandle } from '../stream/SequenceCanvas'
import { SunburstCanvas, type PathsChart } from '../stream/SunburstCanvas'
import { remapRow, rowPlan, type LayoutMode, type RowRef, type SeqEdge, type SeqElement, type SeqView, type SplitView, type StepHighlight } from '../stream/sequenceLayout'
import { MAX_RINGS, findPath, revealNode } from '../stream/sunburstLayout'
import { MAX_COLUMNS } from '../stream/pathsTree'
import '../stream/stream.css'
import { EditorSideTabs } from './EditorSideTabs'
import { ElementMenu } from './ElementMenu'
import { isStale, menuItems, nodeForSegment, runMenuItems, type MenuContext, type SunMenuItem } from './elementMenus'
import { findStep, followStep, stepKey } from './followStep'
import { ManageRecipesDialog } from './ManageRecipesDialog'
import { applyChanges, type RecipeClick } from './menuShared'
import { PathDetails } from './PathDetails'
import { ParametersPanel } from './ParametersPanel'
import { PreviewFooter } from './PreviewFooter'
import { addToHistory, clearHistory, HISTORY_AFTER_MS, readHistory } from './queryHistory'
import { draftOf, type RecipeDraft } from './recipeDraft'
import { RecipePanel } from './RecipePanel'
import { SaveRecipeDialog } from './SaveRecipeDialog'
import { namesSteps } from './solRecipes'
import { ResultTabs, type ResultTab } from './ResultTabs'
import { SessionPanel } from './SessionPanel'
import { SequenceModelPanel } from './SequenceModelPanel'
import { declaredParams, isRefusal, patternEvent, renameTag, setDefaultsEdit, type ElementRef, type SolEdit, type TimingRule, type TimingScope } from './solEdits'
import { changedValues, keepFitting, withTextDefaults, type ParamDrafts, type SolParam } from './solParams'
import { StreamReplayDialog } from './StreamReplayDialog'
import { pathOf, sunburstMenuItems } from './sunburstMenus'
import { GroupPickers, GroupsPanel, HIGHLIGHT_OFF } from './TableTab'
import { numberText } from './groupRows'
import { TimingPanel } from './TimingPanel'
import { usePinned } from './usePinned'
import { useSolGroups } from './useSolGroups'
import { useStreamPreview } from './useStreamPreview'
import { applyEditorSearch, parseEditorSearch, useEditorUrlState, MAX_PINS, type ChipColour, type SeqMarks } from './editorUrlState'
import { Play } from 'lucide-react'
import { Button } from '../../design/primitives'

export const SAVE_TO_REPLAY = 'Save the stream to replay it'
export const ID_HINT = 'Start with a letter; use lowercase letters, digits, _ -'
/** StreamController's `@Pattern` for a stream id. */
const ID_PATTERN = /^[a-z][a-z0-9_-]*$/

export const boundReason = (entityId: string) => `This stream replays only entity ${entityId}`
export const UNSAVED = 'unsaved changes'
/** The query text reaches the URL this long after the last keystroke. */
export const SOL_URL_DEBOUNCE_MS = 300
/** Preview requests per query object without a user scroll (the first page included) before "Keep scanning". */
export const AUTO_REQUESTS = 4
export const SOL_OMITTED = 'Query too long to keep in the link — a refresh reverts to the saved query'
/** Field hints, or that they failed, are asked again after this long. */
const HINTS_KEPT_MS = 10 * 60_000
/** sessionStorage key of the rows' scroll offset for one editor URL. */
export const scrollKey = (pathAndSearch: string) => `sol-preview-scroll:${pathAndSearch}`

/** Writes `top` under `key`, dropping the entry this editor wrote before (each keystroke is a new URL, so a new key). */
function storeScroll(key: string, top: number, previous: { current: string | null }) {
  try {
    if (previous.current !== null && previous.current !== key) sessionStorage.removeItem(previous.current)
    sessionStorage.setItem(key, String(top))
    previous.current = key
  } catch { /* storage off: no restore */ }
}
function readScroll(key: string): number | null {
  try {
    const v = sessionStorage.getItem(key)
    const n = v === null ? NaN : Number(v)
    return Number.isFinite(n) ? n : null
  } catch { return null }
}

/** `id`'s node in `from`, found again in `to` by its path of (kind, name, element); null when gone. */
export function samePath(from: SolSunburstNode, id: number, to: SolSunburstNode): number | null {
  const path = findPath(from, id)
  if (!path) return null
  let cur: SolSunburstNode | undefined = to
  for (const step of path) {
    cur = cur?.children.find((c) => c.kind === step.kind && c.name === step.name && c.element === step.element)
    if (!cur) return null
  }
  return cur?.id ?? null
}

const PLACEHOLDERS = ['event_a', 'event_b']
/** A new stream's SOL: the first two event names, else placeholders. */
export function defaultStreamSol(events: string[]): string {
  const [a, b] = events.length >= 2 ? events.map(patternEvent) : PLACEHOLDERS
  return `match ${a} >> * >> ${b}\nfilter MATCHED`
}
const PLACEHOLDER_SOL = defaultStreamSol([])

/** 1-based `line:col` of a character offset. */
function lineCol(text: string, position: number): string {
  const pos = Math.max(0, Math.min(position, text.length))
  const line = text.slice(0, pos).split('\n').length
  const col = pos - (text.lastIndexOf('\n', pos - 1) + 1) + 1
  return `${line}:${col}`
}

const hintsKey = (entityType: string, from?: string | null, to?: string | null) => ['sol-hints', entityType, from ?? null, to ?? null]
const eventNames = (hints: SolHints | null | undefined) => hints?.events.map((e) => e.name) ?? []

type StreamWithTransform = StreamDefinition & { transform?: unknown[] | null }

const EMPTY_TREE: SolSunburstNode = {
  id: 0, name: '', kind: 'root', element: null, count: 0, originalMsSum: 0, replayedMsSum: null, reaches: {}, children: [],
}
const hint = { fontSize: 12, color: 'var(--ink-secondary)' } as const

export function StreamEditor({ entityType, stream }: { entityType: string; stream: StreamDefinition | null }) {
  const navigate = useNavigate()
  const router = useRouter()
  const qc = useQueryClient()
  // The query object (sol, speed, unmatched, tab, example, pages, group, measure) lives in the URL, written with replace.
  const [url, setUrl, { solOmitted }] = useEditorUrlState()
  const here = () => `${router.history.location.pathname}${router.history.location.search}`
  const { addToast } = useToast()
  const editorRef = useRef<SolEditorHandle | null>(null)
  const canvasRef = useRef<SequenceCanvasHandle | null>(null)

  const [savedStream, setSavedStream] = useState<StreamDefinition | null>(stream)
  /** A new stream's generated starting text: kept out of the URL like a saved query. Known at once when the message
   * types are cached (Back to the editor), so the cached preview renders without waiting for the debounce. */
  const [defaultText, setDefaultText] = useState<string | null>(() => {
    const types = stream ? undefined : qc.getQueryData<string[]>(['entity-message-types', entityType])
    return types ? defaultStreamSol(types.length > 0 ? types : eventNames(qc.getQueryData<SolHints | null>(hintsKey(entityType)))) : null
  })
  // A `sol` in the URL wins over the saved query (a draft kept across refresh, or a shared link).
  const [text, setText] = useState<string | null>(() => url.sol ?? (stream ? stream.sol ?? '' : defaultText))
  /** The text is a new stream's generated one, and nobody has edited, run or saved it: late event names may still replace it. */
  const [untouched, setUntouched] = useState(stream === null && url.sol === undefined)
  const [name, setName] = useState(stream?.name ?? '')
  const [id, setId] = useState('')
  const speed = url.speed
  const [folded, setFolded] = useState<ReadonlySet<number>>(() => new Set())
  /** Edge folds (prefix/suffix) the user opened in every row; a new query object folds them again. */
  const [openEdges, setOpenEdges] = useState<ReadonlySet<SeqEdge>>(() => new Set())
  /** The selected element and the laid rows it was selected in (its `row` is a laid row index, see `rowPlan`). */
  const [selectedAt, setSelectedAt] = useState<{ el: SeqElement; plan: RowRef[] } | null>(null)
  /** The laid rows of the sequence canvas, as of the last render. */
  const planRef = useRef<RowRef[]>([])
  const setSelectedRaw = (el: SeqElement | null) => setSelectedAt(el ? { el, plan: planRef.current } : null)
  /** The session panel shows every example merged (else the URL's `example`, else the default row). */
  const [mergedSession, setMergedSession] = useState(false)
  const [menu, setMenu] = useState<{ el: SeqElement; anchor: DOMRect } | null>(null)
  /** Events of one row selected together, and the laid rows they were selected in. */
  const [runAt, setRunAt] = useState<{ els: SeqChip[]; plan: RowRef[] } | null>(null)
  /** `element` is the target's pattern element number, used to find it again in a newer result. */
  const [timing, setTiming] = useState<{
    target: ElementRef | 'PREFIX' | 'SUFFIX'; element: number | null; scope: TimingScope; rule?: TimingRule['kind']
  } | null>(null)
  /** The recipe whose blanks are being filled. `at`: the query `click.target`'s offsets are in; `serial`: a new pick is a new form. */
  const [recipeForm, setRecipeForm] = useState<{
    recipe: SolRecipe; click: RecipeClick; at: string; serial: number
  } | null>(null)
  const recipeSerial = useRef(0)
  /** The last edit that may be saved as a recipe, offered while the query is still `text`. */
  const [saveable, setSaveable] = useState<{ text: string; before: string; edit: SolEdit; click: RecipeClick } | null>(null)
  /** The draft in the "Save as recipe" dialog. */
  const [saving, setSaving] = useState<RecipeDraft | null>(null)
  const [managing, setManaging] = useState(false)
  const [rename, setRename] = useState<{ el: ElementRef; value: string } | null>(null)
  const [replay, setReplay] = useState<{ entityId?: string } | null>(null)
  const tab = url.tab
  const setTab = (t: ResultTab) => setUrl((s) => (s.tab === t ? s : { ...s, tab: t }))
  const [view, setView] = useState<SeqView>('replayed')
  /** The model step every tab draws in full colour (a step's name in the model panel, "Show its events in Barcode"). */
  const [highlight, setHighlight] = useState<StepHighlight | null>(null)
  const [sunSelected, setSunSelected] = useState<number | null>(null)
  const [sunFocus, setSunFocus] = useState(0)
  const [sunMenu, setSunMenu] = useState<{ id: number; anchor: DOMRect } | null>(null)
  /** Examples/Barcode show only the examples whose path passes through this sunburst node. */
  const [pathFilter, setPathFilter] = useState<number | null>(null)
  const sunRef = useRef<{ focusNode(id: number | null): void } | null>(null)
  /** Set by a show-in pick: where keyboard focus goes once the menu has closed and the target view is shown. */
  const focusAfterShow = useRef<{ tab: 'barcode' | 'paths'; node: number | null; element: number | null; row: number; segment: number } | null>(null)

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
  const source = stream?.source ?? null
  // Optional: completion and notes do without them, so a failure (often a 503: too slow) is neither shown nor retried. It
  // is an answer too (null, or the hints there were), kept as long as one: a failed query would be asked again each time
  // the editor opens. An aborted request (editor closed, other window) isn't remembered.
  const hintsQuery = useQuery({
    queryKey: hintsKey(entityType, source?.from, source?.to),
    queryFn: async ({ signal, queryKey }): Promise<SolHints | null> => {
      try {
        return await cassettesApi.solHints(entityType, { from: source?.from ?? undefined, to: source?.to ?? undefined }, signal)
      } catch (e) {
        if (signal.aborted) throw e
        return qc.getQueryData<SolHints | null>(queryKey) ?? null
      }
    },
    staleTime: HINTS_KEPT_MS, gcTime: HINTS_KEPT_MS, retry: false, refetchOnWindowFocus: false, refetchOnReconnect: false,
  })

  const hints = hintsQuery.data ?? undefined

  const recipesQuery = useQuery({ queryKey: ['sol-recipes'], queryFn: solRecipesApi.list })
  const recipes = recipesQuery.data ?? (recipesQuery.isError ? 'failed' : 'loading')
  const draft = useMemo(() => saveable && draftOf(saveable.before, saveable.edit, saveable.click), [saveable])

  // A new stream starts from the entity type's message types once they are known (or failed to load); without any, its
  // events are named by topic, which the hints know: until they are there, it starts from placeholders.
  const typesSettled = typesQuery.isSuccess || typesQuery.isError
  const byTopic = typesSettled && !typesQuery.data?.length
  useEffect(() => {
    if (text === null && typesSettled) {
      const d = defaultStreamSol(byTopic ? eventNames(hints) : typesQuery.data ?? [])
      setDefaultText(d)
      setText(d)
    }
  }, [text, typesSettled, byTopic, typesQuery.data, hints])

  const query = text ?? ''
  const writtenText = useRef(text)

  // The hints' names take the place of untouched placeholders: no undo step and no edit, and the cursor and focus stay.
  const placeholders = untouched && byTopic && text === PLACEHOLDER_SOL
  const named = placeholders ? defaultStreamSol(eventNames(hints)) : PLACEHOLDER_SOL
  useEffect(() => {
    if (named === PLACEHOLDER_SOL) return
    const names = eventNames(hints).map(patternEvent)
    writtenText.current = named // still the start, as below
    setDefaultText(named)
    editorRef.current?.apply(PLACEHOLDERS.map((p, i) => {
      const from = PLACEHOLDER_SOL.indexOf(p)
      return { from, to: from + p.length, insert: names[i] }
    }), { undoable: false })
  }, [named, hints])
  // The placeholders match nothing, so they are not asked for while names may come, nor in the debounce after they are gone.
  const unasked = stream === null && !url.unmatched && (text !== PLACEHOLDER_SOL || (placeholders && (hintsQuery.isPending || named !== text)))
    ? PLACEHOLDER_SOL : undefined

  // The text goes in the URL unless it is the saved (or generated) query, 300 ms after the last change (browsers throttle
  // history.replaceState: Safari throws past 100 calls in 10 s). A changed text is a new query object: the selected
  // example goes at once. `sol: ''` (not undefined) so the "too long for the link" flag is recomputed too.
  const baseline = savedStream ? savedStream.sol ?? '' : defaultText
  /** The `sol` waiting for its debounce: written at once when the editor goes or the page is hidden. */
  const pendingSol = useRef<string | null>(null)
  /** The text a session's own timeline was edited from: that change keeps the session it was made on. */
  const keepSessionFrom = useRef<string | null>(null)
  useEffect(() => {
    if (text === null) return
    // null → first text (a new stream's generated query) is the start, not an edit: a linked `example` stays
    const changed = writtenText.current !== null && writtenText.current !== text
    const kept = changed && keepSessionFrom.current === writtenText.current
    if (changed) keepSessionFrom.current = null
    writtenText.current = text
    if (changed && !kept) setUrl((s) => (s.example === undefined ? s : { ...s, example: undefined }))
    const sol = baseline !== null && text === baseline ? '' : text
    pendingSol.current = sol
    const t = setTimeout(() => {
      pendingSol.current = null
      setUrl((s) => ({ ...s, sol }))
    }, SOL_URL_DEBOUNCE_MS)
    return () => clearTimeout(t)
  }, [text, baseline, setUrl])
  // Leaving or refreshing within the debounce keeps the last edit: flushed on pagehide and on unmount, but only onto
  // this editor's own page (a navigation away has already moved the location when the editor unmounts).
  const editorPath = useRef(router.history.location.pathname)
  useEffect(() => {
    const flush = () => {
      const sol = pendingSol.current
      pendingSol.current = null
      if (sol === null || router.history.location.pathname !== editorPath.current) return
      setUrl((s) => ({ ...s, sol }))
    }
    window.addEventListener('pagehide', flush)
    return () => {
      window.removeEventListener('pagehide', flush)
      flush()
    }
  }, [router, setUrl])

  // Parameter values tried here: never in the text, the URL or the saved stream.
  const [drafts, setDrafts] = useState<ParamDrafts>({})
  const inText = useMemo(() => declaredParams(query), [query])
  const { values, invalid } = useMemo(() => changedValues(drafts, inText), [drafts, inText])

  // Window and message types come from the saved stream, not the URL; a change of them is a new key (page 1).
  const preview = useStreamPreview({
    entityType, query, speed, includeUnmatched: url.unmatched,
    from: source?.from ?? undefined, to: source?.to ?? undefined, messageTypes: source?.messageTypes ?? undefined,
    sample: url.sample, params: values, enabled: true, hold: invalid, unasked,
  })
  const { pending, error, errorQuery, moreError, runNow } = preview
  /** What the smaller questions beside the preview look at: the same window, values and order. */
  const scan = {
    entityType, params: preview.debouncedParams, speed, from: source?.from ?? undefined, to: source?.to ?? undefined,
    messageTypes: source?.messageTypes ?? undefined, sample: url.sample,
  }
  // Every loaded page's rows under the last page's totals: row indices stay stable as pages are appended.
  const { result, resultQuery, base } = usePinned(preview, scan, url.pins)
  const examples = result?.examples

  // ---- the Table tab: its own scan, only while it is open ----
  const onTable = tab === 'table'
  const answered = useSolGroups({
    entityType, query: preview.debouncedQuery, params: preview.debouncedParams, speed,
    from: source?.from ?? undefined, to: source?.to ?? undefined, messageTypes: source?.messageTypes ?? undefined, sample: url.sample,
    groupBy: url.group, measure: url.measure, enabled: onTable && preview.debouncedQuery !== unasked,
  })
  // a parameter problem of older text or values is moot, as in the preview
  const groups = preview.newer && answered.error?.code === 'ERR_SOL_PARAM' ? { ...answered, error: null } : answered

  // ---- parameters: values whose name or type is gone from the query are dropped ----
  const params = useMemo(() => withTextDefaults(preview.params, inText), [preview.params, inText])
  /** The request that dropping values led to: a problem of that one is an error, not another try. */
  const recovery = useRef<string | null>(null)
  const dropUnfit = (declared: SolParam[]) => {
    const kept = keepFitting(drafts, declared)
    if (Object.keys(kept).length === Object.keys(drafts).length) return
    recovery.current = hashKey([query, changedValues(kept, inText).values])
    setDrafts(kept)
  }
  // The preview and the groups can both be refused for one change; either drops the same values, so each asks once more.
  // Newer text or values are judged by their own answer. Layout effects: the problem isn't painted before it is handled.
  const { newer, requestKey } = preview
  const previewProblem = preview.error?.params
  const groupsProblem = groups.error?.params
  useLayoutEffect(() => {
    const declared = previewProblem ?? groupsProblem
    if (declared && !newer && requestKey !== recovery.current) dropUnfit(declared)
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [previewProblem, groupsProblem, newer, requestKey])
  useLayoutEffect(() => {
    if (!newer && !pending && error === null && preview.pagesLoaded > 0) dropUnfit(preview.params)
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [preview.params, newer, pending, error])
  const defaultsEdit = useMemo(() => setDefaultsEdit(query, values), [query, values])
  const setDefaults = () => {
    if (isRefusal(defaultsEdit)) return
    editorRef.current?.apply(defaultsEdit.changes)
    setDrafts({})
  }
  /** Applies an edit; with what it was made on (`click`), it can be saved as a recipe. */
  const applyEdit = (edit: SolEdit, click?: RecipeClick) => {
    editorRef.current?.apply(edit.changes)
    // after `apply`, whose change of the text forgets the edit before
    if (click) setSaveable({ text: applyChanges(query, edit.changes).text, before: query, edit, click })
  }
  /** Ctrl/Cmd-Enter: an unchanged text reloads the preview, and with it every table, open or cached. */
  const run = () => {
    // nothing is asked while a value can't be read: the tables on show stay too
    if (invalid) return
    setUntouched(false)
    if (query.trim() !== '' && !newer) groups.reload()
    setHistory(addToHistory(entityType, query))
    runNow()
  }

  // ---- pages: restored once after the first page (refresh / shared link), then written after each load ----
  const initialPages = useRef(url.pages)
  const mountKey = useRef(here())
  const [restoring, setRestoring] = useState(true)
  const lastTop = useRef<number | null>(null)
  const lastScrollKey = useRef<string | null>(null)
  const restoreStarted = useRef(false)
  /** The query object Table was opened with before the pages were restored: the link's pages are restored only for that one. */
  const linkedKey = useRef<string | null>(null)
  /** Bumped when Table stops a restore, whose end then doesn't count: `restoring` holds until the rest is loaded. */
  const restoreRun = useRef(0)
  const { pagesLoaded, restore, stopRestore } = preview

  // ---- the queries tried before ----
  const [history, setHistory] = useState(() => readHistory(entityType))
  const worked = !untouched && !pending && !newer && error === null && pagesLoaded > 0
  useEffect(() => {
    if (!worked) return
    const t = setTimeout(() => setHistory(addToHistory(entityType, query)), HISTORY_AFTER_MS)
    return () => clearTimeout(t)
  }, [worked, query, entityType])
  useEffect(() => {
    if (!restoring || pagesLoaded < 1) return
    // the Table tab shows no rows: they are restored (or the rest of them) when another tab opens
    if (onTable) {
      linkedKey.current ??= autoKey
      if (restoreStarted.current) {
        restoreStarted.current = false
        restoreRun.current++
        stopRestore()
      }
      return
    }
    if (restoreStarted.current) return
    restoreStarted.current = true
    if (linkedKey.current !== null && linkedKey.current !== autoKey) {
      initialPages.current = 1
      scrollApplied.current = true
    }
    // restore() stops by itself on unmount or a key change; a state update after unmount is a no-op
    const run = restoreRun.current
    void restore(initialPages.current).finally(() => { if (restoreRun.current === run) setRestoring(false) })
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [restoring, pagesLoaded, restore, stopRestore, onTable])
  useEffect(() => {
    if (restoring || pagesLoaded < 1) return
    setUrl((s) => (s.pages === pagesLoaded ? s : { ...s, pages: pagesLoaded }))
  }, [restoring, pagesLoaded, setUrl])
  // Once restored, put the rows back where they were (sessionStorage, keyed by the URL).
  const scrollApplied = useRef(false)
  useEffect(() => {
    if (restoring || scrollApplied.current) return
    scrollApplied.current = true
    const top = readScroll(scrollKey(mountKey.current)) ?? readScroll(scrollKey(here()))
    if (top !== null) {
      lastTop.current = top
      canvasRef.current?.restoreScroll(top)
    }
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [restoring])
  // The URL changes after the offset was saved (pages=n+1 lands after the scroll that loaded it): save it again.
  useEffect(() => {
    if (lastTop.current !== null) storeScroll(scrollKey(here()), lastTop.current, lastScrollKey)
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [url])
  const onScrollTop = useCallback((top: number) => {
    lastTop.current = top
    storeScroll(scrollKey(`${router.history.location.pathname}${router.history.location.search}`), top, lastScrollKey)
  }, [router])
  const { fetchMore, hasMore, fetchingMore } = preview
  // ---- automatic loading, bounded: one scroll = one request ----
  // Requests started without a user scroll (the first page, a row-less page's continuation, filling the viewport)
  // count per query object; after AUTO_REQUESTS the editor stops and offers "Keep scanning". A user scroll to the end
  // always loads, and starts the count again, as does the button or a new query object.
  // keyed on the text and values the preview runs (after their debounce): typing and undoing a character is no new query object
  const autoKey = JSON.stringify([entityType, requestKey, speed, url.unmatched, source?.from ?? null,
    source?.to ?? null, source?.messageTypes ?? null, url.sample ?? null])
  const autoCount = useRef({ key: autoKey, n: 1 })
  const [autoStopped, setAutoStopped] = useState<string | null>(null)
  if (autoCount.current.key !== autoKey) autoCount.current = { key: autoKey, n: 1 }
  // a failed next page stops automatic loading until its Retry succeeds; the Table tab needs no rows
  const canLoad = !onTable && !restoring && hasMore && !fetchingMore && !pending && !invalid && error === null && moreError === null
  const loadAuto = () => {
    if (!canLoad) return
    if (autoCount.current.n >= AUTO_REQUESTS) {
      setAutoStopped(autoKey)
      return
    }
    autoCount.current.n++
    fetchMore()
  }
  const loadByUser = () => {
    if (!canLoad) return
    autoCount.current = { key: autoKey, n: 1 }
    setAutoStopped(null)
    fetchMore()
  }
  const onReachEnd = (reason: 'scroll' | 'auto') => { if (reason === 'scroll') loadByUser(); else loadAuto() }
  // A page without rows (the server gives up after 10 empty pages) has nothing to scroll: keep scanning (bounded).
  const rowCount = preview.rows.length
  useEffect(() => {
    if (rowCount === 0) loadAuto()
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [canLoad, rowCount, pagesLoaded])
  const keepScanning = autoStopped === autoKey && canLoad ? loadByUser : undefined
  const retryMore = () => {
    autoCount.current = { key: autoKey, n: 1 }
    setAutoStopped(null)
    preview.retryMore()
  }

  // ---- the selected example (URL `example`, an entity id) ----
  const exampleRow = url.example && examples ? examples.findIndex((ex) => ex.entityId === url.example) : -1
  const setExample = (row: number | null) => {
    const id = row === null ? undefined : examples?.[row]?.entityId
    setUrl((s) => (s.example === id ? s : { ...s, example: id }))
  }
  // A linked `example` with no saved scroll offset scrolls to its first row (rows mode: its first piece), once restored;
  // so does a change of split view while an example is selected.
  const exampleRevealed = useRef(false)
  const revealedSplit = useRef<SplitView | null>(null)
  // Same array while nothing changes: SequenceCanvas relayouts whenever `rows` changes identity.
  const rows = useMemo(
    () => pathFilter === null || !result ? undefined
      : result.examples.flatMap((ex, i) => (pathOf(ex, view).includes(pathFilter) ? [i] : [])),
    [result, view, pathFilter])
  /** The examples the rows show (the path filter's, else all). */
  const shown = useMemo(() => {
    const all = result?.examples ?? []
    return rows === undefined ? all : rows.map((i) => all[i])
  }, [result, rows])
  const hasPieces = shown.some((ex) => (ex.pieces?.length ?? 0) > 1)
  // The split view in effect: Off in the Recorded view (recorded rows don't map onto pieces) and while no shown example
  // has pieces (the Split group is hidden then, so `split` from the URL must not act; the URL keeps it). The canvas, the
  // row plan and the reveal effect all use this one.
  const split: SplitView = view === 'recorded' || !hasPieces ? 'off' : url.split
  useEffect(() => {
    if (restoring) return
    const first = !exampleRevealed.current
    const splitChanged = revealedSplit.current !== null && revealedSplit.current !== split
    exampleRevealed.current = true
    revealedSplit.current = split
    if (exampleRow < 0) return
    if ((first && lastTop.current === null) || splitChanged) canvasRef.current?.revealExample(exampleRow)
  }, [restoring, exampleRow, split])
  useEffect(() => {
    // gone from the rows once they are complete and current
    if (!restoring && !pending && examples && url.example && exampleRow < 0) setUrl((s) => ({ ...s, example: undefined }))
  }, [restoring, pending, examples, url.example, exampleRow, setUrl])
  const sessionRow: number | 'merged' | null = mergedSession ? 'merged' : exampleRow >= 0 ? exampleRow : null
  const setSessionRow = (r: number | 'merged' | null) => {
    setMergedSession(r === 'merged')
    if (r !== 'merged') setExample(r)
  }
  const setSelected = (el: SeqElement | null) => {
    setSelectedRaw(el)
    const example = el ? planRef.current[el.row]?.example : undefined
    if (example !== undefined) setSessionRow(example)
  }
  // A new query object (text, speed, unmatched) folds the opened edges again, like it clears `example`.
  const edgeKey = JSON.stringify([text, speed, url.unmatched, url.sample])
  const shownEdgeKey = useRef(edgeKey)
  useEffect(() => {
    if (shownEdgeKey.current === edgeKey) return
    shownEdgeKey.current = edgeKey
    setOpenEdges((prev) => (prev.size === 0 ? prev : new Set()))
  }, [edgeKey])
  const setChart = (chart: PathsChart) => setUrl((s) => (s.chart === chart ? s : { ...s, chart }))
  const setLayout = (mode: LayoutMode) => setUrl((s) => (s.layout === mode ? s : { ...s, layout: mode }))
  const setMarks = (marks: SeqMarks) => setUrl((s) => (s.marks === marks ? s : { ...s, marks }))
  const setColour = (colour: ChipColour) => setUrl((s) => (s.colour === colour ? s : { ...s, colour }))
  const shuffle = (on: boolean) => setUrl((s) => ({
    ...s, sample: on ? 1 + Math.floor(Math.random() * (2 ** 31 - 2)) : undefined, example: undefined, pages: 1,
  }))
  const setPinned = (entityId: string, on: boolean) => setUrl((s) => ({
    ...s, pins: on ? [...s.pins.filter((id) => id !== entityId), entityId].slice(-MAX_PINS) : s.pins.filter((id) => id !== entityId),
  }))
  const setSplit = (split: SplitView) => setUrl((s) => (s.split === split ? s : { ...s, split }))
  const setSpeed = (v: number) => setUrl((s) => ({ ...s, speed: v, example: undefined }))
  const setUnmatched = (on: boolean) => setUrl((s) => ({ ...s, unmatched: on, example: undefined, pages: 1 }))

  const tagColors = useMemo(() => buildTagColors(extractPatternTags(query)), [query])
  const typeNames = typesQuery.data
  const eventColours = useMemo(() => {
    if (url.colour !== 'events') return undefined
    // the type's own list first, so that an event keeps its colour from query to query
    const names = new Set([...(typeNames ?? []), ...eventNames(hints), ...(examples ?? []).flatMap((ex) => ex.events)])
    return Object.fromEntries([...names].map((n, i) => [n, SOL_TAG_PALETTE[i % SOL_TAG_PALETTE.length]]))
  }, [url.colour, typeNames, hints, examples])
  const ctx: MenuContext | null = result ? { query, resultQuery, result, entityType } : null

  // A new result re-numbers rows and segments: an open menu or selection would silently point at another element.
  // An open Timing panel or recipe form follows its step instead; it closes when that is gone (a form that names steps).
  // A next page appends rows (indices stay), so only the sunburst's state goes; a new query object resets the rows' too.
  const shownResult = useRef(result)
  const shownBase = useRef(base)
  useEffect(() => {
    const prev = shownResult.current
    if (prev === result) return
    shownResult.current = result
    // not judged by the rows: a page can come without any
    const appended = base !== null && shownBase.current === base
    shownBase.current = base
    setSunMenu(null)
    // An appended page rebuilds the tree: the filter follows its node by path, and goes when the path is pruned away.
    setPathFilter((f) => f === null || !appended || !prev ? null : samePath(prev.sunburst[view], f, result!.sunburst[view]))
    if (!appended) {
      setMenu(null)
      setRunAt(null)
      setSelectedRaw(null)
      setMergedSession(false)
      setHighlight(null)
    }
    // Node ids are renumbered per result.
    setSunSelected(null)
    setSunFocus(0)
    if (!result || resultQuery === null) return
    setTiming((t) => t && followStep(t, result, entityType))
    setRecipeForm((f) => {
      const target = f?.click.target
      if (!f || !target || typeof target === 'string') return f && { ...f, at: resultQuery }
      // by what the step is, not its element number: that moves when a step is added before it
      const key = stepKey(f.at, target)
      const next = key === null ? null : findStep(resultQuery, key)
      // a recipe that names no steps only uses the target for its suggestions
      if (!next && namesSteps(f.recipe)) return null
      return { ...f, click: { ...f.click, target: next && { ...target, ...next } }, at: resultQuery }
    })
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [result, entityType])

  // Where keyboard focus goes back to once the menu and whatever it opened are closed.
  const returnTo = useRef<{ el?: SeqElement; node?: HTMLElement } | null>(null)
  const overlayOpen = menu !== null || sunMenu !== null || timing !== null || recipeForm !== null || rename !== null || replay !== null
    || saving !== null || managing
  useEffect(() => {
    if (overlayOpen) return
    const shown = focusAfterShow.current
    if (shown) {
      focusAfterShow.current = null
      returnTo.current = null
      if (shown.tab === 'paths') sunRef.current?.focusNode(shown.node)
      else {
        // The first highlighted item: the first laid row with a segment of that pattern element (in rows mode, the
        // piece row where that segment starts).
        let target = { row: shown.row, segment: shown.segment }
        for (const [row, ref] of planRef.current.entries()) {
          const ex = result?.examples[ref.example]
          const segment = shown.element === null || !ex ? -1 : ex.segments.findIndex((sg) => sg.element === shown.element)
          const pc = ref.piece === null ? null : ex?.pieces?.[ref.piece]
          if (segment >= 0 && (!pc || (ex!.segments[segment].from >= pc.from && ex!.segments[segment].from < pc.to))) {
            target = { row, segment }
            break
          }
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
    // what it was on is gone
    if (document.activeElement === document.body) editorRef.current?.focus()
  }, [overlayOpen])

  const elementOf = (target: ElementRef | 'PREFIX' | 'SUFFIX'): number | null => typeof target === 'string' ? null
    : result?.model.find((r) => r.sourceStart === target.sourceStart && r.sourceEnd === target.sourceEnd)?.element ?? null

  const boundEntity = savedStream?.entityId ?? null
  const isNew = savedStream === null
  const idProblem = isNew && id !== '' && !ID_PATTERN.test(id) ? ID_HINT : null
  const replayBlocked = savedStream === null || query !== (savedStream.sol ?? '')
  const unsaved = savedStream !== null && text !== null && query !== (savedStream.sol ?? '')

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
      setHistory(addToHistory(entityType, query))
      // The saved text is the new baseline: the URL's `sol` goes.
      setSavedStream({ ...s, sol: s.sol ?? query })
      void qc.invalidateQueries({ queryKey: ['streams'] })
      addToast(created ? `Stream "${s.id}" created` : 'Stream saved', 'success')
      // the new page keeps the preview's settings (speed, unmatched, tab, example, pages); its saved text is the query
      if (created) {
        const { search } = applyEditorSearch('', { ...parseEditorSearch(router.history.location.search), sol: undefined })
        void navigate({ href: `/streams/${encodeURIComponent(s.id)}/edit${search}`, replace: true })
      }
    },
    onError: (e: Error) => addToast(e.message, 'error'),
  })
  const saveReason = save.isPending ? 'Saving…'
    : name.trim() === '' ? 'Enter a name'
    : isNew && id === '' ? 'Enter an id'
    : idProblem ?? (query.trim() === '' ? 'Write a query'
      // Only a parse error of this exact text: a run still pending for newer text does not block.
      : error?.code === 'ERR_SOL_PARSE' && errorQuery === query ? error.message : null)

  const showsRows = tab === 'examples' || tab === 'barcode'
  // Rows mode: the count line says how many piece rows the shown entities make (cut pieces included, as the engine
  // counts them); the totals after it still count entities.
  const pieceCount = split === 'rows' && hasPieces && showsRows
    ? { pieces: shown.reduce((n, ex) => n + Math.max(1, ex.pieces?.length ?? 0) + (ex.piecesCut ?? 0), 0), entities: shown.length }
    : undefined
  // The canvas's laid rows: a SeqElement's `row` indexes these. A relayout keeps the selection on its example and piece.
  const plan = useMemo(() => rowPlan(result?.examples ?? [], { rows, view, split }), [result, rows, view, split])
  planRef.current = plan
  const selected = useMemo(() => {
    if (!selectedAt || selectedAt.plan === plan) return selectedAt?.el ?? null
    const to = remapRow(selectedAt.plan, plan, selectedAt.el.row)
    return to === null ? null : { ...selectedAt.el, row: to }
  }, [selectedAt, plan])
  // a relayout (a filter, the other view, split rows) ends the run
  const runEls = runAt?.plan === plan ? runAt.els : undefined
  const onRun = (els: SeqChip[] | null) => setRunAt(els ? { els, plan } : null)
  const inRun = (el: SeqElement) => (runEls?.length ?? 0) > 1 && el.kind === 'chip'
    && runEls!.some((c) => c.row === el.row && c.index === el.index && c.recorded === el.recorded)
  const items: SunMenuItem[] = sunMenu && ctx
    ? sunburstMenuItems(sunMenu.id, ctx, view, sunFocus)
    : menu && ctx && inRun(menu.el)
    ? runMenuItems(runEls!, ctx, plan, recipes)
    : menu && ctx
    ? menuItems(menu.el, ctx, folded, { mode: url.layout, openEdges, rows: plan, pins: url.pins }, recipes).map((i): SunMenuItem => {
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

  /** Timing and a recipe's form open in the same place: one at a time. */
  const openTiming = (next: NonNullable<typeof timing>) => {
    setRecipeForm(null)
    setTiming(next)
  }

  const onPick = (item: SunMenuItem) => {
    const a = item.action
    switch (a.type) {
      case 'edit':
        if (a.edit.changes.length > 0) applyEdit(a.edit, a.click)
        break
      case 'timing':
        afterMenu.current = () => openTiming({ target: a.target, element: elementOf(a.target), scope: a.scope })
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
      case 'foldEdge':
        setOpenEdges((prev) => {
          const next = new Set(prev)
          if (a.folded) next.delete(a.edge)
          else next.add(a.edge)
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
          const example = result?.examples[a.example]
          // A pruned path gives its deepest kept node; the zoom moves to wherever that node is drawn.
          const target = a.tab === 'paths' && example ? nodeForSegment(example, a.segment, view, { orAncestor: true }) : null
          const shown = target === null ? null : revealNode(tree, target, sunFocus, url.chart === 'tree' ? MAX_COLUMNS : MAX_RINGS)
          const node = shown?.node ?? null
          if (a.tab === 'paths') {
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
      case 'recipe':
        afterMenu.current = () => {
          setTiming(null)
          // the click's offsets are the shown result's, which may be of an older text
          setRecipeForm({ recipe: a.recipe, click: a.click, at: resultQuery ?? query, serial: ++recipeSerial.current })
        }
        break
      case 'pin':
        setPinned(a.entityId, a.on)
        break
      case 'manage-recipes':
        afterMenu.current = () => setManaging(true)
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
  const timingKey = timing && `${timing.scope}:${timing.rule ?? ''}:${typeof timing.target === 'string' ? timing.target : timing.element ?? timing.target.sourceStart}`
  /** The open form, under its step in the model. */
  const stepForm = timing ? {
    target: timing.target,
    by: timing.scope === 'from-here' ? 'From here on…' as const : timing.rule === 'cap' ? 'Cap…' as const : timing.rule === 'scale' ? 'Scale…' as const : undefined,
    node: (
      <TimingPanel key={timingKey}
        target={timing.target} scope={timing.scope} query={query} row={timingRow} initialKind={timing.rule} scan={scan}
        onApply={(edit) => {
          const { target } = timing
          const place = typeof target === 'string' ? target === 'PREFIX' ? 'prefix' : 'suffix' : target.kind
          applyEdit(edit, { place, target, event: null })
          setTiming(null)
        }}
        onCancel={() => setTiming(null)} />
    ),
  } : recipeForm ? {
    target: recipeForm.click.target,
    node: (
      <RecipePanel key={recipeForm.serial} recipe={recipeForm.recipe} click={recipeForm.click} query={query} hints={hints}
        scan={scan}
        stale={recipeForm.at !== query}
        onAdd={(edit) => {
          const { click, at } = recipeForm
          // a step's offsets are of no use in a newer text
          applyEdit(edit, at === query || typeof click.target === 'string' ? click : { ...click, target: null })
          setRecipeForm(null)
        }}
        onCancel={() => setRecipeForm(null)} />
    ),
  } : null

  const renameEdit = rename && rename.el.label ? renameTag(query, rename.el.label, rename.value.trim()) : null

  const tree = result?.sunburst[view] ?? EMPTY_TREE
  const filterName = pathFilter === null ? null : findPath(tree, pathFilter)?.at(-1)?.name ?? null

  const notCurrent = pending || invalid || error !== null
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
          {unsaved && <span data-testid="unsaved" style={hint}>{UNSAVED}</span>}
          <Button type="button" size="sm" variant="primary" disabled={saveReason !== null} title={saveReason ?? undefined}
            onClick={() => { setUntouched(false); save.mutate() }}>Save</Button>
          <Button type="button" size="sm" leading={<Play size={14} aria-hidden />} disabled={replayBlocked} aria-describedby={replayBlocked ? 'stream-replay-hint' : undefined}
            onClick={() => setReplay({})}>Replay to topic</Button>
          {replayBlocked && <span id="stream-replay-hint" style={hint}>{SAVE_TO_REPLAY}</span>}
        </div>
      </div>

      <div style={{ display: 'grid', gridTemplateColumns: 'minmax(320px, 2fr) minmax(0, 3fr)', gap: 16, flex: 1, minHeight: 0 }}>
        {/* Positioned, so the visually hidden texts inside scroll with it instead of stretching the page. */}
        <div style={{ display: 'flex', flexDirection: 'column', gap: 8, minHeight: 0, overflow: 'auto', position: 'relative' }}>
          {text === null
            ? <p style={hint}>Loading message types…</p>
            // not squeezed by the panels below: the column scrolls
            : <div style={{ flex: 'none' }}>
                <SolEditor editorRef={editorRef} value={text} onRun={run}
                  onChange={(t) => {
                    setUntouched(false)
                    setText(t)
                    setSaveable((s) => s && s.text === t ? s : null)
                  }}
                  serverError={error && error.position !== null ? { message: error.message, position: error.position } : null}
                  messageTypes={typesQuery.data ?? []} fieldPaths={fieldsQuery.data ?? []} indexFields={indexFieldsQuery.data}
                  hints={hints} tagColors={tagColors} minHeight={160} />
                {hints?.recordedFrom && (
                  <p data-testid="hints-since" style={{ ...hint, margin: '4px 0 0' }}>
                    Suggestions come from messages recorded since {fmtUtcInstant(hints.recordedFrom)}
                  </p>
                )}
              </div>}
          {draft && saveable?.text === query && (
            <Button type="button" style={{ alignSelf: 'flex-start' }} size="sm" onClick={(e) => {
              returnTo.current = { node: e.currentTarget }
              setSaving(draft)
            }}>Save as recipe…</Button>
          )}
          <ParametersPanel params={params} drafts={drafts} onDrafts={setDrafts}
            changed={Object.keys(values).length > 0} invalid={invalid} onSetDefaults={setDefaults}
            setDefaultsBlocked={isRefusal(defaultsEdit) ? defaultsEdit.refused : null} query={query} hints={hints} />
          {solOmitted && (
            <div role="status" data-testid="sol-omitted" style={{ ...hint, border: '1px solid var(--rule)', padding: '4px 8px' }}>
              {SOL_OMITTED}
            </div>
          )}
          {error && (
            <div role="alert" data-testid="sol-error"
              style={{ fontSize: 13, color: 'var(--signal-error-ink)', border: '1px solid var(--rule)', padding: '4px 8px' }}>
              {error.position !== null && <span style={{ fontFamily: 'var(--font-mono)' }}>{`${lineCol(query, error.position)} `}</span>}
              {error.message}
            </div>
          )}
          {text !== null && (
          <EditorSideTabs modelForm={timingKey ?? (recipeForm ? `recipe:${recipeForm.serial}` : null)} query={query} hints={hints} events={typesQuery.data ?? []} history={history}
            onClearHistory={() => { clearHistory(entityType); setHistory([]) }}
            onInsert={(make) => editorRef.current?.insert(make)}
            onRestore={(q) => editorRef.current?.apply([{ from: 0, to: query.length, insert: q }])}>
          {ctx && (
            <div style={{ opacity: notCurrent && !stepForm ? 0.6 : 1 }}>
              <SequenceModelPanel ctx={ctx} form={stepForm} tagColors={tagColors} highlight={highlight} onHighlight={setHighlight}
                extentNote={onTable ? `first ${numberText(ctx.result.totalSequences)} scanned` : undefined}
                highlightOff={onTable ? HIGHLIGHT_OFF : undefined}
                onEdit={(edit) => editorRef.current?.apply(edit.changes)}
                onTiming={(target, scope, rule) => {
                  // the button of the open form closes it
                  if (timing && timing.scope === scope && timing.rule === rule && timing.element === elementOf(target)
                    && (typeof target !== 'string' || target === timing.target)) {
                    setTiming(null)
                    return
                  }
                  if (document.activeElement instanceof HTMLElement) returnTo.current = { node: document.activeElement }
                  openTiming({ target, element: elementOf(target), scope, rule })
                }} />
            </div>
          )}
          </EditorSideTabs>
          )}
        </div>

        <div style={{ display: 'flex', flexDirection: 'column', gap: 8, minHeight: 0, minWidth: 0 }}>
          {boundEntity !== null && (
            <div data-testid="bound-entity" style={{ fontSize: 13, border: '1px solid var(--rule)', padding: '4px 8px' }}>
              {`Bound to entity ${boundEntity} — the replay sends only this entity`}
            </div>
          )}
          <ResultTabs tab={tab} view={view} showView={!onTable && !(tab === 'paths' && bothEmpty)}
            layout={url.layout} onLayout={setLayout} showLayout={showsRows}
            marks={url.marks} onMarks={setMarks} colour={url.colour} onColour={setColour} split={url.split} onSplit={setSplit} showSplit={hasPieces}
            onView={(v) => { setView(v); setPathFilter(null); setSunSelected(null); setSunFocus(0); setSelected(null) }}
            onTab={(t) => { setTab(t); setSelected(null) }}
            tools={onTable && (
              <GroupPickers result={groups.result} loading={groups.loading} group={url.group} measure={url.measure}
                onGroup={(group) => setUrl((s) => ({ ...s, group }))} onMeasure={(measure) => setUrl((s) => ({ ...s, measure }))} />
            )}>
            {onTable && (
              <GroupsPanel groups={groups} textIsNewer={newer || invalid}
                emptyText={query.trim() === '' && text !== null ? 'Write a query to see the table' : 'Loading table…'} />
            )}
            {tab === 'paths' && (
              <SunburstCanvas handleRef={sunRef} chart={url.chart} onChart={setChart} root={tree} tagColors={tagColors} dimmed={notCurrent} highlight={highlight}
                selected={sunSelected} onSelect={setSunSelected} focus={sunFocus} onFocus={setSunFocus}
                onMenu={(id, anchor) => {
                  if (!ctx) return
                  const active = document.activeElement
                  returnTo.current = active instanceof HTMLElement && active !== document.body ? { node: active } : null
                  afterMenu.current = null
                  setSunMenu({ id, anchor })
                }} emptyText={sunEmptyText} />
            )}
            {tab === 'paths' && sunSelected !== null && <PathDetails root={tree} node={sunSelected} />}
            {showsRows && rows !== undefined && filterName !== null && (
              <div data-testid="example-filter" style={{ ...hint, padding: '4px 8px', borderBottom: '1px solid var(--rule)' }}>
                {`${rows.length} of ${result?.examples.length ?? 0} examples pass through ${filterName} · `}
                <Button type="button" size="sm" onClick={() => setPathFilter(null)}>Show all</Button>
              </div>
            )}
            {showsRows && runEls && runEls.length > 1 && (
              <div role="status" data-testid="event-run" style={{ ...hint, padding: '4px 8px', borderBottom: '1px solid var(--rule)', display: 'flex', gap: 8, alignItems: 'center' }}>
                {`${runEls.length} events selected`}
                <Button type="button" size="sm" onClick={(e) => {
                  returnTo.current = { el: runEls[0] }
                  afterMenu.current = null
                  setMenu({ el: runEls[0], anchor: e.currentTarget.getBoundingClientRect() })
                }}>Use these events…</Button>
                <Button type="button" size="sm" variant="ghost" onClick={() => setRunAt(null)}>Clear</Button>
              </div>
            )}
            {showsRows && (
              <SequenceCanvas rows={rows} handleRef={canvasRef} examples={result?.examples ?? []} tagColors={tagColors} folded={folded}
                dimmed={notCurrent} selected={selected} onSelect={setSelected} run={runEls} onRun={onRun} eventColours={eventColours} pins={url.pins} view={view}
                density={tab === 'barcode' ? 'barcode' : 'chips'} highlight={highlight}
                mode={url.layout} openEdges={openEdges} marks={url.marks} split={split}
                onReachEnd={onReachEnd} onScrollTop={onScrollTop}
                onMenu={(el, anchor) => {
                  if (!ctx) return
                  returnTo.current = { el }
                  afterMenu.current = null
                  setMenu({ el, anchor })
                }} emptyText={emptyText} />
            )}
          </ResultTabs>
          {!onTable && result && result.examples.length > 0 && (
            <div style={{ maxHeight: '45%', overflow: 'auto', flexShrink: 0 }}>
              <SessionPanel examples={result.examples} tagColors={tagColors} speed={speed} dimmed={ctx !== null && (isStale(ctx) || newer || invalid)}
                row={sessionRow ?? Math.max(0, result.examples.findIndex((ex) => ex.sources.some((s) => s !== null)))}
                onRow={setSessionRow}
                edit={ctx === null || invalid ? undefined : { ctx, onEdit: (edit) => { keepSessionFrom.current = text; applyEdit(edit) },
                  onUndo: () => { keepSessionFrom.current = text; editorRef.current?.undo() } }} />
            </div>
          )}
          <PreviewFooter result={result} rowCount={rowCount}
            atEnd={result !== null && !hasMore && !pending && !fetchingMore && error === null}
            speed={speed} onSpeed={setSpeed} pending={pending} unmatched={url.unmatched} onUnmatched={setUnmatched}
            onKeepScanning={keepScanning} pieces={pieceCount}
            moreError={moreError?.message ?? null} onRetry={moreError ? retryMore : undefined} speedOnly={onTable}
            shuffled={url.sample !== undefined} onShuffle={shuffle} />
        </div>
      </div>

      {(menu ?? sunMenu) && items.length > 0 && (
        <ElementMenu items={items} anchor={(menu ?? sunMenu)!.anchor} onPick={onPick} onClose={closeMenu} />
      )}

      {rename && (
        <ModalDialog className="jx-modal sol-dialog" title="Rename tag" onClose={() => setRename(null)}>
          <label style={{ display: 'grid', gap: 4 }}>
            <span>New name</span>
            <input className="jx-input-box" aria-label="New name" value={rename.value} style={{ fontFamily: 'var(--font-mono)' }}
              onChange={(e) => setRename({ ...rename, value: e.target.value })} />
          </label>
          {renameEdit && isRefusal(renameEdit) && (
            <p role="alert" style={{ ...hint, color: 'var(--signal-error-ink)' }}>{renameEdit.refused}</p>
          )}
          <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end', marginTop: 12 }}>
            <Button type="button" size="sm" onClick={() => setRename(null)}>Cancel</Button>
            <Button type="button" size="sm" variant="primary" disabled={!renameEdit || isRefusal(renameEdit)}
              onClick={() => {
                if (renameEdit && !isRefusal(renameEdit) && renameEdit.changes.length > 0) editorRef.current?.apply(renameEdit.changes)
                setRename(null)
              }}>Rename</Button>
          </div>
        </ModalDialog>
      )}

      {saving && (
        <SaveRecipeDialog draft={saving} taken={new Set(recipesQuery.data?.map((r) => r.id))} onClose={() => setSaving(null)} />
      )}
      {managing && recipesQuery.data && (
        <ManageRecipesDialog recipes={recipesQuery.data} onClose={() => setManaging(false)} />
      )}

      {replay && savedStream && !replayBlocked && (
        <StreamReplayDialog stream={savedStream} entityId={replay.entityId} initialSpeed={speed} hints={hints}
          // as typed, so that one that can't be read shows there too instead of its default
          initialParams={Object.fromEntries(Object.entries(keepFitting(drafts, savedStream.solParams ?? [])).map(([n, d]) => [n, d.text]))}
          onClose={() => setReplay(null)} />
      )}
    </div>
  )
}
