import { useCallback, useMemo, useState, useSyncExternalStore } from 'react'
import { useRouter } from '@tanstack/react-router'
import { replaceUrlInPlace } from '../../hooks/replaceUrlInPlace'
import type { ResultTab } from './ResultTabs'
import type { LayoutMode, SplitView } from '../stream/sequenceLayout'
import type { PathsChart } from '../stream/SunburstCanvas'

/** The editor's query object as it lives in the URL (`sol`, `speed`, `unmatched`, `tab`, `example`, `pages`, `layout`, `chart`, `marks`, `split`,
 * `group`, `measure`, `sample`, `pin`, `colour`). */
export type EditorUrlState = {
  sol?: string
  speed: number
  unmatched: boolean
  tab: ResultTab
  example?: string
  /** How many preview pages are loaded; a refresh or shared link refetches that many. */
  pages: number
  /** How the Examples and Barcode rows are laid out (default `both`: fold the edges and align the first tags). */
  layout: LayoutMode
  /** The Paths tab's chart (default `tree`). */
  chart: PathsChart
  /** How Examples and Barcode mark segments: thin tag markers (default) or today's bars. */
  marks: SeqMarks
  /** How `match split` pieces show (default `dividers`; the Recorded view acts as `off`). */
  split: SplitView
  /** The Table tab's group: a field or `#matched`; absent = the server's default. */
  group?: string
  /** The Table tab's measure field; absent = none. */
  measure?: string
  /** The order entities are scanned in: a number of a shuffle; absent = by id. */
  sample?: number
  /** Entities whose rows stay on top, in order. */
  pins: string[]
  /** What colours the events: their step's tag (default) or their own name. */
  colour: ChipColour
}

export type ChipColour = 'tags' | 'events'
/** The most entities kept on top. */
export const MAX_PINS = 10

export type SeqMarks = 'bars' | 'markers'

/** A link longer than this leaves `sol` out. */
export const MAX_URL_CHARS = 6000
/** The most pages restored from a link. */
export const MAX_RESTORED_PAGES = 20

const TABS: readonly ResultTab[] = ['examples', 'paths', 'barcode', 'table']
const LAYOUTS: readonly LayoutMode[] = ['full', 'fold', 'align', 'both']
const SPLITS: readonly SplitView[] = ['off', 'dividers', 'rows']
const KEYS = ['sol', 'speed', 'unmatched', 'tab', 'example', 'pages', 'layout', 'chart', 'marks', 'split', 'group', 'measure',
  'sample', 'pin', 'colour'] as const

export function parseEditorSearch(search: string): EditorUrlState {
  const p = new URLSearchParams(search)
  const speed = Number(p.get('speed'))
  const pages = Math.floor(Number(p.get('pages')))
  // `sunburst`: the Paths tab's id before it had two charts; old links still open it
  const tab = p.get('tab') === 'sunburst' ? 'paths' : p.get('tab')
  const sol = p.get('sol')
  const example = p.get('example')
  const layout = p.get('layout')
  const split = p.get('split')
  const group = p.get('group')
  const measure = p.get('measure')
  const sample = Number(p.get('sample'))
  return {
    ...(sol ? { sol } : {}),
    speed: p.has('speed') && Number.isFinite(speed) && speed > 0 ? speed : 1,
    unmatched: p.get('unmatched') === 'true',
    tab: TABS.includes(tab as ResultTab) ? (tab as ResultTab) : 'examples',
    ...(example ? { example } : {}),
    // not capped here: a write of another key must keep it (the scroll offset was saved under it); restore caps it
    pages: Number.isFinite(pages) && pages >= 1 ? pages : 1,
    layout: LAYOUTS.includes(layout as LayoutMode) ? (layout as LayoutMode) : 'both',
    chart: p.get('chart') === 'radial' ? 'radial' : 'tree',
    marks: p.get('marks') === 'bars' ? 'bars' : 'markers',
    split: SPLITS.includes(split as SplitView) ? (split as SplitView) : 'dividers',
    ...(group ? { group } : {}),
    ...(measure ? { measure } : {}),
    // the server's int
    ...(Number.isInteger(sample) && sample > 0 && sample < 2 ** 31 ? { sample } : {}),
    pins: [...new Set(p.getAll('pin').filter((id) => id !== ''))].slice(0, MAX_PINS),
    colour: p.get('colour') === 'events' ? 'events' : 'tags',
  }
}

/**
 * Writes `s` over the editor's keys in `search`, dropping defaults and keeping every other param. `sol` is left
 * out (`solOmitted`) when the result would pass {@link MAX_URL_CHARS}.
 */
export function applyEditorSearch(search: string, s: EditorUrlState): { search: string; solOmitted: boolean } {
  const build = (withSol: boolean): string => {
    const p = new URLSearchParams(search)
    for (const k of KEYS) p.delete(k)
    if (withSol && s.sol) p.set('sol', s.sol)
    if (s.speed !== 1) p.set('speed', String(s.speed))
    if (s.unmatched) p.set('unmatched', 'true')
    if (s.tab !== 'examples') p.set('tab', s.tab)
    if (s.example) p.set('example', s.example)
    if (s.pages > 1) p.set('pages', String(s.pages))
    if (s.layout !== 'both') p.set('layout', s.layout)
    if (s.chart !== 'tree') p.set('chart', s.chart)
    if (s.marks !== 'markers') p.set('marks', s.marks)
    if (s.split !== 'dividers') p.set('split', s.split)
    if (s.group) p.set('group', s.group)
    if (s.measure) p.set('measure', s.measure)
    if (s.sample !== undefined) p.set('sample', String(s.sample))
    for (const id of s.pins) p.append('pin', id)
    if (s.colour !== 'tags') p.set('colour', s.colour)
    const q = p.toString()
    return q ? `?${q}` : ''
  }
  const full = build(true)
  if (!s.sol || full.length <= MAX_URL_CHARS) return { search: full, solOmitted: false }
  return { search: build(false), solOmitted: true }
}

/**
 * The editor's URL state: read from the history's raw search string, written with `replace` (no history entries
 * while editing). `update` reads the live location, so back-to-back updates compose.
 */
export function useEditorUrlState(): [EditorUrlState, (update: (s: EditorUrlState) => EditorUrlState) => void, { solOmitted: boolean }] {
  const router = useRouter()
  const raw = useSyncExternalStore(cb => router.history.subscribe(cb), () => router.history.location.search)
  const state = useMemo(() => parseEditorSearch(raw), [raw])
  const [solOmitted, setSolOmitted] = useState(false)
  const set = useCallback((update: (s: EditorUrlState) => EditorUrlState) => {
    const loc = router.history.location
    const current = parseEditorSearch(loc.search)
    const next = update(current)
    const { search, solOmitted: omitted } = applyEditorSearch(loc.search, next)
    // Only a write that changes `sol` knows whether it was left out; the URL lacks `sol` either way, so any other
    // write keeps the flag.
    if (next.sol !== current.sol) setSolOmitted(omitted)
    if (search !== loc.search) replaceUrlInPlace(router, `${loc.pathname}${search}${loc.hash}`)
  }, [router])
  // The URL cannot say that `sol` was left out, so the last write reports it.
  return [state, set, { solOmitted }]
}
