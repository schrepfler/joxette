import { useRouter, useRouterState } from '@tanstack/react-router'
import { replaceUrlInPlace } from '../../hooks/replaceUrlInPlace'
import type { ShowFilter } from './PreviewMessagesTable'

/** Spec 3.2: the editor's deep-linkable state (`from`/`to` belong to TimeWindowUrlSync). */
export interface EditorSearch {
  view: 'hits' | 'entity'
  data: 'latest' | 'window' | 'message'
  sel: string | null
  show: ShowFilter
}

const SEL = /^\d+:\d+@\d+$/
const KEYS = ['view', 'data', 'sel', 'show'] as const
const DEFAULTS: EditorSearch = { view: 'hits', data: 'latest', sel: null, show: 'all' }

export function parseEditorSearch(search: string): EditorSearch {
  const q = new URLSearchParams(search)
  const view = q.get('view')
  const data = q.get('data')
  const show = q.get('show')
  const sel = q.get('sel')
  return {
    view: view === 'entity' ? 'entity' : 'hits',
    data: data === 'window' || data === 'message' ? data : 'latest',
    sel: sel && SEL.test(sel) ? sel : null,
    show: show === 'misses' || show === 'conflicts' || show === 'changed' ? show : 'all',
  }
}

/**
 * Writes the editor's keys (defaults dropped) and keeps every other raw segment byte-for-byte, like
 * `applyWindowToSearch`: the window's `from`/`to` are owned by TimeWindowUrlSync. The values written need no escaping
 * (enums, and `sel` is digits, `:` and `@`).
 */
export function applyEditorSearch(search: string, patch: Partial<EditorSearch>): string {
  const next = { ...parseEditorSearch(search), ...patch }
  const own = new RegExp(`^(${KEYS.join('|')})(=|$)`)
  const segs = search.replace(/^\?/, '').split('&').filter(s => s !== '' && !own.test(s))
  for (const k of KEYS) {
    const v = next[k]
    if (v != null && v !== DEFAULTS[k] && (k !== 'sel' || SEL.test(v))) segs.push(`${k}=${v}`)
  }
  return segs.length ? `?${segs.join('&')}` : ''
}

export const selectedKeyOf = (sel: string | null): string | null => (sel ? sel.split('@')[0] : null)

/** The parsed state and a writer that replaces the current history entry (no navigation, no scroll reset). */
export function useEditorSearch(): [EditorSearch, (patch: Partial<EditorSearch>) => void] {
  const router = useRouter()
  const searchStr = useRouterState({ select: s => s.location.searchStr })
  const set = (patch: Partial<EditorSearch>) => {
    const loc = router.history.location
    const search = applyEditorSearch(loc.search, patch)
    if (search === loc.search) return
    replaceUrlInPlace(router, `${loc.pathname}${search}${loc.hash}`)
  }
  return [parseEditorSearch(searchStr), set]
}
