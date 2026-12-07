import { cassettesApi } from '../../api/client'
import { clock } from './streamDraw'
import { LOW_CARDINALITY, type FieldsResponse, type FilterKey } from '../../api/streamTimeline'

/** One suggestion in a {@link StreamCombobox} list. */
export interface ComboOption { value: string; label?: string; hint?: string; group?: string; mark?: string }
/**
 * Values of `dim` starting with `prefix`, in the current source, hide chips and window. `scope` names the source and
 * hide chips (not the moving window): suggestion caches are keyed by it, so panels on different sources never share.
 */
export type ValueSuggest = ((dim: FilterKey, prefix: string, signal: AbortSignal) => Promise<ComboOption[]>) & { readonly scope: string }

const DETECTED = 'Detected fields'

/** Detected JSON paths containing `text`: low-cardinality first (a good lane), then by how often they are present. */
export function pathOptions(fields: Pick<FieldsResponse, 'paths'> | null | undefined, text: string): ComboOption[] {
  if (!fields) return []
  const hint = (present: number, distinct: number) => `${Math.round(present * 100)}% · ${distinct}${distinct >= 1000 ? '+' : ''} values`
  return fields.paths
    .filter(p => p.path.includes(text))
    .map(p => ({ p, low: p.distinct <= LOW_CARDINALITY }))
    .sort((a, b) => Number(b.low) - Number(a.low))   // stable: keeps the server's present-descending order within each group
    .map(({ p, low }) => ({ value: p.path, group: DETECTED, hint: hint(p.present, p.distinct), ...(low ? { mark: 'good lane' } : {}) }))
}

/** Entity ids of `type` containing `text` (case-insensitive), most recently active first. */
export async function entityOptions(type: string, text: string): Promise<ComboOption[]> {
  const page = await cassettesApi.searchEntities(type, { q: text, limit: 20, sortBy: 'lastActive' })
  return page.data.map(e => {
    const t = Date.parse(e.lastSeen)
    return { value: e.entityId, ...(Number.isFinite(t) ? { hint: `last seen ${clock(t, 'second')}` } : {}) }
  })
}
