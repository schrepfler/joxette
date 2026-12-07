// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React toolbar on Joxette's URL state, TimeWindowBar, dim/hide chips and server-side Find.
import { useEffect, useRef, useState, type FormEvent, type ReactNode, type RefObject } from 'react'
import { useQuery } from '@tanstack/react-query'
import { entitiesApi, topicsApi } from '../../api/client'
import { NONE_LANE, type FieldsResponse, type FilterChip, type FilterKey, type LaneDimension, type StreamEvent, type StreamSource } from '../../api/streamTimeline'
import { clock, colourIndex, short } from './streamDraw'
import { parseDimension, parseFilter, parseFilterKey, parseSource } from './streamUrlState'
import { StreamCombobox } from './StreamCombobox'
import { entityOptions, pathOptions, type ValueSuggest } from './streamSuggest'
import { eventKey } from './streamLayout'
import type { DimSupport, LegendEntry } from './streamView'

export interface StreamToolbarProps {
  source: StreamSource | null
  lockSource: boolean
  onSource(s: StreamSource): void
  lanesBy: LaneDimension
  colourBy: LaneDimension | null
  onLanesBy(d: LaneDimension): void
  onColourBy(d: LaneDimension | null): void
  filters: FilterChip[]
  onFilters(f: FilterChip[]): void
  hidden: string[]
  onUnhide(lane: string): void
  onFind(find: string): void
  findResults: StreamEvent[] | null
  findError: string | null
  onPickFind(e: StreamEvent): void
  /** Close the find results (Esc, an outside click). */
  onClearFind(): void
  /** Back, Fit and the time window (StreamWindowControls); a stacked page shows them once, above its panels. */
  windowControls?: ReactNode
  error: string | null
  /** Whether a dim chip can be judged on the events in view (null: not known, treated as fine). */
  dimSupport?(chip: FilterChip): DimSupport | null
  /** Entity types routed from the source's topics (/timeline/fields): offered as `entity:<type>` lanes and colours. */
  entityTypes?: string[]
  /** The entity types offered as colours: with entity lanes only the lanes' own type. Defaults to `entityTypes`. */
  colourEntityTypes?: string[]
  /** The source's sampled fields (/timeline/fields), null until it answers. */
  fields?: FieldsResponse | null
  /** Values of a filter key in this panel's source and window, for the chip and "Add filter" suggestions. */
  suggestValues?: ValueSuggest
}

/** Palette slots: the same `--chart-cat-N` tokens and hash the canvas uses for a colour value. */
const PALETTE_SIZE = 10
const LEGEND_MAX = 12

/** I2: what each colour means. Colour values in view with their counts; the canvas tooltip repeats the value. */
export function ColourLegend({ dimension, entries }: { dimension: LaneDimension; entries: LegendEntry[] }) {
  const shown = entries.slice(0, LEGEND_MAX)
  const rest = entries.length - shown.length
  return (
    <div className="sv-legend" role="group" aria-label={`Colour legend: ${dimension}`} data-testid="stream-legend">
      <span className="sv-legend-title">Colour · {dimension}</span>
      {entries.length === 0 && <span className="sv-legend-empty">no values in view</span>}
      <ul>
        {shown.map(e => (
          <li key={e.value} data-testid="stream-legend-entry"
            title={e.value === NONE_LANE ? 'No value: drawn in the lane colour where events are shown' : undefined}>
            <span className="sv-swatch" aria-hidden="true" data-none={e.value === NONE_LANE ? 'true' : undefined}
              style={e.value === NONE_LANE ? { background: 'transparent', borderColor: 'var(--ink-tertiary)', borderStyle: 'dashed' }
                : { background: `var(--chart-cat-${colourIndex(e.value, PALETTE_SIZE) + 1})` }} />
            <span className="v">{e.value}</span>
            <span className="n">{short(e.count)}</span>
          </li>
        ))}
        {rest > 0 && <li className="more">+{rest} more</li>}
      </ul>
    </div>
  )
}

/** I3: the note for a dim chip the client cannot (fully) judge. */
function dimNote(s: DimSupport | null): string | null {
  if (!s || s.support === 'ok') return null
  if (s.support === 'never') return 'Cannot dim: the timeline\'s events do not carry header values. Hide filters are applied by the server.'
  return `Cannot dim ${s.undecided} of ${s.total} events in view: their preview is cut at 256 characters or is not JSON. Hide filters are applied by the server.`
}

const BASIC: { value: string; label: string }[] = [
  { value: 'topic', label: 'Topic' }, { value: 'partition', label: 'Partition' }, { value: 'messageType', label: 'Message type' },
  { value: 'header:', label: 'Header…' }, { value: 'json:', label: 'JSON path…' },
]

/**
 * Closes a popup on Esc or a pointer press outside `ref`. Esc is claimed (preventDefault) so the
 * page's own Esc (closing the side panel) does not also fire.
 */
function useDismiss(ref: RefObject<HTMLElement | null>, open: boolean, onClose: () => void) {
  const close = useRef(onClose)
  close.current = onClose
  useEffect(() => {
    if (!open) return
    const onPointer = (e: PointerEvent) => {
      if (ref.current && e.target instanceof Node && !ref.current.contains(e.target)) close.current()
    }
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Escape' || e.defaultPrevented) return
      e.preventDefault()
      close.current()
    }
    document.addEventListener('pointerdown', onPointer)
    window.addEventListener('keydown', onKey, true)
    return () => {
      document.removeEventListener('pointerdown', onPointer)
      window.removeEventListener('keydown', onKey, true)
    }
  }, [ref, open])
}

/** ↑ ↓ (and Home / End) move focus between the option buttons of a popup list. */
function moveOptionFocus(e: React.KeyboardEvent<HTMLElement>) {
  if (!['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(e.key) || e.altKey || e.ctrlKey || e.metaKey || e.shiftKey) return
  const target = e.target as HTMLElement
  const onOption = target.classList.contains('sv-option')
  // A select keeps its own arrows; Home / End in a text box move the caret.
  if (target.tagName === 'SELECT' || (!onOption && (e.key === 'Home' || e.key === 'End'))) return
  const items = [...e.currentTarget.querySelectorAll<HTMLButtonElement>('button.sv-option')]
  if (items.length === 0) return
  e.preventDefault()   // also keeps the page's ↑ ↓ (lane change) out of it
  const i = items.indexOf(document.activeElement as HTMLButtonElement)
  const next = e.key === 'Home' ? 0 : e.key === 'End' ? items.length - 1
    : i < 0 ? 0 : Math.max(0, Math.min(items.length - 1, i + (e.key === 'ArrowDown' ? 1 : -1)))
  items[next].focus()
}

/** A lanes / colour dimension: a select, plus a text box for a header key or JSON path. */
function DimensionPicker({ label, value, optional, entityTypes, fields, onChange }: {
  label: string; value: LaneDimension | null; optional: boolean; entityTypes: string[]; fields: FieldsResponse | null
  onChange(d: LaneDimension | null): void
}) {
  const kind = value === null ? '' : value.startsWith('header:') ? 'header:' : value.startsWith('json:') ? 'json:' : value
  const [arg, setArg] = useState(value && (kind === 'header:' || kind === 'json:') ? value.slice(kind.length) : '')
  const [pending, setPending] = useState<string | null>(null)
  // M7: the URL value can change under the picker (back navigation, a pasted link): follow it.
  useEffect(() => {
    setArg(value && (value.startsWith('header:') || value.startsWith('json:')) ? value.slice(value.indexOf(':') + 1) : '')
    setPending(null)
  }, [value])
  const current = pending ?? kind
  // The current value stays an option even when /fields does not (yet) list its type.
  const entityOptions = [...new Set([...entityTypes.map(t => `entity:${t}`), ...(value?.startsWith('entity:') ? [value] : [])])]
    .map(v => ({ value: v, label: `Entity · ${v.slice(7)}` }))
  const commit = (k: string, a: string) => {
    if (k === '') return onChange(null)
    const d = parseDimension(k === 'header:' || k === 'json:' ? k + a : k)
    if (d) {
      setPending(null)
      onChange(d)
    }
  }
  return (
    <label>
      {label}
      <select aria-label={label} value={current} onChange={e => {
        const k = e.target.value
        if (k === 'header:' || k === 'json:') {
          if (k !== kind) setArg('')
          setPending(k)
        } else commit(k, '')
      }}>
        {optional && <option value="">None</option>}
        {BASIC.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}
        {entityOptions.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}
      </select>
      {current === 'header:' && (
        <input aria-label={`${label} header key`} value={arg} placeholder="__TypeId__" size={14}
          onChange={e => setArg(e.target.value)}
          onBlur={() => commit(current, arg)}
          onKeyDown={e => { if (e.key === 'Enter') commit(current, arg) }} />
      )}
      {current === 'json:' && (
        // Detected paths from /timeline/fields, no request of its own; free text still commits.
        <StreamCombobox label={`${label} JSON path`} value={arg} placeholder="$.order.id" size={14}
          onChange={setArg} onCommit={a => commit('json:', a)} onBlur={() => commit(current, arg)}
          localOptions={t => pathOptions(fields, t)} />
      )}
    </label>
  )
}

function SourcePicker({ source, onSource }: { source: StreamSource | null; onSource(s: StreamSource): void }) {
  const topics = useQuery({ queryKey: ['topics'], queryFn: topicsApi.list, staleTime: 30_000 })
  const [open, setOpen] = useState(false)
  const box = useRef<HTMLSpanElement>(null)
  useDismiss(box, open, () => setOpen(false))
  const types = useQuery({ queryKey: ['entities'], queryFn: entitiesApi.list, staleTime: 30_000 })
  const sourceEntity = source?.kind === 'entity' ? `${source.type}:${source.id}` : ''
  const sourceType = source?.kind === 'entity' ? source.type : ''
  const sourceId = source?.kind === 'entity' ? source.id : ''
  const [entityType, setEntityType] = useState(sourceType)
  const [entityId, setEntityId] = useState(sourceId)
  useEffect(() => { setEntityType(sourceType); setEntityId(sourceId) }, [sourceEntity, sourceType, sourceId])   // M7: follow the URL
  const typeNames = [...new Set([...(types.data ?? []).map(t => t.entityType), ...(sourceType ? [sourceType] : [])])]
  const type = entityType || typeNames[0] || ''
  // Every entity of one type: its own select, so picking a type here never changes the entity id form above.
  const sourceAllType = source?.kind === 'entityType' ? source.type : ''
  const [allType, setAllType] = useState(sourceAllType)
  useEffect(() => setAllType(sourceAllType), [sourceAllType])
  const allTypeNames = [...new Set([...(types.data ?? []).map(t => t.entityType), ...(sourceAllType ? [sourceAllType] : [])])]
  const pickedAllType = allType || allTypeNames[0] || ''
  const openType = () => {
    const s = pickedAllType ? parseSource(`entities:${pickedAllType}`) : null
    if (s) {
      onSource(s)
      setOpen(false)
    }
  }
  const openEntity = (id: string) => {
    const s = id && type ? parseSource(`entity:${type}:${id}`) : null
    if (s) {
      onSource(s)
      setOpen(false)
    }
  }
  const chosen = source?.kind === 'topics' ? source.topics : []
  const toggle = (t: string) => {
    const next = chosen.includes(t) ? chosen.filter(x => x !== t) : [...chosen, t].slice(0, 20)
    if (next.length) onSource({ kind: 'topics', topics: next })
  }
  return (
    <span className="sv-source" ref={box}>
      <button type="button" aria-expanded={open} onClick={() => setOpen(o => !o)} data-testid="stream-source">
        {source?.kind === 'topics' ? `${source.topics.length} topic${source.topics.length === 1 ? '' : 's'}`
          : source?.kind === 'entity' ? `${source.type} / ${source.id}`
          : source?.kind === 'entityType' ? `${source.type} (all)` : 'Choose topics…'}
      </button>
      {open && (
        <ul className="sv-suggest" aria-label="Recorded topics" onKeyDown={moveOptionFocus}>
          {(topics.data ?? []).filter(t => t.mode !== 'entity_only').map(t => (
            <li key={t.topic} className="sv-option-row">
              <button type="button" className="sv-option" aria-pressed={chosen.includes(t.topic)} onClick={() => toggle(t.topic)}>
                <span className="sv-check" aria-hidden="true">{chosen.includes(t.topic) ? '✓' : ''}</span> {t.topic}
                {t.paused && <span className="hint">paused</span>}
              </button>
            </li>
          ))}
          <li className="hint">
            <form onSubmit={(e: FormEvent) => { e.preventDefault(); openEntity(entityId) }}>
              <select aria-label="Entity type" value={type} onChange={e => {
                // An id belongs to its type: a new type starts with an empty id.
                setEntityType(e.target.value)
                setEntityId('')
              }}>
                {typeNames.map(t => <option key={t} value={t}>{t}</option>)}
              </select>
              <StreamCombobox label="Entity id" placeholder="entity id" value={entityId} onChange={setEntityId} onCommit={openEntity}
                suggest={t => (type ? entityOptions(type, t) : Promise.resolve([]))} suggestKey={['stream', 'entity-ids', type]} />
              <button type="submit">Open entity</button>
            </form>
          </li>
          <li className="hint">
            <form onSubmit={(e: FormEvent) => { e.preventDefault(); openType() }}>
              Entity type{' '}
              <select aria-label="Entity type timeline" value={pickedAllType} onChange={e => setAllType(e.target.value)}>
                {allTypeNames.map(t => <option key={t} value={t}>{t}</option>)}
              </select>
              <button type="submit" disabled={!pickedAllType}>Open type</button>
            </form>
          </li>
        </ul>
      )}
    </span>
  )
}

/** Replaces `old` with `next` in place, dropping any other chip that already has `next`'s key and value. */
export function replaceChip(chips: FilterChip[], old: FilterChip, next: FilterChip): FilterChip[] {
  return chips.filter(x => x === old || !(x.key === next.key && x.value === next.value)).map(x => (x === old ? next : x))
}

/**
 * One filter chip, split into its expression (`json:$.status`) and its value. Clicking the value edits it in place:
 * Enter or leaving the field applies, Escape cancels. An empty or invalid value (e.g. a non-integer partition) is refused.
 */
function FilterChipView({ chip: c, support, suggestValues, onReplace, onRemove }: {
  chip: FilterChip
  support: DimSupport | null
  suggestValues?: ValueSuggest
  onReplace: (next: FilterChip) => void
  onRemove: () => void
}) {
  const [draft, setDraftState] = useState<string | null>(null)
  // The draft as of the last event: a picked option commits and closes before the next render.
  const draftRef = useRef<string | null>(null)
  const setDraft = (d: string | null) => { draftRef.current = d; setDraftState(d) }
  const [invalid, setInvalid] = useState(false)
  const note = dimNote(support)
  /** Applies `value` (Enter, a picked suggestion or leaving the field); nothing once the editor has closed. */
  const commitValue = (value: string, keepOpenIfInvalid: boolean) => {
    if (draftRef.current === null) return
    if (value === c.value) { setDraft(null); setInvalid(false); return }
    const next = parseFilter(`${c.mode}:${c.key}:${value}`)
    if (!next) {
      if (keepOpenIfInvalid) { setInvalid(true); return }
      setDraft(null)
      setInvalid(false)
      return
    }
    setDraft(null)
    setInvalid(false)
    onReplace(next)
  }
  const commit = (keepOpenIfInvalid: boolean) => commitValue(draftRef.current ?? '', keepOpenIfInvalid)
  return (
    <span className={`sv-chip ${c.mode}${note ? ' cant-dim' : ''}${draft !== null ? ' editing' : ''}`} data-testid="stream-chip"
      data-dim-support={support?.support} title={note ?? undefined}>
      <span className="k" data-testid="stream-chip-key">{c.key}</span>
      {draft === null ? (
        <button type="button" className="v" data-testid="stream-chip-value"
          aria-label={`Change value of ${c.key} filter, now ${c.value}`} title="Click to change the value"
          onClick={() => { setDraft(c.value); setInvalid(false) }}>{c.value}</button>
      ) : (
        <StreamCombobox className="v" testId="stream-chip-value-input" label={`New value for ${c.key} filter`}
          invalid={invalid} autoFocus selectOnFocus value={draft} size={Math.max(4, Math.min(40, draft.length + 1))}
          onChange={t => { setDraft(t); setInvalid(false) }}
          onCommit={v => commitValue(v, true)}
          onCancel={() => { setDraft(null); setInvalid(false) }}
          onBlur={() => commit(false)}
          suggest={(t, s) => (suggestValues ? suggestValues(c.key, t, s) : Promise.resolve([]))}
          suggestKey={['stream', 'values', suggestValues?.scope ?? '', c.key]} />
      )}
      {note && (
        <span className="sv-chip-note" data-testid="stream-chip-note">
          {support!.support === 'never' ? "can't dim" : `can't dim ${support!.undecided}`}
        </span>
      )}
      <button type="button" className="mode"
        aria-label={note ? `Use hide for ${c.key}: ${note}` : `Switch ${c.key} to ${c.mode === 'dim' ? 'hide' : 'dim'}`}
        title={note ? `${note} Click to hide matching events instead.`
          : c.mode === 'dim' ? 'Dim: other events fade. Click to hide matching events instead.' : 'Hide: matching events are removed. Click to dim instead.'}
        onClick={() => onReplace({ ...c, mode: c.mode === 'dim' ? 'hide' : 'dim' })}>
        {note ? 'use hide' : c.mode}
      </button>
      <button type="button" aria-label={`Remove ${c.key}:${c.value}`} onClick={onRemove}>×</button>
    </span>
  )
}

/**
 * `<key>:<rest>` of "Add filter" text, split by {@link parseFilter}'s key-end rule, once the key is valid and its `:`
 * typed; else null.
 */
export function splitFilterText(text: string): { keyPart: string; key: FilterKey; rest: string } | null {
  const keyEnd = text.startsWith('header:') || text.startsWith('json:') || text.startsWith('entity:')
    ? text.indexOf(':', text.indexOf(':') + 1) : text.indexOf(':')
  if (keyEnd < 0) return null
  const keyPart = text.slice(0, keyEnd)
  const key = parseFilterKey(keyPart)
  return key ? { keyPart, key, rest: text.slice(keyEnd + 1) } : null
}

export function StreamToolbar(p: StreamToolbarProps) {
  const [chipText, setChipText] = useState('')
  const [chipMode, setChipMode] = useState<'dim' | 'hide'>('dim')
  const [findKind, setFindKind] = useState<'key' | 'entity' | 'json' | 'text'>('key')
  const [findPath, setFindPath] = useState('$.')
  const [findText, setFindText] = useState('')
  const [findTypeChoice, setFindType] = useState('')
  const findType = p.entityTypes?.includes(findTypeChoice) ? findTypeChoice : p.entityTypes?.[0] ?? ''
  const findBox = useRef<HTMLDivElement>(null)
  useDismiss(findBox, p.findResults !== null, p.onClearFind)

  const addChip = (text: string) => {
    const chip = parseFilter(`${chipMode}:${text}`)
    if (!chip) return
    p.onFilters([...p.filters.filter(c => !(c.key === chip.key && c.value === chip.value)), chip])
    setChipText('')
  }
  const find = () => {
    if (!findText) return
    p.onFind(findKind === 'json' ? `json:${findPath}:${findText}` : `${findKind}:${findText}`)
  }

  return (
    <div className="sv-toolbar" data-testid="stream-toolbar">
      {!p.lockSource && <SourcePicker source={p.source} onSource={p.onSource} />}
      <DimensionPicker label="Lanes" value={p.lanesBy} optional={false} entityTypes={p.entityTypes ?? []} fields={p.fields ?? null}
        onChange={d => d && p.onLanesBy(d)} />
      <DimensionPicker label="Colour" value={p.colourBy} optional entityTypes={p.colourEntityTypes ?? p.entityTypes ?? []}
        fields={p.fields ?? null}
        onChange={p.onColourBy} />

      <div className="sv-search" role="group" aria-label="Filters">
        {p.filters.map(c => (
          <FilterChipView key={`${c.mode}:${c.key}:${c.value}`} chip={c}
            support={c.mode === 'dim' ? p.dimSupport?.(c) ?? null : null} suggestValues={p.suggestValues}
            onReplace={next => p.onFilters(replaceChip(p.filters, c, next))}
            onRemove={() => p.onFilters(p.filters.filter(x => x !== c))} />
        ))}
        {p.hidden.map(l => (
          <span key={`hidden:${l}`} className="sv-chip dim">
            <span className="k">hidden lane:</span>{l}
            <button type="button" aria-label={`Show lane ${l}`} onClick={() => p.onUnhide(l)}>×</button>
          </span>
        ))}
        <select aria-label="New filter mode" value={chipMode} onChange={e => setChipMode(e.target.value as 'dim' | 'hide')}>
          <option value="dim">dim</option>
          <option value="hide">hide</option>
        </select>
        <StreamCombobox label="Add filter" placeholder="messageType:OrderPaid  ·  json:$.status:PAID" value={chipText}
          onChange={setChipText} onCommit={addChip}
          suggest={async (t, s) => {
            const split = splitFilterText(t)
            if (!split || !p.suggestValues) return []
            return (await p.suggestValues(split.key, split.rest, s)).map(o => ({ ...o, value: `${split.keyPart}:${o.value}` }))
          }}
          suggestKey={['stream', 'filter-values', p.suggestValues?.scope ?? '']} />
      </div>

      <div className="sv-search" role="search" aria-label="Find events" ref={findBox} onKeyDown={moveOptionFocus}>
        <select aria-label="Find by" value={findKind} onChange={e => setFindKind(e.target.value as typeof findKind)}>
          <option value="key">key</option>
          <option value="entity">entity ID</option>
          <option value="json">JSON path</option>
          <option value="text">text</option>
        </select>
        {findKind === 'json' && <input aria-label="Find JSON path" value={findPath} size={12} onChange={e => setFindPath(e.target.value)} />}
        {findKind === 'entity' ? (
          <>
            {(p.entityTypes?.length ?? 0) > 1 && (
              <select aria-label="Entity type for find" value={findType} onChange={e => setFindType(e.target.value)}>
                {p.entityTypes!.map(t => <option key={t} value={t}>{t}</option>)}
              </select>
            )}
            <StreamCombobox label="Find" placeholder="Find in this window" value={findText} onChange={setFindText}
              onCommit={id => { setFindText(id); if (id) p.onFind(`entity:${id}`) }}
              suggest={t => (findType ? entityOptions(findType, t) : Promise.resolve([]))} suggestKey={['stream', 'find-entity', findType]} />
          </>
        ) : (
                  <input aria-label="Find" placeholder="Find in this window" value={findText}
          onChange={e => setFindText(e.target.value)} onKeyDown={e => { if (e.key === 'Enter') find() }} />
        )}
        {p.findError && <span className="sv-error">{p.findError}</span>}
        {p.findResults && (
          <ul className="sv-suggest sv-suggest-fit" aria-label="Find results">
            {p.findResults.length === 0 && <li>No matches in this window</li>}
            {p.findResults.map(e => (
              <li key={eventKey(e)} className="sv-option-row">
                <button type="button" className="sv-option" data-testid="stream-find-result" onClick={() => p.onPickFind(e)}>
                  {e.topic}:{e.partition}:{e.offset}<span className="hint">{clock(Date.parse(e.timestamp), 'milli')} · {e.lane}</span>
                </button>
              </li>
            ))}
          </ul>
        )}
      </div>

      {p.windowControls}
      {p.error && <span className="sv-error" role="alert">{p.error}</span>}
    </div>
  )
}
