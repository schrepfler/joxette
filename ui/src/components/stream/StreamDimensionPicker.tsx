import type { FieldsResponse, LaneDimension } from '../../api/streamTimeline'
import { StreamCombobox } from './StreamCombobox'
import { PillField } from './StreamPillField'
import { useDraftValue } from './useDraftValue'
import { dimensionLabel, dimensionOptions, headerQuery, parseDimensionText, type HeaderKeySuggest } from './streamSuggest'

export interface DimensionPickerProps {
  label: string
  value: LaneDimension | null
  /** Colour: None is a choice. */
  optional: boolean
  /** Entity types offered as `entity:<type>` (Colour: only the lanes' type while lanes are an entity). */
  entityTypes: string[]
  /** Entity types offered as `matcher:<type>` (topics sources with index reads on); none by default. */
  matcherTypes?: string[]
  /** The source's sampled fields (/timeline/fields), null until it answers. */
  fields: FieldsResponse | null
  /** Header keys of this panel's source and window; none offered without it. */
  headerKeys?: HeaderKeySuggest
  onChange(d: LaneDimension | null): void
  /** What × picks: Colour none (the default), Lanes the first-visit lanes. */
  clearTo?: LaneDimension | null
}

/**
 * One search box for a lanes or colour dimension. It shows the dimension's label; typing filters the Basic, Entity and
 * JSON path options (case-insensitive "contains") and searches header keys after the debounce. Picking an option, or
 * Enter on free text that {@link parseDimensionText} accepts, commits; other text is marked invalid, and Escape or
 * leaving the box shows the dimension again.
 */
export function DimensionPicker({ label, value, optional, entityTypes, matcherTypes, fields, headerKeys, onChange, clearTo = null }: DimensionPickerProps) {
  const shown = dimensionLabel(value)
  // M7: the URL value can change under the picker (back navigation, a pasted link): useDraftValue follows it.
  const { draft, invalid, edit, restore, markInvalid } = useDraftValue(value)
  const choices = { optional, entityTypes, matcherTypes, current: value, fields }
  const commit = (text: string) => {
    const parsed = parseDimensionText(text, choices)
    if (!parsed.ok) {
      markInvalid()
      return
    }
    restore()
    if (parsed.value !== value) onChange(parsed.value)
  }
  const clear = () => { restore(); if (clearTo !== value) onChange(clearTo) }
  return (
    <div role="group" aria-label={label} className="sv-dim">
      <span aria-hidden="true">{label}</span>
      <PillField pill={value === null ? null : shown} pillName={`${label}: ${shown}`}
        clearLabel={`${optional ? 'Clear' : 'Reset'} ${label}`} onClear={clearTo === value ? undefined : clear}>
        {({ fromPill, done, clear: clearNow }) => (
          <StreamCombobox label={label} value={draft ?? ''} invalid={invalid} selectOnFocus size={18} autoFocus={fromPill}
            placeholder={value === null ? 'None · header:key · $.path' : 'header:key · $.path'}
            cancelOnEscape={fromPill} onBackspaceEmpty={fromPill ? clearNow : undefined}
            onChange={edit}
            onCommit={text => { commit(text); if (parseDimensionText(text, choices).ok) done() }}
            onCancel={() => { restore(); done() }} onBlur={() => { restore(); done() }}
            // Until something is typed the whole list shows: the shown label is not a filter.
            localOptions={() => dimensionOptions(choices, draft ?? '')}
            // Nothing typed asks for the most common keys, the same answer for Lanes and Colour.
            suggestText={t => (t === '' ? '' : headerQuery(t))}
            suggest={(q, signal) => (headerKeys ? headerKeys(q, signal) : Promise.resolve([]))}
            suggestKey={['stream', 'header-keys', headerKeys?.scope ?? '']}
            suggestKeepKey={['stream', 'header-keys', headerKeys?.sourceScope ?? '']} />
        )}
      </PillField>
    </div>
  )
}
