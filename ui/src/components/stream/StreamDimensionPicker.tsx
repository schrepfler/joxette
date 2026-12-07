import { useEffect, useState } from 'react'
import type { FieldsResponse, LaneDimension } from '../../api/streamTimeline'
import { StreamCombobox } from './StreamCombobox'
import { dimensionLabel, dimensionOptions, headerQuery, parseDimensionText, type HeaderKeySuggest } from './streamSuggest'

export interface DimensionPickerProps {
  label: string
  value: LaneDimension | null
  /** Colour: None is a choice. */
  optional: boolean
  /** Entity types offered as `entity:<type>` (Colour: only the lanes' type while lanes are an entity). */
  entityTypes: string[]
  /** The source's sampled fields (/timeline/fields), null until it answers. */
  fields: FieldsResponse | null
  /** Header keys of this panel's source and window; none offered without it. */
  headerKeys?: HeaderKeySuggest
  onChange(d: LaneDimension | null): void
}

/**
 * One search box for a lanes or colour dimension. It shows the dimension's label; typing filters the Basic, Entity and
 * JSON path options (case-insensitive "contains") and searches header keys after the debounce. Picking an option, or
 * Enter on free text that {@link parseDimensionText} accepts, commits; other text is marked invalid, and Escape or
 * leaving the box shows the dimension again.
 */
export function DimensionPicker({ label, value, optional, entityTypes, fields, headerKeys, onChange }: DimensionPickerProps) {
  const shown = dimensionLabel(value)
  const [draft, setDraft] = useState<string | null>(null)
  const [invalid, setInvalid] = useState(false)
  // M7: the URL value can change under the picker (back navigation, a pasted link): follow it.
  useEffect(() => {
    setDraft(null)
    setInvalid(false)
  }, [value])
  const choices = { optional, entityTypes, current: value, fields }
  const restore = () => {
    setDraft(null)
    setInvalid(false)
  }
  const commit = (text: string) => {
    const parsed = parseDimensionText(text, choices)
    if (!parsed.ok) {
      setInvalid(true)
      return
    }
    restore()
    if (parsed.value !== value) onChange(parsed.value)
  }
  return (
    <label>
      {label}
      <StreamCombobox label={label} value={draft ?? shown} invalid={invalid} selectOnFocus size={18}
        placeholder="header:key · $.path"
        onChange={t => { setDraft(t); setInvalid(false) }}
        onCommit={commit} onCancel={restore} onBlur={restore}
        // Until something is typed the whole list shows: the shown label is not a filter.
        localOptions={() => dimensionOptions(choices, draft ?? '')}
        suggest={(t, signal) => (headerKeys ? headerKeys(headerQuery(t === shown ? '' : t), signal) : Promise.resolve([]))}
        suggestKey={['stream', 'header-keys', headerKeys?.scope ?? '']} />
    </label>
  )
}
