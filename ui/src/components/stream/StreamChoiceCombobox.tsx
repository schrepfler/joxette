import { useEffect, useState } from 'react'
import { StreamCombobox } from './StreamCombobox'
import { choiceOptions } from './streamSuggest'

export interface ChoiceComboboxProps {
  label: string
  /** The chosen value; shown while nothing is being typed. */
  value: string
  choices: readonly string[]
  onPick(value: string): void
  placeholder?: string
  size?: number
}

/**
 * A search-as-you-type `<select>` over a fixed list: the list is filtered by a case-insensitive "contains" on the typed
 * text. Enter takes the exact name (any case), else the only match; other text is marked invalid and not taken. Escape
 * or leaving the box shows the chosen value again.
 */
export function ChoiceCombobox({ label, value, choices, onPick, placeholder, size }: ChoiceComboboxProps) {
  const [draft, setDraft] = useState<string | null>(null)
  const [invalid, setInvalid] = useState(false)
  // The chosen value can change under the box (the URL, the list loading): show it.
  useEffect(() => {
    setDraft(null)
    setInvalid(false)
  }, [value])
  const restore = () => {
    setDraft(null)
    setInvalid(false)
  }
  const commit = (text: string) => {
    const t = text.trim().toLowerCase()
    const matches = choiceOptions(choices, t).map(o => o.value)
    const hit = choices.find(c => c.toLowerCase() === t) ?? (matches.length === 1 ? matches[0] : undefined)
    if (hit === undefined) {
      setInvalid(true)
      return
    }
    restore()
    if (hit !== value) onPick(hit)
  }
  return (
    <StreamCombobox label={label} value={draft ?? value} invalid={invalid} selectOnFocus placeholder={placeholder} size={size}
      onChange={t => { setDraft(t); setInvalid(false) }}
      onCommit={commit} onCancel={restore} onBlur={restore}
      // Until something is typed the whole list shows: the chosen value is not a filter.
      localOptions={() => choiceOptions(choices, draft ?? '')} />
  )
}
