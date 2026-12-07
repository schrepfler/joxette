import { StreamCombobox } from './StreamCombobox'
import { PillField } from './StreamPillField'
import { choiceOptions } from './streamSuggest'
import { useDraftValue } from './useDraftValue'

export interface ChoiceComboboxProps {
  label: string
  /** The chosen value; shown while nothing is being typed. */
  value: string
  choices: readonly string[]
  onPick(value: string): void
  placeholder?: string
  size?: number
  /** Shows the chosen value as a pill with an × that calls this; without it the value is the box's text. */
  onClear?(): void
}

/**
 * A search-as-you-type `<select>` over a fixed list: the list is filtered by a case-insensitive "contains" on the typed
 * text. Enter, or leaving the box, takes the exact name (any case), else the only match. Enter on other text marks it
 * invalid and takes nothing; leaving the box with it, or Escape, shows the chosen value again.
 */
export function ChoiceCombobox({ label, value, choices, onPick, placeholder, size, onClear }: ChoiceComboboxProps) {
  const { draft, invalid, edit, restore, markInvalid } = useDraftValue(value)
  /** The choice `text` names: the exact name in any case, else the only one containing it. */
  const resolve = (text: string) => {
    const t = text.trim().toLowerCase()
    const matches = choiceOptions(choices, t).map(o => o.value)
    return choices.find(c => c.toLowerCase() === t) ?? (matches.length === 1 ? matches[0] : undefined)
  }
  const take = (hit: string) => {
    restore()
    if (hit !== value) onPick(hit)
  }
  const commit = (text: string) => {
    const hit = resolve(text)
    if (hit === undefined) markInvalid()
    else take(hit)
  }
  // Leaving the box (Tab to a button) takes what Enter would, so the next action uses it; anything else is dropped.
  const leave = () => {
    const hit = draft === null ? undefined : resolve(draft)
    if (hit === undefined) restore()
    else take(hit)
  }
  const box = (fromPill: boolean, done: () => void, clearNow: () => void) => (
    <StreamCombobox label={label} value={draft ?? (onClear ? '' : value)} invalid={invalid} selectOnFocus placeholder={placeholder}
      size={size} autoFocus={fromPill} cancelOnEscape={fromPill} onBackspaceEmpty={fromPill ? clearNow : undefined}
      onChange={edit} onCommit={text => { commit(text); if (resolve(text) !== undefined) done() }}
      onCancel={() => { restore(); done() }} onBlur={() => { leave(); done() }}
      // Until something is typed the whole list shows: the chosen value is not a filter.
      localOptions={() => choiceOptions(choices, draft ?? '')} />
  )
  if (!onClear) return box(false, () => {}, () => {})
  return (
    <PillField pill={value || null} pillName={`${label}: ${value}`} clearLabel={`Clear ${label.toLowerCase()}`}
      onClear={() => { restore(); onClear() }}>
      {({ fromPill, done, clear }) => box(fromPill, done, clear)}
    </PillField>
  )
}
