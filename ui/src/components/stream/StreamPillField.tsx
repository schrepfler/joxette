import { useEffect, useRef, useState, type ReactNode } from 'react'

export interface PillFieldProps {
  /** The chosen value's label; null while nothing is chosen (the search box shows). */
  pill: string | null
  /** Accessible name of the pill, e.g. "Colour: Message type". */
  pillName: string
  /** Accessible name of its × button, e.g. "Clear Colour". */
  clearLabel: string
  /** Omitted when there is nothing to clear to (the pill is the default): no × is shown. */
  onClear?(): void
  /**
   * The search box. `fromPill` is true while it replaces a pill (focus it, show the whole list, Escape and leaving the box
   * go back to the pill via `done`, Backspace on empty text clears).
   */
  children(state: { fromPill: boolean; done(): void; clear(): void }): ReactNode
}

/**
 * A chosen value as a pill with an × (the toolbar's chip look). Clicking the pill swaps in the search box for another
 * pick; with nothing chosen the search box is simply shown.
 */
export function PillField({ pill, pillName, clearLabel, onClear, children }: PillFieldProps) {
  const [editing, setEditing] = useState(false)
  const box = useRef<HTMLSpanElement>(null)
  const refocus = useRef(false)
  // A new value (a pick, the URL) always shows as a pill again.
  useEffect(() => setEditing(false), [pill])
  // After a clear the pill (or box) it was on is gone: keep the keyboard on the field.
  useEffect(() => {
    if (!refocus.current) return
    refocus.current = false
    box.current?.querySelector<HTMLElement>('button.v, input')?.focus()
  })
  const clear = () => {
    refocus.current = true
    setEditing(false)
    onClear?.()
  }
  if (pill === null || editing) {
    return <span ref={box}>{children({ fromPill: pill !== null, done: () => setEditing(false), clear })}</span>
  }
  return (
    <span ref={box} className="sv-chip sv-pill">
      <button type="button" className="v" aria-label={pillName} onClick={() => setEditing(true)}>{pill}</button>
      {onClear ? <button type="button" aria-label={clearLabel} onClick={clear}>×</button> : null}
    </span>
  )
}
