import type { CSSProperties } from 'react'

/**
 * The one button look of the stream editor: toolbar, tabs, the Replayed/Recorded toggle,
 * model-row actions and the session panel all share its height (20px line + 4px padding + 1px border).
 */
export const btn: CSSProperties = {
  font: 'inherit', fontSize: 13, lineHeight: '20px', padding: '4px 12px', boxSizing: 'border-box',
  border: '1px solid var(--rule)', background: 'var(--surface-paper)', color: 'var(--ink-primary)',
  cursor: 'pointer', whiteSpace: 'nowrap', flex: 'none',
}

/** A button that can be disabled, and then looks it. */
export const btnOff = (disabled: boolean): CSSProperties =>
  disabled ? { ...btn, opacity: 0.55, cursor: 'not-allowed' } : btn

/** A pressed tab or toggle segment. */
export const btnActive = (active: boolean): CSSProperties => ({
  ...btn,
  background: active ? 'var(--surface-sunken, var(--surface-paper))' : 'var(--surface-paper)',
  fontWeight: active ? 600 : 400,
})

/** Same height as {@link btn}, narrower sides: row actions and inline links like "Show all". */
export const btnCompact: CSSProperties = { ...btn, padding: '4px 8px', minWidth: 32 }
