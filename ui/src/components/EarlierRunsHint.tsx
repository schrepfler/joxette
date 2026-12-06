import type { EarlierRuns } from '../hooks/useWindowedHistory'

/** Shown instead of an empty history table when the window is empty but earlier runs exist. */
export function EarlierRunsHint({ earlier }: { earlier: EarlierRuns | null }) {
  if (!earlier) return null
  return (
    <p data-testid="earlier-runs" style={{ padding: '12px 16px', margin: 0, fontSize: 'var(--type-body-sm-size)', color: 'var(--ink-tertiary)' }}>
      {earlier.count} earlier run{earlier.count === 1 ? '' : 's'} ·{' '}
      <button type="button" onClick={earlier.showLast7d}
        style={{ background: 'none', border: 'none', padding: 0, color: 'var(--accent)', cursor: 'pointer', font: 'inherit', textDecoration: 'underline' }}>
        show last 7 d
      </button>
    </p>
  )
}
