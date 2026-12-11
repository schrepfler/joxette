import type { ReactNode } from 'react'

export interface Stat {
  /** Short and lower case; shown as a micro label (uppercase by CSS). */
  label: string
  value: ReactNode
  /** Tooltip with the detail behind the number. */
  hint?: string
  /** Colours the value: warn and error draw attention to a non-zero problem count. */
  tone?: 'neutral' | 'warn' | 'error' | 'live'
  testId?: string
}

/** <StatStrip> — a row of labelled figures (label above, tabular value below), as on the topic page's header. */
export function StatStrip({ label, stats }: { label: string; stats: Stat[] }) {
  return (
    <dl className="jx-stats" aria-label={label}>
      {stats.map(s => (
        <div key={s.label} className="jx-stat" title={s.hint} data-testid={s.testId}>
          <dt>{s.label}</dt>
          <dd data-tone={s.tone ?? 'neutral'}>{s.value}</dd>
        </div>
      ))}
    </dl>
  )
}
