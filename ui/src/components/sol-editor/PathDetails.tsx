import type { SolSunburstNode } from '../../api/client'
import { findPath } from '../stream/sunburstLayout'
import { compactDuration } from '../stream/streamDraw'

const percent = (n: number, of: number) => `${of > 0 ? Math.round((n / of) * 100) : 0}%`
const quiet = { color: 'var(--ink-secondary)' } as const
/** The most next steps listed. */
const MAX_NEXT = 5

/** The path to the selected node of the Paths chart: how many sequences take it, their times, and where they go next. */
export function PathDetails({ root, node }: { root: SolSunburstNode; node: number }) {
  const path = findPath(root, node)
  const at = path?.at(-1)
  if (!path || !at) return null
  const before = path.at(-2) ?? root
  const next = [...at.children].sort((a, b) => b.count - a.count)
  const ended = at.count - next.reduce((n, c) => n + c.count, 0)
  const times = at.count === 0 ? null : `${compactDuration(at.originalMsSum / at.count)}`
    + (at.replayedMsSum === null ? '' : ` → ${compactDuration(at.replayedMsSum / at.count)}`)
  return (
    <section aria-label="Selected path" data-testid="path-details"
      style={{ borderTop: '1px solid var(--rule)', padding: '6px 8px', fontSize: 12, display: 'grid', gap: 4, maxHeight: 120, overflow: 'auto', flex: 'none' }}>
      <div style={{ fontFamily: 'var(--font-mono)', overflowWrap: 'anywhere' }}>{path.map((n) => n.name).join(' → ')}</div>
      <div>
        {`${at.count} ${at.count === 1 ? 'sequence' : 'sequences'} · ${percent(at.count, root.count)} of all`}
        {before !== root && ` · ${percent(at.count, before.count)} of those at ${before.name}`}
        {times && ` · ${times} on average to here`}
      </div>
      <div style={quiet}>
        {next.length === 0 && ended >= at.count ? 'Ends here' : [
          ...next.slice(0, MAX_NEXT).map((c) => `${c.name} ${percent(c.count, at.count)}`),
          // small paths are left out of the chart, so the rest need not all have ended
          ...(ended > 0 || next.length > MAX_NEXT
            ? [`others or the end ${percent(ended + next.slice(MAX_NEXT).reduce((n, c) => n + c.count, 0), at.count)}`] : []),
        ].join(' · ')}
      </div>
    </section>
  )
}
