import { formatSpan, goLive, setLiveSpan, setWindow, useTimeWindow } from '../stores/timeWindow'

const PRESETS: ReadonlyArray<readonly [string, number]> = [
  ['15m', 15 * 60_000], ['1h', 3_600_000], ['6h', 6 * 3_600_000],
  ['24h', 24 * 3_600_000], ['7d', 7 * 86_400_000], ['30d', 30 * 86_400_000],
]

const fmt = (ms: number) =>
  new Date(ms).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' })

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
const pad2 = (n: number) => String(n).padStart(2, '0')
/** Seconds are left out of a compact range this long or longer: the label is a summary, its title is exact. */
const COMPACT_SECONDS_BELOW_MS = 6 * 3_600_000

/**
 * A short local, 24-hour range label (the timeline axis is 24-hour too): the date once when both ends are
 * on the same day, the year only when the ends differ in it, and seconds only when they say something
 * (an end off a whole minute, in a window shorter than COMPACT_SECONDS_BELOW_MS).
 */
export function formatCompactRange(from: number, to: number): string {
  const a = new Date(from)
  const b = new Date(to)
  const seconds = to - from < COMPACT_SECONDS_BELOW_MS && (a.getSeconds() !== 0 || b.getSeconds() !== 0)
  const time = (d: Date) => `${pad2(d.getHours())}:${pad2(d.getMinutes())}${seconds ? `:${pad2(d.getSeconds())}` : ''}`
  const years = a.getFullYear() !== b.getFullYear()
  const date = (d: Date) => `${MONTHS[d.getMonth()]} ${d.getDate()}${years ? ` ${d.getFullYear()}` : ''}`
  const sameDay = !years && a.getMonth() === b.getMonth() && a.getDate() === b.getDate()
  return sameDay ? `${date(a)} ${time(a)} – ${time(b)}` : `${date(a)} ${time(a)} – ${date(b)} ${time(b)}`
}

/** Width of the compact label: live and pinned labels take the same room, so the bar does not wrap or jump. */
const COMPACT_LABEL_CH = 26

const btn = (active: boolean): React.CSSProperties => ({
  background: active ? 'var(--accent)' : 'none',
  color: active ? 'var(--accent-ink)' : 'var(--ink-secondary)',
  border: '1px solid',
  borderColor: active ? 'var(--accent)' : 'var(--rule)',
  borderRadius: 'var(--radius-sm)',
  padding: '3px 10px',
  fontSize: 'var(--type-caption-size)',
  cursor: 'pointer',
  fontFamily: 'var(--font-body)',
})

/**
 * Window label, span presets and the Live button; shared by every telemetry view. `compact` (the stream
 * timeline's toolbar) gives the label a short format in a fixed-width box that truncates, with the full
 * range as its title, so leaving live mode does not reflow the toolbar.
 */
export function TimeWindowBar({ onLive, compact = false }: { onLive?: () => void; compact?: boolean }) {
  const win = useTimeWindow()
  const full = win.live ? `Live · last ${formatSpan(win.spanMs)}` : `${fmt(win.from)} – ${fmt(win.to)}`
  const label = win.live || !compact ? full : formatCompactRange(win.from, win.to)
  return (
    <div data-testid="time-window-bar" style={{ display: 'flex', gap: 6, alignItems: 'center', flexWrap: 'wrap', marginBottom: 16 }}>
      <span data-testid="time-window-label" title={compact ? full : undefined}
        style={{ fontFamily: 'var(--font-mono)', fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)', marginRight: 6,
          fontVariantNumeric: 'tabular-nums',
          ...(compact ? { flex: 'none', width: `${COMPACT_LABEL_CH}ch`, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' } : {}) }}>
        {label}
      </span>
      {PRESETS.map(([label, ms]) => (
        <button
          key={label}
          type="button"
          aria-pressed={Math.abs(win.spanMs - ms) < 1000}
          style={btn(Math.abs(win.spanMs - ms) < 1000)}
          onClick={() => (win.live ? setLiveSpan(ms) : setWindow(win.to - ms, win.to))}
        >
          {label}
        </button>
      ))}
      <button
        type="button"
        data-testid="time-window-live"
        disabled={win.live}
        style={{ ...btn(win.live), marginLeft: 6, opacity: win.live ? 0.7 : 1 }}
        onClick={() => { goLive(); onLive?.() }}
      >
        ● Live
      </button>
    </div>
  )
}
