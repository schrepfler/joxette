import { formatSpan, goLive, setLiveSpan, setWindow, useTimeWindow } from '../stores/timeWindow'

const PRESETS: ReadonlyArray<readonly [string, number]> = [
  ['15m', 15 * 60_000], ['1h', 3_600_000], ['6h', 6 * 3_600_000],
  ['24h', 24 * 3_600_000], ['7d', 7 * 86_400_000], ['30d', 30 * 86_400_000],
]

const fmt = (ms: number) =>
  new Date(ms).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' })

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

/** Window label, span presets and the Live button; shared by every telemetry view. */
export function TimeWindowBar({ onLive }: { onLive?: () => void }) {
  const win = useTimeWindow()
  return (
    <div data-testid="time-window-bar" style={{ display: 'flex', gap: 6, alignItems: 'center', flexWrap: 'wrap', marginBottom: 16 }}>
      <span style={{ fontFamily: 'var(--font-mono)', fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)', marginRight: 6 }}>
        {win.live ? `Live · last ${formatSpan(win.spanMs)}` : `${fmt(win.from)} – ${fmt(win.to)}`}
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
