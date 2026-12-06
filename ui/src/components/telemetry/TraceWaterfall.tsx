import { useMemo, useState } from 'react'
import type { SpanNode, TraceView } from '../../api/telemetry'
import { flattenTrace, formatDuration } from '../../lib/traceLayout'
import { cardStyle, tdStyle, thStyle } from '../../styles/shared'

const STATUS_BAR: Record<string, string> = {
  ERROR: 'var(--signal-error)',
  UNSET: 'var(--ink-tertiary)',
}

function SpanDetails({ span }: { span: SpanNode }) {
  const entries = Object.entries(span.attributes)
  return (
    <div style={{ ...cardStyle, marginTop: 16 }} data-testid="span-details">
      <h3 style={{ margin: '0 0 8px', fontSize: 'var(--type-body-size)' }}>
        {span.name} <span style={{ color: 'var(--ink-tertiary)', fontWeight: 400 }}>· {formatDuration(span.durationNanos)} · {span.status}</span>
      </h3>
      {span.statusMessage && <p style={{ color: 'var(--signal-error)', fontFamily: 'var(--font-mono)', fontSize: 12 }}>{span.statusMessage}</p>}
      <table style={{ width: '100%', borderCollapse: 'collapse' }} aria-label="Span attributes">
        <thead><tr><th style={thStyle}>Attribute</th><th style={thStyle}>Value</th></tr></thead>
        <tbody>
          <tr><td style={tdStyle}>span id</td><td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>{span.spanId}</td></tr>
          <tr><td style={tdStyle}>instance</td><td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>{span.instanceId ?? '—'}</td></tr>
          {entries.map(([k, v]) => (
            <tr key={k}>
              <td style={tdStyle}>{k}</td>
              <td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>{typeof v === 'string' ? v : JSON.stringify(v)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {span.events.length > 0 && (
        <pre style={{ fontSize: 12, marginTop: 8, whiteSpace: 'pre-wrap' }}>{JSON.stringify(span.events, null, 2)}</pre>
      )}
    </div>
  )
}

export function TraceWaterfall({ view }: { view: TraceView }) {
  const rows = useMemo(() => flattenTrace(view), [view])
  const [selected, setSelected] = useState<string | null>(rows[0]?.span.spanId ?? null)
  const selectedSpan = rows.find(r => r.span.spanId === selected)?.span ?? null

  return (
    <div>
      <p style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)' }}>
        {view.spanCount} spans · {formatDuration(view.durationNanos)} · started {new Date(view.startTime).toLocaleString()}
        {view.truncated && ' · truncated at 10,000 spans'}
      </p>
      <div role="list" aria-label="Trace waterfall" style={{ ...cardStyle, padding: 8 }}>
        {rows.map(r => (
          <button
            key={r.span.spanId}
            role="listitem"
            type="button"
            onClick={() => setSelected(r.span.spanId)}
            style={{
              display: 'grid', gridTemplateColumns: 'minmax(220px, 32%) 1fr', alignItems: 'center', width: '100%',
              background: r.span.spanId === selected ? 'var(--surface-sunken)' : 'none', border: 'none',
              padding: '3px 4px', cursor: 'pointer', textAlign: 'left', fontFamily: 'var(--font-body)',
            }}
          >
            <span style={{ paddingLeft: r.depth * 14, fontSize: 12, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
              {r.span.name}
              <span style={{ color: 'var(--ink-tertiary)', marginLeft: 6, fontFamily: 'var(--font-mono)', fontSize: 11 }}>{r.span.instanceId}</span>
            </span>
            <span style={{ position: 'relative', height: 14 }}>
              <span
                title={`${formatDuration(r.span.durationNanos)} · ${r.span.status}`}
                style={{
                  position: 'absolute', left: `${r.leftPct}%`, width: `${r.widthPct}%`, top: 3, height: 8, borderRadius: 2,
                  background: STATUS_BAR[r.span.status] ?? 'var(--accent)',
                }}
              />
            </span>
          </button>
        ))}
      </div>
      {selectedSpan && <SpanDetails span={selectedSpan} />}
    </div>
  )
}
