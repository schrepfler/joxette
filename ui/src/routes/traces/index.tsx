import { createFileRoute, Link } from '@tanstack/react-router'
import { useState } from 'react'
import { Layout } from '../../components/Layout'
import { LoadingSpinner } from '../../components/LoadingSpinner'
import { ErrorMessage } from '../../components/ErrorMessage'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { TelemetryUnavailableBanner } from '../../components/TelemetryUnavailableBanner'
import { TelemetryUnavailableError } from '../../api/telemetry'
import { isTraceWindowClamped, useTraceList } from '../../hooks/useTraces'
import { formatDuration } from '../../lib/traceLayout'
import { useTimeWindow } from '../../stores/timeWindow'
import { Badge } from '../../design/primitives'
import type { DotShape } from '../../design/primitives'
import { pageTitle, tableStyle, tdStyle, thStyle } from '../../styles/shared'

export const Route = createFileRoute('/traces/')({ component: TracesPage })

const STATUS_DOT: Record<string, { shape: DotShape; color: string; tone: 'live' | 'error' | 'muted' }> = {
  OK: { shape: 'filled', color: 'var(--signal-live)', tone: 'live' },
  ERROR: { shape: 'square', color: 'var(--signal-error)', tone: 'error' },
  UNSET: { shape: 'ring', color: 'var(--ink-tertiary)', tone: 'muted' },
}

const NAMES = ['', 'joxette.batch', 'joxette.compaction', 'joxette.retention', 'joxette.reconciliation']

function TracesPage() {
  const win = useTimeWindow()
  const [name, setName] = useState('')
  const traces = useTraceList(win, name || undefined)
  const error = traces.error as Error | null

  return (
    <Layout>
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, marginBottom: 12 }}>
        <h1 style={pageTitle}>Traces</h1>
        <select aria-label="Span name" value={name} onChange={e => setName(e.target.value)}>
          {NAMES.map(n => <option key={n} value={n}>{n || 'All root spans'}</option>)}
        </select>
      </div>
      <TimeWindowBar />
      <TelemetryUnavailableBanner />
      {isTraceWindowClamped(win) && (
        <p style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)', margin: '0 0 12px' }}>
          Showing the last 7 days of the selected window
        </p>
      )}
      {traces.isLoading && <LoadingSpinner />}
      {error && !(error instanceof TelemetryUnavailableError) && <ErrorMessage message={error.message} />}
      {traces.data && (
        <div style={tableStyle}>
          <table aria-label="Traces in window" style={{ width: '100%', borderCollapse: 'collapse' }}>
            <thead>
              <tr>
                <th style={thStyle}>Started</th><th style={thStyle}>Name</th><th style={thStyle}>Instance</th>
                <th style={thStyle}>Duration</th><th style={thStyle}>Status</th>
              </tr>
            </thead>
            <tbody>
              {traces.data.map(t => (
                <tr key={t.traceId}>
                  <td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>
                    <Link to="/traces/$traceId" params={{ traceId: t.traceId }}>{new Date(t.startTime).toLocaleString()}</Link>
                  </td>
                  <td style={tdStyle}>{t.name}</td>
                  <td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>{t.instanceId ?? '—'}</td>
                  <td style={tdStyle}>{formatDuration(t.durationNanos)}</td>
                  <td style={tdStyle}>
                    {(() => {
                      const d = STATUS_DOT[t.status] ?? STATUS_DOT.UNSET
                      return <Badge tone={d.tone} dot={{ shape: d.shape, color: d.color }}>{t.status}</Badge>
                    })()}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {traces.data.length === 0 && (
            <p style={{ padding: '12px 16px', color: 'var(--ink-tertiary)' }}>No traces in this window.</p>
          )}
        </div>
      )}
    </Layout>
  )
}
