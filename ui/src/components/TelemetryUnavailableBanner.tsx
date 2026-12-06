import { useTelemetryStatus } from '../stores/telemetryStatus'

/** Shown by every telemetry view while the telemetry lake is disabled or unreachable. */
export function TelemetryUnavailableBanner() {
  const { available, detail } = useTelemetryStatus()
  if (available) return null
  return (
    <div
      role="alert"
      data-testid="telemetry-unavailable"
      style={{
        background: '#fef9c3',
        border: '1px solid var(--signal-warn-ink, #A26612)',
        borderRadius: 'var(--radius-sm)',
        padding: '10px 14px',
        marginBottom: 16,
        fontSize: 'var(--type-body-sm-size)',
        color: 'var(--ink-primary)',
      }}
    >
      <strong>Telemetry unavailable.</strong>{' '}
      Charts, traces and the telemetry flow map resume automatically when the telemetry store is back.
      Recording is not affected.
      {detail && (
        <span style={{ display: 'block', marginTop: 4, fontFamily: 'var(--font-mono)', fontSize: 12, color: 'var(--ink-secondary)' }}>
          {detail}
        </span>
      )}
    </div>
  )
}
