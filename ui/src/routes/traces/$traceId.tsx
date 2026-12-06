import { createFileRoute, Link } from '@tanstack/react-router'
import { Layout } from '../../components/Layout'
import { LoadingSpinner } from '../../components/LoadingSpinner'
import { ErrorMessage } from '../../components/ErrorMessage'
import { TelemetryUnavailableBanner } from '../../components/TelemetryUnavailableBanner'
import { TraceWaterfall } from '../../components/telemetry/TraceWaterfall'
import { TelemetryUnavailableError } from '../../api/telemetry'
import { useTrace } from '../../hooks/useTraces'
import { pageTitle } from '../../styles/shared'

export const Route = createFileRoute('/traces/$traceId')({ component: TracePage })

function TracePage() {
  const { traceId } = Route.useParams()
  const trace = useTrace(traceId)
  const error = trace.error as Error | null
  return (
    <Layout>
      <Link to="/traces" style={{ fontSize: 'var(--type-caption-size)' }}>← Traces</Link>
      <h1 style={pageTitle}>Trace <code style={{ fontSize: '0.7em' }}>{traceId}</code></h1>
      <TelemetryUnavailableBanner />
      {trace.isLoading && <LoadingSpinner />}
      {error && !(error instanceof TelemetryUnavailableError) && (
        <ErrorMessage message={error.message.startsWith('HTTP 404')
          ? 'Trace not found. It may be past retention or was not sampled.'
          : error.message} />
      )}
      {/* keyed by trace so the selected span resets when navigating between traces */}
      {trace.data && <TraceWaterfall key={trace.data.traceId} view={trace.data} />}
    </Layout>
  )
}
