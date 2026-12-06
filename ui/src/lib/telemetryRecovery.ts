import type { QueryClient } from '@tanstack/react-query'

/**
 * Refetches every mounted telemetry query that ended in an error (series chunks, trace list and
 * detail, flow, windowed history). They are `retry: false` and, for older chunks, never stale, so
 * nothing else would load them again after an outage.
 */
export function refetchErroredTelemetry(qc: QueryClient): void {
  void qc.refetchQueries({
    queryKey: ['telemetry'],
    type: 'active',
    predicate: q => q.state.status === 'error',
  }, { cancelRefetch: false })
}
