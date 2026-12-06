import { useEffect } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { telemetryStatusStore } from '../stores/telemetryStatus'
import { refetchErroredTelemetry } from '../lib/telemetryRecovery'

/** Mounted once in the root route: when telemetry goes from unavailable to available, reload what failed. */
export function TelemetryRecovery() {
  const qc = useQueryClient()
  useEffect(() => {
    let wasAvailable = telemetryStatusStore.state.available
    const sub = telemetryStatusStore.subscribe(() => {
      const available = telemetryStatusStore.state.available
      if (available && !wasAvailable) refetchErroredTelemetry(qc)
      wasAvailable = available
    })
    return () => sub.unsubscribe()
  }, [qc])
  return null
}
