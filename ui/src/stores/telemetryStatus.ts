import { Store } from '@tanstack/store'
import { useSyncExternalStore } from 'react'

/** Whether the telemetry lake answered the last telemetry call or stream event. */
export interface TelemetryStatus {
  available: boolean
  detail: string | null
}

export const telemetryStatusStore = new Store<TelemetryStatus>({ available: true, detail: null })

export function markTelemetryUnavailable(detail: string): void {
  const s = telemetryStatusStore.state
  if (!s.available && s.detail === detail) return
  telemetryStatusStore.setState(() => ({ available: false, detail }))
}

export function markTelemetryAvailable(): void {
  if (telemetryStatusStore.state.available) return
  telemetryStatusStore.setState(() => ({ available: true, detail: null }))
}

export function useTelemetryStatus(): TelemetryStatus {
  return useSyncExternalStore(
    cb => telemetryStatusStore.subscribe(cb).unsubscribe,
    () => telemetryStatusStore.state,
  )
}
