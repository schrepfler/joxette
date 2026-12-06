import { Store } from '@tanstack/store'
import { useSyncExternalStore } from 'react'

/** Whether the last stream timeline read (GET or follow event) reached the catalog. */
export interface StreamStatus {
  available: boolean
  detail: string | null
}

export const streamStatusStore = new Store<StreamStatus>({ available: true, detail: null })

export function markStreamUnavailable(detail: string): void {
  const s = streamStatusStore.state
  if (!s.available && s.detail === detail) return
  streamStatusStore.setState(() => ({ available: false, detail }))
}

export function markStreamAvailable(): void {
  if (streamStatusStore.state.available) return
  streamStatusStore.setState(() => ({ available: true, detail: null }))
}

export function useStreamStatus(): StreamStatus {
  return useSyncExternalStore(
    cb => streamStatusStore.subscribe(cb).unsubscribe,
    () => streamStatusStore.state,
  )
}
