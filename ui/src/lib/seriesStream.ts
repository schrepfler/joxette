import type { SeriesBucket, SeriesBucketEvent } from '../api/telemetry'

export interface SeriesRegistration {
  onBuckets: (buckets: SeriesBucket[]) => void
  /** Refetch this series' gap with GET (after a reconnect or a key-set change). */
  onGap: () => void
}

/**
 * The charts subscribed to one multiplexed metrics stream. Several charts may register the
 * same key; listeners hear only about changes to the set of distinct keys.
 */
export class SeriesStreamRegistry {
  private readonly byKey = new Map<string, Set<SeriesRegistration>>()
  private readonly listeners = new Set<() => void>()

  register(key: string, registration: SeriesRegistration): () => void {
    let set = this.byKey.get(key)
    const isNewKey = set === undefined
    if (!set) {
      set = new Set()
      this.byKey.set(key, set)
    }
    // A fresh wrapper per call, so registering the same object twice counts as two registrations.
    const entry: SeriesRegistration = { onBuckets: registration.onBuckets, onGap: registration.onGap }
    set.add(entry)
    if (isNewKey) this.notify()
    return () => {
      const current = this.byKey.get(key)
      if (!current || !current.delete(entry)) return
      if (current.size === 0) {
        this.byKey.delete(key)
        this.notify()
      }
    }
  }

  keys(): string[] {
    return [...this.byKey.keys()].sort()
  }

  onKeysChange(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => { this.listeners.delete(listener) }
  }

  dispatch(event: SeriesBucketEvent): void {
    const { series, ...bucket } = event
    this.byKey.get(series)?.forEach(r => r.onBuckets([bucket]))
  }

  refetchGaps(): void {
    for (const set of this.byKey.values()) set.forEach(r => r.onGap())
  }

  private notify(): void {
    this.listeners.forEach(l => l())
  }
}
