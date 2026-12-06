/** Epoch seconds. */
export interface TimeRange {
  from: number
  to: number
}

/** What a chart exposes to the group; MetricChart adapts lightweight-charts to this. */
export interface SyncMember {
  getRange(): TimeRange | null
  setRange(r: TimeRange): void
  showCrosshairAt(time: number): void
  hideCrosshair(): void
  scrollToRealTime(): void
}

function near(a: TimeRange, b: TimeRange, tolerance: number): boolean {
  return Math.abs(a.from - b.from) <= tolerance && Math.abs(a.to - b.to) <= tolerance
}

/**
 * Links the visible time range and the crosshair of several charts. A user zoom or pan on
 * one chart is applied to the others and reported once through onRangeChange; echoes of
 * that propagation (within the tolerance, about one step) are ignored, so it cannot loop.
 */
export class ChartSyncGroup {
  private readonly members = new Map<string, SyncMember>()
  private readonly onRangeChange: (r: TimeRange) => void
  private last: TimeRange | null = null
  private tolerance = 1
  private dispatchingCrosshair = false

  constructor(onRangeChange: (r: TimeRange) => void) {
    this.onRangeChange = onRangeChange
  }

  register(id: string, member: SyncMember): () => void {
    this.members.set(id, member)
    if (this.last) member.setRange(this.last)
    return () => { this.members.delete(id) }
  }

  setTolerance(seconds: number): void {
    this.tolerance = Math.max(0.001, seconds)
  }

  currentRange(): TimeRange | null {
    return this.last
  }

  /** A chart's visible range changed (user wheel or drag, or the echo of our own setRange). */
  rangeChanged(sourceId: string, r: TimeRange): void {
    if (this.last && near(this.last, r, this.tolerance)) return
    this.last = r
    for (const [id, m] of this.members) {
      if (id === sourceId) continue
      const cur = m.getRange()
      if (!cur || !near(cur, r, this.tolerance)) m.setRange(r)
    }
    this.onRangeChange(r)
  }

  /** A range decided outside the charts (window store, Live, retention clamp). Not reported back. */
  setRange(r: TimeRange): void {
    this.last = r
    for (const m of this.members.values()) {
      const cur = m.getRange()
      if (!cur || !near(cur, r, this.tolerance)) m.setRange(r)
    }
  }

  crosshairMoved(sourceId: string, time: number | null): void {
    if (this.dispatchingCrosshair) return
    this.dispatchingCrosshair = true
    try {
      for (const [id, m] of this.members) {
        if (id === sourceId) continue
        if (time === null) m.hideCrosshair()
        else m.showCrosshairAt(time)
      }
    } finally {
      this.dispatchingCrosshair = false
    }
  }

  scrollToRealTime(): void {
    for (const m of this.members.values()) m.scrollToRealTime()
  }
}
