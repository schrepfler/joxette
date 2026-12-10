import { describe, expect, it } from 'vitest'
import { drawLaneMarkers } from './streamDraw'
import type { StreamEvent } from '../../api/streamTimeline'

function ctx() {
  const calls: string[] = []
  const c = {
    fillStyle: '', strokeStyle: '', lineWidth: 1, globalAlpha: 1,
    fillRect: () => { calls.push(`fill:${c.fillStyle}`) },
    strokeRect: () => { calls.push(`stroke:${c.strokeStyle}`) },
  }
  return { c, calls }
}

const ev = (offset: number, colour: string): StreamEvent => ({
  topic: 't', partition: 0, offset, timestamp: new Date(5000 + offset).toISOString(), recordedAt: new Date(5000).toISOString(),
  key: null, messageType: null, lane: 't', colour, entity: null, preview: null,
})

describe('drawLaneMarkers marks', () => {
  it('draws misses hollow, conflicts outlined and hits filled', () => {
    const { c, calls } = ctx()
    drawLaneMarkers(c as unknown as CanvasRenderingContext2D, {
      top: 28, height: 44, colour: '#3182ce', buckets: [], isDimmed: () => false,
      colourOf: v => (v === 'miss' ? '#b45309' : '#38a169'), markColour: '#030712',
      markOf: e => (e.offset === 1 ? 'hollow' : e.offset === 2 ? 'outline' : null),
      events: [ev(1, 'miss'), ev(2, 'marketSet'), ev(3, 'marketSet')],
    }, { t0: 0, t1: 100_000 }, { w: 1000, h: 400, dpr: 1 })
    expect(calls).toEqual(['stroke:#b45309', 'fill:#38a169', 'stroke:#030712', 'fill:#38a169'])
  })
})
