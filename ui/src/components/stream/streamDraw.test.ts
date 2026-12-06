// @vitest-environment jsdom
import { describe, expect, it } from 'vitest'
import { axisStep, clock, colourIndex, drawLaneDensity, duration, rate, readStreamColors, short, softOf, type StreamColors } from './streamDraw'

const colors: StreamColors = {
  bg: '#ffffff', surface: '#f9fafb', grid: '#e5e7eb', rule: '#d1d5db', text: '#030712', muted: '#4b5563', faint: '#9ca3af',
  accent: '#166df8', error: '#dc2626', warn: '#b45309', palette: ['#3182ce', '#38a169', '#d69e2e'],
}

/** Records fill colours and rect heights per fill. */
function recordingContext() {
  const fills: { style: string; rects: number[][] }[] = []
  let pending: number[][] = []
  const ctx = {
    fillStyle: '', strokeStyle: '', lineWidth: 1, font: '', textAlign: 'left', textBaseline: 'top', globalAlpha: 1,
    beginPath: () => { pending = [] },
    rect: (x: number, y: number, w: number, h: number) => { pending.push([x, y, w, h]) },
    fill: () => { fills.push({ style: String(ctx.fillStyle), rects: pending }) },
    fillRect: () => {}, fillText: () => {}, moveTo: () => {}, lineTo: () => {}, stroke: () => {}, arc: () => {},
    save: () => {}, restore: () => {}, clip: () => {},
  }
  return { ctx: ctx as unknown as CanvasRenderingContext2D, fills }
}

describe('formatting (index.html 810-832)', () => {
  it('formats durations, rates and short numbers', () => {
    expect(duration(1500)).toBe('1.5 s')
    expect(duration(90_000)).toBe('1.5 min')
    expect(duration(7_200_000)).toBe('2.0 h')
    expect(rate(30, 60_000)).toBe('30.0/min')
    expect(rate(120, 60_000)).toBe('2.0/s')
    expect(short(300_809)).toBe('300.8K')
  })
  it('prints local clock times at three precisions', () => {
    const t = new Date(2026, 11, 6, 9, 5, 7, 42).getTime()
    expect(clock(t, 'minute')).toBe('09:05')
    expect(clock(t, 'second')).toBe('09:05:07')
    expect(clock(t, 'milli')).toBe('09:05:07.042')
  })
  it('picks axis steps at least 110 px apart', () => {
    expect(axisStep(1)).toBe(200)
    expect(axisStep(1000)).toBe(120_000)
  })
})

describe('colour', () => {
  it('softens hex and rgb colours', () => {
    expect(softOf('#3182ce')).toBe('rgba(49, 130, 206, 0.42)')
    expect(softOf('#fff', 0.5)).toBe('rgba(255, 255, 255, 0.5)')
    expect(softOf('rgb(1, 2, 3)')).toBe('rgba(1, 2, 3, 0.42)')
    expect(softOf('var(--x)')).toBe('color-mix(in srgb, var(--x) 42%, transparent)')
  })
  it('gives a value the same palette slot every time', () => {
    expect(colourIndex('OrderCreated', 10)).toBe(colourIndex('OrderCreated', 10))
    expect(colourIndex('a', 3)).toBeGreaterThanOrEqual(0)
  })
})

describe('drawLaneDensity (index.html 1040-1085)', () => {
  it('stacks each bar by colour share on a square-root scale', () => {
    const { ctx, fills } = recordingContext()
    const view = { t0: 0, t1: 100_000 }
    const scale = drawLaneDensity(ctx, {
      top: 28, height: 44, colour: '#3182ce', events: [], isDimmed: () => false,
      colourOf: v => (v === 'x' ? '#38a169' : '#d69e2e'),
      buckets: [{ t: 0, count: 4, byColour: { x: 3, y: 1 } }, { t: 10_000, count: 1, byColour: {} }],
    }, view, { w: 1000, h: 400, dpr: 1 }, 10_000, colors, false)
    expect(scale).toBe(5)                                   // niceCeil(4)
    const room = 44 - 16
    const tall = Math.sqrt(4 / 5) * room
    const green = fills.find(f => f.style === softOf('#38a169'))!
    const amber = fills.find(f => f.style === softOf('#d69e2e'))!
    expect(green.rects[0][3]).toBeCloseTo(tall * 0.75)
    expect(amber.rects[0][3]).toBeCloseTo(tall * 0.25)
    const plain = fills.find(f => f.style === softOf('#3182ce'))!
    expect(plain.rects).toHaveLength(1)                    // the bucket without colours uses the lane colour
    expect(plain.rects[0][2]).toBe(99)                     // 10 s at 100 ms/px, minus the 1 px gap
  })
  it('draws nothing where a bucket is missing or empty: a gap is never a zero bar', () => {
    const { ctx, fills } = recordingContext()
    drawLaneDensity(ctx, {
      top: 28, height: 44, colour: '#3182ce', events: [], isDimmed: () => false, colourOf: () => '#38a169',
      buckets: [{ t: 0, count: 2, byColour: {} }, { t: 20_000, count: 0, byColour: {} }],
    }, { t0: 0, t1: 100_000 }, { w: 1000, h: 400, dpr: 1 }, 10_000, colors, false)
    const xs = fills.flatMap(f => f.rects.map(r => r[0]))
    expect(new Set(xs)).toEqual(new Set([0]))              // only the one non-empty bucket, at x = 0
  })
  it('returns 0 and draws nothing for a lane without buckets', () => {
    const { ctx, fills } = recordingContext()
    const scale = drawLaneDensity(ctx, { top: 28, height: 44, colour: '#3182ce', events: [], isDimmed: () => false,
      colourOf: () => '#000', buckets: [] }, { t0: 0, t1: 1000 }, { w: 1000, h: 400, dpr: 1 }, 1000, colors, false)
    expect(scale).toBe(0)
    expect(fills).toHaveLength(0)
  })
})

describe('drawLaneDensity live scale hysteresis (index.html 1060-1063)', () => {
  const lane = (count: number) => ({ top: 28, height: 44, colour: '#3182ce', events: [], isDimmed: () => false,
    colourOf: () => '#000', buckets: [{ t: 0, count, byColour: {} }] })
  const draw = (count: number, prev: number | null) => drawLaneDensity(recordingContext().ctx, lane(count),
    { t0: 0, t1: 100_000 }, { w: 1000, h: 400, dpr: 1 }, 10_000, colors, false, prev)
  it('drops to a smaller scale only when 1.25x the peak is also below the current one', () => {
    expect(draw(45, null)).toBe(50)       // no previous scale
    expect(draw(45, 100)).toBe(100)       // niceCeil(56.25) = 100: hold
    expect(draw(9, 20)).toBe(20)          // niceCeil(11.25) = 20: hold
    expect(draw(3, 20)).toBe(5)           // niceCeil(3.75) = 5: drop at once (no easing)
    expect(draw(150, 100)).toBe(200)      // growing is never held
  })
})

describe('readStreamColors', () => {
  it('reads Joxette tokens and falls back to defaults when a token is missing', () => {
    document.documentElement.style.setProperty('--accent', '#7a1f2b')
    document.documentElement.style.setProperty('--chart-cat-1', '#112233')
    const c = readStreamColors()
    expect(c.accent).toBe('#7a1f2b')
    expect(c.palette[0]).toBe('#112233')
    expect(c.palette).toHaveLength(10)
    expect(c.bg).toBe('#ffffff')
    document.documentElement.style.removeProperty('--accent')
    document.documentElement.style.removeProperty('--chart-cat-1')
  })
})

