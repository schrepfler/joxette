import { afterEach, describe, expect, it, vi } from 'vitest'
import type { DensityBucket, FilterChip, StreamEvent, StreamSource } from '../../api/streamTimeline'
import {
  busyTraceRadius, centredTraceWindow, chipForJsonSelect, chipMatches, colourLegend, dimSupport, fetchSelectedEvent, fetchTrace, fitRange, fitRangeOutcome, fitRangeOutcomeAll, isDimmedBy, keyAction, mergeBuckets, sameCanvasLanes,
  summarySelectionOf, toggleLegendChip, toggleSummaryChip, toJsonPath, traceWindow, TRACE_RADIUS_MS,
} from './streamView'
import { cassettesApi } from '../../api/client'
import { NotFoundError, StreamUnavailableError, streamTimelineApi } from '../../api/streamTimeline'
import type { CanvasLane } from './StreamCanvas'

const e = (lane: string, ms: number, offset: number, extra: Partial<StreamEvent> = {}): StreamEvent => ({
  topic: 'orders', partition: 1, offset, timestamp: new Date(ms).toISOString(), recordedAt: new Date(ms).toISOString(),
  key: 'k1', messageType: 'Created', lane, colour: null, entity: null, preview: '{"status":"PAID","n":{"v":2}}', ...extra,
})

afterEach(() => {
  vi.restoreAllMocks()
})

describe('entity chips on the client', () => {
  it.each([
    [{ type: 'fixture', id: '1' }, '1', true],
    [{ type: 'fixture', id: '2' }, '1', false],
    [null, '(none)', true],
    [null, '1', false],
    [{ type: 'sport', id: 's' }, '1', null],
  ])('judges an entity chip on %j', (entity, value, expected) => {
    expect(chipMatches(e('1', 0, 1, { entity }), { mode: 'dim', key: 'entity:fixture', value }, 'topic', null)).toBe(expected)
  })
})

describe('filter chips on the client', () => {
  it.each<[FilterChip, boolean | null]>([
    [{ mode: 'dim', key: 'partition', value: '1' }, true],
    [{ mode: 'dim', key: 'topic', value: 'payments' }, false],
    [{ mode: 'dim', key: 'messageType', value: 'Created' }, true],
    [{ mode: 'dim', key: 'key', value: 'k1' }, true],
    [{ mode: 'dim', key: 'json:$.status', value: 'PAID' }, true],
    [{ mode: 'dim', key: 'json:$.n.v', value: '2' }, true],
    [{ mode: 'dim', key: 'header:x', value: 'y' }, null],
  ])('%o matches → %s', (chip, expected) => {
    expect(chipMatches(e('1', 0, 1), chip, 'partition', null)).toBe(expected)
  })
  it('matches header chips through the lane or colour dimension', () => {
    const ev = e('com.x.Order', 0, 1, { colour: 'eu' })
    expect(chipMatches(ev, { mode: 'dim', key: 'header:__TypeId__', value: 'com.x.Order' }, 'header:__TypeId__', null)).toBe(true)
    expect(chipMatches(ev, { mode: 'dim', key: 'header:region', value: 'eu' }, 'topic', 'header:region')).toBe(true)
  })
  it.each<[string, `header:${string}` | 'topic', `header:${string}` | null]>([
    ['neither dimension is a header', 'topic', null],
    ['the lanes are a different header', 'header:other', null],
    ['the colour is a different header', 'topic', 'header:other'],
  ])('cannot tell a header chip when %s', (_, lanesBy, colourBy) => {
    const ev = e('orders', 0, 1, { colour: 'eu' })
    expect(chipMatches(ev, { mode: 'dim', key: 'header:region', value: 'eu' }, lanesBy, colourBy)).toBeNull()
  })
  it('cannot tell a JSON chip from a truncated or missing preview', () => {
    const chip: FilterChip = { mode: 'dim', key: 'json:$.status', value: 'PAID' }
    expect(chipMatches(e('1', 0, 1, { preview: '{"status":"PA' }), chip, 'partition', null)).toBeNull()
    expect(chipMatches(e('1', 0, 1, { preview: null }), chip, 'partition', null)).toBeNull()
  })
  it('dims events that miss any dim chip; unknown matches never dim', () => {
    const dimmed = isDimmedBy([{ mode: 'dim', key: 'messageType', value: 'Paid' }, { mode: 'dim', key: 'header:x', value: 'y' }], 'topic', null)
    expect(dimmed(e('orders', 0, 1))).toBe(true)
    expect(dimmed(e('orders', 0, 1, { messageType: 'Paid' }))).toBe(false)
    expect(isDimmedBy([], 'topic', null)(e('orders', 0, 1))).toBe(false)
  })
  it('ignores hide chips when dimming', () => {
    const dimmed = isDimmedBy([{ mode: 'hide', key: 'messageType', value: 'Paid' }], 'topic', null)
    expect(dimmed(e('orders', 0, 1))).toBe(false)
  })
})

describe('json values → chips', () => {
  it('builds JSON paths from react-json-view namespaces', () => {
    expect(toJsonPath(['order', 'lines', 0, 'sku'])).toBe('$.order.lines[0].sku')
    expect(toJsonPath(['order', 3])).toBe('$.order[3]')
    expect(toJsonPath(['order', '3'])).toBeNull()   // an object key "3" is not an array index
    expect(toJsonPath(['bad key'])).toBeNull()
    expect(chipForJsonSelect(['status'], 'PAID')).toEqual({ mode: 'dim', key: 'json:$.status', value: 'PAID' })
    expect(chipForJsonSelect(['n'], 2)).toEqual({ mode: 'dim', key: 'json:$.n', value: '2' })
    expect(chipForJsonSelect(['o'], { a: 1 })).toBeNull()
  })
  it.each<[(string | number)[], string | null]>([
    [[], null],                              // the root itself is not a path
    [['a.b'], null],                         // a dot inside a key
    [['a[0]'], null],                        // brackets inside a key
    [['$x'], null],                          // not an identifier
    [['1abc'], null],                        // starts with a digit but is not an index
    [['é'], null],                           // outside the allowlist
    [['x'.repeat(65)], null],                // longer than 64
    [['items', 12345], null],                // index wider than 4 digits
    [['items', '0'], null],                  // a digit string is an object key, never an index
    [['items', -1], null],
    [['items', 1.5], null],
    [Array.from({ length: 17 }, () => 'a'), null], // deeper than 16 steps
    [['snake_case', 'kebab-key', 9999], '$.snake_case.kebab-key[9999]'],
    [['_x'], '$._x'],
  ])('toJsonPath(%j) → %s', (path, expected) => {
    expect(toJsonPath(path)).toBe(expected)
  })
  it('maps a null value to the none lane and refuses odd keys', () => {
    expect(chipForJsonSelect(['gone'], null)).toEqual({ mode: 'dim', key: 'json:$.gone', value: '(none)' })
    expect(chipForJsonSelect(['flag'], false)).toEqual({ mode: 'dim', key: 'json:$.flag', value: 'false' })
    expect(chipForJsonSelect(['bad key'], 'x')).toBeNull()
    expect(chipForJsonSelect(['blank'], '')).toBeNull()   // not "(none)": an empty string is a value, but not a chip
  })
})

describe('dataset summary ↔ dim chips', () => {
  it('maps the summary selection to one dim chip and back', () => {
    const chips = toggleSummaryChip([], 'sourceTopic', 'orders')
    expect(chips).toEqual([{ mode: 'dim', key: 'topic', value: 'orders' }])
    expect(summarySelectionOf(chips)).toEqual({ dimension: 'sourceTopic', value: 'orders' })
    expect(toggleSummaryChip(chips, 'sourceTopic', 'orders')).toEqual([])
    expect(toggleSummaryChip([], 'messageType', null)).toEqual([{ mode: 'dim', key: 'messageType', value: '(none)' }])
  })
  it('replaces the previous summary chip and keeps the others', () => {
    const other: FilterChip = { mode: 'dim', key: 'json:$.status', value: 'PAID' }
    const chips = toggleSummaryChip([other, { mode: 'dim', key: 'partition', value: '1' }], 'messageType', 'Paid')
    expect(chips).toEqual([other, { mode: 'dim', key: 'messageType', value: 'Paid' }])
    expect(toggleSummaryChip(chips, 'unknown', 'x')).toBe(chips)
    expect(summarySelectionOf([other])).toBeNull()
  })
})

describe('keyboard (← → ↑ ↓ Esc)', () => {
  const events = [e('p0', 10, 1), e('p1', 20, 2), e('p0', 30, 3)]
  it('steps across lanes in time order and changes lane', () => {
    expect(keyAction('ArrowRight', events, null, ['p0', 'p1'])).toBe(events[0])
    expect(keyAction('ArrowRight', events, events[0], ['p0', 'p1'])).toBe(events[1])
    expect(keyAction('ArrowLeft', events, events[1], ['p0', 'p1'])).toBe(events[0])
    expect(keyAction('ArrowDown', events, events[0], ['p0', 'p1'])).toBe(events[1])
    expect(keyAction('ArrowUp', events, events[1], ['p0', 'p1'])).toBe(events[0])   // tie: the earlier one
    expect(keyAction('Escape', events, events[1], ['p0', 'p1'])).toBe('close')
    expect(keyAction('x', events, events[1], ['p0', 'p1'])).toBeUndefined()
  })
  it('returns null past either end and with nothing loaded', () => {
    expect(keyAction('ArrowRight', events, events[2], ['p0', 'p1'])).toBeNull()
    expect(keyAction('ArrowLeft', events, events[0], ['p0', 'p1'])).toBeNull()
    expect(keyAction('ArrowRight', [], null, [])).toBeNull()
  })
  it.each(['shiftKey', 'altKey', 'metaKey', 'ctrlKey'] as const)('leaves %s + arrow or Esc to others', mod => {
    const mods = { shiftKey: false, altKey: false, metaKey: false, ctrlKey: false, [mod]: true }
    for (const key of ['ArrowRight', 'ArrowLeft', 'ArrowUp', 'ArrowDown', 'Escape']) {
      expect(keyAction(key, events, events[0], ['p0', 'p1'], mods)).toBeUndefined()
    }
  })
  it('handles keys without modifiers when given a modifier object', () => {
    expect(keyAction('ArrowRight', events, events[0], ['p0', 'p1'], { shiftKey: false, altKey: false, metaKey: false, ctrlKey: false }))
      .toBe(events[1])
  })
})

describe('Fit', () => {
  const range = () => vi.spyOn(streamTimelineApi, 'range')
  it.each<[StreamSource]>([
    [{ kind: 'topics', topics: ['a', 'b'] }],
    [{ kind: 'entity', type: 'order', id: '1' }],
    [{ kind: 'entityType', type: 'order' }],
  ])('spans the recorded range of %j with 2 percent room either side', async source => {
    const spy = range().mockResolvedValueOnce({ from: '2026-11-30T00:00:00Z', to: '2026-12-10T00:00:00Z' })
    const v = await fitRange(source)
    expect(spy).toHaveBeenCalledWith(source)
    const span = Date.parse('2026-12-10T00:00:00Z') - Date.parse('2026-11-30T00:00:00Z')
    expect(v).toEqual({ t0: Date.parse('2026-11-30T00:00:00Z') - span * 0.02, t1: Date.parse('2026-12-10T00:00:00Z') + span * 0.02 })
  })
  it('gives a single-instant range at least 2 s of room', async () => {
    range().mockResolvedValueOnce({ from: '2026-12-01T00:00:00Z', to: '2026-12-01T00:00:00Z' })
    const t = Date.parse('2026-12-01T00:00:00Z')
    await expect(fitRange({ kind: 'entity', type: 'order', id: '1' })).resolves.toEqual({ t0: t - 2000, t1: t + 2000 })
  })
  it.each([
    ['a 404', new NotFoundError('HTTP 404: gone')],
    ['a 503', new StreamUnavailableError('timed out')],
  ])('is null when the range fails (%s)', async (_, err) => {
    range().mockRejectedValueOnce(err)
    await expect(fitRange({ kind: 'entity', type: 'order', id: '1' })).resolves.toBeNull()
  })
  it('is null for an empty recording', async () => {
    range().mockResolvedValueOnce({ from: null, to: null })
    await expect(fitRange({ kind: 'entityType', type: 'order' })).resolves.toBeNull()
  })
})

describe('canvas lanes identity', () => {
  const buckets = [{ t: 0, count: 1, byColour: {} }]
  const ev = e('p0', 10, 1)
  const lane = (extra: Partial<CanvasLane> = {}): CanvasLane => ({
    key: 'p0', label: 'p0', colour: '#000', mode: 'events', buckets, events: [ev], message: null, messageTone: 'warn', ...extra,
  })
  it('treats rebuilt lanes with the same buckets and events as the same', () => {
    expect(sameCanvasLanes([lane()], [lane()])).toBe(true)
  })
  it.each<[string, Partial<CanvasLane>]>([
    ['colour', { colour: '#111' }],
    ['mode', { mode: 'density' }],
    ['message', { message: 'not recording' }],
    ['tone', { messageTone: 'error' }],
    ['buckets', { buckets: [...buckets] }],
    ['events', { events: [e('p0', 10, 1)] }],
    ['event count', { events: [] }],
  ])('sees a change of %s', (_, change) => {
    expect(sameCanvasLanes([lane()], [lane(change)])).toBe(false)
  })
  it('sees a lane added', () => {
    expect(sameCanvasLanes([lane()], [lane(), lane({ key: 'p1', label: 'p1' })])).toBe(false)
  })
})

describe('other lane buckets', () => {
  it('merges lanes into one series sorted by t, summing counts and colour shares', () => {
    const a: DensityBucket[] = [{ t: 0, count: 1, byColour: { x: 1 } }, { t: 2000, count: 2, byColour: { x: 2 } }]
    const b: DensityBucket[] = [{ t: 1000, count: 4, byColour: { y: 4 } }, { t: 2000, count: 3, byColour: { x: 1, y: 2 } }]
    expect(mergeBuckets([a, b])).toEqual([
      { t: 0, count: 1, byColour: { x: 1 } },
      { t: 1000, count: 4, byColour: { y: 4 } },
      { t: 2000, count: 5, byColour: { x: 3, y: 2 } },
    ])
    expect(a[1]).toEqual({ t: 2000, count: 2, byColour: { x: 2 } })   // inputs untouched
    expect(mergeBuckets([a])).toBe(a)
    expect(mergeBuckets([])).toEqual([])
  })
})

describe('trace window', () => {
  it('keys a slot of the selected time and fetches two radii around it', () => {
    const t = 10 * TRACE_RADIUS_MS + 123
    const w = traceWindow(t)
    expect(traceWindow(t + 1000).slot).toBe(w.slot)
    expect(w.from).toBeLessThanOrEqual(t - 2 * TRACE_RADIUS_MS)
    expect(w.to).toBeGreaterThanOrEqual(t + 2 * TRACE_RADIUS_MS)
  })
})

describe('Fit outcome', () => {
  it('tells an unavailable catalog (503) from an empty recording', async () => {
    vi.spyOn(streamTimelineApi, 'range').mockRejectedValueOnce(new StreamUnavailableError('timed out'))
    await expect(fitRangeOutcome({ kind: 'topics', topics: ['a'] })).resolves.toEqual({ view: null, unavailable: true })
    vi.spyOn(streamTimelineApi, 'range').mockRejectedValueOnce(new NotFoundError('HTTP 404: gone'))
    await expect(fitRangeOutcome({ kind: 'topics', topics: ['a'] })).resolves.toEqual({ view: null, unavailable: false })
    vi.spyOn(streamTimelineApi, 'range').mockResolvedValueOnce({ from: null, to: null })
    await expect(fitRangeOutcome({ kind: 'topics', topics: ['a'] })).resolves.toEqual({ view: null, unavailable: false })
  })

  it('fits the union of every source, entity type sources included', async () => {
    const spy = vi.spyOn(streamTimelineApi, 'range').mockImplementation(async s => (s.kind === 'entityType'
      ? { from: '2026-01-01T04:00:00Z', to: '2026-01-01T05:00:00Z' }
      : s.kind === 'topics' && s.topics[0] === 'a'
        ? { from: '2026-01-01T00:00:00Z', to: '2026-01-01T01:00:00Z' } : { from: null, to: null }))
    const sources: StreamSource[] = [{ kind: 'topics', topics: ['a'] }, { kind: 'topics', topics: ['b'] }, { kind: 'entityType', type: 'order' }]
    const { view, unavailable } = await fitRangeOutcomeAll(sources)
    expect(spy).toHaveBeenCalledTimes(3)
    expect(view!.t0).toBeLessThan(Date.parse('2026-01-01T00:00:00Z'))
    expect(view!.t1).toBeGreaterThan(Date.parse('2026-01-01T05:00:00Z'))
    expect(unavailable).toBe(false)
  })

  it('fits an entity type source on its own', async () => {
    vi.spyOn(streamTimelineApi, 'range').mockResolvedValue({ from: '2026-01-01T00:00:00Z', to: '2026-01-01T01:00:00Z' })
    const { view } = await fitRangeOutcomeAll([{ kind: 'entityType', type: 'order' }])
    expect(view).not.toBeNull()
  })
})

describe('selected event lookup', () => {
  const q = { source: { kind: 'topics' as const, topics: ['orders'] }, lanesBy: 'topic' as const, colourBy: null, hide: [], pinned: [] }
  it('finds the record, then the event in the millisecond around it', async () => {
    const t = Date.parse('2026-12-01T00:00:00.123Z')
    vi.spyOn(cassettesApi, 'getTopicRecords').mockResolvedValueOnce({
      data: [{ topic: 'orders', partition: 1, offset: 7, timestamp: new Date(t).toISOString(), recordedAt: '', key: null, value: null, headers: [], messageType: null }],
      hasMore: false, nextCursor: null,
    } as unknown as Awaited<ReturnType<typeof cassettesApi.getTopicRecords>>)
    const hit = e('orders', t, 7)
    const events = vi.spyOn(streamTimelineApi, 'events').mockResolvedValueOnce({ events: [e('orders', t, 6), hit], cursor: null, hasMore: false })
    await expect(fetchSelectedEvent(q, { topic: 'orders', partition: 1, offset: 7 })).resolves.toBe(hit)
    expect(events).toHaveBeenCalledWith(q, t, t + 1, { limit: 2000 }, undefined)
  })
  it('is null when the record is gone', async () => {
    vi.spyOn(cassettesApi, 'getTopicRecords').mockResolvedValueOnce({ data: [], hasMore: false, nextCursor: null } as unknown as
      Awaited<ReturnType<typeof cassettesApi.getTopicRecords>>)
    await expect(fetchSelectedEvent(q, { topic: 'orders', partition: 1, offset: 7 })).resolves.toBeNull()
  })
})

describe('I3: dim chips the client cannot judge', () => {
  const long = `{"status":"PAID","pad":"${'x'.repeat(300)}`.slice(0, 256)   // a preview cut at 256 characters
  const events = [e('1', 0, 1), e('1', 1, 2, { preview: long }), e('1', 2, 3, { preview: long })]
  it.each<[FilterChip, string, number]>([
    [{ mode: 'dim', key: 'header:x', value: 'y' }, 'never', 3],
    [{ mode: 'dim', key: 'json:$.status', value: 'PAID' }, 'partial', 2],
    [{ mode: 'dim', key: 'messageType', value: 'Created' }, 'ok', 0],
    [{ mode: 'hide', key: 'header:x', value: 'y' }, 'ok', 0],
  ])('%o → %s (%i undecided)', (chip, support, undecided) => {
    expect(dimSupport(chip, 'partition', null, events)).toMatchObject({ support, undecided })
  })
  it('a header chip that is the colour dimension can dim', () => {
    expect(dimSupport({ mode: 'dim', key: 'header:x', value: 'y' }, 'partition', 'header:x', events).support).toBe('ok')
  })
  it('the server\'s judgement replaces the preview\'s, and its events need no note', () => {
    const chip: FilterChip = { mode: 'dim', key: 'json:$.status', value: 'PAID' }
    const header: FilterChip = { mode: 'dim', key: 'header:x', value: 'y' }
    const judged = [e('1', 0, 1, { dimmed: true }), e('1', 1, 2, { preview: long, dimmed: false }), e('1', 2, 3, { preview: long, dimmed: true })]
    // the preview of event 1 says PAID (a match), the server says it misses a chip
    expect(judged.map(isDimmedBy([chip], 'partition', null))).toEqual([true, false, true])
    expect(dimSupport(chip, 'partition', null, judged, [chip])).toMatchObject({ support: 'ok', undecided: 0 })
    expect(dimSupport(header, 'partition', null, judged, [header])).toMatchObject({ support: 'ok', undecided: 0 })
    // only the events the server did not judge still count
    const mixed = [...judged, e('1', 3, 4, { preview: long })]
    expect(dimSupport(chip, 'partition', null, mixed, [chip])).toMatchObject({ support: 'partial', undecided: 1, total: 4 })
    expect(dimSupport(header, 'partition', null, mixed, [header])).toMatchObject({ support: 'never', undecided: 1 })
    expect(dimSupport(header, 'partition', null, [], [header]).support).toBe('ok')
  })
  it('without the server\'s flag the preview decides', () => {
    const chip: FilterChip = { mode: 'dim', key: 'json:$.status', value: 'PAID' }
    expect([e('1', 0, 1), e('1', 1, 2, { preview: '{"status":"OPEN"}' })].map(isDimmedBy([chip], 'partition', null))).toEqual([false, true])
  })
  it('an undecided event is not dimmed (and so needs the note)', () => {
    expect(isDimmedBy([{ mode: 'dim', key: 'json:$.status', value: 'NOPE' }], 'partition', null)(events[1])).toBe(false)
  })
})

describe('I2: colour legend', () => {
  it('counts colour values of events lanes and of density buckets in view, most first', () => {
    const lanes: Pick<CanvasLane, 'mode' | 'events' | 'buckets'>[] = [
      { mode: 'events' as const, buckets: [], events: [e('a', 0, 1, { colour: 'PAID' }), e('a', 1, 2, { colour: null })] },
      { mode: 'density' as const, events: [], buckets: [
        { t: 0, count: 5, byColour: { PAID: 3, NEW: 2 } }, { t: 120_000, count: 9, byColour: { NEW: 9 } }] },
    ]
    expect(colourLegend(lanes, { t0: 0, t1: 60_000 }, 60)).toEqual([
      { value: 'PAID', count: 4 }, { value: 'NEW', count: 2 }, { value: '(none)', count: 1 }])
  })
})

describe('ledger #19: trace of a busy entity', () => {
  it('narrows to a window centred on the selected time when a page is truncated', async () => {
    const t = Date.UTC(2026, 0, 10)
    const first = traceWindow(t)
    const page = Array.from({ length: 2000 }, (_, i) => e('a', first.from + i * 1000, i))
    const calls: [number, number][] = []
    const got = await fetchTrace(async (from, to) => {
      calls.push([from, to])
      return calls.length === 1 ? { events: page, hasMore: true } : { events: [e('a', t, 99)], hasMore: false }
    }, t, null)
    expect(calls).toHaveLength(2)
    const [from, to] = calls[1]
    expect(from).toBeLessThanOrEqual(t)
    expect(to).toBeGreaterThan(t)
    expect(to - from).toBeLessThan(first.to - first.from)
    expect(got).toMatchObject({ truncated: false, radius: busyTraceRadius(page, first.from, TRACE_RADIUS_MS) })
    expect(centredTraceWindow(t, got.radius!)).toEqual({ slot: got.slot, from, to })
  })
  it('says it is truncated when even the narrowest windows have more', async () => {
    const t = Date.UTC(2026, 0, 10)
    let n = 0
    const got = await fetchTrace(async from => { n++; return { events: [e('a', from, 1), e('a', from + 1, 2)], hasMore: true } }, t, null)
    expect(n).toBeGreaterThanOrEqual(2)
    expect(n).toBeLessThanOrEqual(3)
    expect(got.truncated).toBe(true)
  })
  it('each retry narrows', () => {
    expect(busyTraceRadius([e('a', 0, 1)], 0, 4000)).toBeLessThan(4000)
  })
})

describe('toggleLegendChip', () => {
  it.each([
    ['adds a dim chip', [], [{ mode: 'dim', key: 'messageType', value: 'PAID' }]],
    ['removes it again', [{ mode: 'dim', key: 'messageType', value: 'PAID' }], []],
    ['replaces a hide chip on the same key and value', [{ mode: 'hide', key: 'messageType', value: 'PAID' }],
      [{ mode: 'dim', key: 'messageType', value: 'PAID' }]],
    ['keeps an only chip on the same key and value', [{ mode: 'only', key: 'messageType', value: 'PAID' }],
      [{ mode: 'only', key: 'messageType', value: 'PAID' }, { mode: 'dim', key: 'messageType', value: 'PAID' }]],
    ['removes only the dim chip next to an only chip',
      [{ mode: 'only', key: 'messageType', value: 'PAID' }, { mode: 'dim', key: 'messageType', value: 'PAID' }],
      [{ mode: 'only', key: 'messageType', value: 'PAID' }]],
    ['keeps both only chips of the key', [{ mode: 'only', key: 'messageType', value: 'PAID' }, { mode: 'only', key: 'messageType', value: 'NEW' }],
      [{ mode: 'only', key: 'messageType', value: 'PAID' }, { mode: 'only', key: 'messageType', value: 'NEW' },
        { mode: 'dim', key: 'messageType', value: 'PAID' }]],
    ['keeps other chips', [{ mode: 'hide', key: 'topic', value: 'x' }],
      [{ mode: 'hide', key: 'topic', value: 'x' }, { mode: 'dim', key: 'messageType', value: 'PAID' }]],
  ] as const)('%s', (_name, chips, expected) => {
    expect(toggleLegendChip([...chips] as FilterChip[], 'messageType', 'PAID')).toEqual(expected)
  })
})
