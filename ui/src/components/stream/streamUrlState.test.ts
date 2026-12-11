import { describe, expect, it } from 'vitest'
import {
  applyPanelsToSearch, applyStreamToSearch, EMPTY_STREAM_URL_STATE, emptyStreamState, encodeSource, MAX_PANELS, parseDimension, parseFilter,
  parsePanels, parseSelected, parseSource, parseStreamSearch, type StreamUrlState,
} from './streamUrlState'

const full: StreamUrlState = {
  source: { kind: 'topics', topics: ['orders.events', 'payments'] },
  lanesBy: 'json:$.order.id',
  colourBy: 'header:__TypeId__',
  filters: [{ mode: 'dim', key: 'json:$.status', value: 'PAID: yes & more' }, { mode: 'hide', key: 'partition', value: '3' }],
  pinned: ['a,b', 'c'],
  hidden: ['(none)'],
  order: ['x', 'y z'],
  colours: { payments: '#e53e3e', 'a,b': '#3182ce' },
  selected: { topic: 'orders.events', partition: 3, offset: 4567 },
}

describe('lane order (ord)', () => {
  const withOrder = (order: string[]) => ({ ...emptyStreamState(), source: { kind: 'topics' as const, topics: ['t'] }, order })

  it('writes a manual order as one compact p0.ord param', () => {
    const written = applyPanelsToSearch('', [withOrder(['b', 'a'])])
    expect(written.match(/ord=/g)).toHaveLength(1)
    expect(written).toContain('p0.ord=b%2Ca')
    expect(parsePanels(written)[0].order).toEqual(['b', 'a'])
  })

  it('round-trips values with commas, percent signs and spaces', () => {
    const order = ['a,b', '100%', 'x y', ',', '%2C']
    expect(parsePanels(applyPanelsToSearch('', [withOrder(order)]))[0].order).toEqual(order)
  })

  it('reads the legacy repeated form and rewrites it compactly on the next write', () => {
    const legacy = '?p0.src=topics%3At&p0.ord=a&p0.ord=b%2Cc&p0.ord=d'
    expect(parsePanels(legacy)[0].order).toEqual(['a', 'b,c', 'd'])
    expect(applyPanelsToSearch(legacy, parsePanels(legacy))).toBe(legacy)
    const next = applyPanelsToSearch(legacy, [{ ...parsePanels(legacy)[0], hidden: ['z'] }])
    expect(next.match(/ord=/g)).toHaveLength(1)
    expect(parsePanels(next)[0].order).toEqual(['a', 'b,c', 'd'])
  })

  it('caps the stored order at 50 values and about 2 KB', () => {
    const many = Array.from({ length: 80 }, (_, i) => `lane${i}`)
    expect(parsePanels(applyPanelsToSearch('', [withOrder(many)]))[0].order).toEqual(many.slice(0, 50))
    const long = Array.from({ length: 10 }, (_, i) => `${i}${'x'.repeat(500)}`)
    const written = applyPanelsToSearch('', [withOrder(long)])
    expect(written.length).toBeLessThan(2200)
    expect(parsePanels(written)[0].order.length).toBeLessThan(10)
    const legacy = `?${many.map(l => `p0.ord=${l}`).join('&')}`
    expect(parsePanels(legacy)[0].order).toHaveLength(50)
  })
})

describe('streamUrlState', () => {
  it('round-trips the whole view and keeps from/to and unknown params byte-for-byte', () => {
    const base = '?from=2026-12-06T10:00:00.000Z&to=2026-12-06T11:00:00.000Z&x=%7Bkeep%7D'
    const written = applyStreamToSearch(base, full)
    expect(written.startsWith(base)).toBe(true)
    expect(parseStreamSearch(written)).toEqual(full)
    expect(applyStreamToSearch(written, full)).toBe(written)
    expect(applyStreamToSearch(written, EMPTY_STREAM_URL_STATE)).toBe(base)
  })

  it('parses an entity source whose id contains colons', () => {
    expect(parseSource('entity:order:o:1')).toEqual({ kind: 'entity', type: 'order', id: 'o:1' })
    expect(parseSource('topics:a,,b')).toEqual({ kind: 'topics', topics: ['a', 'b'] })
    expect(parseSource('entity:Order:1')).toBeNull()
    expect(parseSource('topics:a b')).toBeNull()
  })

  it.each([
    ['entities:order', { kind: 'entityType', type: 'order' }],
    ['entities:Order', null],
    ['entities:', null],
  ] as const)('parses the entity type source %s', (raw, expected) => {
    expect(parseSource(raw)).toEqual(expected)
    if (expected) expect(encodeSource(expected)).toBe(raw)
  })

  it.each([
    ['topic', 'topic'], ['messageType', 'messageType'], ['header:x-id', 'header:x-id'], ['json:$.a[0].b', 'json:$.a[0].b'],
    ['json:$..a', null], ['header:a:b', null], ['key', null], ['nope', null],
  ])('parses dimension %s', (raw, expected) => {
    expect(parseDimension(raw)).toBe(expected)
  })

  it.each([
    ['entity:fixture', 'entity:fixture'],
    ['entity:order_v2', 'entity:order_v2'],
    ['entity:Fixture', null],
    ['entity:', null],
    ['entity:a-b', null],
  ])('parses the entity dimension %s', (raw, expected) => {
    expect(parseDimension(raw)).toBe(expected)
  })

  it('caps the entity dimension and filter type at 64 chars but not the entity source type', () => {
    const t64 = 'a'.repeat(64), t65 = 'a'.repeat(65)
    expect(parseDimension(`entity:${t64}`)).toBe(`entity:${t64}`)
    expect(parseDimension(`entity:${t65}`)).toBeNull()
    expect(parseFilter(`hide:entity:${t64}:1`)).toEqual({ mode: 'hide', key: `entity:${t64}`, value: '1' })
    expect(parseFilter(`hide:entity:${t65}:1`)).toBeNull()
    expect(parseSource(`entity:${t65}:1`)).toEqual({ kind: 'entity', type: t65, id: '1' })
  })

  it.each([
    ['matcher:fixture', 'matcher:fixture'],
    ['matcher:order_v2', 'matcher:order_v2'],
    ['matcher:Fixture', null],
    ['matcher:', null],
    ['matcher:a-b', null],
    [`matcher:${'a'.repeat(65)}`, null],
  ])('parses the matcher dimension %s', (raw, expected) => {
    expect(parseDimension(raw)).toBe(expected)
  })

  it.each([
    ['only:matcher:fixture:12', { mode: 'only', key: 'matcher:fixture', value: '12' }],
    ['hide:matcher:fixture:(none)', { mode: 'hide', key: 'matcher:fixture', value: '(none)' }],
    ['dim:matcher:fixture:9007199254740993', { mode: 'dim', key: 'matcher:fixture', value: '9007199254740993' }],
    ['only:matcher:fixture:abc', null],
    ['only:matcher:fixture:1:2', null],
    ['only:matcher:fixture:-1', null],
    ['only:matcher:fixture:12345678901234567890', null],
    ['only:matcher:Fixture:1', null],
  ])('parses the matcher filter %s', (raw, expected) => {
    expect(parseFilter(raw)).toEqual(expected)
  })

  it('keeps a matcher dimension and chip through the URL', () => {
    const s = { ...emptyStreamState(), lanesBy: 'matcher:fixture' as const, filters: [{ mode: 'only' as const, key: 'matcher:fixture' as const, value: '12' }] }
    const search = applyStreamToSearch('', s)
    expect(search).toBe('?p0.lanes=matcher%3Afixture&p0.f=only%3Amatcher%3Afixture%3A12')
    expect(parseStreamSearch(search)).toMatchObject({ lanesBy: 'matcher:fixture', filters: [{ key: 'matcher:fixture', value: '12' }] })
  })

  it('parses an entity filter whose id has colons', () => {
    expect(parseFilter('hide:entity:fixture:12:34')).toEqual({ mode: 'hide', key: 'entity:fixture', value: '12:34' })
  })

  it('parses filters like the server and rejects bad ones', () => {
    expect(parseFilter('hide:header:k:v:w')).toEqual({ mode: 'hide', key: 'header:k', value: 'v:w' })
    expect(parseFilter('dim:key:k1')).toEqual({ mode: 'dim', key: 'key', value: 'k1' })
    expect(parseFilter('show:key:k1')).toBeNull()
    expect(parseFilter('hide:offset:1')).toBeNull()
    expect(parseFilter('hide:partition:3')).toEqual({ mode: 'hide', key: 'partition', value: '3' })
    expect(parseFilter('hide:partition:x')).toBeNull()
    expect(parseFilter(`dim:key:${'a'.repeat(1025)}`)).toBeNull()
  })

  it('parses only chips with the hide key grammar, entity keys and (none) included, and writes them back', () => {
    expect(parseFilter('only:messageType:OrderPaid')).toEqual({ mode: 'only', key: 'messageType', value: 'OrderPaid' })
    expect(parseFilter('only:entity:fixture:12:34')).toEqual({ mode: 'only', key: 'entity:fixture', value: '12:34' })
    expect(parseFilter('only:header:k:(none)')).toEqual({ mode: 'only', key: 'header:k', value: '(none)' })
    expect(parseFilter('only:partition:x')).toBeNull()
    expect(applyStreamToSearch('', { ...emptyStreamState(), filters: [{ mode: 'only', key: 'topic', value: 'a' }] }))
      .toBe('?p0.f=only%3Atopic%3Aa')
  })

  it('parses the selected event from the right', () => {
    expect(parseSelected('feed.a.b:2:99')).toEqual({ topic: 'feed.a.b', partition: 2, offset: 99 })
    expect(parseSelected('x:y')).toBeNull()
  })

  it('round-trips awkward characters exactly', () => {
    const awkward: StreamUrlState = {
      ...EMPTY_STREAM_URL_STATE,
      filters: [{ mode: 'dim', key: 'json:$.a', value: 'x:y,z|w %20' }],
      pinned: ['x:y,z|w %20'],
      colours: { 'x:y,z|w %20': '#00ff00' },
    }
    const w = applyStreamToSearch('', awkward)
    expect(parseStreamSearch(w)).toEqual(awkward)
    expect(applyStreamToSearch(w, awkward)).toBe(w)
  })

  it('splices only its own params, byte-for-byte for the rest', () => {
    const base = '?q=a%20b&x=%7B%7D&from=2026-12-06T10:00:00.000Z'
    const w = applyStreamToSearch(base, { ...EMPTY_STREAM_URL_STATE, lanesBy: 'topic' })
    expect(w).toBe(base + '&p0.lanes=topic')
    expect(applyStreamToSearch(w, { ...EMPTY_STREAM_URL_STATE, lanesBy: 'topic' })).toBe(w)
    expect(applyStreamToSearch(base, EMPTY_STREAM_URL_STATE)).toBe(base)
  })

  it.each([
    ['bad dimension', 'lanes=offset'],
    ['bad colour dimension', 'colour=json:$..a'],
    ['empty filter value', 'f=dim:topic:'],
    ['unknown filter mode', 'f=show:topic:a'],
    ['non-numeric partition', 'sel=t:x:5'],
    ['non-numeric offset', 'sel=t:1:y'],
    ['empty partition', 'sel=t::5'],
    ['negative offset', 'sel=t:1:-5'],
    ['malformed percent escape', 'lanes=%E0%A4%A'],
    ['malformed percent in pin', 'pin=100%'],
  ])('ignores %s', (_n, qs) => {
    expect(parseStreamSearch('?' + qs)).toEqual(EMPTY_STREAM_URL_STATE)
  })

  it('ignores garbage params', () => {
    const s = parseStreamSearch('?src=bogus&lanes=offset&f=zzz&lc=nothex:a&lc=00ff00:ok&sel=a')
    expect(s).toEqual({ ...EMPTY_STREAM_URL_STATE, colours: { ok: '#00ff00' } })
  })
})

describe('panels', () => {
  it('reads legacy unprefixed params as panel 0', () => {
    expect(parsePanels('?src=topics:a&lanes=partition&from=1')).toEqual([
      { ...emptyStreamState(), source: { kind: 'topics', topics: ['a'] }, lanesBy: 'partition' },
    ])
  })

  it('reads prefixed panels and ignores legacy params once a prefixed one exists', () => {
    const ps = parsePanels('?lanes=topic&p1.src=topics:b&p0.src=topics:a&p0.f=dim:topic:x&p9.src=topics:z')
    expect(ps.map(p => p.source)).toEqual([{ kind: 'topics', topics: ['a'] }, { kind: 'topics', topics: ['b'] }])
    expect(ps[0].lanesBy).toBeNull()
    expect(ps[0].filters).toEqual([{ mode: 'dim', key: 'topic', value: 'x' }])
  })

  it('writes prefixed params, drops legacy ones and keeps other segments byte-for-byte', () => {
    const next = applyPanelsToSearch('?from=2026-01-01T00%3A00%3A00Z&lanes=topic&x=%7E',
      [{ ...emptyStreamState(), source: { kind: 'topics', topics: ['a'] } }, { ...emptyStreamState(), lanesBy: 'messageType' }])
    expect(next).toBe('?from=2026-01-01T00%3A00%3A00Z&x=%7E&p0.src=topics%3Aa&p1.lanes=messageType')
  })

  it('round-trips and leaves an unchanged legacy link alone', () => {
    const legacy = '?src=topics%3Aa&lanes=partition'
    expect(applyPanelsToSearch(legacy, parsePanels(legacy))).toBe(legacy)
    const s: StreamUrlState = { ...emptyStreamState(), source: { kind: 'topics', topics: ['a'] }, pinned: ['p 1'] }
    expect(parsePanels(applyPanelsToSearch('', [s, s]))).toEqual([s, s])
  })

  it('caps panels at 6', () => {
    const many = Array.from({ length: 8 }, (_, i) => ({ ...emptyStreamState(), lanesBy: 'topic' as const, pinned: [`${i}`] }))
    expect(parsePanels(applyPanelsToSearch('', many))).toHaveLength(MAX_PANELS)
  })

  it('a new selection in one panel closes the others', () => {
    const sel = { topic: 't', partition: 0, offset: 1 }
    const start = applyPanelsToSearch('', [{ ...emptyStreamState(), selected: sel }, { ...emptyStreamState(), lanesBy: 'topic' }])
    const next = applyStreamToSearch(start, { ...parseStreamSearch(start, 1), selected: { ...sel, offset: 2 } }, 1)
    expect(parsePanels(next).map(p => p.selected?.offset ?? null)).toEqual([null, 2])
    // re-writing panel 0 with its unchanged selection does not close panel 1's
    const again = applyStreamToSearch(next, parseStreamSearch(next, 0), 0)
    expect(parsePanels(again).map(p => p.selected?.offset ?? null)).toEqual([null, 2])
  })
})
