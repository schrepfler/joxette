import { describe, expect, it } from 'vitest'
import {
  applyStreamToSearch, EMPTY_STREAM_URL_STATE, parseDimension, parseFilter, parseSelected, parseSource, parseStreamSearch,
  type StreamUrlState,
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
    expect(w).toBe(base + '&lanes=topic')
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
