import { describe, expect, it } from 'vitest'
import {
  colourEntityTypes, colourForLanes, firstVisitGrouping, GROUPING_KEY_PREFIX, readGrouping, resolveGrouping, sourceKey, writeGrouping, type Grouping,
} from './streamGrouping'

const topics = (...t: string[]) => ({ kind: 'topics', topics: t }) as const
const entity = { kind: 'entity', type: 'order', id: 'o1' } as const
const mem = () => {
  const m = new Map<string, string>()
  return { getItem: (k: string) => m.get(k) ?? null, setItem: (k: string, v: string) => { m.set(k, v) }, m }
}

describe('streamGrouping', () => {
  it('keys a source by its sorted topics or its entity type', () => {
    expect(sourceKey(topics('b', 'a'))).toBe('a,b')
    expect(sourceKey(entity)).toBe('entity:order')
  })

  it('an entity type source keys by its entity, is laned by topic and coloured by its type', () => {
    const s = { kind: 'entityType', type: 'order' } as const
    expect(sourceKey(s)).toBe('entities:order')
    expect(firstVisitGrouping(s, { entityTypes: [], messageTypes: false })).toEqual({ lanesBy: 'topic', colourBy: 'entity:order' })
  })

  it('writes and reads a grouping, and ignores broken or unavailable storage', () => {
    const s = mem()
    writeGrouping(topics('a'), { lanesBy: 'entity:fixture', colourBy: 'messageType' }, s)
    expect(s.m.get(`${GROUPING_KEY_PREFIX}a`)).toBe('{"lanesBy":"entity:fixture","colourBy":"messageType"}')
    expect(readGrouping(topics('a'), s)).toEqual({ lanesBy: 'entity:fixture', colourBy: 'messageType' })
    s.m.set(`${GROUPING_KEY_PREFIX}a`, '{"lanesBy":"nope"}')
    expect(readGrouping(topics('a'), s)).toBeNull()
    s.m.set(`${GROUPING_KEY_PREFIX}a`, 'not json')
    expect(readGrouping(topics('a'), s)).toBeNull()
    const throwing = { getItem: () => { throw new Error('denied') }, setItem: () => { throw new Error('denied') } }
    expect(readGrouping(topics('a'), throwing)).toBeNull()
    expect(() => writeGrouping(topics('a'), { lanesBy: 'topic', colourBy: null }, throwing)).not.toThrow()
  })

  const entityType = { kind: 'entityType', type: 'order' } as const
  it.each([
    [topics('a'), { entityTypes: ['fixture', 'sport'], messageTypes: true }, 'messageType'],
    [topics('a'), { entityTypes: ['fixture', 'sport'], messageTypes: false }, 'entity:fixture'],
    [topics('a'), { entityTypes: [], messageTypes: false }, null],
    [topics('a', 'b'), { entityTypes: [], messageTypes: true }, 'messageType'],
    [topics('a'), { entityTypes: ['a'.repeat(65)], messageTypes: false }, null],
    [entity, { entityTypes: [], messageTypes: true }, 'messageType'],
    [entity, { entityTypes: ['order'], messageTypes: false }, null],
    [entity, null, null],
    [entityType, { entityTypes: ['order'], messageTypes: true }, 'messageType'],
    [entityType, { entityTypes: ['order'], messageTypes: false }, 'entity:order'],
    [entityType, null, null],
    [topics('a'), null, null],
  ] as const)('a first visit to %j with %j lanes by topic and colours by %s', (source, fields, colourBy) => {
    expect(firstVisitGrouping(source, fields)).toEqual({ lanesBy: 'topic', colourBy })
  })

  const remembered: Grouping = { lanesBy: 'entity:fixture', colourBy: 'messageType' }
  it.each([
    ['the URL wins', { lanesBy: 'partition', colourBy: null }, remembered, null, true, { lanesBy: 'partition', colourBy: null }],
    ['remembered, URL colour wins', { lanesBy: null, colourBy: 'topic' }, remembered, null, false, { lanesBy: 'entity:fixture', colourBy: 'topic' }],
    ['remembered colour', { lanesBy: null, colourBy: null }, remembered, null, false, remembered],
    ['stale remembered entity type', { lanesBy: null, colourBy: null }, remembered,
      { entityTypes: [], messageTypes: false }, true, { lanesBy: 'topic', colourBy: null }],
    ['a remembered colour of another entity type than the lanes is dropped', { lanesBy: null, colourBy: null },
      { lanesBy: 'entity:fixture', colourBy: 'entity:sport' }, null, false, { lanesBy: 'entity:fixture', colourBy: null }],
    ['a remembered colour of the lanes entity type is kept', { lanesBy: null, colourBy: null },
      { lanesBy: 'entity:fixture', colourBy: 'entity:fixture' }, null, false, { lanesBy: 'entity:fixture', colourBy: 'entity:fixture' }],
    ['waits for fields', { lanesBy: null, colourBy: null }, null, null, false, null],
    ['first visit', { lanesBy: null, colourBy: null }, null, { entityTypes: ['order'], messageTypes: false }, true,
      { lanesBy: 'topic', colourBy: 'entity:order' }],
    ['first visit, URL colour wins', { lanesBy: null, colourBy: 'partition' }, null, { entityTypes: [], messageTypes: true }, true,
      { lanesBy: 'topic', colourBy: 'partition' }],
    ['first visit after /fields failed', { lanesBy: null, colourBy: null }, null, null, true, { lanesBy: 'topic', colourBy: null }],
  ] as const)('%s', (_name, url, rem, fields, settled, expected) => {
    expect(resolveGrouping(topics('a'), url, rem, fields, settled, 'topic')).toEqual(expected)
  })

  it('uses the route default before a source is chosen', () => {
    expect(resolveGrouping(null, { lanesBy: null, colourBy: null }, null, null, false, 'topic')).toEqual({ lanesBy: 'topic', colourBy: null })
  })

  it.each([
    ['entity:order', ['order', 'customer'], ['order']],
    ['entity:order', ['customer'], []],
    ['topic', ['order', 'customer'], ['order', 'customer']],
  ] as const)('with lanes %s the colour offers entity types %j of %j', (lanesBy, types, expected) => {
    expect(colourEntityTypes(types, lanesBy)).toEqual(expected)
  })

  it.each([
    ['entity:customer', 'entity:order', null],
    ['entity:order', 'entity:order', 'entity:order'],
    ['topic', 'entity:order', 'entity:order'],
    ['entity:order', 'messageType', 'messageType'],
    ['entity:order', null, null],
  ] as const)('lanes %s keep colour %s as %s', (lanesBy, colourBy, expected) => {
    expect(colourForLanes(lanesBy, colourBy)).toBe(expected)
  })
})
