import { describe, expect, it, vi } from 'vitest'
import { cassettesApi } from '../../api/client'
import {
  choiceOptions, dimensionLabel, dimensionOptions, entityOptions, headerKeyOptions, headerQuery, parseDimensionText, pathOptions,
  type ComboOption, type DimensionChoices,
} from './streamSuggest'

const fields = { entityTypes: [], messageTypes: false, sampled: 10, paths: [
  { path: '$.id', present: 1, distinct: 1000, sampleValues: ['1'] },
  { path: '$.status', present: 0.9, distinct: 3, sampleValues: ['PAID'] },
  { path: '$.order.state', present: 0.5, distinct: 12, sampleValues: ['x'] },
] }

describe('pathOptions', () => {
  it('lists low-cardinality paths first, marked, then the rest, filtered by the typed text', () => {
    expect(pathOptions(fields, '').map(o => [o.value, o.mark ?? null, o.group])).toEqual([
      ['$.status', 'good lane', 'Detected fields'], ['$.order.state', 'good lane', 'Detected fields'], ['$.id', null, 'Detected fields'],
    ])
    expect(pathOptions(fields, '$.or').map(o => o.value)).toEqual(['$.order.state'])
    expect(pathOptions(fields, '').find(o => o.value === '$.id')!.hint).toBe('100% · 1000+ values')
    expect(pathOptions(null, '')).toEqual([])
  })

  it('searches entity ids by the typed text, most recently active first', async () => {
    const spy = vi.spyOn(cassettesApi, 'searchEntities').mockResolvedValue({
      data: [{ entityType: 'order', entityId: 'o-12', firstSeen: '', lastSeen: '2026-12-06T10:00:00Z', messageCount: 3,
        sourceTopics: [], lastMessageType: null }], hasMore: false } as never)
    const opts = await entityOptions('order', 'o-1')
    expect(spy).toHaveBeenCalledWith('order', { q: 'o-1', limit: 20, sortBy: 'lastActive' })
    expect(opts.map(o => o.value)).toEqual(['o-12'])
    expect(opts[0].hint).toMatch(/^last seen /)
  })
})

const lanes: DimensionChoices = { optional: false, entityTypes: ['order'], current: 'topic', fields }
const colour: DimensionChoices = { ...lanes, optional: true, current: null }
const grouped = (os: ComboOption[]) => os.map(o => `${o.group}:${o.label}`)

describe('dimensionLabel', () => {
  it.each([
    ['topic', 'Topic'], ['partition', 'Partition'], ['messageType', 'Message type'], ['entity:order', 'Entity · order'],
    ['header:x-id', 'Header · x-id'], ['json:$.a.b', 'JSON · $.a.b'], [null, 'None'],
  ] as const)('shows %s as %s', (d, label) => expect(dimensionLabel(d)).toBe(label))
})

describe('dimensionOptions', () => {
  it('groups basic, entity and JSON path options; Colour adds None first', () => {
    expect(grouped(dimensionOptions(lanes, ''))).toEqual([
      'Basic:Topic', 'Basic:Partition', 'Basic:Message type', 'Entity:Entity · order',
      'JSON paths:$.status', 'JSON paths:$.order.state', 'JSON paths:$.id',
    ])
    expect(grouped(dimensionOptions(colour, ''))[0]).toBe('Basic:None')
    expect(dimensionOptions(lanes, '').find(o => o.label === '$.status'))
      .toMatchObject({ value: 'json:$.status', hint: '90% · 3 values', mark: 'good lane' })
  })

  it('filters every group by a case-insensitive contains on the label or the value', () => {
    expect(grouped(dimensionOptions(lanes, 'ORDER'))).toEqual(['Entity:Entity · order', 'JSON paths:$.order.state'])
    expect(grouped(dimensionOptions(lanes, 'messagetype'))).toEqual(['Basic:Message type'])
    expect(grouped(dimensionOptions(lanes, 'json:$.st'))).toEqual(['JSON paths:$.status'])
  })

  it('keeps the current entity dimension listed when the entity types do not include it', () => {
    expect(grouped(dimensionOptions({ ...lanes, entityTypes: [], current: 'entity:customer' }, 'entity')))
      .toEqual(['Entity:Entity · customer'])
  })
})

describe('matcher dimensions', () => {
  const withMatchers: DimensionChoices = { ...lanes, matcherTypes: ['order', 'payment'] }

  it('lists a Matcher group after Entity, one option per matcher type', () => {
    expect(grouped(dimensionOptions(withMatchers, 'matcher'))).toEqual(['Matcher:Matcher · order', 'Matcher:Matcher · payment'])
    expect(dimensionOptions(withMatchers, 'pay').map(o => o.value)).toEqual(['matcher:payment'])
  })

  it('lists none without matcher types (reads off, or not a topics source), but keeps the current one', () => {
    expect(grouped(dimensionOptions(lanes, 'matcher'))).toEqual([])
    expect(grouped(dimensionOptions({ ...lanes, current: 'matcher:order' }, 'matcher'))).toEqual(['Matcher:Matcher · order'])
  })

  it('labels the dimension', () => expect(dimensionLabel('matcher:order')).toBe('Matcher · order'))

  it.each([
    ['matcher:order', true], ['Matcher:order', true], ['Matcher · payment', true], ['matcher:customer', false],
  ])('commits %j: %s', (text, ok) =>
    expect(parseDimensionText(text, withMatchers).ok).toBe(ok))

  it('does not commit a matcher dimension when none is offered, except the current one', () => {
    expect(parseDimensionText('matcher:order', lanes)).toEqual({ ok: false })
    expect(parseDimensionText('matcher:order', { ...lanes, current: 'matcher:order' })).toEqual({ ok: true, value: 'matcher:order' })
  })

  it('does not take a matcher text for a header key search', () => {
    expect(headerQuery('matcher:order')).toBeNull()
    expect(headerQuery('Matcher · order')).toBeNull()
  })
})

describe('parseDimensionText', () => {
  it.each([
    ['header:x-trace', 'header:x-trace'], ['$.a.b', 'json:$.a.b'], ['json:$.a[0]', 'json:$.a[0]'], ['partition', 'partition'],
    ['Message type', 'messageType'], ['  topic ', 'topic'], ['Header · x-id', 'header:x-id'], ['JSON · $.s', 'json:$.s'],
    ['entity:order', 'entity:order'],
  ])('commits %j as %s', (text, d) => expect(parseDimensionText(text, lanes)).toEqual({ ok: true, value: d }))

  it.each(['header:bad key', 'json:status', '$', 'entity:customer', 'key', 'None', ''])('rejects %j for Lanes', text =>
    expect(parseDimensionText(text, lanes)).toEqual({ ok: false }))

  it.each([['Header:X-Trace', 'header:X-Trace'], ['JSON:$.a.B', 'json:$.a.B'], ['ENTITY:order', 'entity:order']])(
    'takes the prefix of %j in any case, keeping the rest as typed: %s', (text, d) =>
      expect(parseDimensionText(text, lanes)).toEqual({ ok: true, value: d }))

  it('takes None or an empty box as no colour', () => {
    expect(parseDimensionText('none', colour)).toEqual({ ok: true, value: null })
    expect(parseDimensionText('', colour)).toEqual({ ok: true, value: null })
  })

  it('accepts the current entity dimension even when the entity types do not include it', () => {
    expect(parseDimensionText('entity:customer', { ...lanes, entityTypes: [], current: 'entity:customer' }))
      .toEqual({ ok: true, value: 'entity:customer' })
  })
})

describe('header key options', () => {
  it('offers the keys usable as a dimension, with their share and distinct values', () => {
    expect(headerKeyOptions([
      { key: 'status-code', present: 0.98, distinct: 3, sampleValues: ['200'] },
      { key: 'has space', present: 0.5, distinct: 1, sampleValues: [] },
      { key: 'trace-id', present: 1, distinct: 1000, sampleValues: [] },
    ])).toEqual([
      { value: 'header:status-code', label: 'status-code', group: 'Headers', hint: '98% · 3 values' },
      { value: 'header:trace-id', label: 'trace-id', group: 'Headers', hint: '100% · 1000+ values' },
    ])
  })

  it.each([
    ['', ''], ['  stat ', 'stat'], ['header:sta', 'sta'], ['Header · sta', 'sta'], ['x'.repeat(200), 'x'.repeat(128)],
  ])('searches %j as %j', (text, q) => expect(headerQuery(text)).toBe(q))

  it.each([
    '$.st', 'json:x', 'JSON:x', 'entity:o', 'Entity:o', 'JSON · $.x', 'Entity · order', 'Topic', 'Partition', 'Message type',
    'None', 'has space', 'header:a b', 'Header · $.x', 'a/b',
  ])('does not search header keys for %j', text => expect(headerQuery(text)).toBeNull())
})

describe('choiceOptions', () => {
  it('filters a fixed list by a case-insensitive contains', () => {
    expect(choiceOptions(['order', 'customer', 'Payment'], 'PAY').map(o => o.value)).toEqual(['Payment'])
    expect(choiceOptions(['order', 'customer'], '  ').map(o => o.value)).toEqual(['order', 'customer'])
  })
})
