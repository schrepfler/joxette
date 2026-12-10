import { describe, expect, it } from 'vitest'
import {
  decodePeekedValue, fieldPathOf, jaywayPath, normaliseFieldSuggestions, pathSteps, proposeFieldName, proposeFieldType,
} from './rulePaths'
import type { JsonLine } from '../components/stream/streamJsonLines'

const line = (path: (string | number)[], jsonPath: string | null): JsonLine =>
  ({ indent: 0, kind: 's', text: '"x"', suffix: '', path, jsonPath, clickable: jsonPath !== null })

describe('rulePaths', () => {
  it.each([
    [['coverage', 'fixtureId'], '$.coverage.fixtureId'],
    [['ids', 0], '$.ids[0]'],
    [['order id', 'x'], "$['order id'].x"],
    [["it's", 'a\\b'], "$['it\\'s']['a\\\\b']"],
    [['9lives'], "$['9lives']"],
  ])('jaywayPath(%j) = %s', (path, expected) => {
    expect(jaywayPath(path)).toBe(expected)
  })

  it.each([
    ['$.a.b[0]', 3],
    ['$.a', 1],
    ['$', 0],
  ])('pathSteps(%s) = %i', (expr, n) => {
    expect(pathSteps(expr)).toBe(n)
  })

  it('offers only allowlisted paths of at most 6 steps for indexed fields', () => {
    expect(fieldPathOf(line(['a', 'b'], '$.a.b'))).toBe('$.a.b')
    expect(fieldPathOf(line(['a b'], null))).toBeNull()
    expect(fieldPathOf(line(['a', 'b', 'c', 'd', 'e', 'f', 'g'], '$.a.b.c.d.e.f.g'))).toBeNull()
  })

  it('normalises the field suggestions endpoint', () => {
    const raw = ['$.key', '$.headers', '$.topic', '$.value.a', '$.value.a.b[0]', '$.value.bad key', '$.partition',
      '$.value.a.b.c.d.e.f.g']
    expect(normaliseFieldSuggestions(raw, 'jayway')).toEqual(['$.a', '$.a.b[0]', '$.a.b.c.d.e.f.g'])
    expect(normaliseFieldSuggestions(raw, 'field')).toEqual(['$.a', '$.a.b[0]'])
  })

  it.each([
    [42, 'long'],
    [-42, 'long'],
    [Number.MAX_SAFE_INTEGER, 'long'],
    [Number.MAX_SAFE_INTEGER + 1, 'double'],
    [1e21, 'double'],
    [4.5, 'double'],
    [true, 'boolean'],
    ['2026-12-07T10:00:00+01:00', 'timestamp'],
    ['2026-12-07T10:00:00Z', 'timestamp'],
    ['2026-12-07', 'string'],
    ['abc', 'string'],
  ] as const)('proposeFieldType(%j) = %s', (value, type) => {
    expect(proposeFieldType(value)).toBe(type)
  })

  it.each([
    [['coverage', 'fixtureId'], [], 'fixtureId'],
    [['fixture_id'], [], 'fixtureId'],
    [['Status'], ['status'], 'status2'],
    [['items', 0], [], 'items'],
    [['9'], [], 'f9'],
  ])('proposeFieldName(%j, %j) = %s', (path, taken, name) => {
    expect(proposeFieldName(path, taken)).toBe(name)
  })

  it('decodes peeked values: utf8 as is, base64 when it is UTF-8, else binary', () => {
    expect(decodePeekedValue('{"a":1}', 'utf8')).toEqual({ value: '{"a":1}', binary: false })
    expect(decodePeekedValue(btoa('{"a":1}'), 'base64')).toEqual({ value: '{"a":1}', binary: false })
    expect(decodePeekedValue(btoa(String.fromCharCode(0xff, 0xfe, 0x00)), 'base64')).toEqual({ value: null, binary: true })
  })
})
