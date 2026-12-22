import { describe, expect, it } from 'vitest'
import type { SolGroupRow } from '../../api/client'
import { groupText, measureText, percentText, sortGroups, type SortKey } from './groupRows'
import { groupRow } from './testFixtures'

describe('groupText', () => {
  it.each<[SolGroupRow['value'], Parameters<typeof groupText>[1], string]>([
    [null, 'text', '(none)'], [null, 'matched', '(none)'], ['null', 'text', 'null'], ['', 'text', '""'],
    [true, 'matched', 'yes'], [false, 'matched', 'no'], [true, 'boolean', 'yes'], [false, 'boolean', 'no'],
    ['[pro, pro]', 'text', '[pro, pro]'],
    [12345.678, 'number', '12345.678'], [0, 'number', '0'], ['NaN', 'number', 'NaN'], ['9007199254740993', 'number', '9007199254740993'],
    [7_500_000, 'duration', '2h05m'], [0, 'duration', '0s'], [-90_000, 'duration', '-1m30s'],
    // exact: no two groups read the same
    [1200, 'duration', '1.2s'], [1240, 'duration', '1.24s'], [1, 'duration', '0.001s'], [-1005, 'duration', '-1.005s'],
    [7_501_000, 'duration', '2h05m01s'], [3_600_050, 'duration', '1h00.05s'], [90_061_007, 'duration', '1d1h01m01.007s'], [86_400_000, 'duration', '1d'],
  ])('%j as %s → %s', (value, kind, text) => {
    expect(groupText(value, kind)).toBe(text)
  })
})

describe('percentText', () => {
  it.each([[0, 5, '0%'], [310, 500, '62%'], [1, 200, '<1%'], [1, 100, '1%'], [5, 5, '100%'], [0, 0, '—'],
    [199, 200, '>99%'], [12_339, 12_340, '>99%'], [198, 200, '99%'], [1, 12_340, '<1%'], [994, 1000, '99%'], [995, 1000, '>99%'], [9, 1000, '<1%']])(
    '%d of %d → %s', (n, of, text) => { expect(percentText(n, of)).toBe(text) })
})

describe('measureText', () => {
  it.each([
    [null, 'number', '—'], [null, 'duration', '—'], [51200, 'number', '51,200'], [133.6666, 'number', '133.67'],
    [0, 'number', '0'], [7_500_000, 'duration', '2h05m'],
    [0.0042, 'number', '0.0042'], [-0.0042, 'number', '-0.0042'], [0.123456, 'number', '0.123'], [0.5, 'number', '0.5'],
    [1.0042, 'number', '1'], [1240, 'duration', '1.2s'],
  ] as const)('%s as %s → %s', (value, kind, text) => { expect(measureText(value, kind)).toBe(text) })
})

const values = (rows: SolGroupRow[]) => rows.map((r) => r.value)

describe('sortGroups', () => {
  it.each<[SortKey, Partial<SolGroupRow>[], number[], number[]]>([
    // rows a..d by index; ties (a, c) keep the server's order in both directions
    ['matched', [{ units: 10, matched: 5 }, { units: 2, matched: 2 }, { units: 4, matched: 2 }, { units: 9, matched: 0 }], [3, 0, 2, 1], [1, 0, 2, 3]],
    ['units', [{ units: 5 }, { units: 9 }, { units: 5 }, { units: 1 }], [3, 0, 2, 1], [1, 0, 2, 3]],
    ['share', [{ units: 5 }, { units: 9 }, { units: 5 }, { units: 1 }], [3, 0, 2, 1], [1, 0, 2, 3]],
    ['original', [5, 9, 5, 1].map((medianOriginalMs) => ({ medianOriginalMs })), [3, 0, 2, 1], [1, 0, 2, 3]],
    ['replayed', [5, 9, 5, 1].map((medianReplayedMs) => ({ medianReplayedMs })), [3, 0, 2, 1], [1, 0, 2, 3]],
    ['sum', [{ sum: null }, { sum: 9 }, { sum: null }, { sum: -1 }], [3, 1, 0, 2], [1, 3, 0, 2]],
    ['average', [{ average: null }, { average: 9 }, { average: null }, { average: -1 }], [3, 1, 0, 2], [1, 3, 0, 2]],
  ])('by %s: stable, nulls last both ways', (key, rows, ascending, descending) => {
    const input = rows.map((over, i) => groupRow(`r${i}`, 1, over))
    const indices = (dir: 'ascending' | 'descending') => values(sortGroups(input, key, dir)).map((v) => Number(String(v).slice(1)))
    expect(indices('ascending')).toEqual(ascending)
    expect(indices('descending')).toEqual(descending)
    expect(values(input)).toEqual(['r0', 'r1', 'r2', 'r3'])
  })

  it.each<[string, SolGroupRow['value'][], SolGroupRow['value'][], SolGroupRow['value'][]]>([
    ['texts', ['pro', null, 'free'], ['free', 'pro', null], ['pro', 'free', null]],
    ['numbers, some sent as text', ['9007199254740993', null, 9, 'NaN', 10], [9, 10, '9007199254740993', 'NaN', null], ['NaN', '9007199254740993', 10, 9, null]],
    ['booleans', [true, null, false], [false, true, null], [true, false, null]],
  ])('by value: %s', (_, input, ascending, descending) => {
    const rows = input.map((v) => groupRow(v, 1))
    expect(values(sortGroups(rows, 'value', 'ascending'))).toEqual(ascending)
    expect(values(sortGroups(rows, 'value', 'descending'))).toEqual(descending)
  })
})
