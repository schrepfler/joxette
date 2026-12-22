import { describe, expect, it } from 'vitest'
import {
  changedValues, keepFitting, parseParam, sameParamValue, solDurationMs, withTextDefaults,
  type ParamDraft, type ParamType, type ParamValue, type SolParam,
} from './solParams'

const param = (type: ParamType, def: ParamValue = '', name = 'p'): SolParam => ({ name, type, default: def })
const DURATION = 'Use a duration like 2s, 5min, 1h'
const WHOLE = 'Use a whole number'
const NUMBER = 'Use a number'

describe('parseParam', () => {
  it.each<[ParamType, string, ParamValue]>([
    ['duration', '2min', '2min'], ['duration', '90s', '90s'], ['duration', '1500ms', '1500ms'], ['duration', '1w', '1w'],
    ['duration', '7d', '7d'], ['duration', '1.5h', '1.5h'], ['duration', '-2s', '-2s'], ['duration', '  2 min ', '2min'],
    ['integer', '3', 3], ['integer', ' -12 ', -12], ['integer', '9007199254740991', 9007199254740991],
    ['number', '1.5', 1.5], ['number', '-2', -2], ['number', '.5', 0.5], ['number', '1e21', 1e21], ['number', '-0', 0],
    ['string', 'pro', 'pro'], ['string', '', ''], ['string', ' a ', ' a '], ['string', "it's", "it's"],
    ['boolean', 'true', true], ['boolean', 'false', false],
  ])('%s %j is %j', (type, text, value) => {
    expect(parseParam(param(type), text)).toEqual({ value })
  })

  it.each<[ParamType, string, string]>([
    ['duration', 'abc', DURATION], ['duration', '', DURATION], ['duration', '2', DURATION], ['duration', '2m', DURATION],
    ['duration', '2MIN', DURATION], ['duration', '1y', DURATION], ['duration', '.5s', DURATION], ['duration', '1h 30min', DURATION],
    ['integer', '1.5', WHOLE], ['integer', '', WHOLE], ['integer', '1e3', WHOLE], ['integer', 'x', WHOLE],
    ['integer', '9007199254740992', 'Use a whole number up to 9007199254740991'],
    ['number', '', NUMBER], ['number', 'x', NUMBER], ['number', '0x10', NUMBER], ['number', 'Infinity', NUMBER], ['number', '1e999', NUMBER],
  ])('%s %j says %s', (type, text, problem) => {
    expect(parseParam(param(type), text)).toEqual({ problem })
  })
})

describe('durations compare by value', () => {
  it.each([
    ['1.5s', '1500ms', true], ['7d', '1w', true], ['60s', '1min', true], ['24h', '1d', true], ['2s', '3s', false], ['-1s', '1s', false],
  ])('%s and %s: %s', (a, b, same) => {
    expect(sameParamValue('duration', a, b)).toBe(same)
  })
  it.each([['1500ms', 1500], ['0.4ms', 0], ['2w', 1_209_600_000], ['x', null]])('%s is %s ms', (text, ms) => {
    expect(solDurationMs(text)).toBe(ms)
  })
  it('text is not a duration for a string', () => {
    expect(sameParamValue('string', '60s', '1min')).toBe(false)
  })
})

describe('keepFitting', () => {
  const values: Record<string, ParamDraft> = { cap: { type: 'duration', text: '2min' }, n: { type: 'integer', text: '3' } }
  it.each<[string, SolParam[], string[]]>([
    ['both', [param('integer', 1, 'n'), param('duration', '5min', 'cap')], ['cap', 'n']],
    ['a renamed one', [param('duration', '5min', 'limit'), param('integer', 1, 'n')], ['n']],
    ['a retyped one', [param('string', '5min', 'cap'), param('integer', 1, 'n')], ['n']],
    ['none', [], []],
  ])('%s', (_, declared, kept) => {
    expect(Object.keys(keepFitting(values, declared))).toEqual(kept)
  })
})

describe('changedValues', () => {
  const declared = [param('duration', '5min', 'cap'), param('string', 'pro', 'plan'), param('boolean', true, 'on')]
  it.each<[string, Record<string, ParamDraft>, Record<string, ParamValue>, boolean]>([
    ['nothing', {}, {}, false],
    ['a changed one', { cap: { type: 'duration', text: '2min' } }, { cap: '2min' }, false],
    ['the default written differently', { cap: { type: 'duration', text: '300s' } }, {}, false],
    ['empty text', { plan: { type: 'string', text: '' } }, { plan: '' }, false],
    ['a boolean', { on: { type: 'boolean', text: 'false' } }, { on: false }, false],
    ['an invalid one next to a changed one', { cap: { type: 'duration', text: 'x' }, plan: { type: 'string', text: 'free' } }, { plan: 'free' }, true],
    ['one the query no longer declares: the server judges it', { old: { type: 'integer', text: '3' } }, { old: 3 }, false],
    ['an invalid one the query no longer declares', { old: { type: 'integer', text: 'x' } }, {}, false],
  ])('%s', (_, drafts, values, invalid) => {
    expect(changedValues(drafts, declared)).toEqual({ values, invalid })
  })
})

describe('withTextDefaults', () => {
  it.each<[string, SolParam[], ParamValue]>([
    ['takes the default the text has now', [param('duration', '2min', 'cap')], '2min'],
    ['keeps the answer when the text has another type', [param('integer', 2, 'cap')], '5min'],
    ['keeps the answer when the text does not declare it', [], '5min'],
  ])('%s', (_, inText, expected) => {
    expect(withTextDefaults([param('duration', '5min', 'cap')], inText)).toEqual([param('duration', expected, 'cap')])
  })
})
