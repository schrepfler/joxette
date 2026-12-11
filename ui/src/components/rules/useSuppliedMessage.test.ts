import { describe, expect, it } from 'vitest'
import { MAX_SUPPLIED_VALUE_CHARS, handoverState, handoverTooLarge, playgroundRedirect, suppliedFromState } from './useSuppliedMessage'

describe('suppliedFromState', () => {
  it.each([
    ['nothing handed over', { __TSR_index: 1 }, { message: null, binary: false }],
    ['no state at all', undefined, { message: null, binary: false }],
    ['a utf8 value', { joxetteMessage: { key: 'k', value: '{"a":1}', valueEncoding: 'utf8', headers: [{ key: 'h', value: 'v' }] } },
      { message: { key: 'k', value: '{"a":1}', headers: [{ key: 'h', value: 'v' }] }, binary: false }],
    ['base64 that is UTF-8', { joxetteMessage: { key: null, value: btoa('{"a":1}'), valueEncoding: 'base64', headers: [] } },
      { message: { key: null, value: '{"a":1}', headers: [] }, binary: false }],
    ['binary', { joxetteMessage: { key: null, value: btoa(String.fromCharCode(0xff, 0xfe)), valueEncoding: 'base64', headers: [] } },
      { message: { key: null, value: null, headers: [] }, binary: true }],
  ])('%s', (_n, state, expected) => {
    expect(suppliedFromState(state)).toEqual(expected)
  })

  it('wraps a peeked message for router state', () => {
    expect(handoverState({ partition: 0, offset: 1, timestamp: 't', key: 'k', value: 'v', valueEncoding: 'utf8', headers: [] }))
      .toEqual({ joxetteMessage: { key: 'k', value: 'v', valueEncoding: 'utf8', headers: [] } })
  })
})

describe('handoverTooLarge', () => {
  const peek = (value: string, valueEncoding: 'utf8' | 'base64') =>
    ({ partition: 0, offset: 1, timestamp: 't', key: null, value, valueEncoding, headers: [] })
  it.each([
    ['a value at the preview limit', peek('x'.repeat(MAX_SUPPLIED_VALUE_CHARS), 'utf8'), false],
    ['a value over the preview limit', peek('x'.repeat(MAX_SUPPLIED_VALUE_CHARS + 1), 'utf8'), true],
    ['base64 decoding to over the limit', peek(btoa('x'.repeat(MAX_SUPPLIED_VALUE_CHARS + 1)), 'base64'), true],
    ['binary (sent without its value)', peek(btoa(String.fromCharCode(0xff).repeat(MAX_SUPPLIED_VALUE_CHARS + 1)), 'base64'), false],
  ])('%s', (_n, msg, expected) => {
    expect(handoverTooLarge(msg)).toBe(expected)
  })
})

describe('playgroundRedirect', () => {
  const handed = { key: 'k', value: '{"a":1}', valueEncoding: 'utf8', headers: [] }
  it.each([
    ['no state', undefined, { href: '/topics/a.b%2Fc/tagging', state: {} }],
    ['only router keys', { __TSR_index: 2, key: 'abc' }, { href: '/topics/a.b%2Fc/tagging', state: {} }],
    // the router writes its own `key` into history state, so a legacy entry's `key` is not the message key
    ['the playground\'s own state shape', { __TSR_index: 2, ...handed, key: 'router-key' },
      { href: '/topics/a.b%2Fc/tagging?data=message', state: { joxetteMessage: { ...handed, key: null } } }],
    ['an already namespaced message', { joxetteMessage: handed }, { href: '/topics/a.b%2Fc/tagging?data=message', state: { joxetteMessage: handed } }],
  ])('%s', (_n, state, expected) => {
    expect(playgroundRedirect('a.b/c', state)).toEqual(expected)
  })
})
