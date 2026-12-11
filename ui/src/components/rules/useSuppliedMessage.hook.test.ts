// @vitest-environment jsdom
import { describe, expect, it, vi } from 'vitest'
import { renderHook } from '@testing-library/react'

const router = vi.hoisted(() => ({ state: {} as unknown }))
vi.mock('@tanstack/react-router', () => ({
  useRouterState: ({ select }: { select(s: { location: { state: unknown } }): unknown }) => select({ location: { state: router.state } }),
}))
const decode = vi.hoisted(() => ({ calls: 0 }))
vi.mock('../../lib/rulePaths', async orig => {
  const actual = await orig<typeof import('../../lib/rulePaths')>()
  return { ...actual, decodePeekedValue: (...a: Parameters<typeof actual.decodePeekedValue>) => { decode.calls++; return actual.decodePeekedValue(...a) } }
})

import { useSuppliedMessage } from './useSuppliedMessage'

describe('useSuppliedMessage', () => {
  it('decodes a handed-over message once while only the router keys of the state change', () => {
    const handed = { key: null, value: btoa('{"a":1}'), valueEncoding: 'base64', headers: [] }
    router.state = { joxetteMessage: handed, key: 'a', __TSR_index: 1 }
    const { result, rerender } = renderHook(() => useSuppliedMessage())
    const first = result.current
    // an in-place URL write: a new state object with new router keys, the same handed-over message
    router.state = { joxetteMessage: handed, key: 'b', __TSR_index: 1 }
    rerender()
    rerender()
    expect(result.current).toBe(first)
    expect(decode.calls).toBe(1)
    expect(first.message).toEqual({ key: null, value: '{"a":1}', headers: [] })
  })
})
