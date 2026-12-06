// @vitest-environment jsdom
import { afterEach, describe, expect, it } from 'vitest'
import { act, cleanup, render, waitFor } from '@testing-library/react'
import type { FC } from 'react'
import { RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { useStreamUrlState } from './useStreamUrlState'
import type { StreamUrlState } from '../components/stream/streamUrlState'

const Provider = RouterProvider as unknown as FC<{ router: unknown }>

type Setter = (u: (s: StreamUrlState) => StreamUrlState) => void
let latest: StreamUrlState
let setter: Setter

function Probe() {
  const [s, set] = useStreamUrlState()
  latest = s
  setter = set
  return <div>probe</div>
}

function mount(path: string) {
  const root = createRootRoute()
  const index = createRoute({ getParentRoute: () => root, path: '/', component: Probe })
  const router = createRouter({ routeTree: root.addChildren([index]), history: createMemoryHistory({ initialEntries: [path] }) })
  render(<Provider router={router} />)
  return router
}

afterEach(cleanup)

describe('useStreamUrlState', () => {
  it('reads repeated and number-like params raw on first render', async () => {
    mount('/?pin=a&pin=b&f=dim:topic:x&f=hide:topic:y&pin=1.0')
    await waitFor(() => expect(latest).toBeDefined())
    expect(latest.pinned).toEqual(['a', 'b', '1.0'])
    expect(latest.filters).toEqual([{ mode: 'dim', key: 'topic', value: 'x' }, { mode: 'hide', key: 'topic', value: 'y' }])
  })

  it('re-renders on an external replace and on back/forward', async () => {
    const router = mount('/?pin=a')
    await waitFor(() => expect(latest?.pinned).toEqual(['a']))
    act(() => { router.history.replace('/?pin=b&pin=c') })
    await waitFor(() => expect(latest.pinned).toEqual(['b', 'c']))
    act(() => { router.history.push('/?pin=z') })
    await waitFor(() => expect(latest.pinned).toEqual(['z']))
    act(() => { router.history.back() })
    await waitFor(() => expect(latest.pinned).toEqual(['b', 'c']))
    act(() => { router.history.forward() })
    await waitFor(() => expect(latest.pinned).toEqual(['z']))
  })

  it('composes two back-to-back updates', async () => {
    const router = mount('/?x=%7B%7D')
    await waitFor(() => expect(latest).toBeDefined())
    act(() => {
      setter(s => ({ ...s, pinned: [...s.pinned, 'a'] }))
      setter(s => ({ ...s, pinned: [...s.pinned, 'b'] }))
    })
    await waitFor(() => expect(latest.pinned).toEqual(['a', 'b']))
    expect(router.history.location.search).toBe('?x=%7B%7D&pin=a&pin=b')
  })
})
