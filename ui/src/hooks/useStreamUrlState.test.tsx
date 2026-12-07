// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, render, waitFor } from '@testing-library/react'
import type { FC } from 'react'
import { RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { usePanelsUrlState, useStreamUrlState } from './useStreamUrlState'
import type { StreamUrlState } from '../components/stream/streamUrlState'

const Provider = RouterProvider as unknown as FC<{ router: unknown }>

type Setter = (u: (s: StreamUrlState) => StreamUrlState) => void
let latest: StreamUrlState
let setter: Setter

let latest1: StreamUrlState
let setter1: Setter
let panels: StreamUrlState[]
let setPanels: (u: (ps: StreamUrlState[]) => StreamUrlState[]) => void

function Probe() {
  const [s, set] = useStreamUrlState()
  latest = s
  setter = set
  const [s1, set1] = useStreamUrlState(1)
  latest1 = s1
  setter1 = set1
  const [ps, setPs] = usePanelsUrlState()
  panels = ps
  setPanels = setPs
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
    expect(router.history.location.search).toBe('?x=%7B%7D&p0.pin=a&p0.pin=b')
  })

  it('reads and writes one panel by index, rewriting a legacy link in the prefixed form', async () => {
    const router = mount('/?pin=a&x=1')
    await waitFor(() => expect(latest?.pinned).toEqual(['a']))
    expect(latest1.pinned).toEqual([])
    act(() => setter1(s => ({ ...s, pinned: ['b'] })))
    await waitFor(() => expect(latest1.pinned).toEqual(['b']))
    expect(latest.pinned).toEqual(['a'])
    expect(router.history.location.search).toBe('?x=1&p0.pin=a&p1.pin=b')
  })

  it('updates all panels at once', async () => {
    const router = mount('/?p0.pin=a&p1.pin=b')
    await waitFor(() => expect(panels?.map(p => p.pinned)).toEqual([['a'], ['b']]))
    act(() => setPanels(ps => [ps[1], ps[0]]))
    await waitFor(() => expect(panels.map(p => p.pinned)).toEqual([['b'], ['a']]))
    expect(router.history.location.search).toBe('?p0.pin=b&p1.pin=a')
  })

  it('writes do not reset the page scroll, a real navigation still does', async () => {
    const router = mount('/?f=dim:topic:x')
    await waitFor(() => expect(router.state.status).toBe('idle'))
    const scrollTo = vi.spyOn(window, 'scrollTo').mockImplementation(() => {})
    try {
      act(() => setter(s => ({ ...s, selection: null, lanes: 'topic' })))
      act(() => setPanels(ps => [...ps, ps[0]]))
      await waitFor(() => expect(router.history.location.search).not.toBe('?f=dim:topic:x'))
      await new Promise(r => setTimeout(r, 50))
      expect(scrollTo).not.toHaveBeenCalled()
      await act(async () => { await router.navigate({ to: '/', search: { z: 1 } as never }) })
      await waitFor(() => expect(scrollTo).toHaveBeenCalled())
    } finally { scrollTo.mockRestore() }
  })
})
