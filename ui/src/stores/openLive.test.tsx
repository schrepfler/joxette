// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { act, cleanup, render, waitFor } from '@testing-library/react'
import type { FC } from 'react'
import {
  Outlet, RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter,
} from '@tanstack/react-router'
import { TimeWindowUrlSync } from '../components/TimeWindowUrlSync'
import { DEFAULT_SPAN_MS, setWindow, timeWindowStore } from './timeWindow'
import { openLive } from './openLive'

const FROM = '2026-12-05T10:00:00.000Z'
const TO = '2026-12-05T11:00:00.000Z'
const Provider = RouterProvider as unknown as FC<{ router: unknown }>

function Topic() {
  const { topic } = topicRoute.useParams()
  return <div>{topic}</div>
}

const root = createRootRoute({ component: () => <><TimeWindowUrlSync /><Outlet /></> })
const topicRoute = createRoute({ getParentRoute: () => root, path: '/topics/$topic', component: Topic, beforeLoad: openLive })
const otherRoute = createRoute({ getParentRoute: () => root, path: '/other', component: () => <div>other</div> })

function renderAt(path: string) {
  const router = createRouter({
    routeTree: root.addChildren([topicRoute, otherRoute]),
    history: createMemoryHistory({ initialEntries: [path] }),
  })
  render(<Provider router={router} />)
  return router
}

const search = (router: ReturnType<typeof renderAt>) => new URLSearchParams(router.history.location.search)

afterEach(cleanup)
beforeEach(() => {
  timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: 6 * 3_600_000 }))
})

describe('openLive', () => {
  it('opening a topic without a window starts live on the last 15 minutes', async () => {
    renderAt('/topics/a')
    await waitFor(() => expect(timeWindowStore.state).toMatchObject({ live: true, spanMs: DEFAULT_SPAN_MS }))
    expect(DEFAULT_SPAN_MS).toBe(15 * 60_000)
  })

  it('a window in the link wins', async () => {
    const router = renderAt(`/topics/a?from=${FROM}&to=${TO}`)
    await waitFor(() => expect(timeWindowStore.state).toMatchObject({ live: false, from: Date.parse(FROM), to: Date.parse(TO) }))
    expect(search(router).get('from')).toBe(FROM)
  })

  it.each([
    ['another topic', '/topics/b'],
    ['the same topic from another page', '/topics/a'],
  ])('a window pinned on an earlier page does not follow into %s', async (_, to) => {
    const router = renderAt('/other')
    await waitFor(() => expect(router.state.status).toBe('idle'))
    act(() => setWindow(Date.parse(FROM), Date.parse(TO)))
    await waitFor(() => expect(search(router).get('from')).toBe(FROM))

    await act(async () => { await router.navigate({ to: to as never }) })

    await waitFor(() => expect(timeWindowStore.state).toMatchObject({ live: true, spanMs: DEFAULT_SPAN_MS }))
    expect(search(router).get('from')).toBeNull()
  })

  it('panning on the topic page keeps the pinned window (it is not re-opened)', async () => {
    const router = renderAt('/topics/a')
    await waitFor(() => expect(timeWindowStore.state.live).toBe(true))
    act(() => setWindow(Date.parse(FROM), Date.parse(TO)))
    await waitFor(() => expect(search(router).get('from')).toBe(FROM))
    await new Promise(r => setTimeout(r, 50))
    expect(timeWindowStore.state).toMatchObject({ live: false, from: Date.parse(FROM) })
  })
})
