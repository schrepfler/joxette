// @vitest-environment jsdom
import { describe, expect, it } from 'vitest'
import { waitFor } from '@testing-library/react'
import { createMemoryHistory, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { Route as PlaygroundRoute } from '../../routes/brokers/$brokerId_.topics.$topic_.playground'
import { replaceUrlInPlace } from '../../hooks/replaceUrlInPlace'
import { HANDOVER_STATE_KEY, suppliedFromState } from './useSuppliedMessage'

const playgroundBeforeLoad = PlaygroundRoute.options.beforeLoad as unknown as (ctx: unknown) => void

/** The handover through a real router: the message rides in history state, the URL carries only data=message. */
function setup() {
  const root = createRootRoute()
  const tagging = createRoute({ getParentRoute: () => root, path: '/topics/$topic/tagging' })
  // the real playground route's beforeLoad, on a code-based route of the same path
  const playground = createRoute({
    getParentRoute: () => root, path: '/brokers/$brokerId/topics/$topic/playground',
    beforeLoad: ctx => playgroundBeforeLoad(ctx),
  })
  const history = createMemoryHistory({ initialEntries: ['/'] })
  return { history, router: createRouter({ routeTree: root.addChildren([tagging, playground]), history }) }
}

describe('message handover through the router', () => {
  it('an editor href keeps the message in state, out of the URL, with the topic decoded', async () => {
    const { router } = setup()
    await router.load()
    const value = '{"secret":"s3cr3t"}'
    await router.navigate({ href: '/topics/a.b%2Fc/tagging?data=message', state: { [HANDOVER_STATE_KEY]: { key: 'k', value, valueEncoding: 'utf8', headers: [] } } as never })
    expect(router.state.location.href).toBe('/topics/a.b%2Fc/tagging?data=message')
    expect(router.state.matches.at(-1)?.params).toEqual({ topic: 'a.b/c' })
    expect(suppliedFromState(router.state.location.state).message).toEqual({ key: 'k', value, headers: [] })
  })

  it('the retired playground URL replaces itself with the tagging editor and passes the message on', async () => {
    const { router, history } = setup()
    await router.load()
    await router.navigate({ to: '/brokers/$brokerId/topics/$topic/playground', params: { brokerId: 'b', topic: 'feed' },
      state: { key: 'm', value: '{"a":1}', valueEncoding: 'utf8', headers: [{ key: 'h', value: 'v' }] } as never })
    await waitFor(() => expect(router.state.location.href).toBe('/topics/feed/tagging?data=message'))
    expect(history.length).toBe(2)
    expect(suppliedFromState(router.state.location.state).message).toEqual({ key: null, value: '{"a":1}', headers: [{ key: 'h', value: 'v' }] })
  })

  it('a bare playground URL lands on the tagging editor without data=message', async () => {
    const { router } = setup()
    await router.navigate({ to: '/brokers/$brokerId/topics/$topic/playground', params: { brokerId: 'b', topic: 'feed' } })
    await waitFor(() => expect(router.state.location.href).toBe('/topics/feed/tagging'))
    expect(suppliedFromState(router.state.location.state)).toEqual({ message: null, binary: false })
  })

  it('the editor\'s in-place URL writes (selection, window) keep the handed-over message', async () => {
    const { router } = setup()
    await router.load()
    await router.navigate({ href: '/topics/feed/tagging?data=message', state: { [HANDOVER_STATE_KEY]: { key: null, value: '{}', valueEncoding: 'utf8', headers: [] } } as never })
    replaceUrlInPlace(router as never, '/topics/feed/tagging?data=message&sel=0:0@1')
    // no RouterProvider here: the history entry is what the router reads on its next render
    const loc = router.history.location
    expect(`${loc.pathname}${loc.search}`).toBe('/topics/feed/tagging?data=message&sel=0:0@1')
    expect(suppliedFromState(loc.state).message).toEqual({ key: null, value: '{}', headers: [] })
  })
})
