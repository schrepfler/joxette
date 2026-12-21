// @vitest-environment jsdom
import { afterEach, describe, expect, it } from 'vitest'
import { act, cleanup, render, waitFor } from '@testing-library/react'
import type { FC } from 'react'
import { RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { useEditorUrlState, type EditorUrlState } from './editorUrlState'

const Provider = RouterProvider as unknown as FC<{ router: unknown }>

let latest: EditorUrlState
let omitted: boolean
let setter: (u: (s: EditorUrlState) => EditorUrlState) => void

function Probe() {
  const [s, set, info] = useEditorUrlState()
  latest = s
  setter = set
  omitted = info.solOmitted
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

describe('useEditorUrlState', () => {
  it('keeps the omitted-query flag across writes that do not touch sol', async () => {
    const router = mount('/?entityType=x')
    await waitFor(() => expect(latest).toBeDefined())

    act(() => setter(s => ({ ...s, sol: 'a >> b '.repeat(1000) })))
    expect(omitted).toBe(true)
    expect(router.history.location.search).not.toContain('sol=')

    act(() => setter(s => ({ ...s, tab: 'paths' })))
    expect(omitted).toBe(true)
    expect(latest.sol).toBeUndefined()
    expect(latest.tab).toBe('paths')

    act(() => setter(s => ({ ...s, sol: 'a >> b' })))
    expect(omitted).toBe(false)
    expect(latest.sol).toBe('a >> b')
  })

  it('writes marks=bars and split=rows, and drops them back at their defaults', async () => {
    const router = mount('/?entityType=x')
    await waitFor(() => expect(latest).toBeDefined())
    act(() => setter(s => ({ ...s, marks: 'bars', split: 'rows' })))
    expect(new URLSearchParams(router.history.location.search).get('marks')).toBe('bars')
    expect(new URLSearchParams(router.history.location.search).get('split')).toBe('rows')
    expect(latest.marks).toBe('bars')
    expect(latest.split).toBe('rows')
    act(() => setter(s => ({ ...s, marks: 'markers', split: 'dividers' })))
    expect(router.history.location.search).toBe('?entityType=x')
  })
})
