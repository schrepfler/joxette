// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { buildTagColors } from '../sol-colors'
import { sunburstNode } from '../sol-editor/testFixtures'
import { SunburstCanvas, type SunburstCanvasProps } from './SunburstCanvas'
import { layoutSunburst } from './sunburstLayout'

const tree = () => sunburstNode({
  id: 0, count: 4, originalMsSum: 8000, replayedMsSum: 4000,
  children: [
    sunburstNode({ id: 1, name: 'a', kind: 'tag', count: 3, originalMsSum: 6000, replayedMsSum: 3000 }),
    sunburstNode({ id: 2, name: 'b', kind: 'tag', count: 1, originalMsSum: 2000, replayedMsSum: 1000 }),
  ],
})
const tagColors = buildTagColors(['a', 'b'])

beforeEach(() => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockReturnValue(
    { x: 0, y: 0, left: 0, top: 0, width: 1000, height: 400, right: 1000, bottom: 400, toJSON: () => ({}) } as DOMRect)
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

function setup(over: Partial<SunburstCanvasProps> = {}) {
  const onSelect = vi.fn()
  const onFocus = vi.fn()
  const onMenu = vi.fn()
  const props: SunburstCanvasProps = {
    root: tree(), tagColors, dimmed: false, selected: null, onSelect, focus: 0, onFocus, onMenu,
    emptyText: 'No sequences matched', ...over,
  }
  const view = render(<SunburstCanvas {...props} />)
  return { onSelect, onFocus, onMenu, view, props }
}

const items = () => within(screen.getByRole('tree')).getAllByRole('treeitem')

describe('SunburstCanvas', () => {
  it('listMirrorsArcs', () => {
    setup()
    expect(items().map(i => i.getAttribute('aria-label'))).toEqual(['a · 3 sequences · 75%', 'b · 1 sequence · 25%'])
    expect(items()[0].getAttribute('aria-level')).toBe('1')
  })

  it('enterOpensMenuAtTheArc', () => {
    const { onMenu } = setup()
    items()[0].focus()
    fireEvent.keyDown(items()[0], { key: 'Enter' })
    expect(onMenu).toHaveBeenCalledWith(1, expect.anything())
  })

  it('doubleClickZooms', () => {
    const { onFocus } = setup()
    const arc = layoutSunburst(tree(), 0, 200).arcs[0]
    const th = (arc.a0 + arc.a1) / 2
    const r = (arc.r0 + arc.r1) / 2
    fireEvent.doubleClick(screen.getByTestId('sunburst-canvas'), { clientX: 500 + r * Math.sin(th), clientY: 200 - r * Math.cos(th) })
    expect(onFocus).toHaveBeenCalledWith(1)
  })

  it('breadcrumbShowsTimes', () => {
    setup({ selected: 1 })
    const bc = screen.getByTestId('sunburst-breadcrumb')
    expect(bc.textContent).toContain('3 sequences · 75% of 4')
    expect(bc.textContent).toContain('recorded 2s → replayed 1s')
  })

  it('emptyTreeShowsEmptyText', () => {
    setup({ root: sunburstNode({ id: 0 }) })
    expect(screen.getByText('No sequences matched')).toBeTruthy()
  })

  it('vanishedSelectionIsDropped', () => {
    const { onSelect, onFocus, view, props } = setup({ selected: 2, focus: 2 })
    expect(onSelect).not.toHaveBeenCalled()
    const smaller = sunburstNode({ id: 0, count: 3, children: [tree().children[0]] })
    view.rerender(<SunburstCanvas {...props} root={smaller} />)
    expect(onSelect).toHaveBeenCalledWith(null)
    expect(onFocus).toHaveBeenCalledWith(0)
  })

  it('zoomsOutFromTheCentre', () => {
    const deep = sunburstNode({ id: 0, count: 2, children: [sunburstNode({ id: 1, name: 'a', kind: 'tag', count: 2,
      children: [sunburstNode({ id: 3, name: 'c', kind: 'event', count: 2 })] })] })
    const { onFocus } = setup({ root: deep, focus: 1 })
    fireEvent.click(screen.getByTestId('sunburst-canvas'), { clientX: 500, clientY: 200 })
    expect(onFocus).toHaveBeenCalledWith(0)
  })

  it('revealsTheReachTargetSelect', () => {
    setup()
    expect(screen.queryByLabelText('Target tag')).toBeNull()
    fireEvent.change(screen.getByLabelText('Colour by'), { target: { value: 'reach' } })
    expect(screen.getByLabelText('Target tag')).toBeTruthy()
  })

  it('hoverCrumbKeepsTheZoomedAncestors', () => {
    const deep = sunburstNode({ id: 0, count: 2, children: [sunburstNode({ id: 1, name: 'a', kind: 'tag', count: 2,
      children: [sunburstNode({ id: 3, name: 'c', kind: 'event', count: 2 })] })] })
    setup({ root: deep, focus: 1 })
    const arc = layoutSunburst(deep, 1, 200).arcs[0]
    const th = (arc.a0 + arc.a1) / 2
    const r = (arc.r0 + arc.r1) / 2
    fireEvent.pointerMove(screen.getByTestId('sunburst-canvas'), { clientX: 500 + r * Math.sin(th), clientY: 200 - r * Math.cos(th) })
    const chips = Array.from(screen.getByTestId('sunburst-breadcrumb').querySelectorAll('.sb-chip')).map(c => c.textContent)
    expect(chips).toEqual(['a', 'c'])
  })

  it('reachFallsBackToTagWhenTheTagsGoAway', () => {
    const { view, props } = setup()
    const select = () => screen.getByLabelText('Colour by') as HTMLSelectElement
    fireEvent.change(select(), { target: { value: 'reach' } })
    expect(select().value).toBe('reach')
    view.rerender(<SunburstCanvas {...props} tagColors={{}} />)
    expect(select().value).toBe('tag')
    expect(screen.queryByLabelText('Target tag')).toBeNull()
  })
})
