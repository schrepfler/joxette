// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { buildTagColors } from '../sol-colors'
import { recordCanvasText, sunburstNode } from '../sol-editor/testFixtures'
import { SunburstCanvas, type SunburstCanvasProps } from './SunburstCanvas'
import { layoutSunburst } from './sunburstLayout'
import { cellRect, layoutTree } from './pathsTree'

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

describe('SunburstCanvas tree chart', () => {
  // a (tag) → c (event) → e (event); b (tag); deep: a 10-level chain under the root
  const withSuffix = () => sunburstNode({ id: 0, count: 4, children: [
    sunburstNode({ id: 1, name: 'a', kind: 'tag', count: 3, children: [
      sunburstNode({ id: 3, name: 'c', kind: 'event', count: 3, children: [sunburstNode({ id: 5, name: 'e', kind: 'event', count: 2 })] })] }),
    sunburstNode({ id: 2, name: 'b', kind: 'tag', count: 1 }),
  ] })
  const chain = (depth: number) => {
    let node = sunburstNode({ id: depth, name: `e${depth}`, kind: 'event', count: 1 })
    for (let id = depth - 1; id >= 1; id--) node = sunburstNode({ id, name: `e${id}`, kind: 'event', count: 1, children: [node] })
    return sunburstNode({ id: 0, count: 1, children: [node] })
  }
  const centreOf = (root: ReturnType<typeof tree>, focus: number, id: number) => {
    const l = layoutTree(root, focus, 1000, 400)
    const r = cellRect(l, l.arcs.find(a => a.node.id === id)!)
    return { clientX: r.x + r.w / 2, clientY: r.y + r.h / 2 }
  }

  it('theLegendShowsTheSuffixGrey', () => {
    setup({ chart: 'tree', tagColors: buildTagColors(['a', 'SUFFIX']) })
    const swatch = (name: string) => Array.from(document.querySelectorAll('.sb-legend-item'))
      .find(i => i.textContent === name)!.querySelector<HTMLElement>('.sb-swatch')!.style.background
    expect(swatch('SUFFIX')).toContain('rgb(201, 195, 188)')
  })

  it('chartGroupSwitchesBetweenTreeAndRadial', () => {
    const onChart = vi.fn()
    const { view, props } = setup({ chart: 'tree', onChart })
    const group = screen.getByRole('group', { name: 'Chart' })
    expect(within(group).getAllByRole('button').map(b => [b.textContent, b.getAttribute('aria-pressed')]))
      .toEqual([['Tree', 'true'], ['Radial', 'false']])
    expect(screen.getByTestId('paths-tree-canvas')).toBeTruthy()
    expect(screen.queryByTestId('sunburst-canvas')).toBeNull()
    fireEvent.click(within(group).getByRole('button', { name: 'Radial' }))
    expect(onChart).toHaveBeenCalledWith('radial')
    view.rerender(<SunburstCanvas {...props} chart="radial" onChart={onChart} />)
    expect(screen.getByTestId('sunburst-canvas')).toBeTruthy()
    expect(screen.queryByTestId('paths-tree-canvas')).toBeNull()
  })

  it('clickSelectsTheBarAndTheFocusColumnZoomsOut', () => {
    const { onSelect, onFocus } = setup({ chart: 'tree', root: withSuffix(), focus: 1 })
    fireEvent.click(screen.getByTestId('paths-tree-canvas'), centreOf(withSuffix(), 1, 3))
    expect(onSelect).toHaveBeenCalledWith(3)
    fireEvent.click(screen.getByTestId('paths-tree-canvas'), { clientX: 40 + 5, clientY: 100 })
    expect(onFocus).toHaveBeenCalledWith(0)
  })

  it('contextMenuOpensOnTheBar', () => {
    const { onMenu } = setup({ chart: 'tree' })
    fireEvent.contextMenu(screen.getByTestId('paths-tree-canvas'), centreOf(tree(), 0, 2))
    expect(onMenu).toHaveBeenCalledWith(2, expect.anything())
  })

  it('aScrolledTreeStillHitsTheBarUnderThePointer', () => {
    const { onSelect } = setup({ chart: 'tree', root: chain(10) })
    const scroller = screen.getByTestId('paths-tree-scroll')
    scroller.scrollLeft = 100
    const at = centreOf(chain(10), 0, 9)
    fireEvent.click(screen.getByTestId('paths-tree-canvas'), { clientX: at.clientX - 100, clientY: at.clientY })
    expect(onSelect).toHaveBeenCalledWith(9)
  })

  it('keyboardMovesAsInTheRadialChart', () => {
    setup({ chart: 'tree', root: withSuffix() })
    const first = items()[0]
    first.focus()
    fireEvent.keyDown(first, { key: 'ArrowRight' })
    expect(document.activeElement?.getAttribute('data-id')).toBe('3')
  })

  it('scrollsTheSelectedBarIntoViewInANarrowPanel', () => {
    vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockReturnValue(
      { x: 0, y: 0, left: 0, top: 0, width: 400, height: 400, right: 400, bottom: 400, toJSON: () => ({}) } as DOMRect)
    const { view, props } = setup({ chart: 'tree', root: chain(12) })
    const scroller = screen.getByTestId('paths-tree-scroll')
    expect(scroller.scrollLeft).toBe(0)
    view.rerender(<SunburstCanvas {...props} selected={12} />)
    const l = layoutTree(chain(12), 0, 400, 400 - 14)
    const r = cellRect(l, l.arcs.find(a => a.node.id === 12)!)
    expect(scroller.scrollLeft).toBe(r.x + r.w - 400)
    // a bar already in view leaves the scroll alone
    view.rerender(<SunburstCanvas {...props} selected={11} />)
    expect(scroller.scrollLeft).toBe(r.x + r.w - 400)
  })

  it('switchingToRadialRevealsASelectedNodeItCannotDraw', () => {
    const onChart = vi.fn()
    const { view, props, onFocus } = setup({ chart: 'tree', root: chain(10), selected: 10, onChart })
    expect(onFocus).not.toHaveBeenCalled()
    view.rerender(<SunburstCanvas {...props} chart="radial" />)
    expect(onFocus).toHaveBeenCalledWith(2)
  })

  it('switchingSelectsTheNearestDrawableAncestorOfANodeTooThinToDraw', () => {
    // 1 of 1000 is 0.36°, under the 0.5° both charts keep
    const root = sunburstNode({ id: 0, count: 1000, children: [
      sunburstNode({ id: 1, name: 'a', kind: 'event', count: 999, children: [
        sunburstNode({ id: 3, name: 'c', kind: 'event', count: 1 })] })] })
    const { view, props, onSelect } = setup({ chart: 'radial', root, selected: 3 })
    view.rerender(<SunburstCanvas {...props} chart="tree" />)
    expect(onSelect).toHaveBeenCalledWith(1)
  })

  it.each([['tree'], ['radial']] as const)('zoomedBelowATagEventsAreSuffixGrey in %s', (chart) => {
    setup({ chart, root: withSuffix(), focus: 3 })
    const canvas = screen.getByTestId(chart === 'tree' ? 'paths-tree-canvas' : 'sunburst-canvas')
    expect(canvas.getAttribute('data-suffix-count')).toBe('1')
  })
})

describe.each([['tree'], ['radial']] as const)('SunburstCanvas step highlight in %s', (chart) => {
  let canvas: ReturnType<typeof recordCanvasText>
  beforeEach(() => { canvas = recordCanvasText() })
  afterEach(() => canvas.restore())
  // home > A > x and A' > y
  const root = sunburstNode({ id: 0, count: 2, children: [
    sunburstNode({ id: 1, name: 'home', kind: 'event', count: 1, children: [
      sunburstNode({ id: 2, name: 'A', kind: 'tag', element: 0, count: 1, children: [
        sunburstNode({ id: 3, name: 'x', kind: 'event', count: 1 })] })] }),
    sunburstNode({ id: 4, name: 'A', kind: 'tag', element: 0, count: 1, children: [
      sunburstNode({ id: 5, name: 'y', kind: 'event', count: 1 })] }),
  ] })
  const NAMES = ['home', 'A', 'x', 'A', 'y']
  const arcs = () => canvas.texts().filter(([t]) => NAMES.includes(t))
  const lit = () => arcs().filter(([, a]) => a === 1).map(([t]) => t)

  it.each([[0, ['A', 'A']], ['prefix', ['home']], ['suffix', ['x', 'y']], [null, NAMES]] as const)(
    '%s fades the other nodes', (highlight, expected) => {
      setup({ chart, root, highlight })
      expect(arcs().map(([t]) => t)).toEqual(NAMES)
      expect(lit()).toEqual(expected)
      expect(screen.getByTestId('sunburst-root').getAttribute('data-highlight')).toBe(highlight === null ? null : String(highlight))
    })

  it('hovering shows its own path, and the highlight again afterwards', () => {
    setup({ chart, root, highlight: 'suffix' })
    let at: { clientX: number; clientY: number }
    if (chart === 'tree') {
      const l = layoutTree(root, 0, 1000, 400)
      const r = cellRect(l, l.arcs.find(a => a.node.id === 2)!)
      at = { clientX: r.x + r.w / 2, clientY: r.y + r.h / 2 }
    } else {
      const arc = layoutSunburst(root, 0, 200).arcs.find(a => a.node.id === 2)!
      const th = (arc.a0 + arc.a1) / 2, r = (arc.r0 + arc.r1) / 2
      at = { clientX: 500 + r * Math.sin(th), clientY: 200 - r * Math.cos(th) }
    }
    const el = screen.getByTestId(chart === 'tree' ? 'paths-tree-canvas' : 'sunburst-canvas')
    fireEvent.pointerMove(el, at)
    expect(lit()).toEqual(['home', 'A'])
    fireEvent.pointerLeave(el)
    expect(lit()).toEqual(['x', 'y'])
  })
})
