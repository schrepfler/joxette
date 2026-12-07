// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ValueSuggest } from './streamSuggest'
import { dropBefore, laneDragData, StreamLanes, type GutterLane, type StreamLanesProps } from './StreamLanes'
import { isLaneDrag } from './streamSplit'

// pragmatic-drag-and-drop needs real HTML5 drag events; capture its configs and drive them directly.
const dnd = vi.hoisted(() => ({
  draggables: new Map<string, { getInitialData: (a: { input: { altKey: boolean } }) => Record<string, unknown> }>(),
  targets: new Map<string, { onDrop: (a: unknown) => void; canDrop: (a: unknown) => boolean }>(),
}))
vi.mock('@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter', () => ({
  draggable: (cfg: { element: HTMLElement; getInitialData: (a: { input: { altKey: boolean } }) => Record<string, unknown> }) => {
    dnd.draggables.set(cfg.element.dataset.lane!, cfg)
    return () => dnd.draggables.delete(cfg.element.dataset.lane!)
  },
  dropTargetForElements: (cfg: { element: HTMLElement; onDrop: (a: unknown) => void; canDrop: (a: unknown) => boolean }) => {
    dnd.targets.set(cfg.element.dataset.lane!, cfg)
    return () => dnd.targets.delete(cfg.element.dataset.lane!)
  },
}))
vi.mock('@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/extract-closest-edge', () => ({
  extractClosestEdge: (data: Record<string, unknown>) => data.edge ?? null,
}))

function drop(source: string, target: string, edge: 'top' | 'bottom', altKey = false) {
  const data = dragData(source, altKey)
  if (!dnd.targets.get(target)!.canDrop({ source: { data } })) return
  act(() => dnd.targets.get(target)!.onDrop({ source: { data }, self: { data: { edge } } }))
}

const dragData = (lane: string, altKey = false) => dnd.draggables.get(lane)!.getInitialData({ input: { altKey } })

const lane = (key: string, extra: Partial<GutterLane> = {}): GutterLane => ({
  key, label: key, colour: '#3182ce', total: 120, spanMs: 60_000, pinned: false, status: null, error: false,
  isOther: false, otherValues: 0, ...extra,
})

afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
})

function setup(lanes: GutterLane[], suggestValues?: ValueSuggest, pinned: string[] = lanes.filter(l => l.pinned).map(l => l.key),
  extra: Partial<StreamLanesProps> = {}) {
  const handlers = { onScroll: vi.fn(), onColour: vi.fn(), onPin: vi.fn(), onHide: vi.fn(), onReorder: vi.fn(), onRetry: vi.fn() }
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <StreamLanes lanes={lanes} laneHeight={44} scrollTop={0} palette={['#111111', '#222222']} lanesBy="topic"
        pinned={pinned} suggestValues={suggestValues} {...handlers} {...extra} />
    </QueryClientProvider>,
  )
  return handlers
}

describe('StreamLanes (index.html 2299-2330, 2383-2438)', () => {
  it('renders a row per lane with label, rate, count and status', () => {
    setup([lane('orders', { status: 'paused' }), lane('other', { isOther: true, otherValues: 7 })])
    const row = screen.getByTestId('stream-lane-orders')
    expect(row.textContent).toContain('orders')
    expect(row.textContent).toContain('2.0/s · 120')
    expect(row.textContent).toContain('not recording')
    expect(screen.getByTestId('stream-lane-other').textContent).toContain('other (7 values)')
    expect(screen.queryByLabelText('Pin other')).toBeNull()
  })
  it('pins, hides and retries', () => {
    const h = setup([lane('a', { error: true })])
    fireEvent.click(screen.getByLabelText('Pin a'))
    fireEvent.click(screen.getByLabelText('Hide a'))
    fireEvent.click(screen.getByText('Retry'))
    expect(h.onPin).toHaveBeenCalledWith('a')
    expect(h.onHide).toHaveBeenCalledWith('a')
    expect(h.onRetry).toHaveBeenCalled()
  })
  it('picks a colour from the menu and closes it on Escape', () => {
    const h = setup([lane('a')])
    fireEvent.click(screen.getByLabelText('Choose a colour for a'))
    fireEvent.click(screen.getByLabelText('Colour 2'))
    expect(h.onColour).toHaveBeenCalledWith('a', '#222222')
    expect(screen.queryByRole('dialog')).toBeNull()
    const opener = screen.getByLabelText('Choose a colour for a')
    fireEvent.click(opener)
    expect(document.activeElement).toBe(screen.getByLabelText('Default'))   // focus moves into the menu
    fireEvent.keyDown(document.activeElement!, { key: 'Escape' })
    expect(screen.queryByRole('dialog')).toBeNull()
    expect(document.activeElement).toBe(opener)                             // and returns on close
  })
  it('reorders through pragmatic-drag-and-drop: top edge goes before the target, bottom before the next lane', () => {
    const h = setup([lane('a'), lane('b'), lane('c'), lane('other', { isOther: true, otherValues: 3 })])
    expect([...dnd.draggables.keys()].sort()).toEqual(['a', 'b', 'c'])     // the other row is not draggable
    drop('c', 'a', 'top')
    expect(h.onReorder).toHaveBeenLastCalledWith('c', 'a')
    drop('a', 'b', 'bottom')
    expect(h.onReorder).toHaveBeenLastCalledWith('a', 'c')
    drop('a', 'c', 'bottom')
    expect(h.onReorder).toHaveBeenLastCalledWith('a', null)
    h.onReorder.mockClear()
    drop('a', 'a', 'top')                     // onto itself
    drop('a', 'b', 'top')                     // a valid drop (moveLane makes it a no-op): still reported
    expect(h.onReorder).toHaveBeenCalledTimes(1)
    expect(dnd.targets.get('a')!.canDrop({ source: { data: { other: true } } })).toBe(false)
  })
  const splitOf = (panel: number): NonNullable<StreamLanesProps['split']> => ({ panel, lanesBy: 'partition', source: { kind: 'topics', topics: ['t'] } })
  it.each([
    [null, true, false],
    [splitOf(1), false, false],
    [splitOf(1), true, true],
  ] as const)('drag data with split %j and alt %s is a split: %s', (split, alt, isSplit) => {
    expect(isLaneDrag(laneDragData(split, '3', alt))).toBe(isSplit)
  })
  it('an Alt-drag carries the lane out when the gutter can split, and never reorders; a plain drag still does', () => {
    const split = splitOf(2)
    const h = setup([lane('1'), lane('2'), lane('other', { isOther: true, otherValues: 3 })], undefined, [], { split })
    expect(dragData('1', true)).toEqual({ type: 'stream-lane-split', panel: 2, lane: '1', lanesBy: 'partition', source: split.source })
    drop('1', '2', 'bottom', true)
    expect(h.onReorder).not.toHaveBeenCalled()
    drop('1', '2', 'bottom')
    expect(h.onReorder).toHaveBeenCalledWith('1', null)
  })
  it('an Alt-drag without split (topic and entity routes) stays a reorder', () => {
    const h = setup([lane('a'), lane('b')])
    drop('a', 'b', 'bottom', true)
    expect(h.onReorder).toHaveBeenCalledWith('a', null)
  })
  it('computes no-op drops', () => {
    expect(dropBefore(['a', 'b'], 'a', 'a', 'top')).toBeNull()
    expect(dropBefore(['a', 'b'], 'b', 'a', 'bottom')).toBeNull()        // a's bottom = before b = b itself
    expect(dropBefore(['a', 'b'], 'a', 'b', null)).toBeNull()
    expect(dropBefore(['a', 'b'], 'b', 'a', 'top')).toEqual({ before: 'a' })
  })
  it('pins a lane picked from the values of the lanes dimension, leaving one already pinned alone', async () => {
    const suggest = Object.assign(vi.fn(async () => [{ value: 'payments' }, { value: 'orders' }]), { scope: 's' })
    const h = setup([lane('orders', { pinned: true })], suggest, ['orders', 'audit'])
    const box = screen.getByRole('combobox', { name: 'Pin a lane' })
    fireEvent.focus(box)
    fireEvent.mouseDown(await screen.findByRole('option', { name: 'payments' }))
    expect(suggest).toHaveBeenCalledWith('topic', '', expect.any(AbortSignal))
    expect(h.onPin).toHaveBeenCalledWith('payments')
    expect((box as HTMLInputElement).value).toBe('')
    fireEvent.change(box, { target: { value: 'orders' } })
    fireEvent.keyDown(box, { key: 'Enter' })
    fireEvent.change(box, { target: { value: 'audit' } })    // pinned, but not a rendered lane: still not toggled off
    fireEvent.keyDown(box, { key: 'Enter' })
    expect(h.onPin).toHaveBeenCalledTimes(1)
  })
  it('moves a focused lane with Alt+Up and Alt+Down', () => {
    const h = setup([lane('a'), lane('b'), lane('c')])
    const b = screen.getByTestId('stream-lane-b')
    b.focus()
    fireEvent.keyDown(b, { key: 'ArrowUp', altKey: true })
    expect(h.onReorder).toHaveBeenLastCalledWith('b', 'a')
    fireEvent.keyDown(b, { key: 'ArrowDown', altKey: true })
    expect(h.onReorder).toHaveBeenLastCalledWith('b', null)
    h.onReorder.mockClear()
    fireEvent.keyDown(b, { key: 'ArrowDown' })             // without Alt: nothing
    fireEvent.keyDown(screen.getByTestId('stream-lane-a'), { key: 'ArrowUp', altKey: true })   // already first
    expect(h.onReorder).not.toHaveBeenCalled()
  })
})
