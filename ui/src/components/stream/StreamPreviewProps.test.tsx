// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { StreamLanes, type GutterLane } from './StreamLanes'
import { ColourLegend, dimensionLabel } from './StreamLegend'

const dnd = vi.hoisted(() => ({ draggables: 0, targets: 0 }))
vi.mock('@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter', () => ({
  draggable: () => { dnd.draggables += 1; return () => { dnd.draggables -= 1 } },
  dropTargetForElements: () => { dnd.targets += 1; return () => { dnd.targets -= 1 } },
}))

const lane = (key: string): GutterLane => ({
  key, label: key, colour: '#3182ce', total: 3, spanMs: 60_000, pinned: false, status: null, error: false, isOther: false, otherValues: 0,
})

afterEach(() => cleanup())

describe('stream components in the preview', () => {
  it('lanes without onReorder/onColour have no drag, grip, colour button or keyboard move', () => {
    const onPin = vi.fn()
    render(
      <QueryClientProvider client={new QueryClient()}>
        <StreamLanes lanes={[lane('marketSet'), lane('(none)')]} laneHeight={36} scrollTop={0} onScroll={() => {}} palette={['#111']}
          onPin={onPin} onHide={() => {}} onRetry={() => {}} lanesBy={{ kind: 'preview', label: 'message type' }} pinned={[]} />
      </QueryClientProvider>,
    )
    expect(dnd.draggables).toBe(0)
    expect(dnd.targets).toBe(0)
    expect(screen.queryByRole('button', { name: /Choose a colour/ })).toBeNull()
    const row = screen.getByTestId('stream-lane-marketSet')
    expect(row.getAttribute('aria-label')).toBe('marketSet')
    fireEvent.keyDown(row, { key: 'ArrowDown', altKey: true })
    fireEvent.click(screen.getByRole('button', { name: 'Pin marketSet' }))
    expect(onPin).toHaveBeenCalledWith('marketSet')
  })

  it('a preview legend names its dimension and does not toggle without filters', () => {
    const onHighlight = vi.fn()
    render(<ColourLegend dimension={{ kind: 'preview', label: 'deciding matcher' }} entries={[{ value: 'marketSet', count: 3 }]}
      current={null} onHighlight={onHighlight} />)
    expect(screen.getByRole('group', { name: 'Colour legend: deciding matcher' })).toBeTruthy()
    const entry = screen.getByRole('button', { name: 'marketSet' })
    expect(entry.getAttribute('aria-pressed')).toBeNull()
    fireEvent.click(entry)
    fireEvent.pointerEnter(entry)
    expect(onHighlight).toHaveBeenCalledWith('marketSet')
    expect(dimensionLabel('topic')).toBe('topic')
  })
})
