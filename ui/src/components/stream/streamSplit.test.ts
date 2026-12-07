// @vitest-environment jsdom
import { describe, expect, it } from 'vitest'
import { dropOnPanel, isLaneDrag, panelFromLane, renderLanePreview, SPLIT_DND_TYPE, type LaneDrag } from './streamSplit'
import { emptyStreamState } from './streamUrlState'
import type { StreamSource } from '../../api/streamTimeline'

const src: StreamSource = { kind: 'topics', topics: ['orders', 'payments'] }
const drag = (lanesBy: LaneDrag['lanesBy'], lane: string): LaneDrag => ({ type: SPLIT_DND_TYPE, panel: 0, lane, lanesBy, source: src })

describe('panelFromLane', () => {
  it.each([
    ['entity:fixture', '42', { source: { kind: 'entity', type: 'fixture', id: '42' }, lanesBy: 'topic', filters: [] }],
    ['topic', 'payments', { source: { kind: 'topics', topics: ['payments'] }, lanesBy: null, filters: [] }],
    ['partition', '3', { source: src, lanesBy: null, filters: [{ mode: 'dim', key: 'partition', value: '3' }] }],
    ['messageType', '(none)', { source: src, lanesBy: null, filters: [{ mode: 'dim', key: 'messageType', value: '(none)' }] }],
    ['header:__TypeId__', 'A', { source: src, lanesBy: null, filters: [{ mode: 'dim', key: 'header:__TypeId__', value: 'A' }] }],
    ['json:$.status', 'PAID', { source: src, lanesBy: null, filters: [{ mode: 'dim', key: 'json:$.status', value: 'PAID' }] }],
  ] as const)('a %s lane opens the right panel', (lanesBy, lane, expected) => {
    expect(panelFromLane(drag(lanesBy, lane))).toEqual({ ...emptyStreamState(), ...expected })
  })
})

describe('dropOnPanel', () => {
  it('pins on a panel with the same lanes, else adds a dim chip, never twice', () => {
    const t = { ...emptyStreamState(), source: src }
    const pinned = dropOnPanel(t, 'partition', drag('partition', '3'))
    expect(pinned.pinned).toEqual(['3'])
    expect(dropOnPanel(pinned, 'partition', drag('partition', '3'))).toBe(pinned)
    const chipped = dropOnPanel(t, 'topic', drag('partition', '3'))
    expect(chipped.filters).toEqual([{ mode: 'dim', key: 'partition', value: '3' }])
    expect(dropOnPanel(chipped, 'topic', drag('partition', '3'))).toBe(chipped)
  })
})

it('recognises split drag data only', () => {
  expect(isLaneDrag({ ...drag('topic', 'a') })).toBe(true)
  expect(isLaneDrag({ 'joxette:stream-lane': true, lane: 'a' })).toBe(false)
})

describe('renderLanePreview', () => {
  it('shows the label and swatch, and the strip when there is a snapshot', () => {
    const withStrip = document.createElement('div')
    renderLanePreview(withStrip, { label: 'orders', colour: 'rgb(1, 2, 3)' }, document.createElement('canvas'))
    const box = withStrip.querySelector<HTMLElement>('.sv-drag-preview')!
    expect(box.dataset.testid).toBe('stream-drag-preview')
    expect(box.textContent).toBe('orders')
    expect(box.querySelector<HTMLElement>('.sv-swatch')!.style.background).toBe('rgb(1, 2, 3)')
    expect(box.querySelector('canvas.sv-drag-preview-strip')).not.toBeNull()

    const bare = document.createElement('div')
    renderLanePreview(bare, { label: 'orders', colour: 'red' }, null)
    expect(bare.querySelector('canvas')).toBeNull()
    expect(bare.textContent).toBe('orders')
  })
})
