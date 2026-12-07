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
    ['partition', '3', { source: src, lanesBy: 'partition', pinned: ['3'], filters: [{ mode: 'dim', key: 'partition', value: '3' }] }],
    ['messageType', '(none)', { source: src, lanesBy: 'messageType', pinned: ['(none)'], filters: [{ mode: 'dim', key: 'messageType', value: '(none)' }] }],
    ['header:__TypeId__', 'A', { source: src, lanesBy: 'header:__TypeId__', pinned: ['A'], filters: [{ mode: 'dim', key: 'header:__TypeId__', value: 'A' }] }],
    ['json:$.status', 'PAID', { source: src, lanesBy: 'json:$.status', pinned: ['PAID'], filters: [{ mode: 'dim', key: 'json:$.status', value: 'PAID' }] }],
    // The entity dimension's (none) lane is no entity: same source, dimmed to that lane.
    ['entity:fixture', '(none)', { source: src, lanesBy: 'entity:fixture', pinned: ['(none)'], filters: [{ mode: 'dim', key: 'entity:fixture', value: '(none)' }] }],
  ] as const)('a %s lane opens the right panel', (lanesBy, lane, expected) => {
    expect(panelFromLane(drag(lanesBy, lane))).toEqual({ ...emptyStreamState(), ...expected })
  })

  it.each([
    ['entity', { kind: 'entity', type: 'order', id: 'o-1' }],
    ['entityType', { kind: 'entityType', type: 'order' }],
  ] as const)('a topic lane of an %s source keeps the source, pinned and dimmed to the topic', (_, source) => {
    const d: LaneDrag = { type: SPLIT_DND_TYPE, panel: 0, lane: 'orders', lanesBy: 'topic', source }
    expect(panelFromLane(d)).toEqual({
      ...emptyStreamState(), source, lanesBy: 'topic', pinned: ['orders'], filters: [{ mode: 'dim', key: 'topic', value: 'orders' }],
    })
  })

  it('an entity lane of an entity type timeline opens that entity', () => {
    const d: LaneDrag = { type: SPLIT_DND_TYPE, panel: 0, lane: 'o-1', lanesBy: 'entity:order', source: { kind: 'entityType', type: 'order' } }
    expect(panelFromLane(d)).toEqual({ ...emptyStreamState(), source: { kind: 'entity', type: 'order', id: 'o-1' }, lanesBy: 'topic' })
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
  it('pinning a lane the target has hidden also unhides it', () => {
    const t = { ...emptyStreamState(), source: src, hidden: ['3', '4'] }
    const out = dropOnPanel(t, 'partition', drag('partition', '3'))
    expect(out.pinned).toEqual(['3'])
    expect(out.hidden).toEqual(['4'])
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
