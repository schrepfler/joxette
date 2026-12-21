import { describe, expect, it } from 'vitest'
import { sunburstNode as n } from '../sol-editor/testFixtures'
import { layoutSunburst } from './sunburstLayout'
import { AXIS_H, AXIS_W, MAX_COLUMNS, cellRect, fitLabel, hitCell, layoutTree } from './pathsTree'

const tree = () => n({
  id: 0, count: 4, children: [
    n({ id: 1, name: 'a', kind: 'event', count: 3, children: [
      n({ id: 3, name: 'c', kind: 'tag', count: 2 }),
      n({ id: 4, name: 'd', kind: 'gap', count: 1 }),
    ] }),
    n({ id: 2, name: 'b', kind: 'event', count: 1 }),
  ],
})
const chain = (depth: number) => {
  let node = n({ id: depth, name: `e${depth}`, kind: 'event', count: 1 })
  for (let id = depth - 1; id >= 1; id--) node = n({ id, name: `e${id}`, kind: 'event', count: 1, children: [node] })
  return n({ id: 0, count: 1, children: [node] })
}

describe('layoutTree', () => {
  it('barsFollowCountsInColumnsByDepth', () => {
    const l = layoutTree(tree(), 0, 400, 218)
    const arc = (id: number) => l.arcs.find(a => a.node.id === id)!
    expect(l.columns).toBe(2)
    expect(l.colW).toBe(Math.max(72, Math.floor((400 - AXIS_W) / 3)))
    expect(l.width).toBe(AXIS_W + 3 * l.colW)
    expect(cellRect(l, arc(1))).toEqual({ x: AXIS_W + l.colW, y: AXIS_H, w: l.colW - 1, h: 149 })
    expect(cellRect(l, arc(2))).toMatchObject({ y: 168, h: 49 })
    expect(cellRect(l, arc(3))).toMatchObject({ x: AXIS_W + 2 * l.colW, y: AXIS_H })
  })

  it('narrowPanelsKeepTheMinimumColumnWidth', () => {
    const l = layoutTree(chain(10), 0, 300, 218)
    expect(l.colW).toBe(72)
    expect(l.width).toBe(AXIS_W + 11 * 72)
  })

  it('drawsTwelveLevelsWhereTheRadialChartDrawsEight', () => {
    expect(MAX_COLUMNS).toBe(12)
    expect(layoutTree(chain(10), 0, 800, 218).arcs.some(a => a.node.id === 10)).toBe(true)
    expect(layoutSunburst(chain(10), 0, 100).arcs.some(a => a.node.id === 10)).toBe(false)
  })

  it('drawsExactlyWhatTheRadialChartDraws', () => {
    // 1 of 600 is 0.6°: kept by both (painted at least 1 px tall); 1 of 1000 is 0.36°: dropped by both
    const root = (total: number) => n({ id: 0, count: total, children: [
      n({ id: 1, name: 'a', kind: 'event', count: total - 1 }), n({ id: 2, name: 'b', kind: 'event', count: 1 })] })
    for (const [total, kept] of [[600, true], [1000, false]] as const) {
      expect(layoutSunburst(root(total), 0, 100).arcs.some(a => a.node.id === 2)).toBe(kept)
      expect(layoutTree(root(total), 0, 400, 218).arcs.some(a => a.node.id === 2)).toBe(kept)
    }
  })

  it('hitCellFindsBarsAndTheFocusColumn', () => {
    const l = layoutTree(tree(), 0, 400, 218)
    expect((hitCell(l, AXIS_W + l.colW + 10, 30) as { node: { id: number } }).node.id).toBe(1)
    expect((hitCell(l, AXIS_W + l.colW + 10, 200) as { node: { id: number } }).node.id).toBe(2)
    expect(hitCell(l, AXIS_W + 10, 30)).toBe('centre')
    expect(hitCell(l, AXIS_W + l.colW + 10, 5)).toBeNull()
    expect(hitCell(l, l.width + 1, 30)).toBeNull()
    expect(hitCell(l, 10, 30)).toBeNull()
  })
})

describe('fitLabel', () => {
  const measure = (s: string) => s.length * 10
  it.each([
    ['abc', 50, 'abc'],
    ['abcdefghij', 100, 'abcdefghij'],
    ['abcdefghij', 50, 'abcd…'],
    ['abcdefghij', 39, null],
  ] as const)('%s in %i px → %s', (text, w, expected) => {
    expect(fitLabel(text, w, measure)).toBe(expected)
  })
})
