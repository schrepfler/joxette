import { describe, expect, it } from 'vitest'
import { sunburstNode as n } from '../sol-editor/testFixtures'
import { SOL_NEUTRAL, SOL_SUFFIX_GREY } from '../sol-colors'
import { colourIndex } from './streamDraw'
import {
  CENTRE_FRACTION, MAX_RINGS, afterTag, arcFill, inkFor, radialLabelRoom, findPath, hitArc, layoutSunburst, moveArc, nodeLabel, nodesOfStep, revealNode,
} from './sunburstLayout'

const tree = () => n({
  id: 0, count: 4, children: [
    n({ id: 1, name: 'a', kind: 'event', count: 3, children: [
      n({ id: 3, name: 'c', kind: 'tag', count: 2 }),
      n({ id: 4, name: 'd', kind: 'gap', count: 1 }),
    ] }),
    n({ id: 2, name: 'b', kind: 'event', count: 1 }),
  ],
})
const arcOf = (l: ReturnType<typeof layoutSunburst>, id: number) => l.arcs.find(a => a.node.id === id)!

describe('nodesOfStep', () => {
  // root > home > A > gap > x > B; root > A > y
  const steps = n({ id: 0, count: 3, children: [
    n({ id: 1, name: 'home', kind: 'event', count: 2, children: [
      n({ id: 2, name: 'A', kind: 'tag', element: 0, count: 2, children: [
        n({ id: 3, name: '⋯', kind: 'gap', element: 1, count: 2, children: [
          n({ id: 4, name: 'B', kind: 'tag', element: 2, count: 2, children: [n({ id: 5, name: 'x', kind: 'event', count: 1 })] })] })] })] }),
    n({ id: 6, name: 'A', kind: 'tag', element: 0, count: 1, children: [
      n({ id: 7, name: 'y', kind: 'event', count: 1, children: [n({ id: 8, name: 'z', kind: 'event', count: 1 })] })] }),
  ] })

  it.each([
    [0, [2, 6]], [1, [3]], [2, [4]], [9, []], ['prefix', [1]], ['suffix', [5, 7, 8]],
  ] as const)('%s → %j', (step, ids) => {
    expect([...nodesOfStep(steps, step)].sort((a, b) => a - b)).toEqual(ids)
  })

  it('a removed record inside the match is no suffix', () => {
    // recorded: search > ⋯ > noise > paid > after, and search > ⋯ > noise > left (no match step below)
    const recorded = n({ id: 0, count: 2, children: [
      n({ id: 1, name: 'search', kind: 'tag', element: 0, count: 2, children: [
        n({ id: 2, name: '⋯', kind: 'gap', element: 1, count: 2, children: [
          n({ id: 3, name: 'noise', kind: 'event', count: 1, children: [
            n({ id: 4, name: 'paid', kind: 'tag', element: 2, count: 1, children: [n({ id: 5, name: 'after', kind: 'event', count: 1 })] })] }),
          n({ id: 6, name: 'left', kind: 'event', count: 1 })] })] })] })
    expect([...nodesOfStep(recorded, 'suffix')].sort((a, b) => a - b)).toEqual([5, 6])
    expect([...nodesOfStep(recorded, 'prefix')]).toEqual([])
  })
})

describe('sunburstLayout', () => {
  it('childSpansFollowCounts', () => {
    const l = layoutSunburst(tree(), 0, 100)
    expect(arcOf(l, 1).a0).toBeCloseTo(0)
    expect(arcOf(l, 1).a1).toBeCloseTo(1.5 * Math.PI)
    expect(arcOf(l, 2).a0).toBeCloseTo(1.5 * Math.PI)
    expect(arcOf(l, 2).a1).toBeCloseTo(2 * Math.PI)
    expect(l.arcs.map(a => a.node.id)).toEqual([1, 3, 4, 2])
  })

  it('endedSequencesLeaveEmptyAngle', () => {
    const root = n({ id: 0, count: 4, children: [n({ id: 1, name: 'a', kind: 'event', count: 4, children: [n({ id: 2, name: 'c', kind: 'event', count: 2 })] })] })
    const l = layoutSunburst(root, 0, 100)
    expect(arcOf(l, 2).a1 - arcOf(l, 2).a0).toBeCloseTo(Math.PI)
  })

  it('focusRerootsAtTheNode', () => {
    const l = layoutSunburst(tree(), 1, 100)
    expect(l.centre.id).toBe(1)
    expect(arcOf(l, 3).a0).toBeCloseTo(0)
    expect(arcOf(l, 4).a1).toBeCloseTo(2 * Math.PI)
    expect(arcOf(l, 3).path.map(p => p.id)).toEqual([3])
  })

  it('tinyArcsAreDropped', () => {
    const root = n({ id: 0, count: 10000, children: [
      n({ id: 1, name: 'big', kind: 'event', count: 9999 }),
      n({ id: 2, name: 'tiny', kind: 'event', count: 1, children: [n({ id: 3, name: 'k', kind: 'event', count: 1 })] }),
    ] })
    const ids = layoutSunburst(root, 0, 100).arcs.map(a => a.node.id)
    expect(ids).toEqual([1])
  })

  it('hitArcFindsByAngleAndRadius', () => {
    const l = layoutSunburst(tree(), 0, 100)
    const r = 100 * (CENTRE_FRACTION + 1) / 2 * 0.9
    const hit = hitArc(l, r * Math.sin(Math.PI / 4), -r * Math.cos(Math.PI / 4))
    expect(hit).not.toBeNull()
    expect((hit as { node: { id: number } }).node.id).toBe(1)
    expect(hitArc(l, 1, 1)).toBe('centre')
    expect(hitArc(l, 200, 0)).toBeNull()
  })

  it('hitArcCountsTheOuterEdgeAsTheOutermostRing', () => {
    const l = layoutSunburst(tree(), 0, 100)
    // straight up (angle 0) at r = radius: inside a's subtree ring 2, child c
    const hit = hitArc(l, 0, -100)
    expect(hit).not.toBeNull()
    expect((hit as { node: { id: number } }).node.id).toBe(3)
  })

  it('ringWidthFollowsTheDeepestDrawnArc', () => {
    // tiny's subtree is 3 deep but too thin to draw: only big's one ring is drawn, so it fills the radius.
    const root = n({ id: 0, count: 10000, children: [
      n({ id: 1, name: 'big', kind: 'event', count: 9999 }),
      n({ id: 2, name: 'tiny', kind: 'event', count: 1, children: [
        n({ id: 3, name: 'k', kind: 'event', count: 1, children: [n({ id: 4, name: 'm', kind: 'event', count: 1 })] })] }),
    ] })
    const l = layoutSunburst(root, 0, 100)
    expect(l.arcs.map(a => a.node.id)).toEqual([1])
    expect(arcOf(l, 1).r0).toBeCloseTo(CENTRE_FRACTION * 100)
    expect(arcOf(l, 1).r1).toBeCloseTo(100)
  })

  it('fillModes', () => {
    const l = layoutSunburst(tree(), 0, 100)
    const colors = { c: { strong: 'rgb(17, 34, 51)', wash: 'rgb(255, 255, 255)' } }
    const palette = ['p0', 'p1', 'p2']
    expect(arcFill(arcOf(l, 3), 'tag', colors, palette, null)).toBe('rgb(17, 34, 51)')
    expect(arcFill(arcOf(l, 4), 'tag', colors, palette, null)).toBe(SOL_NEUTRAL.wash)
    expect(arcFill(arcOf(l, 1), 'tag', colors, palette, null)).toBe(SOL_NEUTRAL.strong)
    expect(arcFill(arcOf(l, 1), 'event', colors, palette, null)).toBe(palette[colourIndex('a', 3)])
    const full = n({ id: 9, name: 'x', kind: 'event', count: 2, reaches: { c: 2 } })
    const arc = { ...arcOf(l, 1), node: full }
    expect(arcFill(arc, 'reach', colors, palette, 'c')).toBe('rgb(17, 34, 51)')
    expect(arcFill(arcOf(l, 3), 'reach', colors, palette, null)).toBe('rgb(17, 34, 51)')
    const missing = arcFill(arc, 'reach', colors, palette, 'zz')
    expect(missing).toMatch(/^rgb/)
  })

  it.each([
    [1, 'ArrowRight', 3], [3, 'ArrowLeft', 1], [1, 'ArrowDown', 2], [2, 'ArrowUp', 1],
    [1, 'ArrowLeft', 0], [3, 'ArrowDown', 4], [4, 'ArrowDown', 4], [2, 'ArrowRight', 2],
    [4, 'Home', 1], [1, 'End', 2],
  ] as const)('keyboardMoves %i %s -> %i', (from, key, to) => {
    expect(moveArc(layoutSunburst(tree(), 0, 100), from, key)).toBe(to)
  })

  it('emptyTree', () => {
    const l = layoutSunburst(n({ count: 0 }), 0, 100)
    expect(l.arcs).toEqual([])
  })

  it('findPath', () => {
    expect(findPath(tree(), 0)).toEqual([])
    expect(findPath(tree(), 3)!.map(p => p.id)).toEqual([1, 3])
    expect(findPath(tree(), 99)).toBeNull()
  })

  it.each([
    [n({ name: 'home_page', count: 45 }), 161, 'home_page · 45 sequences · 28%'],
    [n({ name: 'b', count: 1 }), 4, 'b · 1 sequence · 25%'],
    [n({ name: 'z', count: 0 }), 0, 'z · 0 sequences · 0%'],
  ])('nodeLabel %#', (node, total, label) => {
    expect(nodeLabel(node, total)).toBe(label)
  })
})

/** A chain root(0) > 1 > 2 > … > depth, each count 1. */
const chain = (depth: number) => {
  let node = n({ id: depth, name: `e${depth}`, kind: 'event', count: 1 })
  for (let id = depth - 1; id >= 1; id--) node = n({ id, name: `e${id}`, kind: 'event', count: 1, children: [node] })
  return n({ id: 0, count: 1, children: [node] })
}
const drawn = (root: ReturnType<typeof n>, focus: number, id: number) =>
  layoutSunburst(root, focus, 100).arcs.some((a) => a.node.id === id)

describe('revealNode', () => {
  it('keepsTheFocusWhenTheNodeIsDrawn', () => {
    expect(revealNode(tree(), 3, 0)).toEqual({ focus: 0, node: 3 })
  })

  it('zoomsToTheAncestorMaxRingsAboveADeepNode', () => {
    const root = chain(10)
    expect(drawn(root, 0, 10)).toBe(false)
    const r = revealNode(root, 10, 0)
    expect(r).toEqual({ focus: 10 - MAX_RINGS, node: 10 })
    expect(drawn(root, r.focus, 10)).toBe(true)
  })

  it('leavesAZoomIntoAnotherBranch', () => {
    expect(revealNode(tree(), 2, 1)).toEqual({ focus: 0, node: 2 })
  })

  it('zoomsTowardTheParentUntilASliverIsDrawn', () => {
    // 1 of 1000 sequences: 0.36° at the root, under MIN_ARC_RAD; its child fills the circle around it.
    const root = n({ id: 0, count: 1000, children: [
      n({ id: 1, name: 'big', kind: 'event', count: 999 }),
      n({ id: 2, name: 'thin', kind: 'event', count: 1, children: [n({ id: 3, name: 'leaf', kind: 'tag', count: 1 })] }),
    ] })
    expect(drawn(root, 0, 3)).toBe(false)
    const r = revealNode(root, 3, 0)
    expect(r).toEqual({ focus: 2, node: 3 })
    expect(drawn(root, r.focus, 3)).toBe(true)
  })

  it('fallsBackToTheParentWhenEvenItsParentCannotDrawIt', () => {
    // 1 of 1000 under its parent: a sliver even with the focus on the parent.
    const root = n({ id: 0, count: 1000, children: [
      n({ id: 1, name: 'p', kind: 'event', count: 1000, children: [
        n({ id: 2, name: 'big', kind: 'event', count: 999 }),
        n({ id: 3, name: 'thin', kind: 'event', count: 1 }),
      ] }),
    ] })
    expect(revealNode(root, 3, 0)).toEqual({ focus: 0, node: 1 })
  })

  it('givesNoNodeForASliverUnderTheRoot', () => {
    const root = n({ id: 0, count: 1000, children: [
      n({ id: 1, name: 'big', kind: 'event', count: 999 }), n({ id: 2, name: 'thin', kind: 'event', count: 1 }),
    ] })
    expect(revealNode(root, 2, 0)).toEqual({ focus: 0, node: null })
    expect(revealNode(root, 99, 0)).toEqual({ focus: 0, node: null })
  })
})

describe('prefix and suffix greys', () => {
  // a (event) → c (tag) → e (event): a is prefix, e is suffix
  const root = () => n({ id: 0, count: 2, children: [n({ id: 1, name: 'a', kind: 'event', count: 2, children: [
    n({ id: 3, name: 'c', kind: 'tag', count: 2, children: [n({ id: 5, name: 'e', kind: 'event', count: 2 })] })] })] })
  const arcIn = (focus: number, id: number) => layoutSunburst(root(), focus, 100).arcs.find(a => a.node.id === id)!
  const colors = { c: { strong: 'rgb(1, 2, 3)', wash: 'rgb(4, 5, 6)' } }

  it('aSuffixEventIsLighterThanAPrefixEvent', () => {
    expect(SOL_SUFFIX_GREY).toBe('#c9c3bc')
    expect(arcFill(arcIn(0, 1), 'tag', colors, ['p'], null)).toBe(SOL_NEUTRAL.strong)
    expect(arcFill(arcIn(0, 5), 'tag', colors, ['p'], null)).toBe(SOL_SUFFIX_GREY)
  })

  it('aTagAboveTheZoomFocusStillMakesASuffix', () => {
    expect(afterTag(root(), 0)).toBe(false)
    expect(afterTag(root(), 1)).toBe(false)
    expect(afterTag(root(), 3)).toBe(true)
    expect(afterTag(root(), 5)).toBe(true)
    expect(arcFill(arcIn(3, 5), 'tag', colors, ['p'], null)).toBe(SOL_NEUTRAL.strong)
    expect(arcFill(arcIn(3, 5), 'tag', colors, ['p'], null, true)).toBe(SOL_SUFFIX_GREY)
  })

  it('eventAndReachModesIgnoreTheGreys', () => {
    expect(arcFill(arcIn(0, 5), 'event', colors, ['p'], null)).toBe('p')
  })
})

describe('revealNode with a depth limit', () => {
  it('keepsTheFocusWhenTheTreeDrawsTwelveLevels', () => {
    expect(revealNode(chain(10), 10, 0, 12)).toEqual({ focus: 0, node: 10 })
    expect(revealNode(chain(10), 10, 0)).toEqual({ focus: 10 - MAX_RINGS, node: 10 })
  })
})

describe('radialLabelRoom', () => {
  const arc = (a0: number, a1: number, r0 = 40, r1 = 80) => ({ node: n({ id: 1 }), path: [], depth: 1, a0, a1, r0, r1 })
  it('at the side of the circle horizontal text crosses the ring, so the ring width bounds it', () => {
    // centred at 90°: the text runs radially
    expect(radialLabelRoom(arc(Math.PI / 4, 3 * Math.PI / 4))).toBeCloseTo(40 * 0.9)
  })
  it('at the top the text runs along the arc, so the chord at mid-radius bounds it', () => {
    const a = arc(-0.2, 0.2)
    expect(radialLabelRoom(a)).toBeCloseTo(0.4 * 60 * 0.9)
  })
  it('a thin ring has no room', () => {
    expect(radialLabelRoom(arc(0, Math.PI, 40, 50))).toBe(0)
  })
})

describe('inkFor', () => {
  it.each([
    ['#c9c3bc', 'dark'], ['#ece9e5', 'dark'], ['#9a938b', 'dark'], ['rgb(17, 34, 51)', 'light'], ['#3b6ea8', 'light'],
    ['#c0504d', 'light'],
  ] as const)('%s takes %s ink', (fill, ink) => {
    expect(inkFor(fill, 'fallback')).toBe(ink === 'dark' ? '#1c1917' : '#ffffff')
  })
  it('an unparseable fill keeps the fallback', () => {
    expect(inkFor('var(--x)', 'fallback')).toBe('fallback')
  })
})
