import { describe, it, expect } from 'vitest'
import { buildFlowElements, COLUMN_X, ROW_GAP, formatRate } from './flowLayout'
import type { FlowGraph } from '../api/telemetry'

const graph: FlowGraph = {
  from: '', to: '',
  nodes: [
    { id: 'instance:h:1', kind: 'instance', label: 'h:1' },
    { id: 'table:entity_order', kind: 'table', label: 'entity_order' },
    { id: 'table:general_orders', kind: 'table', label: 'general_orders' },
    { id: 'topic:audit', kind: 'topic', label: 'audit' },
    { id: 'topic:orders', kind: 'topic', label: 'orders' },
  ],
  edges: [
    { id: 'instance:h:1->topic:audit', source: 'instance:h:1', target: 'topic:audit', recordsPerSec: 0 },
    { id: 'instance:h:1->topic:orders', source: 'instance:h:1', target: 'topic:orders', recordsPerSec: 12.5 },
    { id: 'topic:orders->table:entity_order', source: 'topic:orders', target: 'table:entity_order', recordsPerSec: null },
    { id: 'topic:orders->table:general_orders', source: 'topic:orders', target: 'table:general_orders', recordsPerSec: null },
  ],
}

describe('buildFlowElements', () => {
  it('lays nodes out in instance, topic and table columns', () => {
    const { nodes } = buildFlowElements(graph, true)
    const pos = Object.fromEntries(nodes.map(n => [n.id, n.position]))
    expect(pos['instance:h:1']).toEqual({ x: COLUMN_X.instance, y: 0 })
    expect(pos['topic:audit']).toEqual({ x: COLUMN_X.topic, y: 0 })
    expect(pos['topic:orders']).toEqual({ x: COLUMN_X.topic, y: ROW_GAP })
    expect(pos['table:general_orders']).toEqual({ x: COLUMN_X.table, y: ROW_GAP })
    expect(nodes.find(n => n.id === 'topic:orders')!.data.ratePerSec).toBe(12.5)
  })

  it('labels rate edges, dashes structural ones and activates them from the topic rate', () => {
    const { edges } = buildFlowElements(graph, true)
    const byId = Object.fromEntries(edges.map(e => [e.id, e.data]))
    expect(byId['instance:h:1->topic:orders']).toEqual({ active: true, rateLabel: '13/s', dashed: false })
    expect(byId['instance:h:1->topic:audit']).toMatchObject({ active: false })
    expect(byId['topic:orders->table:general_orders']).toEqual({ active: true, rateLabel: undefined, dashed: true })
  })

  it('spawns particles only in live mode', () => {
    expect(buildFlowElements(graph, true).particleRates).toEqual({
      'instance:h:1->topic:orders': 12.5,
      'topic:orders->table:entity_order': 12.5,
      'topic:orders->table:general_orders': 12.5,
    })
    expect(buildFlowElements(graph, false).particleRates).toEqual({})
  })

  it.each([[0.25, '0.3'], [12.5, '13'], [1500, '1.5k']])('formats %d as %s', (r, s) => expect(formatRate(r)).toBe(s))

  it('appends new nodes below existing ones when rows persist', () => {
    const rows = new Map<string, number>()
    buildFlowElements(graph, true, rows)
    const later: FlowGraph = { ...graph, nodes: [...graph.nodes, { id: 'topic:a-new', kind: 'topic', label: 'a-new' }] }
    const { nodes } = buildFlowElements(later, true, rows)
    const pos = Object.fromEntries(nodes.map(n => [n.id, n.position]))
    expect(pos['topic:audit'].y).toBe(0)
    expect(pos['topic:orders'].y).toBe(ROW_GAP)
    for (const x of Object.values(COLUMN_X)) {
      const ys = nodes.filter(n => n.position.x === x).map(n => n.position.y)
      expect(new Set(ys).size).toBe(ys.length)
    }
    expect(pos['topic:a-new'].y).toBe(2 * ROW_GAP)
  })
})
