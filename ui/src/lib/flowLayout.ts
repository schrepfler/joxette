import type { Edge, Node } from '@xyflow/react'
import type { FlowGraph, FlowNodeKind } from '../api/telemetry'
import type { ParticleEdgeData } from '../components/ClusterFlowMap'

export const COLUMN_X: Record<FlowNodeKind, number> = { instance: 0, topic: 320, table: 640 }
export const ROW_GAP = 90

export interface TelemetryNodeData extends Record<string, unknown> {
  kind: FlowNodeKind
  label: string
  ratePerSec: number | null
}

export interface FlowElements {
  nodes: Node<TelemetryNodeData>[]
  edges: Edge<ParticleEdgeData>[]
  /** edge id → records/s, for particles; empty unless live. */
  particleRates: Record<string, number>
}

export function formatRate(r: number): string {
  if (r >= 1000) return `${(r / 1000).toFixed(1)}k`
  if (r >= 10) return Math.round(r).toString()
  return r.toFixed(1)
}

/** Sum of instance→topic write rates per topic node id. */
function topicRates(graph: FlowGraph): Map<string, number> {
  const rates = new Map<string, number>()
  for (const e of graph.edges) {
    if (e.recordsPerSec !== null && e.target.startsWith('topic:')) {
      rates.set(e.target, (rates.get(e.target) ?? 0) + e.recordsPerSec)
    }
  }
  return rates
}

/** instance → topic → table columns; topic→table edges borrow their topic's rate. */
export function buildFlowElements(graph: FlowGraph, live: boolean, rows?: Map<string, number>): FlowElements {
  const rates = topicRates(graph)
  const row: Record<FlowNodeKind, number> = { instance: 0, topic: 0, table: 0 }
  // With a persisted `rows` map, a node keeps its row once seen and a new node appends to its
  // column, so a late arrival never lands on an existing node.
  const next: Record<FlowNodeKind, number> = { instance: 0, topic: 0, table: 0 }
  if (rows) {
    for (const n of graph.nodes) {
      const r = rows.get(n.id)
      if (r !== undefined) next[n.kind] = Math.max(next[n.kind], r + 1)
    }
  }
  const rowOf = (n: { id: string; kind: FlowNodeKind }): number => {
    if (!rows) return row[n.kind]++
    let r = rows.get(n.id)
    if (r === undefined) { r = next[n.kind]++; rows.set(n.id, r) }
    return r
  }
  const nodes = [...graph.nodes]
    .sort((a, b) => a.label.localeCompare(b.label))
    .map(n => ({
      id: n.id,
      type: 'telemetryNode',
      position: { x: COLUMN_X[n.kind], y: rowOf(n) * ROW_GAP },
      data: { kind: n.kind, label: n.label, ratePerSec: n.kind === 'topic' ? rates.get(n.id) ?? null : null },
    }))
  const particleRates: Record<string, number> = {}
  const edges = graph.edges.map(e => {
    const rate = e.recordsPerSec ?? rates.get(e.source) ?? 0
    if (live && rate > 0) particleRates[e.id] = rate
    return {
      id: e.id,
      source: e.source,
      target: e.target,
      type: 'particleEdge',
      data: {
        active: rate > 0,
        rateLabel: e.recordsPerSec !== null && e.recordsPerSec > 0 ? `${formatRate(e.recordsPerSec)}/s` : undefined,
        dashed: e.recordsPerSec === null,
      },
    }
  })
  return { nodes, edges, particleRates }
}
