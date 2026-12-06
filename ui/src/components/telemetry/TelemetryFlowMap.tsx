import '@xyflow/react/dist/style.css'
import {
  ReactFlow, ReactFlowProvider, Background, BackgroundVariant, Handle, Position,
  useNodesState, useEdgesState, useReactFlow, type Edge, type Node, type NodeProps,
} from '@xyflow/react'
import { useEffect, useRef } from 'react'
import {
  ParticleContext, ParticleEdge, makeParticleStore, useAnimationLoop, type ParticleStore,
  nodeBase, nodeHeader, nodeTitle, jobTypeLabel, handleStyle,
} from '../ClusterFlowMap'
import { buildFlowElements, formatRate, type TelemetryNodeData } from '../../lib/flowLayout'
import { useTelemetryFlow } from '../../hooks/useTelemetryFlow'
import { goLive, useTimeWindow } from '../../stores/timeWindow'
import { TelemetryUnavailableError } from '../../api/telemetry'
import { ErrorMessage } from '../ErrorMessage'

const KIND_LABEL = { instance: 'NODE', topic: 'TOPIC', table: 'TABLE' } as const
const PARTICLE_COLOR = 'var(--signal-live)'
const MAX_PARTICLES_PER_SECOND = 8

function TelemetryNode({ data }: NodeProps<Node<TelemetryNodeData>>) {
  return (
    <div style={{ ...nodeBase, minWidth: 180 }}>
      {data.kind !== 'instance' && <Handle type="target" position={Position.Left} style={handleStyle} />}
      <div style={nodeHeader}>
        <span style={jobTypeLabel}>{KIND_LABEL[data.kind]}</span>
        <span style={nodeTitle}>{data.label}</span>
      </div>
      {data.ratePerSec !== null && (
        <div style={{ fontSize: '0.6875rem', color: 'var(--ink-secondary)', fontFamily: 'var(--font-mono)' }}>
          {formatRate(data.ratePerSec)}/s written
        </div>
      )}
      {data.kind !== 'table' && <Handle type="source" position={Position.Right} style={handleStyle} />}
    </div>
  )
}

const nodeTypes = { telemetryNode: TelemetryNode }
const edgeTypes = { particleEdge: ParticleEdge }

const fmt = (ms: number) =>
  new Date(ms).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' })

function Inner({ store }: { store: ParticleStore }) {
  const win = useTimeWindow()
  const { graph, live, connected, error, capped, range } = useTelemetryFlow(win)
  const [nodes, setNodes, onNodesChange] = useNodesState<Node>([])
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([])
  const { fitView } = useReactFlow()
  const rates = useRef<Record<string, number>>({})
  const fitted = useRef(false)
  const rowsRef = useRef(new Map<string, number>())
  const lastLive = useRef(live)
  useAnimationLoop(store)

  useEffect(() => {
    if (lastLive.current !== live) {
      // the graph is replaced on a live/past switch: lay it out afresh
      lastLive.current = live
      rowsRef.current = new Map()
      setNodes([])
    }
    if (!live || !graph) store.clearAll()
    if (!graph) {
      setNodes([])
      setEdges([])
      rates.current = {}
      return
    }
    const el = buildFlowElements(graph, live, rowsRef.current)
    // keep dragged positions: replace only data on existing nodes
    setNodes(prev => {
      const byId = new Map(prev.map(n => [n.id, n]))
      return el.nodes.map(n => {
        const existing = byId.get(n.id)
        return existing ? { ...existing, data: n.data } : n
      })
    })
    setEdges(el.edges)
    rates.current = el.particleRates
    if (!live) el.edges.forEach(e => store.clear(e.id))
    if (!fitted.current && el.nodes.length > 0) {
      fitted.current = true
      setTimeout(() => { void fitView({ padding: 0.2, duration: 300 }) }, 50)
    }
  }, [graph, live, setNodes, setEdges, store, fitView])

  // Live particles: about one per record per second, capped per edge.
  useEffect(() => {
    if (!live) return
    const id = window.setInterval(() => {
      if (document.hidden) return
      for (const [edgeId, rate] of Object.entries(rates.current)) {
        store.spawn(edgeId, Math.min(MAX_PARTICLES_PER_SECOND, Math.max(1, Math.round(rate))), PARTICLE_COLOR)
      }
    }, 1000)
    return () => window.clearInterval(id)
  }, [live, store])

  return (
    <div style={{ position: 'relative', width: '100%', height: 560, background: 'var(--surface-raised)', borderRadius: 'var(--radius-md)', border: '1px solid var(--rule)', overflow: 'hidden' }}>
      <div style={{ position: 'absolute', top: 12, left: 16, right: 16, display: 'flex', alignItems: 'center', gap: 10, zIndex: 10 }}>
        <span style={{ fontSize: 'var(--type-micro-size)', letterSpacing: 'var(--type-micro-tracking)', textTransform: 'uppercase', fontWeight: 600, color: 'var(--ink-tertiary)' }}>
          Telemetry Flow
        </span>
        {live ? (
          <span style={{ fontSize: 'var(--type-caption-size)', color: connected ? 'var(--signal-live)' : 'var(--signal-error)' }}>
            {connected ? '● LIVE · last minute' : 'CONNECTING…'}
          </span>
        ) : (
          <span role="status" data-testid="flow-past-banner" style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)' }}>
            {capped ? 'Showing the last 24 h: ' : 'Showing '}{fmt(range.from)}–{fmt(range.to)} ·{' '}
            <button type="button" onClick={() => goLive()} style={{ background: 'none', border: 'none', color: 'var(--accent)', cursor: 'pointer', padding: 0 }}>
              back to live
            </button>
          </span>
        )}
      </div>
      {error && !(error instanceof TelemetryUnavailableError) && (
        <div style={{ position: 'absolute', top: 44, left: 16, right: 16, zIndex: 10 }}><ErrorMessage message={error.message} /></div>
      )}
      {graph && graph.nodes.length === 0 && (
        <div style={{ position: 'absolute', inset: 0, display: 'flex', alignItems: 'center', justifyContent: 'center', color: 'var(--ink-tertiary)' }}>
          No recording activity in this window.
        </div>
      )}
      <ReactFlow
        nodes={nodes} edges={edges}
        onNodesChange={onNodesChange} onEdgesChange={onEdgesChange}
        nodeTypes={nodeTypes} edgeTypes={edgeTypes}
        defaultEdgeOptions={{ zIndex: 1000 }}
        proOptions={{ hideAttribution: true }}
        colorMode="light"
        style={{ background: 'transparent' }}
        nodesDraggable nodesConnectable={false} elementsSelectable={false}
      >
        <Background variant={BackgroundVariant.Dots} gap={20} size={1} color="var(--rule)" />
      </ReactFlow>
    </div>
  )
}

/** Flow map from telemetry: live (particles) or aggregated for a past window (no particles). */
export function TelemetryFlowMap() {
  const storeRef = useRef<ParticleStore | null>(null)
  if (!storeRef.current) storeRef.current = makeParticleStore()
  return (
    <ParticleContext.Provider value={storeRef.current}>
      <ReactFlowProvider>
        <Inner store={storeRef.current} />
      </ReactFlowProvider>
    </ParticleContext.Provider>
  )
}
