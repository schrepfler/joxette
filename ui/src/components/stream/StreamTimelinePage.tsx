import { useEffect, useRef, useState } from 'react'
import { dropTargetForElements, monitorForElements } from '@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter'
import type { StreamSource } from '../../api/streamTimeline'
import { usePanelsUrlState } from '../../hooks/useStreamUrlState'
import { clearViewHistory } from '../../stores/streamViewHistory'
import { addPanel, movePanel, removePanel } from './streamPanels'
import { isLaneDrag, isLegendDrag, isSplitDrag, panelFromLane, panelFromLegend } from './streamSplit'
import { encodeSource, MAX_PANELS } from './streamUrlState'
import { StreamTimeline } from './StreamTimeline'
import { StreamWindowControls } from './StreamWindowControls'
import './stream.css'

const sourceLabel = (s: StreamSource | null) =>
  !s ? 'no source' : s.kind === 'topics' ? s.topics.join(', ') : s.kind === 'entity' ? `${s.type} / ${s.id}` : `${s.type} (all)`

/** /timeline: one shared window bar, then up to 6 stacked timelines (one by default). */
export function StreamTimelinePage() {
  const [panels, setPanels] = usePanelsUrlState()
  // Keyed by index: a move or a removal renumbers the panels, so it expands them all again.
  const [collapsed, setCollapsed] = useState<Set<number>>(() => new Set())
  useEffect(() => clearViewHistory(), [])

  // Alt-drag split or a legend entry: while one is carried out of a timeline, a drop zone below the last one opens it in a new one.
  const [dragging, setDragging] = useState(false)
  const [over, setOver] = useState(false)
  const zoneRef = useRef<HTMLDivElement>(null)
  const full = panels.length >= MAX_PANELS
  useEffect(() => monitorForElements({
    canMonitor: ({ source }) => isSplitDrag(source.data),
    onDragStart: () => setDragging(true),
    onDrop: () => { setDragging(false); setOver(false) },
  }), [])
  useEffect(() => {
    const el = zoneRef.current
    if (!el || !dragging) return
    return dropTargetForElements({
      element: el,
      canDrop: ({ source }) => isSplitDrag(source.data) && !full,
      onDragEnter: () => setOver(true),
      onDragLeave: () => setOver(false),
      onDrop: ({ source }) => {
        const d = source.data
        const next = isLaneDrag(d) ? panelFromLane(d) : isLegendDrag(d) ? panelFromLegend(d) : null
        if (next) setPanels(ps => addPanel(ps, next) ?? ps)
      },
    })
  }, [dragging, full, setPanels])
  const sources = panels.flatMap(p => (p.source ? [p.source] : []))
  const stacked = panels.length > 1
  const toggle = (i: number) => setCollapsed(c => {
    const x = new Set(c)
    if (x.has(i)) x.delete(i)
    else x.add(i)
    return x
  })
  return (
    <div className="sv-page">
      <div className="sv-page-bar" data-testid="stream-page-bar"><StreamWindowControls sources={sources} /></div>
      <div className="sv-stack">
        {panels.map((p, i) => {
          const n = i + 1
          const isCollapsed = collapsed.has(i)
          const header = stacked ? (
            <div className="sv-stack-head">
              <button type="button" aria-expanded={!isCollapsed} aria-label={`${isCollapsed ? 'Expand' : 'Collapse'} timeline ${n}`}
                onClick={() => toggle(i)}>{isCollapsed ? '▸' : '▾'}</button>
              <span className="sv-stack-title">Timeline {n} · {sourceLabel(p.source)}</span>
              <button type="button" aria-label={`Move timeline ${n} up`} disabled={i === 0}
                onClick={() => { setCollapsed(new Set()); setPanels(ps => movePanel(ps, i, -1)) }}>↑</button>
              <button type="button" aria-label={`Move timeline ${n} down`} disabled={i === panels.length - 1}
                onClick={() => { setCollapsed(new Set()); setPanels(ps => movePanel(ps, i, 1)) }}>↓</button>
              <button type="button" aria-label={`Remove timeline ${n}`}
                onClick={() => { setCollapsed(new Set()); setPanels(ps => removePanel(ps, i)) }}>×</button>
            </div>
          ) : undefined
          return (
            <section key={`${i}:${p.source ? encodeSource(p.source) : ''}`} className={`sv-stack-panel${isCollapsed ? ' collapsed' : ''}`}
              aria-label={`Timeline ${n}`} data-testid={`stream-panel-${i}`}>
              {isCollapsed ? header : (
                <StreamTimeline panel={i} initialSource={null} defaultLanesBy="topic" windowControls={false} header={header} split
                  onAddPanel={full ? null : next => setPanels(ps => addPanel(ps, next) ?? ps)} />
              )}
            </section>
          )
        })}
        {dragging && (
          <div ref={zoneRef} className={`sv-split-zone${over ? ' over' : ''}`} data-testid="stream-split-zone"
            aria-disabled={full} title={full ? `At most ${MAX_PANELS} timelines` : undefined}>
            {full ? `At most ${MAX_PANELS} timelines` : 'Drop to open in a new timeline'}
          </div>
        )}
      </div>
    </div>
  )
}
