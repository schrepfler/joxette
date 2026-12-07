import { useLayoutEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import type { StreamSource } from '../../api/streamTimeline'
import { DatasetSummaryPanel } from '../DatasetSummaryPanel'
import { StreamTimeline } from './StreamTimeline'

/** The timeline of one entity, as the full-page route and the entity page's Timeline tab both show it. */
export function EntityTimeline({ entityType, entityId }: { entityType: string; entityId: string }) {
  const source = useMemo<StreamSource>(() => ({ kind: 'entity', type: entityType, id: entityId }), [entityType, entityId])
  return (
    <StreamTimeline
      initialSource={source}
      defaultLanesBy="topic"
      lockSource
      summary={ctx => (
        <DatasetSummaryPanel kind="entity" entityType={entityType} entityId={entityId} from={ctx.from} to={ctx.to}
          selected={ctx.selected} onSelect={ctx.onSelect} />
      )}
    />
  )
}

/** The timeline of one topic, as the full-page route and the topic page's Timeline tab both show it. */
export function TopicTimeline({ topic }: { topic: string }) {
  const source = useMemo<StreamSource>(() => ({ kind: 'topics', topics: [topic] }), [topic])
  return (
    <StreamTimeline
      initialSource={source}
      defaultLanesBy="partition"
      lockSource
      summary={ctx => (
        <DatasetSummaryPanel kind="topic" topic={topic} from={ctx.from} to={ctx.to}
          selected={ctx.selected} onSelect={ctx.onSelect} />
      )}
    />
  )
}

export const INLINE_TIMELINE_MIN_HEIGHT = 480
const INLINE_TIMELINE_BOTTOM_GAP = 16

/** Fills the viewport from where the frame actually starts down to the window's bottom edge; never below the minimum. */
export function InlineTimelineFrame({ children }: { children: ReactNode }) {
  const ref = useRef<HTMLDivElement>(null)
  const [height, setHeight] = useState(INLINE_TIMELINE_MIN_HEIGHT)
  useLayoutEffect(() => {
    const measure = () => {
      const top = ref.current?.getBoundingClientRect().top ?? 0
      setHeight(Math.max(INLINE_TIMELINE_MIN_HEIGHT, Math.round(window.innerHeight - top - INLINE_TIMELINE_BOTTOM_GAP)))
    }
    measure()
    window.addEventListener('resize', measure)
    return () => window.removeEventListener('resize', measure)
  }, [])
  return (
    <div ref={ref} data-testid="inline-timeline" style={{ height, display: 'flex', flexDirection: 'column' }}>
      {children}
    </div>
  )
}
