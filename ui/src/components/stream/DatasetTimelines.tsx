import { useMemo, type ReactNode } from 'react'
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

/** Fills the viewport below the page header and tab bar; never collapses. */
export function InlineTimelineFrame({ children }: { children: ReactNode }) {
  return (
    <div data-testid="inline-timeline"
      style={{ height: 'calc(100vh - 340px)', minHeight: 480, display: 'flex', flexDirection: 'column', marginBottom: 24 }}>
      {children}
    </div>
  )
}
