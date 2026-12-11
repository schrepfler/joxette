import { Link } from '@tanstack/react-router'
import { useIndexReads } from '../stream/matcherLabels'
import { applyPanelsToSearch, emptyStreamState } from '../stream/streamUrlState'

/** The `/timeline` search that opens one topic with its lanes by the entity type's matcher (`lanesBy=matcher:<type>`). */
export function timelineByMatcherSearch(topic: string, type: string): Record<string, string> {
  const search = applyPanelsToSearch('', [{ ...emptyStreamState(), source: { kind: 'topics', topics: [topic] }, lanesBy: `matcher:${type}` }])
  return Object.fromEntries(new URLSearchParams(search))
}

/**
 * Spec 12: from the hits & misses lanes, the same messages in the stream timeline by matcher. Shown only when the
 * server answers `matcher:<type>` (index writes and reads on); with reads off every event would be `(none)`.
 */
export function TimelineByMatcherLink({ topic, type }: { topic: string; type: string }) {
  const reads = useIndexReads()
  if (!reads) return null
  return (
    <p className="re-timeline-link">
      <Link to="/timeline" search={timelineByMatcherSearch(topic, type)}>Open in timeline by matcher</Link>
    </p>
  )
}
