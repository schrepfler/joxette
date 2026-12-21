import type { SolRecordedEvent, SolSequenceExample } from '../../api/client'

/** The recorded/source/offset fields every example literal needs; all empty. */
export const EXAMPLE_EXTRAS: Pick<
  SolSequenceExample,
  'recorded' | 'recordedTruncated' | 'sources' | 'offsetsMs' | 'pathNodes' | 'recordedPathNodes'
> = { recorded: [], recordedTruncated: false, sources: [], offsetsMs: [], pathNodes: [], recordedPathNodes: [] }

export function recordedOf(names: string[], t0 = '2026-01-01T00:00:00Z', stepMs = 1000): SolRecordedEvent[] {
  const base = Date.parse(t0)
  return names.map((event, i) => ({
    event, ts: new Date(base + i * stepMs).toISOString(), topic: 't', partition: 0, offset: i,
  }))
}
