import type { SolRecordedEvent, SolSequenceExample, SolSunburstNode } from '../../api/client'

/** The recorded/source/offset fields every example literal needs; all empty. */
export const EXAMPLE_EXTRAS: Pick<
  SolSequenceExample,
  'recorded' | 'recordedTruncated' | 'sources' | 'offsetsMs' | 'pathNodes' | 'recordedPathNodes' | 'recordedKept'
> = { recorded: [], recordedTruncated: false, sources: [], offsetsMs: [], pathNodes: [], recordedPathNodes: [], recordedKept: [] }

export function recordedOf(names: string[], t0 = '2026-01-01T00:00:00Z', stepMs = 1000): SolRecordedEvent[] {
  const base = Date.parse(t0)
  return names.map((event, i) => ({
    event, ts: new Date(base + i * stepMs).toISOString(), topic: 't', partition: 0, offset: i,
  }))
}

export function sunburstNode(partial: Partial<SolSunburstNode> = {}): SolSunburstNode {
  return {
    id: 0, name: '', kind: 'root', element: null, count: 0, originalMsSum: 0, replayedMsSum: null,
    reaches: {}, children: [], ...partial,
  }
}

export const EMPTY_SUNBURST: { replayed: SolSunburstNode; recorded: SolSunburstNode } = {
  replayed: sunburstNode({ replayedMsSum: 0 }),
  recorded: sunburstNode(),
}
