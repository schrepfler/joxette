import { useCallback, useMemo, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { streamTimelineApi, type LaneDimension, type StreamSource } from '../api/streamTimeline'
import { readGrouping, resolveGrouping, sourceKey, writeGrouping, type Grouping } from '../components/stream/streamGrouping'
import type { View } from '../components/stream/streamLayout'

/** Rows /timeline/fields samples for the pickers and the first-visit default. */
export const FIELDS_SAMPLE = 500

export function useStreamGrouping(source: StreamSource | null, url: { lanesBy: LaneDimension | null; colourBy: LaneDimension | null },
                                  routeDefault: LaneDimension, view: View) {
  const viewRef = useRef(view)
  viewRef.current = view
  const key = source ? sourceKey(source) : ''
  const fieldsQuery = useQuery({
    queryKey: ['stream', 'fields', key],
    enabled: source !== null,
    queryFn: ({ signal }) => streamTimelineApi.fields(source!, viewRef.current.t0, viewRef.current.t1, FIELDS_SAMPLE, signal),
    staleTime: 60_000,
    retry: false,
    // The default lanes must not change on their own after a window focus.
    refetchOnWindowFocus: false,
  })
  const [version, setVersion] = useState(0)
  // `version` re-reads storage after remember(); `source` is covered by its `key`.
  const remembered = useMemo(() => (source ? readGrouping(source) : null), [key, version])
  const fields = fieldsQuery.data ?? null
  const settled = fieldsQuery.isSuccess || fieldsQuery.isError
  const grouping = resolveGrouping(source, url, remembered, fields, settled, routeDefault)
  const remember = useCallback((g: Grouping) => {
    if (!source) return
    writeGrouping(source, g)
    setVersion(v => v + 1)
  }, [source])
  return { grouping, fields, fieldsQuery, remember }
}
