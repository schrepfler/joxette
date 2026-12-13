import { useEffect, useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ModalDialog } from '../ModalDialog'
import { Button, Input, Notice } from '../../design/primitives'
import { topicsApi } from '../../api/client'
import { isProblem } from '../../api/ruleEditor'
import { streamTimelineApi } from '../../api/streamTimeline'
import { fmtUtcInstant } from '../../lib/utcInstant'
import { fmtEstimateDuration, useCatalogBackend, useRerouteEstimate, useStartReroute, type StartRerouteBody } from '../../lib/rerouteJobs'
import { RerouteProgress } from './RerouteProgress'

export const SINGLE_PROCESS_TEXT = 'Rebuilds run only with the embedded catalog for now'
export const PAUSE_TEXT = 'While the job runs, chunk applies pause recording for up to 2 s at a time, at most every 10 s; flushing the job\'s rewritten rows also pauses it, for as long as the flush takes.'
/** Spec 11.7; `completeFrom` is the server's ledger date (the 400's `completeFrom` extension), absent while the ledger is not complete. */
export const preLedgerText = (completeFrom: string | null) =>
  `Erasures and truncations made before ${completeFrom ? fmtUtcInstant(completeFrom) : 'the erasure ledger was installed'} are not recorded: `
  + 're-routing this window can re-create entities that were erased or truncated then.'
export const PRE_LEDGER_CHECK = 'I have repeated those erasure requests or accept the risk.'

/** A full ISO instant with a Z or an offset, as the server's Instant binding needs. */
const ISO_INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:\d{2})$/
export const ESTIMATE_DEBOUNCE_MS = 400

function useDebounced<T>(value: T, ms: number): T {
  const [v, setV] = useState(value)
  useEffect(() => {
    const t = setTimeout(() => setV(value), ms)
    return () => clearTimeout(t)
  }, [value, ms])
  return v
}

type Range = 'window' | 'all'

/** "Re-route a window" (spec 11.14 with the delta 5.6): rebuilds entity rows, message types and metadata under today's rules. */
export function RerouteDialog({ topic, from, to, expected, onClose }: {
  topic: string
  /** Prefilled window (ISO instants). */
  from?: string
  to?: string
  /** The editors' ETags, sent as `expected` so a stale rule list is a 412. */
  expected?: StartRerouteBody['expected']
  onClose(): void
}) {
  const [range, setRange] = useState<Range>('window')
  const [fromText, setFrom] = useState(from ?? '')
  const [toText, setTo] = useState(to ?? '')
  const [scope, setScope] = useState({ index: true, messageTypes: true })
  const [sourceTypes, setSourceTypes] = useState('')
  const [needsConfirm, setNeedsConfirm] = useState(false)
  const [completeFrom, setCompleteFrom] = useState<string | null>(null)
  const [confirmed, setConfirmed] = useState(false)
  const start = useStartReroute()
  const backend = useCatalogBackend()
  const topicConfig = useQuery({ queryKey: ['topics', topic], queryFn: () => topicsApi.get(topic) })
  const span = useQuery({
    queryKey: ['timeline', 'range', 'topics', topic],
    queryFn: ({ signal }) => streamTimelineApi.range({ kind: 'topics', topics: [topic] }, signal),
  })

  const notEmbedded = backend.data != null && backend.data !== 'embedded'
  const whole = range === 'all'
  const entityOnly = topicConfig.data?.mode === 'entity_only'
  const scopeEmpty = !whole && !scope.index && !scope.messageTypes
  const windowIncomplete = !whole && (fromText.trim() === '' || toText.trim() === '')
  const typesList = sourceTypes.split(',').map(t => t.trim()).filter(Boolean)
  const fromIso = fromText.trim()
  const toIso = toText.trim()
  const rangeValid = whole || (ISO_INSTANT.test(fromIso) && ISO_INSTANT.test(toIso) && Date.parse(fromIso) < Date.parse(toIso))
  // debounce a primitive: a fresh object each render would re-arm the timer forever
  const estimateKey = useDebounced(rangeValid ? JSON.stringify({
    wholeTopic: whole,
    from: whole ? undefined : fromIso,
    to: whole ? undefined : toIso,
    sourceTypes: entityOnly && typesList.length > 0 ? typesList : undefined,
  }) : null, ESTIMATE_DEBOUNCE_MS)
  const estimateRange = useMemo(() => (estimateKey == null ? null : JSON.parse(estimateKey)), [estimateKey])
  const estimate = useRerouteEstimate(topic, estimateRange)
  const blocked = notEmbedded || scopeEmpty || windowIncomplete || (needsConfirm && !confirmed) || start.isPending

  function submit() {
    const body: StartRerouteBody = { topic, expected }
    if (whole) body.wholeTopic = true
    else {
      body.from = fromText.trim()
      body.to = toText.trim()
      body.scope = [scope.index && 'index', scope.messageTypes && 'messageTypes'].filter(Boolean) as string[]
    }
    const types = sourceTypes.split(',').map(t => t.trim()).filter(Boolean)
    if (entityOnly && types.length > 0) body.sourceTypes = types
    if (needsConfirm && confirmed) body.confirmPreLedgerErasures = true
    start.mutate(body, {
      onError: e => {
        if (isProblem(e, 400) && e.field === 'confirmPreLedgerErasures') {
          setNeedsConfirm(true)
          setCompleteFrom(e.body?.completeFrom ?? null)
        }
      },
    })
  }

  const err = start.error
  const showErr = err != null && !(isProblem(err, 400) && err.field === 'confirmPreLedgerErasures' && needsConfirm && !confirmed)

  if (start.data) {
    return (
      <ModalDialog title="Re-route a window" onClose={onClose}>
        <RerouteProgress jobId={start.data.id} initial={start.data} />
        <div style={{ display: 'flex', justifyContent: 'flex-end' }}><Button size="sm" variant="ghost" onClick={onClose}>Close</Button></div>
      </ModalDialog>
    )
  }

  return (
    <ModalDialog title="Re-route a window" onClose={onClose}>
      <p>
        Re-extracts entities and message types for recorded messages with today&apos;s rules, rewriting the affected files
        (compaction-sized work, runs on the compaction node).
      </p>
      <fieldset style={{ border: 0, padding: 0 }}>
        <legend>Range</legend>
        <label><input type="radio" name="reroute-range" checked={!whole} onChange={() => setRange('window')} /> From / To</label>
        <label style={{ marginLeft: 12 }}>
          <input type="radio" name="reroute-range" checked={whole} onChange={() => setRange('all')} />
          {' '}All recorded history{span.data?.from ? ` (from ${fmtUtcInstant(span.data.from)} to now)` : ''}
        </label>
      </fieldset>
      {!whole && (
        <div style={{ display: 'flex', gap: 12 }}>
          <Input label="From" value={fromText} placeholder="2026-12-01T00:00:00Z" onChange={e => setFrom(e.target.value)} />
          <Input label="To" value={toText} placeholder="2026-12-08T00:00:00Z" onChange={e => setTo(e.target.value)} />
        </div>
      )}
      {!whole && (
        <fieldset style={{ border: 0, padding: 0 }}>
          <legend>Scope</legend>
          <label><input type="checkbox" checked={scope.index} onChange={e => setScope(s => ({ ...s, index: e.target.checked }))} /> Entity ids and metadata index</label>
          <label style={{ marginLeft: 12 }}><input type="checkbox" checked={scope.messageTypes} onChange={e => setScope(s => ({ ...s, messageTypes: e.target.checked }))} /> Message types</label>
        </fieldset>
      )}
      {entityOnly && (
        <>
          <Input label="Also read rows from (entity types, comma separated)" value={sourceTypes} onChange={e => setSourceTypes(e.target.value)} />
          <div className="rl-stat">This topic records entity rows only, so the rebuild reads them instead of general rows.</div>
        </>
      )}
      {estimate.data != null && typeof estimate.data.messages === 'number' && (
        <div className="rl-stat">
          About {estimate.data.messages.toLocaleString('en-US')} messages, about {fmtEstimateDuration(estimate.data.estimatedSeconds)} at the measured rate.
        </div>
      )}
      <p>{PAUSE_TEXT} It covers all topics, since the pause is the write channel.</p>
      {needsConfirm && (
        <Notice tone="warn" role="alert">
          {preLedgerText(completeFrom)}
          <label style={{ display: 'block' }}>
            <input type="checkbox" checked={confirmed} onChange={e => setConfirmed(e.target.checked)} />
            {' '}{PRE_LEDGER_CHECK}
          </label>
        </Notice>
      )}
      {notEmbedded && <Notice tone="info" role="status">{SINGLE_PROCESS_TEXT}</Notice>}
      {showErr && (
        <Notice tone="error" role="alert">
          {isProblem(err) && (err.status === 409 || err.status === 412 || err.status === 400)
            ? <>{err.body?.detail ?? err.message}{err.reason ? ` (${err.reason})` : ''}</>
            : (err as Error).message}
        </Notice>
      )}
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <Button variant="ghost" size="sm" onClick={onClose}>Cancel</Button>
        <Button variant="primary" size="sm" disabled={blocked} onClick={submit}>{start.isPending ? 'Starting…' : 'Start'}</Button>
      </div>
    </ModalDialog>
  )
}
