// Replays a saved stream into Kafka on its SOL schedule (POST /streams/{id}/replay-to-topic, SSE).
import { useEffect, useId, useRef, useState } from 'react'
import {
  streamStreamReplay, streamsApi, type PartitionStrategy, type ReplayEstimate, type ReplayProgress,
  type SolHints, type StreamDefinition, type StreamReplayRequest,
} from '../../api/client'
import { ModalDialog } from '../ModalDialog'
import { compactDuration } from '../stream/streamDraw'
import { SPEEDS } from './PreviewFooter'
import { Button } from '../../design/primitives'
import { sentAgain } from './stepEdits'
import { ParameterInputs } from './ParametersPanel'
import { changedValues, draftsOf, paramProblem, type ParamDrafts, type ParamValue } from './solParams'

export const WINDOW_HINT = 'Pick a window of at most 31 days'
const MAX_WINDOW_MS = 31 * 86_400_000
const ESTIMATE_DEBOUNCE_MS = 300

const STRATEGIES: { value: PartitionStrategy; label: string }[] = [
  { value: 'DEFAULT', label: 'Default' },
  { value: 'PRESERVE', label: 'Preserve' },
  { value: 'MODULO', label: 'Modulo' },
]

type Status = 'idle' | 'running' | 'done' | 'stopped' | 'failed'

/** A `datetime-local` value as an ISO instant in the user's zone, or undefined. */
function toInstant(local: string): string | undefined {
  if (local === '') return undefined
  const d = new Date(local)
  return Number.isNaN(d.getTime()) ? undefined : d.toISOString()
}

/** An ISO instant as a `datetime-local` value in the user's zone ('' when absent or invalid). */
function toLocalInput(iso: string | null | undefined): string {
  if (!iso) return ''
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return ''
  const p = (n: number) => String(n).padStart(2, '0')
  const base = `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}`
  return d.getSeconds() || d.getMilliseconds() ? `${base}:${p(d.getSeconds())}` : base
}

/** A pre-open failure arrives as `HTTP <status>: <body>`; show the problem's detail when the body has one. */
export function replayErrorMessage(e: Error): string {
  const m = /^HTTP \d{3}: ([\s\S]*)$/.exec(e.message)
  if (m) {
    try {
      const detail = (JSON.parse(m[1]) as { detail?: unknown }).detail
      if (typeof detail === 'string' && detail !== '') return detail
    } catch { /* not JSON */ }
  }
  return e.message
}

const fmt = (n: number) => n.toLocaleString('en-US')
const field = { display: 'grid', gap: 2 } as const
const hint = { fontSize: 12, color: 'var(--ink-secondary)' } as const

export function StreamReplayDialog({ stream, entityId, initialSpeed = 1, initialParams, hints, onClose }: {
  stream: StreamDefinition; entityId?: string; initialSpeed?: number
  /** Values to start from instead of the defaults, as typed; those the stream doesn't declare are ignored. */
  initialParams?: Record<string, ParamValue>
  /** Values to suggest for the parameters the stream's query compares with a field. */
  hints?: SolHints
  onClose(): void
}) {
  // A stream bound to one entity replays only that entity, whatever row the dialog was opened from.
  const fixedEntity = stream.entityId ?? entityId ?? undefined
  const [targetTopic, setTargetTopic] = useState('')
  const [strategy, setStrategy] = useState<PartitionStrategy>('DEFAULT')
  const [speed, setSpeed] = useState(initialSpeed)
  // The stream's own window is the default; the server uses it too when the request leaves from/to out.
  const [from, setFrom] = useState(() => toLocalInput(stream.source?.from))
  const [to, setTo] = useState(() => toLocalInput(stream.source?.to))
  const [restamp, setRestamp] = useState(false)
  const [entity, setEntity] = useState(fixedEntity ?? '')
  const declared = stream.solParams ?? []
  const [drafts, setDrafts] = useState<ParamDrafts>(() => draftsOf(initialParams ?? {}, declared))
  const [estimate, setEstimate] = useState<ReplayEstimate | null>(null)
  const [estimateError, setEstimateError] = useState<string | null>(null)
  const [status, setStatus] = useState<Status>('idle')
  const [progress, setProgress] = useState<ReplayProgress | null>(null)
  const [failure, setFailure] = useState<string | null>(null)
  const paramsTitle = useId()
  const replayRef = useRef<AbortController | null>(null)

  useEffect(() => () => replayRef.current?.abort(), [])

  const fromIso = toInstant(from)
  const toIso = toInstant(to)
  const entityValue = entity.trim()
  const typeWide = entityValue === ''
  const windowOk = fromIso !== undefined && toIso !== undefined
    && Date.parse(toIso) > Date.parse(fromIso) && Date.parse(toIso) - Date.parse(fromIso) <= MAX_WINDOW_MS
  // A single entity may leave the window open; a bad or reversed one is still refused.
  const partialOk = (fromIso === undefined || toIso === undefined) || Date.parse(toIso) > Date.parse(fromIso)
  const windowProblem = typeWide ? (windowOk ? null : WINDOW_HINT) : (partialOk ? null : 'Pick a "to" after "from"')

  const paramReason = paramProblem(drafts, declared)
  const { values } = changedValues(drafts, declared)
  const params = Object.keys(values).length > 0 ? values : undefined

  const body: StreamReplayRequest = {
    partitionStrategy: strategy,
    ...(targetTopic.trim() !== '' ? { targetTopic: targetTopic.trim() } : {}),
    ...(fromIso ? { from: fromIso } : {}),
    ...(toIso ? { to: toIso } : {}),
    ...(typeWide ? {} : { entityId: entityValue }),
    ...(restamp ? { transforms: { restamp: true } } : {}),
    ...(params ? { params } : {}),
  }
  const blocked = windowProblem ?? paramReason
  const estimateKey = blocked === null
    ? JSON.stringify([fromIso, toIso, typeWide ? null : entityValue, speed, params ?? null]) : null

  useEffect(() => {
    setEstimate(null)
    setEstimateError(null)
    if (estimateKey === null) return
    const [f, t, e, s, p] = JSON.parse(estimateKey) as
      [string | undefined, string | undefined, string | null, number, Record<string, ParamValue> | null]
    const ctl = new AbortController()
    const timer = setTimeout(() => {
      streamsApi.estimate(stream.id, {
        ...(f ? { from: f } : {}), ...(t ? { to: t } : {}), ...(e !== null ? { entityId: e } : {}),
        ...(p !== null ? { params: p } : {}),
      }, s, ctl.signal)
        .then((r) => { if (!ctl.signal.aborted) setEstimate(r) })
        .catch((err: unknown) => {
          if (ctl.signal.aborted || (err as { name?: string } | null)?.name === 'AbortError') return
          setEstimateError(err instanceof Error ? err.message : String(err))
        })
    }, ESTIMATE_DEBOUNCE_MS)
    return () => { clearTimeout(timer); ctl.abort() }
  }, [estimateKey, stream.id])

  const running = status === 'running'
  const again = sentAgain(stream.sol ?? '')
  const startReason = running ? 'A replay is running' : blocked

  const start = () => {
    setStatus('running')
    setProgress(null)
    setFailure(null)
    replayRef.current = streamStreamReplay(stream.id, speed, body, {
      onProgress: (p) => {
        setProgress(p)
        if (p.status === 'failed') setStatus('failed')
      },
      onDone: () => setStatus((s) => (s === 'running' ? 'done' : s)),
      onError: (e) => {
        setFailure(replayErrorMessage(e))
        setStatus('failed')
      },
    })
  }
  const stop = () => {
    replayRef.current?.abort()
    replayRef.current = null
    setStatus('stopped')
  }

  const statusText = status === 'idle' ? null
    : `${status === 'running' ? 'Running' : status === 'done' ? 'Done' : status === 'stopped' ? 'Stopped' : 'Failed'}`
      + (progress ? ` · ${fmt(progress.sentCount)} sent${progress.errorCount ? ` · ${fmt(progress.errorCount)} errors` : ''}` : '')

  return (
    <ModalDialog className="jx-modal sol-dialog" title={`Replay ${stream.name} to topic`} onClose={onClose} style={{ maxWidth: 520 }}>
      <div style={{ display: 'grid', gap: 10 }}>
        <label style={field}>
          <span>Target topic</span>
          <input className="jx-input-box" aria-label="Target topic" value={targetTopic} disabled={running} placeholder="each record's original topic"
            onChange={(e) => setTargetTopic(e.target.value)} />
        </label>
        <div style={{ display: 'flex', gap: 12 }}>
          <label style={field}>
            <span>Partition strategy</span>
            <select className="jx-input-box" aria-label="Partition strategy" value={strategy} disabled={running}
              onChange={(e) => setStrategy(e.target.value as PartitionStrategy)}>
              {STRATEGIES.map((s) => <option key={s.value} value={s.value}>{s.label}</option>)}
            </select>
          </label>
          <label style={field}>
            <span>Speed</span>
            <select className="jx-input-box" aria-label="Speed" value={speed} disabled={running} onChange={(e) => setSpeed(Number(e.target.value))}>
              {SPEEDS.map((s) => <option key={s} value={s}>{`×${s}`}</option>)}
            </select>
          </label>
        </div>
        <div style={{ display: 'flex', gap: 12 }}>
          <label style={field}>
            <span>From</span>
            <input className="jx-input-box" aria-label="From" type="datetime-local" value={from} disabled={running} onChange={(e) => setFrom(e.target.value)} />
          </label>
          <label style={field}>
            <span>To</span>
            <input className="jx-input-box" aria-label="To" type="datetime-local" value={to} disabled={running} onChange={(e) => setTo(e.target.value)} />
          </label>
        </div>
        <label style={field}>
          <span>Entity id</span>
          <input className="jx-input-box" aria-label="Entity id" value={entity} readOnly={fixedEntity !== undefined} disabled={running}
            placeholder={`every ${stream.entityType} in the window`} style={{ fontFamily: 'var(--font-mono)' }}
            onChange={(e) => setEntity(e.target.value)} />
        </label>
        <label style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
          <input aria-label="Restamp" type="checkbox" checked={restamp} disabled={running} onChange={(e) => setRestamp(e.target.checked)} />
          <span>Restamp (timestamp = replay start + scheduled offset)</span>
        </label>

        {declared.length > 0 && (
          <div role="group" aria-labelledby={paramsTitle} style={{ display: 'grid', gap: 6 }}>
            <span id={paramsTitle}>Parameters</span>
            <ParameterInputs params={declared} drafts={drafts} onDrafts={setDrafts} disabled={running} query={stream.sol ?? undefined} hints={hints} />
          </div>
        )}

        {again.length > 0 && (
          <p role="note" style={{ margin: 0, fontSize: 13, color: 'var(--signal-error-ink)' }}>
            {`This stream sends messages more than once: those of ${again.join(', ')}`}
          </p>
        )}
        {blocked && <p style={{ ...hint, margin: 0 }}>{blocked}</p>}
        {estimate && (
          <p style={{ margin: 0, fontSize: 13 }}>
            <span>{`≈ ${fmt(estimate.entities)} entities · ${fmt(estimate.messages)} messages · replays in ~${compactDuration(estimate.replayedMs)}`}</span>
            {estimate.sampled && <span style={hint}>{` · estimated from ${fmt(estimate.sampledEntities)} sessions`}</span>}
          </p>
        )}
        {estimateError && <p style={{ ...hint, margin: 0 }}>{`Estimate unavailable: ${estimateError}`}</p>}

        {statusText && <p aria-live="polite" style={{ margin: 0, fontSize: 13 }}>{statusText}</p>}
        {failure && <p role="alert" style={{ margin: 0, fontSize: 13, color: 'var(--signal-error-ink)' }}>{failure}</p>}

        <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
          <Button type="button" size="sm" onClick={onClose}>Close</Button>
          {running
            ? <Button type="button" size="sm" onClick={stop}>Stop</Button>
            : <Button type="button" size="sm" variant="primary" disabled={startReason !== null} title={startReason ?? undefined} onClick={start}>Start</Button>}
        </div>
      </div>
    </ModalDialog>
  )
}
