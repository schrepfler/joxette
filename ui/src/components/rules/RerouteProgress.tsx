import { useState } from 'react'
import { Badge, Button, Notice } from '../../design/primitives'
import { isProblem } from '../../api/ruleEditor'
import {
  TERMINAL, WAITING, rerouteApi, useCancelReroute, useRerouteJob, useResumeReroute, type RerouteJob,
} from '../../lib/rerouteJobs'
import { fmtUtcInstant } from '../../lib/utcInstant'

const n = (v: number) => v.toLocaleString('en-US')
const day = (iso: string) => iso.slice(0, 10)

/** One finished (or running) job's counts as a line. */
export function summaryLine(j: RerouteJob): string {
  const c = j.counts
  return [
    `${n(c.messagesRead)} messages read`,
    `${n(c.idsChanged)} entity ids changed`,
    `${n(c.messageTypesChanged)} message types changed`,
    `${n(c.entityRowsInserted)} entity rows added, ${n(c.entityRowsDeleted)} removed`,
    c.skippedErased + c.skippedExpired + c.skippedTruncated > 0
      ? `${n(c.skippedErased + c.skippedExpired + c.skippedTruncated)} skipped (erased, expired or truncated)` : null,
  ].filter(Boolean).join(' · ')
}

const tone = (s: RerouteJob['status']): 'live' | 'error' | 'warn' | 'neutral' =>
  s === 'SUCCEEDED' ? 'live' : s === 'FAILED' || s === 'SUPERSEDED' ? 'error' : s === 'CANCELLED' || s === 'INTERRUPTED' ? 'warn' : 'neutral'

/** Progress of one job: polls every 2 s until it is terminal, then the summary and the follow-up actions. */
export function RerouteProgress({ jobId, initial }: { jobId: string; initial?: RerouteJob }) {
  const query = useRerouteJob(jobId)
  const cancel = useCancelReroute()
  const resume = useResumeReroute()
  const [rebuild, setRebuild] = useState<'idle' | 'running' | 'done' | string>('idle')
  const job = query.data ?? initial
  if (!job) return query.error ? <Notice tone="error" role="alert">Could not read the job: {(query.error as Error).message}</Notice> : null

  const p = job.progress
  const pct = p.messagesTotal > 0 ? Math.min(100, Math.floor((p.messagesDone / p.messagesTotal) * 100)) : 0
  const done = TERMINAL.has(job.status)
  const actionError = [cancel.error, resume.error].find(Boolean)
  const waitingReason = WAITING[job.status]

  return (
    <section aria-label="Re-route progress" className="rr-progress">
      <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
        <Badge tone={tone(job.status)}>{job.status}</Badge>
        {p.segment && (
          <span>segment {p.segment.index + 1} of {p.segment.count}, {day(p.segment.from)} – {day(p.segment.to)}</span>
        )}
      </div>
      {job.wholeTopic && !p.segment && <div>Whole topic</div>}
      {!job.wholeTopic && job.from && job.to && <div>{fmtUtcInstant(job.from)} – {fmtUtcInstant(job.to)}</div>}
      <div>{n(p.messagesDone)} of {n(p.messagesTotal)} messages</div>
      <div role="progressbar" aria-label="Re-route progress" aria-valuemin={0} aria-valuemax={100} aria-valuenow={pct}
        style={{ height: 6, background: 'var(--hairline, #ddd)' }}>
        <div style={{ width: `${pct}%`, height: '100%', background: 'var(--accent, #36c)' }} />
      </div>
      {!done && p.etaSeconds != null && <div>about {Math.max(1, Math.round(p.etaSeconds / 60))} min left</div>}
      {waitingReason && <div role="status">{waitingReason}</div>}
      {job.counts.pauses > 0 && (
        <div>recording paused {n(job.counts.pauses)} times, {Math.round(job.counts.pausedMillis / 1000)} s in total</div>
      )}
      {job.error && <Notice tone="error" role="alert">{job.error.message} ({job.error.reason})</Notice>}
      {(done || job.status === 'INTERRUPTED') && <div>{summaryLine(job)}</div>}
      {job.status === 'INTERRUPTED' && (
        <Notice tone="warn">The job was interrupted. Resume continues after the last applied chunk.</Notice>
      )}
      {(job.knownEntitiesApproximate || job.knownEntitiesStale) && (
        <Notice tone="warn" action={
          <Button size="sm" disabled={rebuild === 'running'} onClick={() => {
            setRebuild('running')
            rerouteApi.rebuildKnownEntities().then(() => setRebuild('done'), e => setRebuild((e as Error).message))
          }}>Rebuild known entities</Button>}>
          {job.knownEntitiesStale ? 'The known-entities list could not be rebuilt' : 'The known-entities list is approximate'}.
          {rebuild === 'done' && ' Rebuilt.'}
          {rebuild !== 'idle' && rebuild !== 'running' && rebuild !== 'done' && ` Failed: ${rebuild}`}
        </Notice>
      )}
      {actionError && (
        <Notice tone="error" role="alert">
          {isProblem(actionError, 409) ? (actionError.body?.detail ?? actionError.message) : (actionError as Error).message}
        </Notice>
      )}
      <div style={{ display: 'flex', gap: 8 }}>
        {job.status === 'INTERRUPTED' && (
          <Button size="sm" variant="primary" disabled={resume.isPending} onClick={() => resume.mutate(job.id)}>Resume</Button>
        )}
        {!done && job.status !== 'CANCELLING' && (
          <Button size="sm" variant="ghost" disabled={cancel.isPending} onClick={() => cancel.mutate(job.id)}>Cancel</Button>
        )}
      </div>
    </section>
  )
}

/** The topic's last 20 jobs, newest first, each expandable to its progress. */
export function RerouteHistory({ jobs }: { jobs: RerouteJob[] }) {
  const [open, setOpen] = useState<string | null>(null)
  if (jobs.length === 0) return <div>No re-route jobs yet.</div>
  return (
    <ul aria-label="Re-route history" style={{ listStyle: 'none', padding: 0 }}>
      {jobs.map(j => (
        <li key={j.id}>
          <button type="button" aria-expanded={open === j.id} onClick={() => setOpen(open === j.id ? null : j.id)}>
            {fmtUtcInstant(j.createdAt)} · {j.wholeTopic ? 'whole topic' : `${day(j.from ?? '')} – ${day(j.to ?? '')}`} · {j.status}
          </button>
          {open === j.id && <RerouteProgress jobId={j.id} initial={j} />}
        </li>
      ))}
    </ul>
  )
}

/** The topic's newest job that has not finished (it may still be running, waiting or INTERRUPTED), if any. */
export function activeJob(jobs: RerouteJob[] | undefined): RerouteJob | undefined {
  return jobs?.find(j => !TERMINAL.has(j.status))
}

/** The progress panel of the topic's active job; nothing when there is none. */
export function ActiveRerouteJob({ jobs }: { jobs: RerouteJob[] | undefined }) {
  const job = activeJob(jobs)
  return job ? <RerouteProgress key={job.id} jobId={job.id} initial={job} /> : null
}
