import { keepPreviousData, useQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import { API_V1_BASE, configApi } from '../api/client'
import { ApiProblem, isProblem, type ProblemBody } from '../api/ruleEditor'

/** `RerouteStatus`: INTERRUPTED is not terminal in the backend sense but the poll stops (it needs a Resume). */
export type RerouteStatus =
  | 'PENDING' | 'WAITING_CONFIG' | 'RUNNING' | 'WAITING_LOCK' | 'WAITING_SINK' | 'REBUILDING_KNOWN_ENTITIES'
  | 'CANCELLING' | 'CANCELLED' | 'SUCCEEDED' | 'FAILED' | 'SUPERSEDED' | 'INTERRUPTED'

export const TERMINAL: ReadonlySet<RerouteStatus> = new Set<RerouteStatus>(['CANCELLED', 'SUCCEEDED', 'FAILED', 'SUPERSEDED'])
/** Statuses that wait for something: the reason is shown next to the badge. */
export const WAITING: Partial<Record<RerouteStatus, string>> = {
  WAITING_CONFIG: 'Waiting for the saved rules to reach the recorder',
  WAITING_LOCK: 'Waiting for compaction or another job to release the tables',
  WAITING_SINK: 'Waiting for the write channel to recover',
}

export interface RerouteCounts {
  messagesRead: number; entityRowsDeleted: number; entityRowsInserted: number; entityRowsUpdated: number
  idsChanged: number; generalRowsUpdated: number; messageTypesChanged: number; metadataNulled: number
  skippedErased: number; skippedExpired: number; skippedTruncated: number; keptUnmatched: number; noSource: number
  conflictRetries: number; replans: number; pauses: number; pauseFailures: number; pausedMillis: number
}

export interface RerouteProgressInfo {
  chunksDone: number
  messagesTotal: number
  messagesDone: number
  currentChunk: { from: string; to: string } | null
  segment: { index: number; count: number; from: string; to: string } | null
  etaSeconds: number | null
}

export interface RerouteJob {
  id: string
  topic: string
  from: string | null
  to: string | null
  wholeTopic: boolean
  scope: string[]
  sourceTypes: string[]
  status: RerouteStatus
  node: string | null
  createdAt: string
  startedAt: string | null
  finishedAt: string | null
  progress: RerouteProgressInfo
  counts: RerouteCounts
  knownEntitiesApproximate: boolean
  knownEntitiesStale: boolean
  confirmPreLedgerErasures: boolean
  cancelRequested: boolean
  error: { reason: string; message: string } | null
}

/** `POST /reroute-jobs`; `expected` is the editors' ETags (matchersVersions by entity type). */
export interface StartRerouteBody {
  topic: string
  from?: string
  to?: string
  wholeTopic?: boolean
  scope?: string[]
  sourceTypes?: string[]
  expected?: { matchersVersions?: Record<string, string>; rulesVersion?: string; fieldsVersion?: string }
  confirmPreLedgerErasures?: boolean
}

async function call<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (init.body !== undefined) headers['Content-Type'] = 'application/json'
  const res = await fetch(`${API_V1_BASE}${path}`, { ...init, headers })
  if (!res.ok) {
    let body: ProblemBody | null = null
    try { body = (await res.json()) as ProblemBody } catch { body = null }
    throw new ApiProblem(res.status, body)
  }
  return (await res.json()) as T
}

/** `GET /reroute-jobs/estimate`. */
export interface RerouteEstimate { messages: number; estimatedSeconds: number; messagesPerHour: number }

export interface EstimateRange { from?: string; to?: string; wholeTopic: boolean; sourceTypes?: string[] }

/** "5 minutes" under 2 h, else "2.5 hours". */
export function fmtEstimateDuration(seconds: number): string {
  if (seconds < 7200) {
    const m = Math.max(1, Math.round(seconds / 60))
    return `${m} minute${m === 1 ? '' : 's'}`
  }
  return `${(seconds / 3600).toFixed(1)} hours`
}

export const rerouteApi = {
  estimate: (topic: string, r: EstimateRange, signal?: AbortSignal) => {
    const q = new URLSearchParams({ topic })
    if (r.wholeTopic) q.set('wholeTopic', 'true')
    else { q.set('from', r.from ?? ''); q.set('to', r.to ?? '') }
    if (r.sourceTypes && r.sourceTypes.length > 0) q.set('sourceTypes', r.sourceTypes.join(','))
    return call<RerouteEstimate>(`/reroute-jobs/estimate?${q}`, { signal })
  },
  list: async (topic: string, limit = 20) => {
    const jobs = await call<RerouteJob[]>(`/reroute-jobs?topic=${encodeURIComponent(topic)}&limit=${limit}`)
    if (!Array.isArray(jobs)) throw new Error('Unexpected answer from GET /reroute-jobs')
    return jobs
  },
  get: (id: string) => call<RerouteJob>(`/reroute-jobs/${encodeURIComponent(id)}`),
  start: (body: StartRerouteBody) => call<RerouteJob>('/reroute-jobs', { method: 'POST', body: JSON.stringify(body) }),
  cancel: (id: string) => call<RerouteJob>(`/reroute-jobs/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  resume: (id: string) => call<RerouteJob>(`/reroute-jobs/${encodeURIComponent(id)}/resume`, { method: 'POST' }),
  rebuildKnownEntities: () => call<{ rebuilt: number }>('/cassettes/entities/rebuild-known-entities', { method: 'POST' }),
}

/** The last 20 jobs of a topic; `supported` is false when the server answers 404 (an older server). */
export function useRerouteJobs(topic: string) {
  const q = useQuery({
    queryKey: ['reroute-jobs', topic],
    queryFn: () => rerouteApi.list(topic),
    retry: (n, e) => !isProblem(e, 404) && n < 2,
    enabled: topic !== '',
    // a job started elsewhere shows up, and a finished one leaves the progress panel
    refetchInterval: q => (q.state.data?.some(j => !TERMINAL.has(j.status)) ? 5000 : false),
  })
  return { ...q, supported: !isProblem(q.error, 404) }
}

/** One job, polled every 2 s until it is terminal (or INTERRUPTED, which waits for a Resume). */
export function useRerouteJob(id: string | null) {
  return useQuery({
    queryKey: ['reroute-jobs', 'job', id],
    queryFn: () => rerouteApi.get(id as string),
    enabled: id != null,
    refetchInterval: q => {
      const s = q.state.data?.status
      return s && (TERMINAL.has(s) || s === 'INTERRUPTED') ? false : 2000
    },
  })
}

export function useStartReroute() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: (body: StartRerouteBody) => rerouteApi.start(body),
    onSuccess: job => {
      qc.setQueryData(['reroute-jobs', 'job', job.id], job)
      void qc.invalidateQueries({ queryKey: ['reroute-jobs', job.topic] })
    },
  })
}

export function useCancelReroute() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: (id: string) => rerouteApi.cancel(id),
    onSuccess: job => { qc.setQueryData(['reroute-jobs', 'job', job.id], job) },
  })
}

export function useResumeReroute() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: (id: string) => rerouteApi.resume(id),
    onSuccess: job => { qc.setQueryData(['reroute-jobs', 'job', job.id], job) },
  })
}

/** `deployment.catalogBackend`; null while unknown (older servers don't report it: treated as embedded). */
export function useCatalogBackend() {
  return useQuery({
    queryKey: ['config', 'runtime'],
    queryFn: () => configApi.getRuntime(),
    select: r => (r.deployment as { catalogBackend?: string }).catalogBackend ?? null,
  })
}

/** The size of a job over `range`; disabled until the range is valid, no retries (a failure just hides the line). */
export function useRerouteEstimate(topic: string, range: EstimateRange | null) {
  return useQuery({
    queryKey: ['reroute-jobs', 'estimate', topic, range],
    queryFn: ({ signal }) => rerouteApi.estimate(topic, range as EstimateRange, signal),
    enabled: topic !== '' && range != null,
    retry: false,
    staleTime: 30_000,
    placeholderData: range != null ? keepPreviousData : undefined,
  })
}
