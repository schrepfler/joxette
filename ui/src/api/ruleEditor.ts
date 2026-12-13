import { API_V1_BASE, type MatcherConfig } from './client'
import { streamTimelineApi, type StreamRecord, type StreamSource } from './streamTimeline'

/** The preview supersede header; its value must be a UUID (the server answers 400 otherwise). */
export const PREVIEW_SESSION_HEADER = 'X-Joxette-Preview-Session'

/** The shape the server accepts for {@link PREVIEW_SESSION_HEADER}. */
const SESSION_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

/** A fresh preview session id (one per open editor). */
export const newPreviewSession = (): string => crypto.randomUUID()

/** An RFC 7807 problem body as `GlobalExceptionHandler` writes it (docs/error-handling.md). */
export interface ProblemBody {
  type?: string
  title?: string
  status?: number
  detail?: string
  errorCode?: string
  /** Machine-readable sub-case: `superseded`, `sample-expired`, `stamp-not-registered`, `concurrent-write`, ... */
  reason?: string
  /** On 412 ERR_PRECONDITION_FAILED (absent for `reason: "concurrent-write"`). */
  currentVersion?: string
  /** On the 400 for `confirmPreLedgerErasures`: ISO-8601 instant the erasure ledger became complete (absent when none is installed). */
  completeFrom?: string
  errors?: { field: string; message: string }[]
}

/** A non-2xx answer with its problem body (null when the body was not JSON). */
export class ApiProblem extends Error {
  readonly status: number
  readonly body: ProblemBody | null

  constructor(status: number, body: ProblemBody | null) {
    super(body?.detail ?? `HTTP ${status}`)
    this.name = 'ApiProblem'
    this.status = status
    this.body = body
  }

  get errorCode(): string | null { return this.body?.errorCode ?? null }
  get reason(): string | null { return this.body?.reason ?? null }
  /** The first `errors[]` field, e.g. `entities.fixture[1].idExpression` or `fields[0].name`. */
  get field(): string | null { return this.body?.errors?.[0]?.field ?? null }
  /** The message of that first field error. */
  get fieldMessage(): string | null { return this.body?.errors?.[0]?.message ?? null }
}

export const isProblem = (e: unknown, status?: number): e is ApiProblem =>
  e instanceof ApiProblem && (status === undefined || e.status === status)

/** `"abc"` and `W/"abc"` become `abc`. */
export function parseETag(header: string | null): string | null {
  if (header == null) return null
  let v = header.trim()
  if (v.startsWith('W/')) v = v.slice(2).trim()
  if (v.length >= 2 && v.startsWith('"') && v.endsWith('"')) v = v.slice(1, -1)
  return v === '' ? null : v
}

export interface VersionedList<T> { version: string; items: T[] }

export type FieldType = 'string' | 'long' | 'double' | 'boolean' | 'timestamp'
export type IdSource = 'key' | 'value' | 'header'
export interface IndexedFieldConfig { name: string; source: IdSource; expression: string | null; type: FieldType }
export interface IndexPlan {
  enabled: boolean
  stamp: string | null
  fields: IndexedFieldConfig[]
  entities: { type: string; matchers: MatcherConfig[] }[]
  variantShredding: boolean
  /** The `If-Match` value for the fields PUT. */
  fieldsVersion?: string
  storedFields?: IndexedFieldConfig[]
}

/** One entry of `PUT …/matchers` (an `id` keeps that matcher; `messageType` omitted when unnamed). */
export interface EntityMatcherEntry { id?: number; messageType?: string; idSource: IdSource; idExpression: string | null }

export type LabelFrom = 'literal' | 'value' | 'firstKey'

/** A stored message tagging rule (`GET /topics/{topic}/matchers`); `messageType` is null unless `labelFrom` is `literal`. */
export interface TaggingRule {
  topic: string
  id: number
  ordinal: number
  messageType: string | null
  labelFrom: LabelFrom
  idSource: IdSource
  idExpression: string | null
}

/** One entry of `PUT /topics/{topic}/matchers` (an `id` keeps that rule; `messageType` only for `literal`). */
export interface TaggingRuleEntry { id?: number; messageType?: string; labelFrom: LabelFrom; idSource: IdSource; idExpression: string | null }

/** A draft tagging rule of the preview's `messageTypes` (`IndexPreviewTaggingRule`); `messageType` null unless `literal`. */
export interface PreviewTaggingRuleEntry { id?: number; messageType: string | null; labelFrom: LabelFrom; idSource: IdSource; idExpression: string | null }

export interface PreviewMatcherEntry { id?: number; messageType?: string | null; idSource: IdSource; idExpression: string | null }
/** `FieldRequest`; `position` is optional (list order otherwise). */
export interface PreviewFieldEntry { name: string; source: IdSource; expression: string | null; type: FieldType; position?: number }
export interface SuppliedMessage { key: string | null; value: string | null; headers: { key: string; value: string }[] }

/** `sampleId` is exclusive with `from`/`to`/`sample`/`spread` and `messages` (400). */
export interface PreviewRequestBody {
  fields?: PreviewFieldEntry[]
  entities?: Record<string, PreviewMatcherEntry[]>
  messages?: SuppliedMessage[]
  from?: string
  to?: string
  sample?: number
  spread?: 'newest' | 'even'
  sampleId?: string
  compare?: boolean
  /** `type`: id suggestions for that entity type; `kind: 'messageType'`: discriminators for tagging rules. Not both. */
  suggest?: { type: string; kind?: never } | { kind: 'messageType'; type?: never }
  /** Draft tagging rules in evaluation order; omitted: the backend evaluates the topic's stored rules. */
  messageTypes?: PreviewTaggingRuleEntry[]
}

export interface PreviewConflict { type: string; winnerOrdinal: number; winnerId: string; ordinal: number; id: string }

export interface PreviewMessageResult {
  partition: number
  offset: number
  timestamp: string
  entities: Record<string, string>
  /** Per type, the stable id of the deciding matcher. */
  matched: Record<string, number>
  fields: Record<string, unknown>
  skipped: string[]
  conflicts: PreviewConflict[]
  indexFailed: boolean
  /** Per type, the 0-based position of the deciding matcher in the evaluated list. */
  winners: Record<string, number>
  /** What is stored for a sampled message (null for supplied messages); `entities` only when `compare` ran. */
  stored: { messageType: string | null; entities?: Record<string, string[]> | null } | null
  /** For an entity-sampled topic: the entity type whose copy was kept. */
  storedIn: string | null
  /** The (draft) tagging rules' label; null when no rule labels the message. */
  messageType: string | null
  /** The 0-based list position of the deciding tagging rule (draft position for `messageTypes`). */
  messageTypeOrdinal: number | null
  /** Why each field in `skipped` was skipped: coerced | invalid | non_scalar | too_long | duplicate_key. */
  fieldIssues: Record<string, string>
}

export interface PreviewCompare { status: 'ok' | 'timeout' | 'unavailable'; perType: Record<string, { changed: number; gained: number; lost: number }> }

export interface PreviewSuggestion {
  source: 'key' | 'value' | 'header'
  expression: string | null
  group: string
  groupSize: number
  present: number
  distinct: number
  agreesWith: { ordinal: number; agreeing: number; compared: number } | null
  nameHint: boolean
  /** Discriminators only (`suggest.kind: 'messageType'`): `firstKey` has no expression. Null for id suggestions. */
  labelFrom: 'value' | 'firstKey' | null
  /** Discriminators with at least two stored message types: share mapping, by majority, to its own stored type. */
  purity: number | null
  /** Discriminators otherwise: normalised Shannon entropy of the values. */
  entropy: number | null
}

export interface PreviewResponseBody {
  stamp: string | null
  messages: PreviewMessageResult[]
  matcherHits: { type: string; ordinal: number; hits: number }[]
  fieldSkips: Record<string, number>
  truncated: boolean
  truncatedReason: 'time' | 'bytes' | null
  indexEnabled: boolean
  currentPlanUsable: boolean
  conflictCheck: string
  warnings: { field: string; reason: string }[]
  /** Rows in the window (`even` spread only; null otherwise). */
  windowTotal: number | null
  sampleId: string | null
  sampledFrom: 'general' | 'entity' | null
  sampledAt: string | null
  compare: PreviewCompare | null
  suggestions: PreviewSuggestion[]
  /** Suggestions skipped: under 1 s of the budget was left. */
  suggestionsTruncated: boolean
  /** A candidate cap dropped fields of uncovered messages, so a suggestion may be missing. */
  suggestionsCapped: boolean
  /** Per tagging rule position that decided at least one evaluated message, its count. */
  typeHits: { ordinal: number; hits: number }[]
}

interface Sent<T> { data: T; etag: string | null }

async function send<T>(path: string, init: RequestInit & { ifMatch?: string | null } = {}): Promise<Sent<T>> {
  const { ifMatch, headers: extra, ...rest } = init
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (rest.body !== undefined) headers['Content-Type'] = 'application/json'
  if (ifMatch) headers['If-Match'] = `"${ifMatch}"`
  Object.assign(headers, extra as Record<string, string> | undefined)
  const res = await fetch(`${API_V1_BASE}${path}`, { ...rest, headers })
  if (!res.ok) {
    let body: ProblemBody | null = null
    try {
      body = (await res.json()) as ProblemBody
    } catch {
      body = null
    }
    throw new ApiProblem(res.status, body)
  }
  const etag = parseETag(res.headers.get('ETag'))
  if (res.status === 204) return { data: undefined as T, etag }
  return { data: (await res.json()) as T, etag }
}

const enc = encodeURIComponent

/** The new list version a PUT answers as `ETag`; a missing header (CORS `exposedHeaders`?) must not become an unconditional next PUT. */
function requireVersion(etag: string | null, what: string): string {
  if (etag == null) throw new Error(`${what} answered without an ETag (is ETag in the CORS exposed headers?)`)
  return etag
}

export const ruleEditorApi = {
  async getEntityMatchers(type: string, topic: string): Promise<VersionedList<MatcherConfig>> {
    const r = await send<{ version: string; matchers: MatcherConfig[] }>(`/entities/${enc(type)}/sources/${enc(topic)}/matchers`)
    return { version: r.data.version, items: r.data.matchers }
  },

  async putEntityMatchers(type: string, topic: string, entries: EntityMatcherEntry[], ifMatch: string | null): Promise<VersionedList<MatcherConfig>> {
    const r = await send<MatcherConfig[]>(`/entities/${enc(type)}/sources/${enc(topic)}/matchers`,
      { method: 'PUT', body: JSON.stringify(entries), ifMatch })
    return { version: requireVersion(r.etag, 'PUT matchers'), items: r.data }
  },

  /** The ordered tagging rules; the body is a bare array, the version only the `ETag`. */
  async getTaggingRules(topic: string): Promise<VersionedList<TaggingRule>> {
    const r = await send<TaggingRule[]>(`/topics/${enc(topic)}/matchers`)
    return { version: requireVersion(r.etag, 'GET tagging rules'), items: r.data }
  },

  async putTaggingRules(topic: string, entries: TaggingRuleEntry[], ifMatch: string | null): Promise<VersionedList<TaggingRule>> {
    const r = await send<TaggingRule[]>(`/topics/${enc(topic)}/matchers`, { method: 'PUT', body: JSON.stringify(entries), ifMatch })
    return { version: requireVersion(r.etag, 'PUT tagging rules'), items: r.data }
  },

  /** The stored field list and its version (`storedFields`, `fieldsVersion` of the plan; the backend always sends both). */
  async getIndexFields(topic: string): Promise<VersionedList<IndexedFieldConfig>> {
    const plan = await ruleEditorApi.getIndexPlan(topic)
    if (plan.fieldsVersion == null) throw new Error('GET index plan answered without fieldsVersion (an older backend?)')
    return { version: plan.fieldsVersion, items: plan.storedFields ?? plan.fields }
  },

  async getIndexPlan(topic: string): Promise<IndexPlan> {
    return (await send<IndexPlan>(`/topics/${enc(topic)}/index`)).data
  },

  async putIndexFields(topic: string, fields: PreviewFieldEntry[], ifMatch: string | null): Promise<VersionedList<IndexedFieldConfig>> {
    const r = await send<IndexedFieldConfig[]>(`/topics/${enc(topic)}/index/fields`, { method: 'PUT', body: JSON.stringify(fields), ifMatch })
    return { version: requireVersion(r.etag, 'PUT index fields'), items: r.data }
  },

  async preview(topic: string, body: PreviewRequestBody, opts: { session?: string; signal?: AbortSignal } = {}): Promise<PreviewResponseBody> {
    if (opts.session !== undefined && !SESSION_PATTERN.test(opts.session)) {
      throw new Error(`${PREVIEW_SESSION_HEADER} must be a UUID, got '${opts.session}'`)
    }
    const r = await send<PreviewResponseBody>(`/topics/${enc(topic)}/index/preview`, {
      method: 'POST', body: JSON.stringify(body), headers: opts.session ? { [PREVIEW_SESSION_HEADER]: opts.session } : {}, signal: opts.signal,
    })
    return r.data
  },

  /** One sampled message's value and headers from `/timeline/record` (null on 404). */
  record(topic: string, source: StreamSource, at: { partition: number; offset: number; timestamp: string },
    signal?: AbortSignal): Promise<StreamRecord | null> {
    return streamTimelineApi.eventRecord({
      topic, partition: at.partition, offset: at.offset, timestamp: at.timestamp, recordedAt: at.timestamp, key: null,
      messageType: null, lane: '', colour: null, entity: null, preview: null,
    }, source, signal)
  },
}
