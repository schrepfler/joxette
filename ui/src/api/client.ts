import { problemFrom } from './problem'
import type { SolParam } from '../components/sol-editor/solParams'

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? 'http://localhost:8080'

/**
 * Base URL for every `com.joxette` REST controller, which are all mounted under
 * the `/v1` path prefix. Use this (not {@link API_BASE} directly) for any request
 * to a joxette-service endpoint. Non-`com.joxette` paths — Spring Boot Actuator
 * (`/actuator/**`), Swagger UI — are NOT prefixed and must use {@link API_BASE}.
 */
export const API_V1_BASE = `${API_BASE}/v1`

/**
 * The query parameter naming a cancellable read (timeline reads, the SOL preview), so the server can stop it when the
 * browser abandons it (`POST /timeline/requests/{id}/cancel`). A query parameter, not a header: a custom header would
 * make every cross-origin request preflighted. Added to the URL after any cache key was derived.
 */
export const REQUEST_ID_PARAM = 'requestId'

/**
 * Tells the server to stop request `id`; best effort. A CORS-simple POST (no body, no headers, so no preflight and no
 * API key needed), `keepalive` so it outlives a page being left.
 */
export function cancelOnServer(id: string): void {
  try {
    fetch(`${API_V1_BASE}/timeline/requests/${id}/cancel`, { method: 'POST', keepalive: true }).catch(() => {})
  } catch {
    // never let a cancel fail the caller
  }
}

// ---- Types ----

export interface TopicConfig {
  topic: string
  mode: string
  paused: boolean
  active: boolean
  consumerGroup?: string
  retentionDays?: number
  brokerId?: string | null
}

export interface CreateTopicRequest {
  topic: string
  mode?: string
  timePartition?: string
  maxFileSizeMb?: number
  maxRecordsPerFile?: number
  retentionDays?: number
  consumerGroup?: string
  startFrom?: string
  brokerId?: string
  createKafkaTopicIfAbsent?: boolean
  numPartitions?: number
  replicationFactor?: number
}

export interface UpdateTopicRequest {
  mode: string
  brokerId?: string | null
}

export interface EntityTypeConfig {
  entityType: string
  buckets: number
  retentionDays?: number
}

/** An entity-id matcher. Matchers run in `ordinal` order; the first id wins. `id` is the stable API key. */
export interface MatcherConfig {
  id?: number
  ordinal?: number
  /**
   * The matcher's optional name (the message shape it handles). Also written to the entity row's message_type;
   * absent/null = the entity row keeps the general row's label.
   */
  messageType?: string | null
  idSource: string
  idExpression: string
}

export interface EntitySourceConfig {
  entityType: string
  topic: string
  mode: string
  matchers: MatcherConfig[]
}

export interface CreateEntityRequest {
  type: string
  buckets?: number
  retentionDays?: number
}

export interface UpdateEntityRequest {
  buckets: number
}

export interface AddSourceRequest {
  topic: string
  mode?: string
  matchers?: MatcherConfig[]
}

export interface Header {
  key: string
  value: string
}

export interface PeekMessage {
  partition: number
  offset: number
  timestamp: string
  key: string | null
  value: string
  valueEncoding: 'utf8' | 'base64'
  headers: Header[]
}

export interface CassetteRecord {
  topic: string
  partition: number
  offset: number
  timestamp: string
  recordedAt: string
  key: string | null
  value: string | null
  headers: Header[]
  messageType: string | null
}

export interface EntityRecord {
  entityId: string
  messageType: string | null
  topic: string
  partition: number
  offset: number
  timestamp: string
  recordedAt: string
  key: string | null
  value: string | null
  headers: Header[]
}

export interface PagedResponse<T> {
  data: T[]
  nextCursor?: string
  hasMore: boolean
}

export interface SolTagSpan {
  from: number
  to: number
}

export interface SolMatchResponse {
  records: EntityRecord[]
  matched: boolean
  unexpectedNulls: string[]
  tags: Record<string, SolTagSpan>
  sequenceLength: number
  /** Topic queries: the last message searched, when the window holds more than one query searches. */
  searchedUntil?: string | null
}

export type SolSegmentKind = 'prefix' | 'tag' | 'gap' | 'suffix'

/** One pattern-element segment of an example, with recorded and replayed durations. */
export interface SolSegment {
  kind: SolSegmentKind
  label: string | null
  element: number | null
  from: number
  to: number
  count: number
  firstTs: string | null
  lastTs: string | null
  originalMs: number
  replayedMs: number
}

/** One row of the SOL sequence model: a tag (or unnamed gap) and its hit count. */
export interface SolModelRow {
  label: string | null
  gap: boolean
  count: number
  kind: SolSegmentKind
  element: number | null
  sourceStart: number | null
  sourceEnd: number | null
  medianOriginalMs: number | null
  p90OriginalMs: number | null
  /** Scanned sequences that got at least this far: the scanned total for prefix, the matched total for suffix. */
  reached: number
  /** The step allows zero events, so it can't lose a sequence. */
  optional: boolean
}

export interface SolShare { event: string; count: number; share: number }
export interface SolNextEvents { element: number; event: string; next: SolShare[] }

/** One example sequence from the batch SOL matcher. Spans index into `events`. */
export interface SolSequenceExample {
  entityId: string
  events: string[]
  tags: Record<string, SolTagSpan>
  matched: boolean
  truncated: boolean
  segments: SolSegment[]
  timestamps: string[]
  originalTotalMs: number
  replayedTotalMs: number
  /** The records the loader returned (pre-SOL), capped at 80. */
  recorded: SolRecordedEvent[]
  recordedTruncated: boolean
  /** Per reshaped event, the index in the full recorded list of its record; null if synthetic. */
  sources: (number | null)[]
  /** Per reshaped event, its schedule offset in ms. */
  offsetsMs: number[]
  pathNodes: number[]
  recordedPathNodes: number[]
  /** Per shown recorded record: whether any reshaped event (the full list, past the cap too) replays it. */
  recordedKept: boolean[]
  /** The final sequence's dims without `entity_id`, plus `split_count` when split. */
  fields: Record<string, unknown>
  /** Split pieces over `events` (one full piece when unsplit), each with its own dims; cut at the 80-event cap. */
  pieces: { from: number; to: number; fields: Record<string, unknown> }[]
  /** How many pieces start at or past the cap. */
  piecesCut: number
  /** Tag/gap spans of every later `match split` occurrence (occurrence 0 is `segments`), cut like them. */
  occurrences: SolOccurrence[]
}

/** One tag or gap span of a later `match split` occurrence; `from`/`to` index `events`. */
export interface SolOccurrence {
  occurrence: number
  kind: 'tag' | 'gap'
  label: string | null
  element: number
  from: number
  to: number
}

export interface SolRecordedEvent { event: string; ts: string; topic: string; partition: number; offset: number }

/** Aggregate result of POST /cassettes/entities/{type}/sol-examples. */
export interface SolSunburstNode {
  id: number
  name: string
  kind: 'root' | 'event' | 'tag' | 'gap'
  element: number | null
  count: number
  originalMsSum: number
  replayedMsSum: number | null
  reaches: Record<string, number>
  children: SolSunburstNode[]
}

/** An `ix_` index field SOL can read for an entity type (`GET /cassettes/entities/{type}/sol-fields`). */
export interface SolIndexField {
  /** Already `ix_`-prefixed. */
  name: string
  type: string
  source: string
  expression: string
  topics: string[]
}

/** A value and how many sampled messages have it. An integer beyond 2^53 - 1 is a text. */
export interface SolHintValue { value: string | number | boolean; count: number }

/** One field of an event's newest messages. */
export interface SolFieldHint {
  /** What follows `A[0].` in SOL. */
  name: string
  kind: 'text' | 'number' | 'boolean' | 'date' | 'list' | 'mixed'
  indexed: boolean
  /** Share of the sampled messages with the field; 0 = not known from the sample (an index field of a header or the key). */
  present: number
  distinct: number
  /** The most common values, when there are few. */
  values: SolHintValue[]
  example?: string
  min?: string | number
  max?: string | number
}

/** What the newest messages of each event look like: a sample, so a field that isn't there may still exist. */
export interface SolHints {
  sampledPerEvent: number
  events: { name: string; sampled: number; fields: SolFieldHint[] }[]
  /** There are more events than listed. */
  eventsCut: boolean
  /** Only messages recorded since then were looked at (the lake has more files than one request reads); absent = all. */
  recordedFrom?: string
}

/** `send(requestId)`, stopped on the server too when `signal` aborts before the response arrives. */
async function cancellable(signal: AbortSignal | undefined, send: (requestId: string | null) => Promise<Response>): Promise<Response> {
  if (!signal) return send(null)
  const id = crypto.randomUUID()
  const onAbort = () => cancelOnServer(id)
  signal.addEventListener('abort', onAbort, { once: true })
  try {
    return await send(id)
  } finally {
    // the response (or a failure) has arrived: nothing left to cancel
    signal.removeEventListener('abort', onAbort)
  }
}

async function postSolScan<T>(
  entityType: string, endpoint: 'sol-examples' | 'sol-groups', body: object, signal?: AbortSignal,
): Promise<T> {
  const href = `${API_V1_BASE}/cassettes/entities/${encodeURIComponent(entityType)}/${endpoint}`
  const res = await cancellable(signal, (id) => fetch(id ? `${href}?${REQUEST_ID_PARAM}=${id}` : href, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal,
  }))
  if (!res.ok) throw await problemFrom(res)
  return res.json() as Promise<T>
}

export interface SolBatchResult {
  /** Entities scanned. */
  totalSequences: number
  /** Distinct entities with events in the window and message types. */
  entityTotal: number
  matchedSequences: number
  model: SolModelRow[]
  examples: SolSequenceExample[]
  originalTotalMs: number
  replayedTotalMs: number
  matchOperation: number
  /** The query's `param` lines in order, with their declared defaults (not the values sent). */
  params: SolParam[]
  next: SolNextEvents[]
  sunburst: { replayed: SolSunburstNode; recorded: SolSunburstNode }
  /** Page mode: the cursor of the next page; missing or null after the last page. */
  nextCursor?: string | null
  /** Page mode: pages scanned by this request (always present there). */
  pagesScanned?: number | null
}

/** Body of a page-mode `sol-examples` request. */
export interface SolExamplesPageBody {
  query: string
  from?: string
  to?: string
  params?: Record<string, unknown>
  speed?: number
  messageTypes?: string[]
  cursor?: string | null
  includeUnmatched?: boolean
  /** Scans the entities in another order, the same one for the same number; absent = by id. */
  sample?: number
}

/** Body of a `sol-groups` request; it names the whole extent (`maxSequences`), not a page of it. */
export interface SolGroupsBody {
  query: string
  from?: string
  to?: string
  params?: Record<string, unknown>
  speed?: number
  messageTypes?: string[]
  maxSequences?: number
  /** A field, `#matched`, or absent for the server's default (echoed in the answer). */
  groupBy?: string
  measure?: string
  /** Scan pages again that were scanned longer ago than the server's page max age (60 s by default). */
  refresh?: boolean
  /** As in the preview: which entities come first. */
  sample?: number
}

export type SolGroupFieldKind = 'number' | 'duration' | 'boolean' | 'text'
export interface SolGroupField { name: string; kind: SolGroupFieldKind }

/** One group (or All, or Other). Durations are milliseconds; NaN, infinities and integers past 2^53 − 1 come as text. */
export interface SolGroupRow {
  value: string | number | boolean | null
  units: number
  matched: number
  /** Null when no unit has events. */
  medianOriginalMs: number | null
  medianReplayedMs: number | null
  /** Units with a number in the measure field, which `sum` and `average` cover. */
  measureCount: number
  sum: number | null
  average: number | null
}

/** Answer of POST /cassettes/entities/{type}/sol-groups. */
export interface SolGroupsResult {
  unit: 'sequence' | 'piece'
  hasMatch: boolean
  matchedFilterSkipped: boolean
  /** Units that the skipped `filter MATCHED` would have removed. */
  restored: number
  /** The scan stopped before the page that would pass 200,000 units: `scanned` says how far it got. */
  unitLimitReached: boolean
  scanned: number
  entityTotal: number
  /** Scanned entities the query left without a unit; no row counts them. */
  empty: number
  /** Scanned entities with an event left after the whole query. */
  remaining: number
  hasMore: boolean
  fields: SolGroupField[]
  /** The grouping used; null when there is only the All row. */
  groupBy: string | null
  measure: string | null
  all: SolGroupRow
  groups: SolGroupRow[]
  /** The units of the `otherValues` groups past the 200 largest. */
  other: SolGroupRow | null
  otherValues: number
}

export interface SolExamplesOptions {
  from?: string
  to?: string
  maxSequences?: number
  exampleLimit?: number
  params?: Record<string, unknown>
  speed?: number
  messageTypes?: string[]
  sample?: number
  /** Only these entities (at most 20), matched or not, in this order. */
  entityIds?: string[]
  signal?: AbortSignal
}

export interface EntityInfo {
  entityType: string
  entityId: string
  firstSeen: string
  lastSeen: string
  messageCount: number
  sourceTopics: string[]
  lastMessageType: string | null
}

export interface CassetteStats {
  topic: string
  tableName: string
  rowCount: number
  /** Bytes: Parquet on object storage plus an estimate for the rows still inlined in the catalog. */
  estimatedSizeBytes: number
  /** Parquet bytes on object storage. */
  flushedSizeBytes: number
  /** Rows still inlined in the catalog, not yet flushed to Parquet. */
  inlinedRows: number
}

export interface EntityStats {
  entityType: string
  entityId: string
  messageCount: number
  firstMessage: string | null
  lastMessage: string | null
  firstSeen: string | null
  lastSeen: string | null
  countByTopic: Record<string, number>
}

export interface EntityFileLocation {
  fileCount: number
  /** Candidate files DuckLake's catalog expected but couldn't read (transient object-store I/O failure). fileCount excludes these — a non-zero value here means fileCount may be an undercount. */
  filesUnavailable: number
  objectStoreDirectory: string | null
  storageConsoleUrl: string | null
}

// ---- Entity output modes ----

export interface StateResult {
  state: Record<string, unknown> | null
  asOf: string | null
  eventCount: number
}

export interface DiffRecord {
  event: EntityRecord
  changedFields: string[] | null
  before: Record<string, unknown> | null
}

export interface PortraitResult {
  entityId: string
  entityType: string
  eventCount: number
  firstSeen: string | null
  lastSeen: string | null
  topicBreakdown: Record<string, number>
  recentEvents: EntityRecord[]
  currentState: Record<string, unknown> | null
}

// ---- Named Derived Streams ----

export interface StreamSourceOptions {
  messageTypes?: string[]
  from?: string
  to?: string
  lastN?: number
  dedup?: 'offset' | 'value' | 'none'
}

export interface StreamDefinition {
  id: string
  name: string
  entityType: string
  entityId?: string | null
  source?: StreamSourceOptions | null
  sol?: string | null
  solOutput?: 'events' | 'annotated' | 'summary'
  output?: 'events' | 'state' | 'diff' | 'snapshot'
  stateFold?: 'merge_patch' | 'last_value' | 'last_per_topic' | null
  responseFormat?: 'events' | 'timeline' | 'portrait'
  createdAt: string
  updatedAt: string
  /** What `sol` declares, computed by the server on every answer and never sent; absent without SOL or when it doesn't parse. */
  solParams?: SolParam[]
}

export interface CreateStreamRequest {
  id: string
  name: string
  entityType: string
  entityId?: string | null
  source?: StreamSourceOptions | null
  sol?: string | null
  solOutput?: string
  output?: string
  stateFold?: string | null
  responseFormat?: string
}

export type UpdateStreamRequest = Omit<CreateStreamRequest, 'id'>

export interface CompactionRun {
  id: number
  startedAt: string
  completedAt: string | null
  status: string
  triggeredBy: string
  targets: string[] | null
  entityBucketsCompacted: number
  generalPartitionsCompacted: number
  errorMessage: string | null
}

export interface CompactionStatus {
  lastRun: CompactionRun | null
  nextScheduledRun: string | null
  running: boolean
}

export interface TriggerRequest {
  targets?: string[]
}

export interface CompactionConfig {
  schedule: string
  entity: {
    lookbackDays: number
    minFilesPerBucket: number
    targetFileSizeMb: number
  }
  general: {
    enabled: boolean
    lookbackDays: number
    minFilesPerPartition: number
    targetFileSizeMb: number
  }
}

export interface TopicLag {
  topic: string
  totalLag: number
  lagByPartition: Record<string, number>
}

export interface HealthStatus {
  status: string
  activeRecorders: string[]
  consumerLag: TopicLag[]
  catalogSizeBytes: number
  inlinedDataSizeBytes: number
  catalogPath: string
  recordingEnabled?: boolean
  /** This node runs scheduled compaction/retention: joxette.compaction.enabled and the 'compaction' role. */
  compactionEnabled?: boolean
  /** This node's effective roles (joxette.roles; unset/'all' = every role), sorted. Only 'compaction' is enforced. */
  roles?: string[]
  /**
   * Cluster-level: some node with the 'compaction' role is available (catalog mode: this node or a live
   * joxette_instances row; pekko-management: a reachable, Up member). Informational; the node stays UP.
   */
  compactionNodeAvailable?: boolean
}

export interface SnapshotInfo {
  name: string
  createdAt: string
  sizeBytes: number
}

// ---- Transform types ----

export interface TransformPreset {
  name: string
  description?: string
  steps: import('../transforms/types').TransformStep[]
  fragments?: import('../transforms/types').FragmentDefinition[]
  createdAt?: string
  updatedAt?: string
}

export interface CreatePresetRequest {
  name: string
  description?: string
  steps: import('../transforms/types').TransformStep[]
}

export interface UpdatePresetRequest {
  description?: string
  steps: import('../transforms/types').TransformStep[]
}

/** Preview request body for POST /cassettes/{mode}/preview-transforms */
export interface PreviewTransformsRequest {
  mode: 'topic' | 'entity'
  topic?: string
  entityType?: string
  entityId?: string
  steps: import('../transforms/types').TransformStep[]
  limit?: number
}

export interface PreviewTransformsResponse {
  original: CassetteRecord | EntityRecord
  transformed: CassetteRecord | EntityRecord
}

// ---- Replay-to-topic types ----

export type ReplaySpeed = 0.5 | 1 | 2 | 5

export type PartitionStrategy = 'DEFAULT' | 'PRESERVE' | 'MODULO'

export interface ReplayToTopicRequest {
  targetTopic?: string
  from?: string        // ISO-8601 Instant; topic replay only
  to?: string          // ISO-8601 Instant; topic replay only
  transforms?: ReplayTransformConfig
  /** Per-source-topic routing overrides (entity replay). */
  topicMappings?: Record<string, string>
  /** Partition routing strategy. Defaults to DEFAULT on the server. */
  partitionStrategy?: PartitionStrategy
}

/** A JSONPath field replacement: a literal `value` or `generate: 'uuid'`, not both. */
export interface FieldSubstitution {
  path: string
  value?: string | null
  generate?: 'uuid' | null
}

export interface ReplayTransformConfig {
  restamp?: boolean
  fieldSubstitutions?: FieldSubstitution[]
}

/** Body of POST /streams/{id}/replay-to-topic and /replay-estimate. */
export interface StreamReplayRequest {
  targetTopic?: string
  topicMappings?: Record<string, string>
  partitionStrategy?: PartitionStrategy
  transforms?: ReplayTransformConfig
  from?: string
  to?: string
  entityId?: string
  params?: Record<string, unknown>
}

export interface ReplayEstimate {
  entities: number
  messages: number
  sampledEntities: number
  sampledMatched: number
  replayedMs: number
  sampled: boolean
}

export interface ReplayProgress {
  status: 'in_progress' | 'completed' | 'failed'
  targetTopic: string
  sentCount: number
  errorCount: number
  currentTimestamp?: string
  errorMessage?: string
}

// ---- HTTP helpers ----

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_V1_BASE}${path}`, {
    headers: { 'Content-Type': 'application/json', ...init?.headers },
    ...init,
  })
  if (!res.ok) {
    const text = await res.text().catch(() => '')
    throw new Error(`HTTP ${res.status} ${res.statusText}: ${text}`)
  }
  if (res.status === 204) return undefined as unknown as T
  return res.json() as Promise<T>
}

type QueryParams = Record<string, string | number | undefined | null>

function buildQuery(params: QueryParams): string {
  const entries = Object.entries(params).filter(([, v]) => v != null && v !== '')
  if (entries.length === 0) return ''
  return '?' + entries.map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(String(v))}`).join('&')
}

// ---- SOL recipes ----

export type SolPlaceholderType = 'tag' | 'event' | 'field' | 'operator' | 'value' | 'duration' | 'number' | 'string'

/** A reusable SOL snippet with `{{name:type}}` blanks; `appliesTo` names what it is offered on. */
export interface SolRecipe {
  id: string
  name: string
  template: string
  appliesTo: string[]
  placeholders: { name: string; type: SolPlaceholderType }[]
  builtIn: boolean
}

/** A write that fails with its problem body, so that a dialog can show the server's text. */
async function writeRecipe(path: string, init: RequestInit): Promise<Response> {
  const res = await fetch(`${API_V1_BASE}/sol-recipes${path}`, { headers: { 'Content-Type': 'application/json' }, ...init })
  if (!res.ok) throw await problemFrom(res)
  return res
}

export const solRecipesApi = {
  list: () => request<SolRecipe[]>('/sol-recipes'),
  create: async (body: { id: string; name: string; template: string; appliesTo: string[] }) =>
    await (await writeRecipe('', { method: 'POST', body: JSON.stringify(body) })).json() as SolRecipe,
  update: async (id: string, body: { name: string; template: string; appliesTo: string[] }) =>
    await (await writeRecipe(`/${encodeURIComponent(id)}`, { method: 'PUT', body: JSON.stringify(body) })).json() as SolRecipe,
  remove: async (id: string) => { await writeRecipe(`/${encodeURIComponent(id)}`, { method: 'DELETE' }) },
}

// ---- Topics ----

export const topicsApi = {
  list: () => request<TopicConfig[]>('/topics'),
  create: (body: CreateTopicRequest) => request<TopicConfig>('/topics', { method: 'POST', body: JSON.stringify(body) }),
  get: (topic: string) => request<TopicConfig>(`/topics/${encodeURIComponent(topic)}`),
  update: (topic: string, body: UpdateTopicRequest) =>
    request<TopicConfig>(`/topics/${encodeURIComponent(topic)}`, { method: 'PUT', body: JSON.stringify(body) }),
  updateRetention: (topic: string, retentionDays: number) =>
    request<void>(`/topics/${encodeURIComponent(topic)}/retention`, { method: 'PUT', body: JSON.stringify({ retention_days: retentionDays }) }),
  delete: (topic: string) => request<void>(`/topics/${encodeURIComponent(topic)}`, { method: 'DELETE' }),
  pause: (topic: string) => request<TopicConfig>(`/topics/${encodeURIComponent(topic)}/pause`, { method: 'POST' }),
  resume: (topic: string) => request<TopicConfig>(`/topics/${encodeURIComponent(topic)}/resume`, { method: 'POST' }),
}

// ---- Entities ----

export const entitiesApi = {
  list: () => request<EntityTypeConfig[]>('/entities'),
  create: (body: CreateEntityRequest) => request<EntityTypeConfig>('/entities', { method: 'POST', body: JSON.stringify(body) }),
  get: (type: string) => request<EntityTypeConfig>(`/entities/${encodeURIComponent(type)}`),
  update: (type: string, body: UpdateEntityRequest) =>
    request<EntityTypeConfig>(`/entities/${encodeURIComponent(type)}`, { method: 'PUT', body: JSON.stringify(body) }),
  updateRetention: (type: string, retentionDays: number) =>
    request<void>(`/entities/${encodeURIComponent(type)}/retention`, { method: 'PUT', body: JSON.stringify({ retention_days: retentionDays }) }),
  delete: (type: string) => request<void>(`/entities/${encodeURIComponent(type)}`, { method: 'DELETE' }),
  getSources: (type: string) => request<EntitySourceConfig[]>(`/entities/${encodeURIComponent(type)}/sources`),
  addSource: (type: string, body: AddSourceRequest) =>
    request<EntitySourceConfig>(`/entities/${encodeURIComponent(type)}/sources`, { method: 'POST', body: JSON.stringify(body) }),
  deleteSource: (type: string, topic: string) =>
    request<void>(`/entities/${encodeURIComponent(type)}/sources/${encodeURIComponent(topic)}`, { method: 'DELETE' }),
}

// ---- Cassettes ----

/** Sort direction for paged and streaming cassette replay. Default 'asc' on the backend. */
export type Order = 'asc' | 'desc'

export type CassetteTopicParams = QueryParams & {
  from?: string
  to?: string
  partition?: number
  offset_from?: number
  offset_to?: number
  limit?: number
  cursor?: string
  order?: Order
}

export type EntitySortBy = 'id' | 'lastActive' | 'mostMessages'

export type EntityListParams = QueryParams & {
  limit?: number
  cursor?: string
  sortBy?: EntitySortBy
}

export type EntitySearchParams = QueryParams & {
  q?: string
  limit?: number
  cursor?: string
  sortBy?: EntitySortBy
}

export type EntityRecordsParams = {
  from?: string
  to?: string
  limit?: number
  cursor?: string
  order?: Order
  messageTypes?: string[]
}

export interface ValueCount {
  value: string | null
  count: number
}

export interface CassetteSummary {
  totalRecords: number
  from: string | null
  to: string | null
  dimensions: Record<string, ValueCount[]>
}

export type CassetteSummaryParams = QueryParams & {
  from?: string
  to?: string
}

export const cassettesApi = {
  getTopicRecords: (topic: string, params?: CassetteTopicParams, signal?: AbortSignal) =>
    request<PagedResponse<CassetteRecord>>(`/cassettes/topics/${encodeURIComponent(topic)}${buildQuery(params ?? {})}`, signal ? { signal } : undefined),
  getTopicStats: (topic: string) =>
    request<CassetteStats>(`/cassettes/topics/${encodeURIComponent(topic)}/stats`),
  getTopicSummary: (topic: string, params?: CassetteSummaryParams) =>
    request<CassetteSummary>(`/cassettes/topics/${encodeURIComponent(topic)}/summary${buildQuery(params ?? {})}`),
  compactTopic: (topic: string) =>
    request<void>(`/cassettes/topics/${encodeURIComponent(topic)}/compact`, { method: 'POST' }),
  truncateTopic: (topic: string, before: string) =>
    request<{ deleted: number }>(`/cassettes/topics/${encodeURIComponent(topic)}/truncate`, { method: 'POST', body: JSON.stringify({ before }) }),
  truncateEntityType: (type: string, before: string) =>
    request<{ deleted: number }>(`/cassettes/entities/${encodeURIComponent(type)}/truncate`, { method: 'POST', body: JSON.stringify({ before }) }),
  listEntities: (entityType: string, params?: EntityListParams) =>
    request<PagedResponse<EntityInfo>>(`/cassettes/entities/${encodeURIComponent(entityType)}${buildQuery(params ?? {})}`),
  searchEntities: (entityType: string, params?: EntitySearchParams) =>
    request<PagedResponse<EntityInfo>>(`/cassettes/entities/${encodeURIComponent(entityType)}/search${buildQuery(params ?? {})}`),
  getEntityRecords: (entityType: string, entityId: string, params?: EntityRecordsParams, signal?: AbortSignal) => {
    const { messageTypes, ...rest } = params ?? {}
    const messageTypesParam = messageTypes && messageTypes.length > 0 ? messageTypes.join(',') : undefined
    return request<PagedResponse<EntityRecord>>(
      `/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}`
      + buildQuery({ ...rest, message_types: messageTypesParam }),
      signal ? { signal } : undefined,
    )
  },
  getEntityStats: (entityType: string, entityId: string) =>
    request<EntityStats>(`/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/stats`),
  getEntitySummary: (entityType: string, entityId: string, params?: CassetteSummaryParams) =>
    request<CassetteSummary>(`/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/summary${buildQuery(params ?? {})}`),
  getEntityFileLocation: (entityType: string, entityId: string) =>
    request<EntityFileLocation>(`/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/storage`),
  /** GDPR delete. Throws `ApiProblem` (problem.ts) so callers can read `reason` and `Retry-After` (see `eraseRetry.ts`). */
  deleteEntity: async (entityType: string, entityId: string, signal?: AbortSignal): Promise<{ deleted: number }> => {
    const res = await fetch(`${API_V1_BASE}/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}`, {
      method: 'DELETE',
      signal, // aborting is safe: the erase is recorded and idempotent
      headers: { 'Content-Type': 'application/json' },
    })
    if (!res.ok) throw await problemFrom(res)
    return res.json() as Promise<{ deleted: number }>
  },
  listSnapshots: () => request<SnapshotInfo[]>('/cassettes/snapshots'),
  createSnapshot: (body?: { name?: string }) =>
    request<SnapshotInfo>('/cassettes/snapshots', { method: 'POST', body: JSON.stringify(body ?? {}) }),
  restoreSnapshot: (name: string) =>
    request<void>(`/cassettes/snapshots/${encodeURIComponent(name)}/restore`, { method: 'POST' }),
  /** Export catalog snapshot directly to the configured object-storage bucket. */
  exportSnapshotToObjectStore: (body?: { name?: string }) =>
    request<SnapshotInfo>('/cassettes/snapshots/export-to-object-store', {
      method: 'POST',
      body: JSON.stringify(body ?? {}),
    }),
  /**
   * Rebuild the known_entities registry by scanning all entity cassette tables.
   *
   * `recoverOrphanedFiles` opts into the disaster-recovery fallback (scanning raw Parquet
   * on object storage) for tables the catalog has zero live rows AND zero tracked file
   * history for — the state consistent with a lost/reset `.ducklake` catalog file. Without
   * it, a table in that state is left alone. Only pass `true` after confirming the catalog
   * was actually lost, not as a routine default — see `docs/clustering-deployment.md`.
   */
  rebuildKnownEntities: (recoverOrphanedFiles?: boolean) =>
    request<{ rebuilt: number }>(`/cassettes/entities/rebuild-known-entities${buildQuery({ recoverOrphanedFiles: recoverOrphanedFiles ? 'true' : undefined })}`, { method: 'POST' }),

  getTopicFields: (topic: string, limit = 500) =>
    request<{ fields: string[] }>(`/cassettes/topics/${encodeURIComponent(topic)}/fields?limit=${limit}`)
      .then(r => r.fields),

  getEntityFields: (entityType: string, limit = 500) =>
    request<{ fields: string[] }>(`/cassettes/entities/${encodeURIComponent(entityType)}/fields?limit=${limit}`)
      .then(r => r.fields),

  getEntitySolFields: (entityType: string) =>
    request<{ indexFields: SolIndexField[] }>(`/cassettes/entities/${encodeURIComponent(entityType)}/sol-fields`)
      .then(r => r.indexFields ?? []),

  /** Fields and common values of each event's newest messages in the window; may answer 503 when it takes too long. */
  solHints: async (entityType: string, window: { from?: string; to?: string }, signal?: AbortSignal): Promise<SolHints> => {
    const path = `${API_V1_BASE}/cassettes/entities/${encodeURIComponent(entityType)}/sol-hints`
    const res = await cancellable(signal, (id) =>
      fetch(path + buildQuery({ from: window.from, to: window.to, [REQUEST_ID_PARAM]: id }), { signal }))
    if (!res.ok) throw await problemFrom(res)
    return res.json() as Promise<SolHints>
  },

  getTopicMessageTypes: (topic: string, limit = 500) =>
    request<{ messageTypes: string[] }>(`/cassettes/topics/${encodeURIComponent(topic)}/message-types?limit=${limit}`)
      .then(r => r.messageTypes),

  getEntityMessageTypes: (entityType: string, limit = 500) =>
    request<{ messageTypes: string[] }>(`/cassettes/entities/${encodeURIComponent(entityType)}/message-types?limit=${limit}`)
      .then(r => r.messageTypes),

  /** Find sequences matching a SequenceQuery across a topic or entity cassette. */
  matchSequences: (
    mode: 'topic' | 'entity',
    params: { topic?: string; entityType?: string },
    query: import('../transforms/types').SequenceQuery,
  ): Promise<import('../transforms/types').SequenceMatchResponse> => {
    if (mode === 'topic' && params.topic) {
      return request(`/cassettes/topics/${encodeURIComponent(params.topic)}/match-sequences`, {
        method: 'POST',
        body: JSON.stringify(query),
      })
    }
    if (mode === 'entity' && params.entityType) {
      return request(`/cassettes/entities/${encodeURIComponent(params.entityType)}/match-sequences`, {
        method: 'POST',
        body: JSON.stringify(query),
      })
    }
    return Promise.reject(new Error('Invalid mode or missing topic/entityType params'))
  },

  /** Build a sunburst prefix-tree hierarchy for all sequences of an entity type. */
  buildSunburst: (
    entityType: string,
    req: { from?: string; to?: string; maxSteps?: number; minAngleDeg?: number; maxEntities?: number; solQuery?: string },
  ) =>
    request<import('../components/SunburstChart').SunburstData>(
      `/cassettes/entities/${encodeURIComponent(entityType)}/sunburst`,
      { method: 'POST', body: JSON.stringify(req) },
    ),

  /** Run a SOL query against a single entity's event sequence. */
  solMatchEntity: (
    entityType: string,
    entityId: string,
    query: string,
    from?: string,
    to?: string,
  ) =>
    request<SolMatchResponse>(
      `/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/sol-match`,
      { method: 'POST', body: JSON.stringify({ query, from, to }) },
    ),

  /** Run a SOL query against a topic cassette (flat sequence); an aborted `signal` stops it on the server too. */
  solMatchTopic: async (
    topic: string,
    query: string,
    from?: string,
    to?: string,
    typeField?: string,
    signal?: AbortSignal,
  ): Promise<SolMatchResponse> => {
    const href = `${API_V1_BASE}/cassettes/topics/${encodeURIComponent(topic)}/sol-match`
    const res = await cancellable(signal, (id) => fetch(id ? `${href}?${REQUEST_ID_PARAM}=${id}` : href, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ query, from, to, typeField: typeField || undefined }),
      signal,
    }))
    if (!res.ok) throw await problemFrom(res)
    return res.json() as Promise<SolMatchResponse>
  },

  /** Run a SOL query across many entity sequences — examples-pane data. */
  solExamples: async (entityType: string, query: string, opts: SolExamplesOptions = {}): Promise<SolBatchResult> => {
    const { signal, ...rest } = opts
    return postSolScan(entityType, 'sol-examples', { query, ...rest }, signal)
  },

  /** One cursor page of the SOL preview (`paged: true`); an omitted `cursor` starts at the first entity. */
  solExamplesPage: (entityType: string, body: SolExamplesPageBody, signal?: AbortSignal): Promise<SolBatchResult> =>
    postSolScan(entityType, 'sol-examples', { ...body, cursor: body.cursor ?? undefined, paged: true }, signal),

  /** The first `maxSequences` sequences grouped by one field: the stream editor's Table tab. */
  solGroups: (entityType: string, body: SolGroupsBody, signal?: AbortSignal): Promise<SolGroupsResult> =>
    postSolScan(entityType, 'sol-groups', body, signal),

  /** Dry-run: apply a transform pipeline to the first N records and return before/after pairs. */
  previewTransforms: (req: PreviewTransformsRequest) => {
    const { mode, topic, entityType, entityId, steps, limit = 5 } = req
    if (mode === 'topic' && topic) {
      return request<PreviewTransformsResponse[]>(
        `/cassettes/topics/${encodeURIComponent(topic)}/replay`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
          body: JSON.stringify({ transform: steps, limit }),
        },
      ).then(paged => {
        // The POST /replay endpoint returns a PagedResponse; adapt to PreviewTransformsResponse[]
        const p = paged as unknown as { data: CassetteRecord[] }
        return (p.data ?? []).map(r => ({ original: r, transformed: r })) as PreviewTransformsResponse[]
      })
    }
    if (mode === 'entity' && entityType && entityId) {
      return request<PreviewTransformsResponse[]>(
        `/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/replay`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
          body: JSON.stringify({ transform: steps, limit }),
        },
      ).then(paged => {
        const p = paged as unknown as { data: EntityRecord[] }
        return (p.data ?? []).map(r => ({ original: r, transformed: r })) as PreviewTransformsResponse[]
      })
    }
    return Promise.reject(new Error('Invalid mode or missing topic/entity params'))
  },
}

// ---- Entity output-mode helpers ----

export const entityOutputApi = {
  getState: (entityType: string, entityId: string, params?: { from?: string; to?: string; stateFold?: string }) =>
    request<StateResult>(
      `/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/replay`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
        body: JSON.stringify({ output: 'state', stateFold: params?.stateFold ?? 'merge_patch', from: params?.from, to: params?.to }),
      },
    ),

  getDiff: (entityType: string, entityId: string, params?: { from?: string; to?: string }) =>
    request<PagedResponse<DiffRecord>>(
      `/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/replay`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
        body: JSON.stringify({ output: 'diff', ...params }),
      },
    ).then(r => r.data),

  getPortrait: (entityType: string, entityId: string, params?: { from?: string; to?: string }) =>
    request<PortraitResult>(
      `/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/replay`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
        body: JSON.stringify({ responseFormat: 'portrait', ...params }),
      },
    ),
}

// ---- Named Derived Streams API ----

export const streamsApi = {
  list: (entityType?: string) =>
    request<StreamDefinition[]>(`/streams${entityType ? `?entity_type=${encodeURIComponent(entityType)}` : ''}`),
  get: (id: string) =>
    request<StreamDefinition>(`/streams/${encodeURIComponent(id)}`),
  create: (req: CreateStreamRequest) =>
    request<StreamDefinition>('/streams', { method: 'POST', body: JSON.stringify(req) }),
  update: (id: string, req: UpdateStreamRequest) =>
    request<StreamDefinition>(`/streams/${encodeURIComponent(id)}`, { method: 'PUT', body: JSON.stringify(req) }),
  delete: (id: string) =>
    request<void>(`/streams/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  /** Pull query: evaluates the stream against the given entityId and returns paged records/state/etc. */
  pull: (id: string, entityId?: string) =>
    request<PagedResponse<EntityRecord>>(
      `/streams/${encodeURIComponent(id)}${entityId ? `?entity_id=${encodeURIComponent(entityId)}` : ''}`
    ),
  /** How many entities/messages a stream replay covers and how long it takes. Throws `ApiProblem`. */
  estimate: async (id: string, body: StreamReplayRequest, speed: number, signal?: AbortSignal): Promise<ReplayEstimate> => {
    const res = await fetch(`${API_V1_BASE}/streams/${encodeURIComponent(id)}/replay-estimate?speed=${encodeURIComponent(String(speed))}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
      signal,
    })
    if (!res.ok) throw await problemFrom(res)
    return res.json() as Promise<ReplayEstimate>
  },
}

// ---- Field suggestions ----

export type FieldContext = { mode: 'topic' | 'entity'; topic?: string; entityType?: string }

export function fetchFieldSuggestions(ctx: FieldContext): Promise<string[]> {
  if (ctx.mode === 'topic' && ctx.topic) return cassettesApi.getTopicFields(ctx.topic)
  if (ctx.mode === 'entity' && ctx.entityType) return cassettesApi.getEntityFields(ctx.entityType)
  return Promise.reject(new Error('Invalid field context'))
}

// ---- Streaming ----

export type StreamMode = 'json' | 'sse' | 'ndjson'

export type TopicStreamParams = {
  from?: string
  to?: string
  partition?: number
  offset_from?: number
  offset_to?: number
  order?: Order
}

export type EntityStreamParams = {
  from?: string
  to?: string
  order?: Order
  messageTypes?: string[]
}

export async function streamLines(
  url: string,
  accept: string,
  onLine: (line: string) => void,
  onDone: () => void,
  onError: (err: Error) => void,
  signal: AbortSignal,
  postBody?: string,
): Promise<void> {
  let res: Response
  try {
    res = await fetch(url, postBody != null
      ? { method: 'POST', headers: { Accept: accept, 'Content-Type': 'application/json' }, body: postBody, signal }
      : { headers: { Accept: accept }, signal }
    )
  } catch (e) {
    if ((e as Error).name === 'AbortError') return
    onError(e as Error)
    return
  }
  if (!res.ok) {
    const text = await res.text().catch(() => '')
    onError(new Error(`HTTP ${res.status}: ${text}`))
    return
  }
  const reader = res.body!.getReader()
  const decoder = new TextDecoder()
  let buf = ''
  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      buf += decoder.decode(value, { stream: true })
      const lines = buf.split('\n')
      buf = lines.pop() ?? ''
      for (const raw of lines) {
        // Normalize CRLF.
        const line = raw.endsWith('\r') ? raw.slice(0, -1) : raw
        // Drop SSE comment lines (e.g. ":heartbeat") silently — these are
        // keepalives from the follow-mode backend and must never reach the
        // record parser.
        if (line.startsWith(':')) continue
        onLine(line)
      }
    }
    const tail = buf.endsWith('\r') ? buf.slice(0, -1) : buf
    if (tail && !tail.startsWith(':')) onLine(tail)
    onDone()
  } catch (e) {
    if ((e as Error).name === 'AbortError') return
    onError(e as Error)
  }
}

function extractData(line: string, isSse: boolean): string | null {
  if (isSse) return line.startsWith('data:') ? line.slice(5).trim() : null
  const t = line.trim()
  return t || null
}

/** Backend-emitted status transitions for follow-mode streams. */
export type StreamStatusEvent = 'follow' | 'overflow'

export interface RecordStreamCallbacks<R> {
  onRecord: (r: R) => void
  /** Optional: receive follow-mode status transitions (follow preamble, overflow terminal). */
  onStatus?: (event: StreamStatusEvent) => void
  onDone: () => void
  onError: (e: Error) => void
}

/**
 * Build an SSE event parser. The parser consumes lines emitted by
 * {@link streamLines} (one line at a time, including blank lines as
 * SSE-block terminators) and dispatches on blank-line boundaries:
 *  - blocks whose `event:` is `message` (the SSE default) → onRecord
 *  - blocks with an explicit `event:` name → onEvent(name, data)
 *
 * Heartbeat `:`-prefixed comment lines are already dropped by streamLines.
 */
function createSseParser(
  onRecord: (json: string) => void,
  onEvent: (name: string, json: string) => void,
): (line: string) => void {
  let currentEvent: string | null = null
  const dataBuf: string[] = []
  return (line: string) => {
    // SSE block terminator (blank line, possibly trailing \r).
    if (line === '' || line === '\r') {
      if (dataBuf.length > 0) {
        const data = dataBuf.join('\n')
        if (currentEvent == null || currentEvent === 'message') onRecord(data)
        else onEvent(currentEvent, data)
      }
      currentEvent = null
      dataBuf.length = 0
      return
    }
    if (line.startsWith('event:')) {
      currentEvent = line.slice(6).trim()
    } else if (line.startsWith('data:')) {
      // Strip single leading space after `data:` per the SSE spec.
      const v = line.slice(5)
      dataBuf.push(v.startsWith(' ') ? v.slice(1) : v)
    }
    // Ignore id:, retry:, and unknown fields.
  }
}

type EventEnvelope = { event?: string }

function readEventName(evt: unknown): string | null {
  if (evt == null || typeof evt !== 'object') return null
  const e = (evt as EventEnvelope).event
  return typeof e === 'string' ? e : null
}

/** Build an NDJSON line handler that distinguishes records from status events. */
function createNdjsonHandler<R>(
  onRecord: (r: R) => void,
  onStatus: ((e: StreamStatusEvent) => void) | undefined,
): (line: string) => void {
  return (line: string) => {
    const data = extractData(line, false)
    if (!data) return
    let parsed: unknown
    try { parsed = JSON.parse(data) } catch { return }
    const eventName = readEventName(parsed)
    if (eventName != null) {
      // Any envelope with a top-level `event` is a backend status line.
      // Surface follow/overflow; silently drop heartbeats and unknowns.
      if (eventName === 'follow' || eventName === 'overflow') onStatus?.(eventName)
      return
    }
    onRecord(parsed as R)
  }
}

export function streamTopicRecords(
  topic: string,
  mode: 'sse' | 'ndjson',
  params: TopicStreamParams & { follow?: boolean },
  callbacks: RecordStreamCallbacks<CassetteRecord>,
): AbortController {
  const { follow, ...rest } = params
  const query = buildQuery(follow ? { ...rest, follow: 'true' } : rest)
  const url = `${API_V1_BASE}/cassettes/topics/${encodeURIComponent(topic)}${query}`
  const accept = mode === 'sse' ? 'text/event-stream' : 'application/x-ndjson'
  const ctrl = new AbortController()
  const onLine = mode === 'sse'
    ? createSseParser(
        (data) => { try { callbacks.onRecord(JSON.parse(data) as CassetteRecord) } catch { /* skip */ } },
        (name) => {
          if (name === 'follow' || name === 'overflow') callbacks.onStatus?.(name)
        },
      )
    : createNdjsonHandler<CassetteRecord>(callbacks.onRecord, callbacks.onStatus)
  void streamLines(url, accept, onLine, callbacks.onDone, callbacks.onError, ctrl.signal)
  return ctrl
}

export function streamEntityRecords(
  entityType: string,
  entityId: string,
  mode: 'sse' | 'ndjson',
  params: EntityStreamParams & { follow?: boolean },
  callbacks: RecordStreamCallbacks<EntityRecord>,
): AbortController {
  const { follow, messageTypes, ...rest } = params
  const filters = { ...rest, message_types: messageTypes && messageTypes.length > 0 ? messageTypes.join(',') : undefined }
  const query = buildQuery(follow ? { ...filters, follow: 'true' } : filters)
  const url = `${API_V1_BASE}/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}${query}`
  const accept = mode === 'sse' ? 'text/event-stream' : 'application/x-ndjson'
  const ctrl = new AbortController()
  const onLine = mode === 'sse'
    ? createSseParser(
        (data) => { try { callbacks.onRecord(JSON.parse(data) as EntityRecord) } catch { /* skip */ } },
        (name) => {
          if (name === 'follow' || name === 'overflow') callbacks.onStatus?.(name)
        },
      )
    : createNdjsonHandler<EntityRecord>(callbacks.onRecord, callbacks.onStatus)
  void streamLines(url, accept, onLine, callbacks.onDone, callbacks.onError, ctrl.signal)
  return ctrl
}

// Exported for unit tests only.
export const __testables = { createSseParser, createNdjsonHandler }

/** Stream topic records via POST with a full transform pipeline (SSE). */
export function streamTopicRecordsWithTransform(
  topic: string,
  steps: import('../transforms/types').TransformStep[],
  params: TopicStreamParams,
  callbacks: { onRecord: (r: CassetteRecord) => void; onDone: () => void; onError: (e: Error) => void },
): AbortController {
  const url = `${API_V1_BASE}/cassettes/topics/${encodeURIComponent(topic)}/replay`
  const body = JSON.stringify({ ...params, transform: steps })
  const ctrl = new AbortController()
  void streamLines(url, 'text/event-stream', (line) => {
    const data = extractData(line, true)
    if (!data) return
    // Skip the transform preamble event (event: transform)
    try {
      const parsed = JSON.parse(data)
      if (parsed && !Array.isArray(parsed) && typeof parsed.topic === 'string') {
        callbacks.onRecord(parsed as CassetteRecord)
      }
    } catch { /* skip malformed */ }
  }, callbacks.onDone, callbacks.onError, ctrl.signal, body)
  return ctrl
}

/** Stream entity records via POST with a full transform pipeline (SSE). */
export function streamEntityRecordsWithTransform(
  entityType: string,
  entityId: string,
  steps: import('../transforms/types').TransformStep[],
  params: EntityStreamParams,
  callbacks: { onRecord: (r: EntityRecord) => void; onDone: () => void; onError: (e: Error) => void },
): AbortController {
  const url = `${API_V1_BASE}/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/replay`
  const body = JSON.stringify({ ...params, transform: steps })
  const ctrl = new AbortController()
  void streamLines(url, 'text/event-stream', (line) => {
    const data = extractData(line, true)
    if (!data) return
    try {
      const parsed = JSON.parse(data)
      if (parsed && typeof parsed.entityId === 'string') {
        callbacks.onRecord(parsed as EntityRecord)
      }
    } catch { /* skip malformed */ }
  }, callbacks.onDone, callbacks.onError, ctrl.signal, body)
  return ctrl
}

export function streamTopicReplay(
  topic: string,
  speed: ReplaySpeed,
  body: ReplayToTopicRequest,
  callbacks: { onProgress: (p: ReplayProgress) => void; onDone: () => void; onError: (e: Error) => void },
  startDelayMs?: number,
): AbortController {
  const qs = new URLSearchParams({ speed: String(speed) })
  if (startDelayMs != null) qs.set('start_delay_ms', String(startDelayMs))
  const url = `${API_V1_BASE}/cassettes/topics/${encodeURIComponent(topic)}/replay-to-topic?${qs}`
  const ctrl = new AbortController()
  void streamLines(url, 'text/event-stream', (line) => {
    const data = extractData(line, true)
    if (!data) return
    try { callbacks.onProgress(JSON.parse(data) as ReplayProgress) } catch { /* skip malformed */ }
  }, callbacks.onDone, callbacks.onError, ctrl.signal, JSON.stringify(body))
  return ctrl
}

export function streamEntityReplay(
  entityType: string,
  entityId: string,
  speed: ReplaySpeed,
  body: ReplayToTopicRequest,
  callbacks: { onProgress: (p: ReplayProgress) => void; onDone: () => void; onError: (e: Error) => void },
  startDelayMs?: number,
): AbortController {
  const qs = new URLSearchParams({ speed: String(speed) })
  if (startDelayMs != null) qs.set('start_delay_ms', String(startDelayMs))
  const url = `${API_V1_BASE}/cassettes/entities/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/replay-to-topic?${qs}`
  const ctrl = new AbortController()
  void streamLines(url, 'text/event-stream', (line) => {
    const data = extractData(line, true)
    if (!data) return
    try { callbacks.onProgress(JSON.parse(data) as ReplayProgress) } catch { /* skip malformed */ }
  }, callbacks.onDone, callbacks.onError, ctrl.signal, JSON.stringify(body))
  return ctrl
}

/**
 * Replay a named stream into Kafka on its SOL schedule (SSE of `ReplayProgress`).
 * A server-side failure after the stream opened arrives as an `event: error` frame
 * (ProblemDetail JSON): it ends the replay through `onError`, never `onProgress`.
 */
export function streamStreamReplay(
  id: string,
  speed: number,
  body: StreamReplayRequest,
  callbacks: { onProgress: (p: ReplayProgress) => void; onDone: () => void; onError: (e: Error) => void },
): AbortController {
  const url = `${API_V1_BASE}/streams/${encodeURIComponent(id)}/replay-to-topic?speed=${encodeURIComponent(String(speed))}`
  const ctrl = new AbortController()
  let event = ''
  let failed = false
  void streamLines(url, 'text/event-stream', (line) => {
    if (line === '') { event = ''; return }
    if (line.startsWith('event:')) { event = line.slice(6).trim(); return }
    const data = extractData(line, true)
    if (!data || failed) return
    if (event === 'error') {
      failed = true
      let message = 'Replay failed'
      try { message = (JSON.parse(data) as { detail?: string }).detail ?? message } catch { message = data }
      callbacks.onError(new Error(message))
      return
    }
    try { callbacks.onProgress(JSON.parse(data) as ReplayProgress) } catch { /* skip malformed */ }
  }, () => { if (!failed) callbacks.onDone() }, callbacks.onError, ctrl.signal, JSON.stringify(body))
  return ctrl
}

// ---- Transform Presets ----

export const transformsApi = {
  list: () => request<TransformPreset[]>('/transforms'),
  get: (name: string) => request<TransformPreset>(`/transforms/${encodeURIComponent(name)}`),
  create: (body: CreatePresetRequest) =>
    request<TransformPreset>('/transforms', { method: 'POST', body: JSON.stringify(body) }),
  update: (name: string, body: UpdatePresetRequest) =>
    request<TransformPreset>(`/transforms/${encodeURIComponent(name)}`, { method: 'PUT', body: JSON.stringify(body) }),
  delete: (name: string) =>
    request<void>(`/transforms/${encodeURIComponent(name)}`, { method: 'DELETE' }),
}

// ---- Compaction ----

export const compactionApi = {
  getStatus: () => request<CompactionStatus>('/compaction/status'),
  getConfig: () => request<CompactionConfig>('/compaction/config'),
  trigger: (body?: TriggerRequest) =>
    request<CompactionRun>('/compaction/trigger', { method: 'POST', body: JSON.stringify(body ?? {}) }),
  getHistory: (limit?: number) =>
    request<CompactionRun[]>(`/compaction/history${limit != null ? `?limit=${limit}` : ''}`),
}

// ---- Retention ----

export interface RetentionRun {
  id: number
  startedAt: string
  completedAt: string | null
  status: 'running' | 'completed' | 'failed'
  triggeredBy: string
  entityRowsDeleted: number
  generalRowsDeleted: number
  knownEntitiesDeleted: number
  errorMessage: string | null
}

export interface RetentionStatus {
  lastRun: RetentionRun | null
  nextScheduledRun: string | null
  running: boolean
}

export const retentionApi = {
  getStatus: () => request<RetentionStatus>('/compaction/retention-status'),
  getHistory: (limit?: number) =>
    request<RetentionRun[]>(`/compaction/retention-history${limit != null ? `?limit=${limit}` : ''}`),
  trigger: () =>
    request<RetentionRun>('/compaction/trigger-retention', { method: 'POST' }),
}

// ---- Reconciliation ----

export interface ReconciliationRun {
  id: number
  startedAt: string
  completedAt: string | null
  status: 'running' | 'completed' | 'failed'
  triggeredBy: string
  targets: string[] | null
  tablesScanned: number
  orphanedFiles: number
  orphanedBytes: number
  missingFiles: number
  missingBytes: number
  recoveredFiles: number
  recoveryRequested: boolean
  errorMessage: string | null
}

export interface ReconciliationStatus {
  lastRun: ReconciliationRun | null
  nextScheduledRun: string | null
  running: boolean
}

export interface TriggerReconciliationRequest {
  targets?: string[]
  recoverOrphanedFiles?: boolean
}

export const reconciliationApi = {
  getStatus: () => request<ReconciliationStatus>('/compaction/reconciliation-status'),
  getHistory: (limit?: number) =>
    request<ReconciliationRun[]>(`/compaction/reconciliation-history${limit != null ? `?limit=${limit}` : ''}`),
  trigger: (body?: TriggerReconciliationRequest) =>
    request<ReconciliationRun>('/compaction/trigger-reconciliation', { method: 'POST', body: JSON.stringify(body ?? {}) }),
}

// ---- Health ----

export const healthApi = {
  get: () => request<HealthStatus>('/health'),
  getMetricsText: (): Promise<string> =>
    fetch(`${API_V1_BASE}/metrics`, { headers: { Accept: 'text/plain' } }).then(r => r.text()),
}

// ---- Runtime config ----

export interface DeploymentConfig {
  kafkaBootstrapServers: string
  catalogPath: string
  objectStoragePath: string | null
  s3Endpoint: string
  s3Region: string
  /** A table's inlined rows are flushed to Parquet above this (compaction.threshold.inlined-flush-rows). */
  compactionInlinedFlushRows: number
  compactionSchedule: string
  retentionSchedule: string
  recordingBatchSize: number
  recordingBatchTimeoutMs: number
  compactionEntityMinFilesPerBucket: number
  compactionEntityTargetFileSizeMb: number
  compactionEntityLookbackDays: number
  compactionGeneralEnabled: boolean
  compactionGeneralMinFilesPerPartition: number
  compactionGeneralTargetFileSizeMb: number
  /** DuckLake data_inlining_row_limit applied at startup; null keeps the catalog's value. */
  inliningRowLimit: number | null
  compactionEntityMaxFiles: number
  compactionGeneralMaxFiles: number
  index?: IndexDeploymentConfig
}

/** joxette.index.* (the metadata index); older servers omit it. */
export interface IndexDeploymentConfig {
  enabled: boolean
  readEnabled: boolean
  conflictCheck: 'all' | 'sampled' | 'off'
  conflictSampleEvery: number
  conflictWarnIntervalSeconds: number
  maxFieldsPerTopic: number
  maxMembers: number
}

export interface DomainSummary {
  topicCount: number
  entityTypeCount: number
  sourceMappingCount: number
}

export interface RuntimeConfig {
  deployment: DeploymentConfig
  domain: DomainSummary
}

export const configApi = {
  getRuntime: () => request<RuntimeConfig>('/config/runtime'),
}

// ---- Cluster / instances ----

export interface RecorderStatus {
  topic: string
  running: boolean
  startedAt: string
  lastBatchAt: string | null
  consumerLag: number
  lastError: string | null
  protocol: string
  assignedPartitions: number[]
  messagesConsumed: number
  messagesWritten: number
}

export interface InstanceRecord {
  instanceId: string
  recordingEnabled: boolean
  compactionEnabled: boolean
  catalogBackend: string
  startedAt: string
  lastHeartbeat: string
  kafkaAssignments: Record<string, number[]>
  status: string
  /** Effective roles; null for rows written by versions that did not record them (they ran every role). */
  roles?: string[] | null
}

export interface MemberView {
  address: string
  status: string
  reachable: boolean
  roles: string[]
}

export interface ActiveReplay {
  id: string
  sourceTopic: string
  targetTopic: string
  startedAt: string
  sentCount: number
  status: 'running' | 'completed' | 'failed'
}

export interface ClusterStateView {
  self: {
    instanceId: string
    recordingEnabled: boolean
    compactionEnabled: boolean
    catalogBackend: string
    startedAt: string | null
    lastHeartbeat: string | null
    heartbeatStatus: string
    pekkoAddress: string | null
    pekkoStatus: string | null
    pekkoReachable: boolean
    recorders: Record<string, RecorderStatus>
  }
  instances: InstanceRecord[]
  topology: MemberView[]
  activeReplays: ActiveReplay[]
}

export const instancesApi = {
  clusterState: () => request<ClusterStateView>('/instances/cluster-state'),
  liveMetricsUrl: () => `${API_V1_BASE}/instances/live-metrics`,
}

// ---- Brokers ----

export interface BrokerConfig {
  brokerId: string
  bootstrapServers: string
  securityProtocol: string
  saslMechanism: string | null
  saslUsername: string | null
  saslPassword: string | null
  sslTruststorePath: string | null
  sslTruststorePassword: string | null
  sslKeystorePath: string | null
  sslKeystorePassword: string | null
}

export interface CreateBrokerRequest {
  brokerId: string
  bootstrapServers: string
  securityProtocol?: string
  saslMechanism?: string
  saslUsername?: string
  saslPassword?: string
  sslTruststorePath?: string
  sslTruststorePassword?: string
  sslKeystorePath?: string
  sslKeystorePassword?: string
}

export interface UpdateBrokerRequest {
  bootstrapServers: string
  securityProtocol?: string
  saslMechanism?: string
  saslUsername?: string
  saslPassword?: string
  sslTruststorePath?: string
  sslTruststorePassword?: string
  sslKeystorePath?: string
  sslKeystorePassword?: string
}

export interface BrokerTopicInfo {
  topicName: string
  partitionCount: number
  isRecorded: boolean
  recordingMode: string | null
}

export const brokersApi = {
  list: () => request<BrokerConfig[]>('/brokers'),
  create: (body: CreateBrokerRequest) =>
    request<BrokerConfig>('/brokers', { method: 'POST', body: JSON.stringify(body) }),
  get: (brokerId: string) =>
    request<BrokerConfig>(`/brokers/${encodeURIComponent(brokerId)}`),
  update: (brokerId: string, body: UpdateBrokerRequest) =>
    request<BrokerConfig>(`/brokers/${encodeURIComponent(brokerId)}`, {
      method: 'PUT',
      body: JSON.stringify(body),
    }),
  delete: (brokerId: string) =>
    request<void>(`/brokers/${encodeURIComponent(brokerId)}`, { method: 'DELETE' }),
  peekMessages: (brokerId: string, topic: string, limit?: number) =>
    request<PeekMessage[]>(
      `/brokers/${encodeURIComponent(brokerId)}/topics/${encodeURIComponent(topic)}/peek${buildQuery({ limit })}`,
    ),
  listTopics: (brokerId: string, params?: { includeInternal?: string; filter?: string }) =>
    request<BrokerTopicInfo[]>(
      `/brokers/${encodeURIComponent(brokerId)}/topics${buildQuery(params ?? {})}`,
    ),
}

// ---- Catalog SQL console ----

export interface ColumnMeta {
  name: string
  typeName: string
}

export interface CatalogQueryResponse {
  columns: ColumnMeta[]
  rows: unknown[][]
  rowCount: number
  affectedRows: number
  truncated: boolean
  durationMs: number
  isQuery: boolean
}

export const catalogApi = {
  query: (sql: string, maxRows = 10_000) =>
    request<CatalogQueryResponse>('/catalog/query', {
      method: 'POST',
      body: JSON.stringify({ sql, maxRows }),
    }),
  tables: () =>
    catalogApi.query(
      `SELECT table_catalog || '.' || table_schema AS schema_name, table_name AS name
       FROM information_schema.tables
       ORDER BY table_catalog, table_schema, table_name`,
      10_000,
    ),
  columns: () =>
    catalogApi.query(
      `SELECT table_schema, table_name, column_name
       FROM information_schema.columns
       ORDER BY table_schema, table_name, ordinal_position`,
      100_000,
    ),
  /** Returns the catalog backend name: EMBEDDED_DUCKDB | QUACK | POSTGRESQL */
  backend: async (): Promise<'EMBEDDED_DUCKDB' | 'QUACK' | 'POSTGRESQL'> => {
    const res = await fetch('/actuator/health/catalog')
    if (!res.ok) return 'EMBEDDED_DUCKDB'
    const json = await res.json() as { details?: { backend?: string } }
    const b = json.details?.backend ?? 'EMBEDDED_DUCKDB'
    if (b === 'POSTGRESQL') return 'POSTGRESQL'
    return 'EMBEDDED_DUCKDB'
  },
}
