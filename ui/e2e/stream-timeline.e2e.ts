import { expect, test, type Locator, type Page } from '@playwright/test'

const API = 'http://localhost:8080'
const FROM = Date.UTC(2026, 11, 6, 10, 0, 0)
const SECOND = 1000
const HOUR = 3_600_000
const AXIS_H = 28
const MAX_BUCKETS = 2000
const MAX_EVENTS = 2000
const MAX_LANES = 50
const MAX_TOPICS = 20
const MAX_STEP_S = 366 * 86_400
const MAX_HEADER_KEYS = 50
const MAX_HEADER_KEY_QUERY = 128
/** The only params /timeline/header-keys takes. */
const HEADER_KEYS_PARAMS = new Set(['topics', 'entity', 'entityType', 'from', 'to', 'q', 'limit'])
const HEADER_KEYS = [
  { key: 'status-code', present: 0.98, distinct: 3, sampleValues: ['200', '404'] },
  { key: 'trace-id', present: 1, distinct: 1000, sampleValues: [] },
]

/** Topic data: one event per second per lane from here on (so a live view has data too). */
const TOPIC_FROM = FROM - 2 * HOUR
/** Entity data: a small, bounded history, so the client's single 2,000-event trace page covers it. */
const ENTITY_FROM = FROM - 10 * 60_000
const ENTITY_TO = FROM + 10 * 60_000
const ENTITY_MOD = 3
/** Topics recorded `entity_only`: never a topics source (the server answers 400), but a topic lane of an entity type. */
const ENTITY_ONLY = new Set(['refunds'])

interface Mock {
  density: URL[]
  events: URL[]
  follow: URL[]
  range: URL[]
  headerKeys: URL[]
  matchers: URL[]
  /** `/config/runtime`'s `joxette.index.read-enabled` (the index is enabled) and the entity types /timeline/fields reports for topics. */
  indexReads: boolean
  routedTypes: string[]
  /** Requests that broke the documented server contract (the real server answers 400). */
  violations: string[]
}

/** The `topics` of the density requests made after the first `since` that overlap [from, to). */
const densityTopicsSince = (m: Mock, since: number, from: number, to: number) => [...new Set(m.density.slice(since)
  .filter(u => Date.parse(u.searchParams.get('from')!) < to && Date.parse(u.searchParams.get('to')!) > from)
  .map(u => u.searchParams.get('topics') ?? ''))]

/** A param of the latest density request, or null before the first. */
const lastDensityParam = (m: Mock, name: string) => m.density.at(-1)?.searchParams.get(name) ?? null

const sse = (body: string) => ({ status: 200, headers: { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' }, body })

/** Microsecond ISO instants, as the backend writes them. */
const micro = (ms: number) => new Date(ms).toISOString().replace(/\.(\d{3})Z$/, '.$1000Z')

/** Count of integers n in [a, b) with n % m === r (a >= 0). */
const countMod = (a: number, b: number, m: number, r: number) => Math.floor((b + m - 1 - r) / m) - Math.floor((a + m - 1 - r) / m)

interface Query {
  topics: string[]
  entity: { type: string; id: string } | null
  /** Every entity of one type (`entityType=`). */
  entityType: string | null
  lanesBy: string
  colourBy: string | null
  filters: { mode: string; key: string; value: string }[]
  /** Dim chips (`dim=<key>:<value>`): the server marks the events that miss one (`dimmed`). */
  dims: { key: string; value: string }[]
  pinned: string[]
}

function parseQuery(u: URL, m: Mock): Query {
  const p = u.searchParams
  const topics = (p.get('topics') ?? '').split(',').filter(Boolean)
  const entityRaw = p.get('entity')
  const entityType = p.get('entityType')
  if ([topics.length > 0, entityRaw !== null, entityType !== null].filter(Boolean).length !== 1) {
    m.violations.push(`exactly one of topics/entity/entityType: ${u.search}`)
  }
  // Only the type's own entity dimension is valid on an entityType source (another type's is a 400).
  for (const d of [p.get('lanesBy'), p.get('colourBy')]) {
    if (entityType !== null && d?.startsWith('entity:') && d !== `entity:${entityType}`) m.violations.push(`foreign entity dimension: ${d}`)
  }
  if (topics.length > MAX_TOPICS) m.violations.push(`too many topics: ${topics.length}`)
  for (const t of topics) if (ENTITY_ONLY.has(t)) m.violations.push(`entity_only topic as a topics source: ${t}`)
  for (const d of [p.get('lanesBy'), p.get('colourBy'), ...p.getAll('filter'), ...p.getAll('dim')]) {
    if (d?.includes('matcher:') && topics.length === 0) m.violations.push(`matcher dimension needs a topics source: ${u.search}`)
  }
  const filters = p.getAll('filter').map(raw => {
    const [mode, key, ...rest] = raw.split(':')
    const value = rest.join(':')
    if (raw.includes('matcher:') && !/^(dim|hide|only):matcher:[a-z][a-z0-9_]*:([0-9]{1,19}|\(none\))$/.test(raw)) m.violations.push(`bad matcher filter: ${raw}`)
    if (value === '') m.violations.push(`empty filter value: ${raw}`)
    return { mode, key, value }
  })
  if (filters.length > 20) m.violations.push('too many filters')
  const dims = p.getAll('dim').map(raw => {
    const prefixed = /^(header|json|entity|matcher):/.test(raw)
    const keyEnd = raw.indexOf(':', prefixed ? raw.indexOf(':') + 1 : 0)
    if (keyEnd < 0 || keyEnd === raw.length - 1) m.violations.push(`bad dim: ${raw}`)
    return { key: raw.slice(0, keyEnd), value: raw.slice(keyEnd + 1) }
  })
  if (dims.length > 20) m.violations.push('too many dim chips')
  const pinned = p.getAll('pinned')
  if (pinned.length > MAX_LANES) m.violations.push('too many pinned')
  const colon = entityRaw?.indexOf(':') ?? -1
  const lanesBy = p.get('lanesBy') ?? (entityType ? `entity:${entityType}` : topics.length === 1 ? 'partition' : 'topic')
  return {
    topics, entityType, lanesBy, colourBy: p.get('colourBy'), filters, dims, pinned,
    entity: entityRaw !== null && colon > 0 ? { type: entityRaw.slice(0, colon), id: entityRaw.slice(colon + 1) } : null,
  }
}

function lanesFor(q: Query): string[] {
  // One lane per entity (n % ENTITY_MOD gives the entity), else the topics its events come from.
  if (q.entityType) return q.lanesBy === `entity:${q.entityType}` ? ['o-1', 'o-2'] : ['orders', 'payments', 'refunds']
  if (q.entity) return q.lanesBy === 'topic' ? ['orders', 'payments'] : ['0']
  if (q.lanesBy === 'partition') return ['0', '1']
  if (q.lanesBy.startsWith('matcher:')) return ['12', '13']
  if (q.lanesBy === 'topic') return q.topics
  return ['(none)']
}

/** The fixed shape of the mock data: second `n` carries one event per lane; the message type alternates with n. */
const typeOf = (n: number) => (n % 2 ? 'OrderPaid' : 'OrderCreated')
const entityIdOf = (n: number) => `o-${n % ENTITY_MOD}`

/** The full value of event `n`: far longer than a preview, with `$.deep.code` (C0, C1 or C2 by n % 3) after the cut. */
const fullValue = (n: number) => ({ order_id: entityIdOf(n), status: 'PAID', blob: 'x'.repeat(400), deep: { code: `C${n % 3}` } })

function rawEvent(q: Query, lane: string, n: number) {
  const t = n * SECOND
  const byPartition = q.lanesBy === 'partition'
  const topic = q.entityType ? (lane.startsWith('o-') ? 'orders' : lane) : q.entity ? lane : byPartition || q.lanesBy.startsWith('matcher:') ? q.topics[0] : lane
  const partition = byPartition ? Number(lane) : 0
  const routed = topic === 'orders' || topic === 'payments'
  return {
    topic, partition, offset: n, timestamp: micro(t), recordedAt: micro(t + 5),
    key: `k${n % 7}`, messageType: typeOf(n), lane,
    colour: q.colourBy ? typeOf(n) : null,
    entity: routed ? { type: 'order', id: entityIdOf(n) } : null,
    preview: JSON.stringify(fullValue(n)).slice(0, 256),
  }
}

/** A dim chip's value for an event, judged on the full record as the server does (the mock has no headers). */
function dimValue(key: string, e: ReturnType<typeof rawEvent>): string {
  if (key === 'messageType') return e.messageType
  if (key === 'key') return e.key
  if (key === 'topic') return e.topic
  if (key === 'partition') return String(e.partition)
  if (key.startsWith('entity:')) return e.entity?.type === key.slice(7) ? e.entity.id : '(none)'
  if (key.startsWith('json:')) {
    let node: unknown = fullValue(e.offset)
    for (const step of key.slice(7).split('.')) node = node && typeof node === 'object' ? (node as Record<string, unknown>)[step] : undefined
    return node === undefined || node === null ? '(none)' : typeof node === 'object' ? JSON.stringify(node) : String(node)
  }
  return '(none)'
}

/** Does the server drop this event? Hide chips drop their value; only chips keep theirs (OR within a key, AND across). */
function hidden(q: Query, e: ReturnType<typeof rawEvent>): boolean {
  const valueOf = (key: string): string | null => key === 'messageType' ? e.messageType : key === 'key' ? e.key
    : key === 'topic' ? e.topic : key === 'partition' ? String(e.partition) : null
  if (q.filters.some(f => f.mode === 'hide' && valueOf(f.key) === f.value)) return true
  const only = new Map<string, string[]>()
  for (const f of q.filters) if (f.mode === 'only') only.set(f.key, [...(only.get(f.key) ?? []), f.value])
  for (const [key, values] of only) {
    const v = valueOf(key)
    if (v !== null && !values.includes(v)) return true
  }
  return false
}

/** Second-aligned data range of the query's source. */
function dataRange(q: Query): [number, number] {
  return q.entity || q.entityType ? [ENTITY_FROM, ENTITY_TO] : [TOPIC_FROM, Number.POSITIVE_INFINITY]
}

function mockDensity(q: Query, from: number, to: number, step: number) {
  const [lo, hi] = dataRange(q)
  const lanes = lanesFor(q)
  const out = lanes.map(lane => {
    const buckets = []
    for (let t = from; t < to; t += step * 1000) {
      const a = Math.ceil(Math.max(t, lo) / SECOND)
      const b = Math.ceil(Math.min(t + step * 1000, hi) / SECOND)
      if (b <= a) continue
      // residues mod 6 of n: parity gives the message type, n % 3 the entity id.
      let count = 0
      const byColour: Record<string, number> = {}
      for (let r = 0; r < 6; r++) {
        if (q.entity && r % ENTITY_MOD !== Number(q.entity.id.slice(2))) continue
        const c = countMod(a, b, 6, r)
        count += c
        if (q.colourBy && c > 0) byColour[typeOf(r)] = (byColour[typeOf(r)] ?? 0) + c
      }
      if (count > 0) buckets.push({ t, count, byColour })
    }
    return { lane, total: buckets.reduce((n, b) => n + b.count, 0), pinned: q.pinned.includes(lane), buckets }
  }).filter(l => l.total > 0 || l.pinned)
  for (const p of q.pinned) if (!out.some(l => l.lane === p)) out.push({ lane: p, total: 0, pinned: true, buckets: [] })
  return out
}

/** Events in `(timestamp, topic, partition, offset)` order from cursor position `start` (n * lanes + laneIndex). */
function mockEvents(q: Query, from: number, to: number, limit: number, start: number, find: string | null) {
  const lanes = lanesFor(q)
  const [lo, hi] = dataRange(q)
  const first = Math.ceil(Math.max(from, lo) / SECOND)
  const last = Math.ceil(Math.min(to, hi) / SECOND)            // exclusive
  const events = []
  let pos = Math.max(start, first * lanes.length)
  for (; pos < last * lanes.length && events.length < limit; pos++) {
    const n = Math.floor(pos / lanes.length)
    if (q.entity && n % ENTITY_MOD !== Number(q.entity.id.slice(2))) continue
    const lane = lanes[pos % lanes.length]
    const e = rawEvent(q, lane, n)
    if (hidden(q, e)) continue
    if (find && find !== `key:${e.key}`) continue
    events.push(q.dims.length ? { ...e, dimmed: q.dims.some(d => dimValue(d.key, e) !== d.value) } : e)
  }
  // `pos` stopped at the limit, or at the end of the range.
  return { events, next: pos < last * lanes.length ? pos : null }
}

async function mockBackend(page: Page): Promise<Mock> {
  const mock: Mock = { density: [], events: [], follow: [], range: [], headerKeys: [], matchers: [], indexReads: false, routedTypes: [], violations: [] }
  await page.route(`${API}/**`, route => route.fulfill({ json: [] }))      // registered first, matches last
  await page.route(`${API}/v1/topics`, route => route.fulfill({ json: [
    { topic: 'orders', mode: 'both', paused: false, active: true },
    { topic: 'payments', mode: 'general', paused: false, active: true },
  ] }))
  await page.route(`${API}/v1/timeline/density**`, route => {
    const u = new URL(route.request().url())
    mock.density.push(u)
    const q = parseQuery(u, mock)
    if (q.dims.length) mock.violations.push(`density takes no dim chips: ${u.search}`)
    if (q.topics.some(t => ENTITY_ONLY.has(t))) return route.fulfill({ status: 400, json: { errorCode: 'ERR_VALIDATION', detail: 'entity_only topic' } })
    const rawFrom = Date.parse(u.searchParams.get('from') ?? '')
    const rawTo = Date.parse(u.searchParams.get('to') ?? '')
    const step = Number(u.searchParams.get('step'))
    if (!(rawFrom < rawTo)) mock.violations.push(`from >= to: ${u.search}`)
    if (!Number.isInteger(step) || step < 1 || step > MAX_STEP_S) mock.violations.push(`bad step: ${u.search}`)
    else {
      // The server floors from and ceils to to multiples of step, and returns them aligned.
      const from = Math.floor(rawFrom / 1000 / step) * step * 1000
      const to = Math.ceil(rawTo / 1000 / step) * step * 1000
      if ((to - from) / 1000 / step > MAX_BUCKETS) {
        mock.violations.push(`more than ${MAX_BUCKETS} buckets: ${u.search}`)
        return route.fulfill({ status: 400, json: { errorCode: 'ERR_VALIDATION', detail: 'too many buckets' } })
      }
      const lanes = mockDensity(q, from, to, step)
      if (lanes.length > MAX_LANES) mock.violations.push('more than 50 lanes')
      return route.fulfill({ json: {
        from: new Date(from).toISOString(), to: new Date(to).toISOString(), stepSeconds: step,
        lanesBy: q.lanesBy, colourBy: q.colourBy, lanes, other: null,
      } })
    }
    return route.fulfill({ status: 400, json: { errorCode: 'ERR_VALIDATION', detail: 'bad step' } })
  })
  await page.route(`${API}/v1/timeline/events**`, route => {
    const u = new URL(route.request().url())
    mock.events.push(u)
    const q = parseQuery(u, mock)
    if (q.topics.some(t => ENTITY_ONLY.has(t))) return route.fulfill({ status: 400, json: { errorCode: 'ERR_VALIDATION', detail: 'entity_only topic' } })
    const from = Date.parse(u.searchParams.get('from') ?? '')
    const to = Date.parse(u.searchParams.get('to') ?? '')
    if (!(from < to)) mock.violations.push(`from >= to: ${u.search}`)
    const limit = Number(u.searchParams.get('limit') ?? MAX_EVENTS)
    if (!Number.isInteger(limit) || limit < 1 || limit > MAX_EVENTS) mock.violations.push(`bad limit: ${u.search}`)
    const cursor = u.searchParams.get('cursor')
    const find = u.searchParams.get('find')
    if (find !== null && find === '') mock.violations.push('empty find')
    const start = cursor ? Number(cursor) : 0
    if (cursor && !Number.isInteger(start)) mock.violations.push(`bad cursor: ${cursor}`)
    const { events, next } = mockEvents(q, from, to, Math.min(Math.max(limit, 1), MAX_EVENTS), start, find)
    return route.fulfill({ json: { events, cursor: next === null ? null : String(next), hasMore: next !== null } })
  })
  await page.route(`${API}/v1/timeline/follow**`, route => {
    const u = new URL(route.request().url())
    mock.follow.push(u)
    parseQuery(u, mock)
    return route.fulfill(sse(
      `: ok\n\nevent: lane-status\ndata: ${JSON.stringify({ topic: 'orders', state: 'recording' })}\n\n`
      + `event: lane-status\ndata: ${JSON.stringify({ topic: 'payments', state: 'paused' })}\n\n`))
  })
  // Fit: the source's recorded range (topic data runs on to now; the mock ends it two hours after FROM).
  await page.route(`${API}/v1/timeline/range**`, route => {
    const u = new URL(route.request().url())
    mock.range.push(u)
    const q = parseQuery(u, mock)
    if (q.topics.some(t => ENTITY_ONLY.has(t))) return route.fulfill({ status: 400, json: { errorCode: 'ERR_VALIDATION', detail: 'entity_only topic' } })
    const [lo, hi] = dataRange(q)
    return route.fulfill({ json: { from: micro(lo), to: micro(Number.isFinite(hi) ? hi - SECOND : FROM + 2 * HOUR) } })
  })
  await page.route(`${API}/v1/cassettes/topics/*/summary**`, route => route.fulfill({ json: {
    totalRecords: 100, from: new Date(FROM - 2 * HOUR).toISOString(), to: new Date(FROM + 2 * HOUR).toISOString(),
    dimensions: { partition: [{ value: '0', count: 50 }, { value: '1', count: 50 }] } } }))
  await page.route(`${API}/v1/cassettes/entities/*/*/summary**`, route => route.fulfill({ json: {
    totalRecords: 10, from: new Date(FROM).toISOString(), to: new Date(FROM + HOUR).toISOString(), dimensions: {} } }))
  // One record by offset (the ?sel= restore finds its time here).
  await page.route(/\/v1\/cassettes\/topics\/(orders|payments)\?/, route => {
    const u = new URL(route.request().url())
    const topic = /topics\/([^/?]+)/.exec(u.pathname)![1]
    const offset = Number(u.searchParams.get('offset_from'))
    const partition = Number(u.searchParams.get('partition'))
    return route.fulfill({ json: { data: [{
      topic, partition, offset, timestamp: micro(offset * SECOND), recordedAt: micro(offset * SECOND + 5), key: `k${offset % 7}`,
      value: JSON.stringify({ order_id: entityIdOf(offset), status: 'PAID', amount: 99.5 }), headers: [], messageType: typeOf(offset),
    }], hasMore: false } })
  })
  // The side panel's record lookup.
  await page.route(`${API}/v1/timeline/record**`, route => {
    const offset = Number(new URL(route.request().url()).searchParams.get('offset'))
    return route.fulfill({ json: { value: JSON.stringify({ order_id: entityIdOf(offset), status: 'PAID', amount: 99.5 }), headers: [] } })
  })
  // Filter-value and lane-pin suggestions.
  await page.route(`${API}/v1/timeline/values**`, route => route.fulfill({ json: { values: [{ value: 'PAID', count: 7 }, { value: 'OPEN', count: 3 }] } }))
  // The Lanes / Colour box's header keys: only the documented params (the real server answers 400 otherwise).
  await page.route(`${API}/v1/timeline/header-keys**`, route => {
    const u = new URL(route.request().url())
    mock.headerKeys.push(u)
    const q = parseQuery(u, mock)
    for (const name of new Set(u.searchParams.keys())) {
      if (!HEADER_KEYS_PARAMS.has(name)) mock.violations.push(`header-keys: unexpected param ${name}`)
    }
    const from = Date.parse(u.searchParams.get('from') ?? '')
    const to = Date.parse(u.searchParams.get('to') ?? '')
    if (!(from < to)) mock.violations.push(`header-keys: from/to missing or from >= to: ${u.search}`)
    const text = u.searchParams.get('q')
    if (text !== null && (text === '' || text.length > MAX_HEADER_KEY_QUERY)) mock.violations.push(`header-keys: bad q: ${text}`)
    const limit = Number(u.searchParams.get('limit') ?? 20)
    if (!Number.isInteger(limit) || limit < 1 || limit > MAX_HEADER_KEYS) mock.violations.push(`header-keys: bad limit: ${u.search}`)
    if (q.topics.some(t => ENTITY_ONLY.has(t))) return route.fulfill({ status: 400, json: { errorCode: 'ERR_VALIDATION', detail: 'entity_only topic' } })
    const keys = HEADER_KEYS.filter(k => text === null || k.key.toLowerCase().includes(text.toLowerCase()))
    return route.fulfill({ json: { keys: keys.slice(0, limit), sampled: 2000 } })
  })
  // The matcher dimension is offered only with index reads on; the labels of its ids (13 is not listed: shown as unknown).
  await page.route(`${API}/v1/config/runtime`, route => route.fulfill({
    json: { deployment: { index: { enabled: true, readEnabled: mock.indexReads } }, domain: {} } }))
  await page.route(`${API}/v1/timeline/matchers**`, route => {
    const u = new URL(route.request().url())
    mock.matchers.push(u)
    if (!u.searchParams.get('topics') || !u.searchParams.get('type')) mock.violations.push(`matchers: topics and type are required: ${u.search}`)
    return route.fulfill({ json: { type: u.searchParams.get('type'), matchers: mock.indexReads
      ? [{ id: 12, name: 'marketSet', ordinal: 0, label: 'marketSet' }] : [] } })
  })
  // The first-visit lanes default and the lanes / colour pickers' entity options.
  await page.route(`${API}/v1/timeline/fields**`, route => {
    const entityType = new URL(route.request().url()).searchParams.get('entityType')
    return route.fulfill({ json: { paths: [{ path: '$.status', present: 1, distinct: 2, sampleValues: ['PAID', 'OPEN'] }],
      entityTypes: entityType ? [entityType] : entityType === null ? mock.routedTypes : [], messageTypes: true, sampled: 10 } })
  })
  return mock
}

const windowQuery = (from: number, to: number) => `from=${new Date(from).toISOString()}&to=${new Date(to).toISOString()}`
/** Lanes pinned to `topic`: without a `lanes` param the first visit would group by message type (the fields mock). */
const src = (topics: string) => `src=${encodeURIComponent(`topics:${topics}`)}&lanes=topic`

/** The drawn view of a pinned window is the URL's `from`/`to` (the canvas exposes only step, mode and lane height). */
function urlWindow(page: Page): { from: number; to: number } {
  const u = new URL(page.url())
  return { from: Date.parse(u.searchParams.get('from')!), to: Date.parse(u.searchParams.get('to')!) }
}

async function canvasBox(page: Page) {
  const box = await page.getByTestId('stream-canvas').boundingBox()
  expect(box).not.toBeNull()
  return box!
}

/** Clicks the marker of the event at time `t` in lane `index` of a pinned window. */
async function clickEvent(page: Page, t: number, index: number) {
  const box = await canvasBox(page)
  const { from, to } = urlWindow(page)
  const laneHeight = Number(await page.getByTestId('stream-canvas').getAttribute('data-lane-height'))
  const x = box.x + ((t - from) / (to - from)) * box.width
  const y = box.y + AXIS_H + index * laneHeight + laneHeight / 2
  await page.mouse.click(x, y)
}

async function eventsMode(page: Page) {
  await expect.poll(() => page.getByTestId('stream-canvas').getAttribute('data-mode')).toBe('events')
}

test('zooming in switches lanes from density to events', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&${src('orders,payments')}`)
  const canvas = page.getByTestId('stream-canvas')
  await expect.poll(() => canvas.getAttribute('data-mode')).toBe('density')
  await expect(canvas).toHaveAttribute('data-lanes', '2')
  const box = await canvasBox(page)
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  for (let i = 0; i < 4; i++) await page.mouse.wheel(0, -500)
  await eventsMode(page)
  expect(mock.events.length).toBeGreaterThan(0)
  expect(mock.violations).toEqual([])
})

test('zooming writes no lane order into the URL', async ({ page }) => {
  await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&${src('orders,payments')}`)
  await expect(page.getByTestId('stream-canvas')).toHaveAttribute('data-lanes', '2')
  const box = await canvasBox(page)
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  for (let i = 0; i < 4; i++) await page.mouse.wheel(0, -500)
  await eventsMode(page)
  expect(new URL(page.url()).search).not.toMatch(/[?&](?:[^=&]*\.)?ord=/)
})

test('panning loads the adjacent chunk', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&${src('orders,payments')}`)
  const box = await canvasBox(page)
  const chunkStarts = () => new Set(mock.density.filter(u => u.searchParams.get('step') === '30').map(u => u.searchParams.get('from')))
  // The first view already prefetches its neighbours, so wait for the chunks of the settled step.
  await expect.poll(() => chunkStarts().size).toBeGreaterThan(0)
  await expect.poll(() => page.getByTestId('stream-canvas').getAttribute('data-step')).toBe('30')
  const settled = new Set(chunkStarts())
  const urlBefore = urlWindow(page)
  // Each drag to the right moves the view about 0.85 of its span earlier; a few leave the prefetched chunks.
  for (let i = 0; i < 6; i++) {
    await page.mouse.move(box.x + 100, box.y + 100)
    await page.mouse.down()
    await page.mouse.move(box.x + box.width - 50, box.y + 100, { steps: 10 })
    await page.mouse.up()
  }
  await expect.poll(() => [...chunkStarts()].some(f => !settled.has(f))).toBe(true)
  expect(urlWindow(page).from).toBeLessThan(urlBefore.from)
  expect(mock.violations).toEqual([])
})

test('Live re-pins the window after scrolling back', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${src('orders,payments')}`)
  await expect(page).not.toHaveURL(/from=/)
  await expect(page.getByTestId('time-window-live')).toBeDisabled()
  await expect.poll(() => mock.follow.length).toBeGreaterThan(0)
  const box = await canvasBox(page)
  await page.mouse.move(box.x + 300, box.y + 100)
  await page.mouse.down()
  await page.mouse.move(box.x + 600, box.y + 100, { steps: 5 })
  await page.mouse.up()
  await expect(page).toHaveURL(/from=/)
  await expect(page.getByTestId('time-window-live')).toBeEnabled()
  await page.getByTestId('time-window-live').click()
  await expect(page).not.toHaveURL(/from=/)
  await expect(page.getByTestId('time-window-live')).toBeDisabled()
  expect(mock.violations).toEqual([])
})

test('a click opens the side panel, a JSON value adds a chip, and the trace spans lanes', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + 10_000)}&${src('orders,payments')}`)
  await eventsMode(page)
  await clickEvent(page, FROM + 4000, 0)
  const panel = page.getByTestId('stream-side-panel')
  await expect(panel).toBeVisible()
  await expect(page).toHaveURL(/p0\.sel=orders%3A0%3A/)
  const paid = panel.getByRole('button', { name: '"PAID"' })
  await paid.click()
  await expect(page.getByTestId('stream-chip').filter({ hasText: 'json:$.status' })).toContainText('PAID')
  await expect(paid).toHaveAttribute('aria-pressed', 'true')
  await paid.click()
  await expect(page.getByTestId('stream-chip').filter({ hasText: 'json:$.status' })).toHaveCount(0)
  await expect(panel.getByTestId('stream-tab-message')).toHaveAttribute('aria-selected', 'true')
  const selectedUrl = page.url()
  await panel.getByTestId('stream-tab-message').focus()
  await page.keyboard.press('ArrowRight')             // moves the tab, not the selected event
  await expect(panel.getByTestId('stream-tab-trace')).toHaveAttribute('aria-selected', 'true')
  await expect(page).toHaveURL(selectedUrl)
  const steps = panel.getByTestId('stream-trace-step')
  await expect.poll(() => steps.count()).toBeGreaterThan(1)
  await expect(steps.filter({ hasText: 'orders' }).first()).toBeVisible()
  await expect(steps.filter({ hasText: 'payments' }).first()).toBeVisible()
  expect(mock.violations).toEqual([])
})

test('a copied URL reopens the same view', async ({ page, context }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + 10_000)}&${src('orders,payments')}`)
  await eventsMode(page)
  await page.getByRole('combobox', { name: 'Add filter' }).fill('messageType:OrderPaid')
  await page.getByRole('combobox', { name: 'Add filter' }).press('Enter')
  await expect(page.getByTestId('stream-chip')).toHaveCount(1)
  await clickEvent(page, FROM + 3000, 1)
  await expect(page.getByTestId('stream-side-panel')).toBeVisible()
  await expect(page).toHaveURL(/p0\.sel=payments%3A0%3A/)
  const url = page.url()
  const title = await page.getByTestId('stream-side-panel').locator('h2').textContent()

  const other = await context.newPage()
  const otherMock = await mockBackend(other)
  await other.goto(url)
  await expect(other.getByTestId('stream-chip').filter({ hasText: 'messageType' })).toContainText('OrderPaid')
  await expect(other.getByTestId('stream-side-panel').locator('h2')).toHaveText(title!)
  expect(urlWindow(other)).toEqual(urlWindow(page))
  await expect.poll(() => other.getByTestId('stream-canvas').getAttribute('data-mode')).toBe('events')
  expect(mock.violations).toEqual([])
  expect(otherMock.violations).toEqual([])
})

test('a selection in a density view is restored from the URL', async ({ page }) => {
  const mock = await mockBackend(page)
  const offset = FROM / SECOND + 1800
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&${src('orders,payments')}&sel=${encodeURIComponent(`orders:0:${offset}`)}`)
  await expect(page.getByTestId('stream-side-panel')).toBeVisible()
  await expect(page.getByTestId('stream-side-panel')).toContainText(`orders · p0 · ${offset}`)
  await expect.poll(() => page.getByTestId('stream-canvas').getAttribute('data-mode')).toBe('density')
  expect(mock.violations).toEqual([])
})

test('the topic and entity timeline pages render the new component', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/topics/orders/timeline?${windowQuery(FROM, FROM + HOUR)}&lanes=partition`)
  await expect(page.getByTestId('stream-timeline')).toBeVisible()
  await expect(page.getByTestId('stream-lane-0')).toBeVisible()          // lanesBy=partition
  await expect(page.getByTestId('stream-lane-1')).toBeVisible()
  await expect(page.getByTestId('stream-summary')).toHaveCount(0)       // no summary column: the canvas has the width

  await page.goto(`/entities/order/o-1/timeline?${windowQuery(FROM, FROM + HOUR)}&lanes=topic`)
  await expect(page.getByTestId('stream-timeline')).toBeVisible()
  await expect(page.getByTestId('stream-lane-orders')).toBeVisible()     // lanesBy=topic
  await expect(page.getByTestId('stream-lane-payments')).toBeVisible()
  await expect(page.getByTestId('stream-summary')).toHaveCount(0)
  expect(mock.violations).toEqual([])
})

test('the entity type timeline shows one lane per entity', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/entities/order/timeline?${windowQuery(FROM, FROM + HOUR)}&lanes=${encodeURIComponent('entity:order')}`)
  await expect.poll(() => lastDensityParam(mock, 'entityType')).toBe('order')
  await expect.poll(() => lastDensityParam(mock, 'lanesBy')).toBe('entity:order')
  await expect(page.getByTestId('stream-lane-o-1')).toBeVisible()
  await expect(page.getByTestId('stream-lane-o-2')).toBeVisible()
  await expect(page.getByTestId('stream-source')).toHaveCount(0)         // locked: no source picker
  await expect(page.getByTestId('stream-summary')).toHaveCount(0)        // no summary column anywhere
  await expect(page.getByText('Timeline · all order')).toBeVisible()
  expect(mock.violations).toEqual([])
})

test('a first visit to a topic gives one lane coloured by message type, with its legend', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/topics/orders/timeline?${windowQuery(FROM, FROM + HOUR)}`)
  await expect.poll(() => lastDensityParam(mock, 'lanesBy')).toBe('topic')
  expect(lastDensityParam(mock, 'colourBy')).toBe('messageType')
  await expect(page.getByTestId('stream-canvas')).toHaveAttribute('data-lanes', '1')
  await expect(page.getByTestId('stream-lane-orders')).toBeVisible()
  await expect(page.getByTestId('stream-legend')).toHaveAttribute('aria-label', 'Colour legend: messageType')
  await expect(page.getByTestId('stream-legend-entry')).toHaveCount(2)
  expect(mock.violations).toEqual([])
})

test('hovering a legend entry fades the other colour groups on the canvas', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&${src('orders')}&colour=messageType`)
  const canvas = page.getByTestId('stream-canvas')
  const paid = page.getByTestId('stream-legend-entry').filter({ hasText: 'OrderPaid' })
  await expect(paid).toBeVisible()
  await expect(canvas).not.toHaveAttribute('data-highlight')
  await paid.hover()
  await expect(canvas).toHaveAttribute('data-highlight', 'OrderPaid')
  await page.mouse.move(5, 5)
  await expect(canvas).not.toHaveAttribute('data-highlight')
  await paid.focus()
  await expect(canvas).toHaveAttribute('data-highlight', 'OrderPaid')
  expect(new URL(page.url()).searchParams.getAll('p0.f')).toEqual([])
  expect(mock.violations).toEqual([])
})

test('an entity type timeline opened on an empty window fits onto its recorded range once', async ({ page }) => {
  const mock = await mockBackend(page)
  const empty = FROM + 5 * HOUR
  await page.goto(`/entities/order/timeline?${windowQuery(empty, empty + HOUR)}&lanes=${encodeURIComponent('entity:order')}`)
  await expect.poll(() => mock.range.map(u => u.searchParams.get('entityType'))).toEqual(['order'])
  await expect.poll(() => urlWindow(page).from).toBeLessThan(ENTITY_FROM)
  expect(urlWindow(page).to).toBeGreaterThan(ENTITY_TO - SECOND)
  expect(urlWindow(page).to).toBeLessThan(empty)
  await expect(page.getByTestId('stream-lane-o-1')).toBeVisible()
  await expect(page.getByTestId('stream-fit')).toBeEnabled()
  await page.getByTestId('stream-back').click()
  await expect.poll(() => urlWindow(page).from).toBe(empty)
  expect(mock.range).toHaveLength(1)
  expect(mock.violations).toEqual([])
})

/** The keys of the events in [from, to) of `topics` lanes (partition 0, offset = second) for which `dimmed` holds. */
const keysWhere = (topics: string[], from: number, to: number, dimmed: (n: number) => boolean) => {
  const keys: string[] = []
  for (let n = from / SECOND; n < to / SECOND; n++) for (const t of topics) if (dimmed(n)) keys.push(`${t}:0:${n}`)
  return keys.sort().join(' ')
}

test('a dim chip on a JSON path deep in a large message fades exactly the events the server says miss it', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + 10_000)}&${src('orders,payments')}`)
  await eventsMode(page)
  const canvas = page.getByTestId('stream-canvas')
  await expect(canvas).toHaveAttribute('data-dimmed', '0')
  await page.getByRole('combobox', { name: 'Add filter' }).fill('json:$.deep.code:C1')
  await page.getByRole('combobox', { name: 'Add filter' }).press('Enter')
  await expect(page).toHaveURL(/p0\.f=dim%3Ajson%3A%24\.deep\.code%3AC1/)
  // The previews stop long before $.deep: only the server can judge these events.
  const expected = keysWhere(['orders', 'payments'], FROM, FROM + 10_000, n => n % 3 !== 1)
  await expect(canvas).toHaveAttribute('data-dimmed-keys', expected)
  await expect(canvas).toHaveAttribute('data-dimmed', String(expected.split(' ').length))
  const chip = page.getByTestId('stream-chip')
  await expect(chip).toHaveAttribute('data-dim-support', 'ok')
  await expect(chip.getByTestId('stream-chip-note')).toHaveCount(0)
  expect(mock.events.some(u => u.searchParams.getAll('dim').includes('json:$.deep.code:C1'))).toBe(true)
  expect(mock.events.every(u => u.searchParams.getAll('filter').every(f => !f.startsWith('dim:')))).toBe(true)
  expect(mock.violations).toEqual([])
})

test('a header dim chip is judged by the server: no note, and the events without the header fade', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + 10_000)}&${src('orders,payments')}`)
  await eventsMode(page)
  const densityBefore = mock.density.length
  await page.getByRole('combobox', { name: 'Add filter' }).fill('header:__TypeId__:Order')
  await page.getByRole('combobox', { name: 'Add filter' }).press('Enter')
  const canvas = page.getByTestId('stream-canvas')
  await expect(canvas).toHaveAttribute('data-dimmed', '20')        // the mock records no headers: every event misses it
  const chip = page.getByTestId('stream-chip')
  await expect(chip).toHaveAttribute('data-dim-support', 'ok')
  await expect(chip.getByTestId('stream-chip-note')).toHaveCount(0)
  // A dim change refetches events only: density is keyed without dim chips.
  expect(mock.density.length).toBe(densityBefore)
  await chip.getByRole('button', { name: /Switch header:__TypeId__ to hide/ }).click()
  await expect.poll(() => mock.events.some(u => u.searchParams.getAll('filter').includes('hide:header:__TypeId__:Order'))).toBe(true)
  expect(mock.violations).toEqual([])
})

test('P5: leaving live mode does not move the canvas (the toolbar keeps its height at 1280 px)', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${src('orders,payments')}`)
  await expect(page.getByTestId('time-window-live')).toBeDisabled()
  const liveBox = await canvasBox(page)
  const liveToolbar = (await page.getByTestId('stream-toolbar').boundingBox())!.height
  await page.mouse.move(liveBox.x + 300, liveBox.y + 100)
  await page.mouse.down()
  await page.mouse.move(liveBox.x + 600, liveBox.y + 100, { steps: 5 })
  await page.mouse.up()
  await expect(page).toHaveURL(/from=/)
  await expect(page.getByTestId('time-window-live')).toBeEnabled()
  await expect.poll(async () => (await canvasBox(page)).y).toBe(liveBox.y)
  expect((await page.getByTestId('stream-toolbar').boundingBox())!.height).toBe(liveToolbar)
  // A pinned window opened from a link, spanning two days.
  await page.goto(`/timeline?${windowQuery(FROM - 30 * HOUR, FROM + HOUR)}&${src('orders,payments')}`)
  await expect(page.getByTestId('time-window-live')).toBeEnabled()
  await expect.poll(async () => (await canvasBox(page)).y).toBe(liveBox.y)
  expect(mock.violations).toEqual([])
})

test('autocomplete a JSON path into lanes', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&${src('orders')}`)
  await page.getByRole('button', { name: 'Lanes: Topic' }).click()
  const box = page.getByRole('combobox', { name: 'Lanes', exact: true })
  await box.fill('$.st')
  await page.getByRole('option', { name: /\$\.status/ }).click()
  await expect.poll(() => new URL(page.url()).searchParams.get('p0.lanes')).toBe('json:$.status')
  expect(mock.violations).toEqual([])
})

test('pick a header key into lanes', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&${src('orders')}`)
  await expect(page.getByRole('button', { name: 'Lanes: Topic' })).toBeVisible()
  await page.getByRole('button', { name: 'Lanes: Topic' }).click()
  const box = page.getByRole('combobox', { name: 'Lanes', exact: true })
  await box.fill('stat')
  await expect.poll(() => mock.headerKeys.at(-1)?.searchParams.get('q') ?? null).toBe('stat')
  await page.getByRole('option', { name: /status-code/ }).click()
  await expect.poll(() => new URL(page.url()).searchParams.get('p0.lanes')).toBe('header:status-code')
  await expect.poll(() => lastDensityParam(mock, 'lanesBy')).toBe('header:status-code')
  await expect(page.getByRole('button', { name: 'Lanes: Header · status-code' })).toBeVisible()
  // × puts the lanes back on topic.
  await page.getByRole('button', { name: 'Reset Lanes' }).click()
  await expect(page.getByRole('button', { name: 'Lanes: Topic' })).toBeVisible()
  await expect.poll(() => new URL(page.url()).searchParams.get('p0.lanes')).toBe('topic')
  expect(mock.violations).toEqual([])
})

test('two stacked timelines share zoom and Live', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&p0.src=${encodeURIComponent('topics:orders')}&p0.lanes=topic`
    + `&p1.src=${encodeURIComponent('topics:payments')}&p1.lanes=topic`)
  await expect(page.getByTestId(/^stream-panel-\d$/)).toHaveCount(2)
  await expect(page.getByTestId('stream-fit')).toHaveCount(1)
  await expect(page.getByTestId('time-window-live')).toHaveCount(1)
  const canvas = page.getByTestId('stream-panel-0').getByTestId('stream-canvas')
  await expect.poll(() => canvas.getAttribute('data-mode')).toBe('density')
  const before = urlWindow(page)
  // Both panels have loaded the first window; only requests made after the zoom count.
  await expect.poll(() => densityTopicsSince(mock, 0, before.from, before.to)).toEqual(expect.arrayContaining(['orders', 'payments']))
  await page.waitForLoadState('networkidle')
  const since = mock.density.length
  const box = (await canvas.boundingBox())!
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  await page.mouse.wheel(0, -400)
  await expect.poll(() => urlWindow(page).to - urlWindow(page).from).toBeLessThan(before.to - before.from)
  const { from, to } = urlWindow(page)
  await expect.poll(() => densityTopicsSince(mock, since, from, to)).toEqual(expect.arrayContaining(['orders', 'payments']))
  await page.getByTestId('time-window-live').click()
  await expect(page).not.toHaveURL(/from=/)
  await expect(page.getByTestId('time-window-live')).toBeDisabled()
  expect(mock.violations).toEqual([])
})

/** Drags gutter row `lane` to `to` with the real mouse (Chromium fires native HTML5 drag events). */
async function dragLane(page: Page, lane: Locator, to: () => Promise<{ x: number; y: number }>, alt: boolean) {
  const box = (await lane.boundingBox())!
  if (alt) await page.keyboard.down('Alt')
  await page.mouse.move(box.x + 20, box.y + box.height / 2)
  await page.mouse.down()
  await page.mouse.move(box.x + 20, box.y + box.height / 2 + 30, { steps: 5 })
  const p = await to()
  await page.mouse.move(p.x, p.y, { steps: 5 })
  await page.mouse.up()
  if (alt) await page.keyboard.up('Alt')
}

test('alt-drag a lane onto the drop zone opens it in a new timeline; a plain drag still reorders', async ({ page }) => {
  const mock = await mockBackend(page)
  const errors: string[] = []
  page.on('pageerror', e => errors.push(e.message))   // e.g. the lane preview's bitmap copy
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&src=${encodeURIComponent('topics:orders')}&lanes=partition`)
  await expect(page.getByTestId('stream-lane-1')).toBeVisible()
  const zone = page.getByTestId('stream-split-zone')
  await dragLane(page, page.getByTestId('stream-lane-1'), async () => {
    await expect(zone).toBeVisible()
    await expect(zone).toHaveText('Drop to open in a new timeline')
    const z = (await zone.boundingBox())!
    return { x: z.x + z.width / 2, y: z.y + z.height / 2 }
  }, true)
  await expect(page.getByTestId(/^stream-panel-\d$/)).toHaveCount(2)
  await expect(zone).toHaveCount(0)
  const u = new URL(page.url())
  expect(u.searchParams.getAll('p1.f')).toEqual(['dim:partition:1'])
  expect(u.searchParams.get('p1.src')).toBe('topics:orders')
  expect(u.searchParams.get('p1.lanes')).toBe('partition')
  expect(u.searchParams.getAll('p1.pin')).toEqual(['1'])

  // A plain drag of the first timeline's lane 1 onto the top of lane 0 reorders, and shows no drop zone.
  const first = page.getByTestId('stream-panel-0')
  await dragLane(page, first.getByTestId('stream-lane-1'), async () => {
    await expect(zone).toHaveCount(0)
    const b = (await first.getByTestId('stream-lane-0').boundingBox())!
    return { x: b.x + 20, y: b.y + 3 }
  }, false)
  await expect.poll(() => new URL(page.url()).searchParams.getAll('p0.ord')).toEqual(['1'])
  expect(new URL(page.url()).searchParams.get('p2.src')).toBeNull()
  expect(mock.violations).toEqual([])
  expect(errors).toEqual([])
})

test('alt-drag a topic lane out of an entity type timeline keeps the entity type source', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&p0.src=${encodeURIComponent('entities:order')}&p0.lanes=topic`)
  // An entity_only topic: opening it as a topics source would be a 400.
  await expect(page.getByTestId('stream-lane-refunds')).toBeVisible()
  const zone = page.getByTestId('stream-split-zone')
  await dragLane(page, page.getByTestId('stream-lane-refunds'), async () => {
    await expect(zone).toBeVisible()
    const z = (await zone.boundingBox())!
    return { x: z.x + z.width / 2, y: z.y + z.height / 2 }
  }, true)
  await expect(page.getByTestId(/^stream-panel-\d$/)).toHaveCount(2)
  const u = new URL(page.url())
  expect(u.searchParams.get('p1.src')).toBe('entities:order')
  expect(u.searchParams.get('p1.lanes')).toBe('topic')
  expect(u.searchParams.getAll('p1.pin')).toEqual(['refunds'])
  expect(u.searchParams.getAll('p1.f')).toEqual(['dim:topic:refunds'])
  const second = page.getByTestId('stream-panel-1')
  await expect(second.getByTestId('stream-lane-refunds')).toBeVisible()
  await expect(second.getByRole('alert')).toHaveCount(0)
  expect(mock.violations).toEqual([])
})

test('dragging a legend entry onto the drop zone opens a timeline of only that colour group', async ({ page }) => {
  const mock = await mockBackend(page)
  const errors: string[] = []
  page.on('pageerror', e => errors.push(e.message))
  await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&p0.src=${encodeURIComponent('topics:orders')}&p0.lanes=topic&p0.colour=messageType`)
  const entry = page.getByTestId('stream-legend-entry').filter({ hasText: 'OrderPaid' })
  await expect(entry).toBeVisible()
  const zone = page.getByTestId('stream-split-zone')
  await dragLane(page, entry, async () => {
    await expect(zone).toBeVisible()
    const z = (await zone.boundingBox())!
    return { x: z.x + z.width / 2, y: z.y + z.height / 2 }
  }, false)
  await expect(page.getByTestId(/^stream-panel-\d$/)).toHaveCount(2)
  const u = new URL(page.url())
  expect(u.searchParams.get('p1.src')).toBe('topics:orders')
  expect(u.searchParams.get('p1.lanes')).toBe('topic')
  expect(u.searchParams.get('p1.colour')).toBe('messageType')
  expect(u.searchParams.getAll('p1.f')).toEqual(['only:messageType:OrderPaid'])
  await expect.poll(() => mock.density.some(d => d.searchParams.getAll('filter').includes('only:messageType:OrderPaid'))).toBe(true)
  expect(mock.violations).toEqual([])
  expect(errors).toEqual([])
})

test('the entity page opens on its timeline, with lanes and no click', async ({ page }) => {
  const mock = await mockBackend(page)
  // The page chrome's own stats (the catch-all answers [] to everything else).
  await page.route(`${API}/v1/cassettes/entities/order/o-1/stats`, route => route.fulfill({ json: {
    entityType: 'order', entityId: 'o-1', messageCount: 10, firstSeen: null, lastSeen: null, countByTopic: { orders: 5, payments: 5 } } }))
  await page.route(`${API}/v1/cassettes/entities/order/o-1/storage`, route => route.fulfill({ json: {
    fileCount: 2, filesUnavailable: 0, objectStoreDirectory: null, storageConsoleUrl: null } }))
  await page.goto(`/entities/order/o-1?${windowQuery(FROM, FROM + HOUR)}&lanes=topic`)
  await expect(page.getByTestId('stream-timeline')).toBeVisible()
  await expect(page.getByTestId('stream-lane-orders')).toBeVisible()
  await expect(page.getByTestId('stream-lane-payments')).toBeVisible()
  await expect(page.getByText('Open Timeline')).toHaveCount(0)
  // Open full page carries the window and the panel params.
  const href = await page.getByTestId('btn-open-timeline').getAttribute('href')
  expect(href).toContain('/entities/order/o-1/timeline?')
  expect(href).toContain('lanes=topic')
  expect(href).toContain('from=')
  expect(mock.violations).toEqual([])
})

test('panning an inline timeline does not scroll the page back to the top', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.setViewportSize({ width: 1280, height: 500 })
  // The page chrome's own data (the catch-all answers [] to everything else).
  await page.route(`${API}/v1/topics/orders`, route => route.fulfill({ json: {
    topic: 'orders', mode: 'both', paused: false, active: true, retentionDays: 90, startFrom: 'latest' } }))
  await page.route(`${API}/v1/cassettes/topics/orders/stats`, route => route.fulfill({ json: {
    tableName: 'general_orders', rowCount: 1000, estimatedSizeBytes: 123456, flushedSizeBytes: 100000, inlinedRows: 200 } }))
  await page.goto(`/topics/orders?${windowQuery(FROM, FROM + HOUR)}&lanes=topic`)
  const canvas = page.getByTestId('stream-canvas')
  await expect(canvas).toBeVisible()
  await canvas.scrollIntoViewIfNeeded()
  await page.evaluate(() => window.scrollBy(0, 150))
  const before = await page.evaluate(() => window.scrollY)
  expect(before).toBeGreaterThan(0)
  const box = await canvasBox(page)
  const fromBefore = urlWindow(page).from
  await page.mouse.move(box.x + 100, box.y + 100)
  await page.mouse.down()
  await page.mouse.move(box.x + box.width - 50, box.y + 100, { steps: 10 })
  await page.mouse.up()
  await expect.poll(() => urlWindow(page).from).toBeLessThan(fromBefore)
  await page.waitForTimeout(300)
  expect(Math.abs((await page.evaluate(() => window.scrollY)) - before)).toBeLessThanOrEqual(2)
  expect(mock.violations).toEqual([])
})

test('the topic header shows its first and last recorded message', async ({ page }) => {
  await mockBackend(page)
  await page.route(`${API}/v1/topics/orders`, route => route.fulfill({ json: {
    topic: 'orders', mode: 'both', paused: false, active: true, retentionDays: 90, startFrom: 'latest' } }))
  await page.route(`${API}/v1/cassettes/topics/orders/stats`, route => route.fulfill({ json: {
    tableName: 'general_orders', rowCount: 1000, estimatedSizeBytes: 123456, flushedSizeBytes: 100000, inlinedRows: 200 } }))
  // Registered last, so it answers before the computed range mock.
  await page.route(`${API}/v1/timeline/range**`, route => route.fulfill({ json: {
    from: '2026-11-01T08:00:00.123456Z', to: '2026-12-10T15:30:05+01:00' } }))
  await page.goto('/topics/orders')
  await expect(page.getByTestId('topic-stat-first-message')).toContainText('2026-11-01 08:00:00 UTC')
  await expect(page.getByTestId('topic-stat-last-message')).toContainText('2026-12-10 14:30:05 UTC')
})

test.describe('matcher dimension (P4)', () => {
  test('with index reads on the picker offers it, lanes and chips show matcher labels, unknown ids show as #?id', async ({ page }) => {
    const mock = await mockBackend(page)
    mock.indexReads = true
    mock.routedTypes = ['order']
    await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&${src('orders')}`)
    await page.getByRole('button', { name: 'Lanes: Topic' }).click()
    const box = page.getByRole('combobox', { name: 'Lanes', exact: true })
    await box.fill('matcher')
    await page.getByRole('option', { name: /Matcher · order/ }).click()
    await expect.poll(() => new URL(page.url()).searchParams.get('p0.lanes')).toBe('matcher:order')
    await expect.poll(() => lastDensityParam(mock, 'lanesBy')).toBe('matcher:order')
    await expect(page.getByTestId('stream-lane-12')).toContainText('marketSet')
    await expect(page.getByTestId('stream-lane-13')).toContainText('#?13')
    expect(new URL(mock.matchers.at(-1)!).searchParams.get('topics')).toBe('orders')
    expect(new URL(mock.matchers.at(-1)!).searchParams.get('type')).toBe('order')
    // A chip keeps the id in the URL and the request, and shows the label.
    const chip = page.getByTestId('stream-chip')
    await page.getByRole('combobox', { name: 'Add filter' }).fill('matcher:order:12')
    await page.keyboard.press('Enter')
    await expect(chip.getByTestId('stream-chip-value')).toHaveText('marketSet')
    await expect.poll(() => new URL(page.url()).searchParams.get('p0.f')).toBe('dim:matcher:order:12')
    expect(mock.violations).toEqual([])
  })

  test('with index reads off the picker does not offer it, but a saved URL with it still loads', async ({ page }) => {
    const mock = await mockBackend(page)
    mock.routedTypes = ['order']
    await page.goto(`/timeline?${windowQuery(FROM, FROM + HOUR)}&src=${encodeURIComponent('topics:orders')}&lanes=${encodeURIComponent('matcher:order')}`)
    await expect(page.getByRole('button', { name: 'Lanes: Matcher · order' })).toBeVisible()
    await expect(page.getByTestId('stream-lane-12')).toContainText('#?12')
    expect(lastDensityParam(mock, 'lanesBy')).toBe('matcher:order')
    await page.getByRole('button', { name: 'Lanes: Matcher · order' }).click()
    await page.getByRole('combobox', { name: 'Lanes', exact: true }).fill('matcher')
    // the dimension in use stays listed, as an entity one does; none is offered for another type
    await expect(page.getByRole('option', { name: /Matcher · order/ })).toBeVisible()
    await page.getByRole('combobox', { name: 'Lanes', exact: true }).fill('')
    await page.getByRole('option', { name: 'Topic' }).click()
    await page.getByRole('button', { name: 'Lanes: Topic' }).click()
    await page.getByRole('combobox', { name: 'Lanes', exact: true }).fill('matcher')
    await expect(page.getByRole('option', { name: /Matcher/ })).toHaveCount(0)
    expect(mock.violations).toEqual([])
  })
})
