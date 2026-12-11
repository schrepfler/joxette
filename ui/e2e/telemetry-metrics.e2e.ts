import { expect, test, type Page } from '@playwright/test'

const API = 'http://localhost:8080'
const MAX_POINTS = 2000
const DAY_MS = 86_400_000

/** The browser's clock minus the real one (page.clock); the mock and the assertions read the browser's now. */
let clockOffsetMs = 0
const pageNow = () => Date.now() + clockOffsetMs
test.beforeEach(() => { clockOffsetMs = 0 })

/** Chunks are step x 500 s; at the default step (10 s) 5000 s. */
const CHUNK_MS = 10 * 500 * 1000

/** Starts the browser's clock (still running) the given seconds after a chunk boundary, so the tests don't depend on the time of day. */
async function startClockIntoChunk(page: Page, secondsIntoChunk: number) {
  const real = Date.now()
  const time = Math.floor(real / CHUNK_MS) * CHUNK_MS + secondsIntoChunk * 1000
  await page.clock.install({ time })
  clockOffsetMs = time - real
}

interface Mock {
  /** Every GET /metrics/series URL. */
  series: URL[]
  /** Requests that broke the documented server contract (the real server answers 400). */
  violations: string[]
}

const problem = (status: number, errorCode: string, detail: string) => ({
  status,
  contentType: 'application/problem+json',
  body: JSON.stringify({
    type: `https://joxette.dev/problems/${errorCode.toLowerCase()}`, title: 'Problem', status, detail, errorCode,
  }),
})

const FLOW = {
  from: '2026-01-01T00:00:00Z', to: '2026-01-01T00:01:00Z',
  nodes: [
    { id: 'instance:node-a', kind: 'instance', label: 'node-a' },
    { id: 'topic:orders.events', kind: 'topic', label: 'orders.events' },
    { id: 'table:general_orders_events', kind: 'table', label: 'general_orders_events' },
  ],
  edges: [
    { id: 'e1', source: 'instance:node-a', target: 'topic:orders.events', recordsPerSec: 42.5 },
    { id: 'e2', source: 'topic:orders.events', target: 'table:general_orders_events', recordsPerSec: null },
  ],
}

const TRACES = [
  { traceId: 'aaaa1111aaaa1111aaaa1111aaaa1111', name: 'joxette.compaction', instanceId: 'node-a', status: 'OK', startTime: '', durationNanos: 2_500_000_000, runId: 7 },
  { traceId: 'bbbb2222bbbb2222bbbb2222bbbb2222', name: 'joxette.batch', instanceId: 'node-b', status: 'ERROR', startTime: '', durationNanos: 80_000_000, runId: null },
]

function traceView(traceId: string) {
  const start = new Date().toISOString()
  const child = {
    spanId: 'c1', parentSpanId: 's1', name: 'joxette.write', instanceId: 'node-a', kind: 'INTERNAL', status: 'OK',
    statusMessage: null, startTime: start, startOffsetNanos: 100_000_000, durationNanos: 900_000_000, attributes: { topic: 'orders.events' }, events: [], children: [],
  }
  return {
    traceId, startTime: start, durationNanos: 2_500_000_000, spanCount: 2, truncated: false,
    roots: [{
      spanId: 's1', parentSpanId: null, name: 'joxette.compaction', instanceId: 'node-a', kind: 'INTERNAL', status: 'OK',
      statusMessage: null, startTime: start, startOffsetNanos: 0, durationNanos: 2_500_000_000, attributes: { target: 'order' }, events: [], children: [child],
    }],
  }
}

const sse = (body: string) => ({
  status: 200,
  headers: { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' },
  body,
})

/**
 * Mocks the Joxette API per the documented contract (docs/openapi.json, docs/telemetry.md "Read side"):
 * series step >= 10 s, <= 1 day, <= 2000 points; /flow window <= 24 h; /traces window <= 7 d; 3 or 4 part stream keys (4th: sum|avg|max), at most 32 keys.
 */
async function mockTelemetry(page: Page, opts: { unavailable?: boolean; flowStreamUnavailable?: boolean; delayNewestMs?: number } = {}): Promise<Mock> {
  const mock: Mock = { series: [], violations: [] }
  // registered first, so it matches last
  await page.route(`${API}/**`, route => route.fulfill({ json: [] }))
  await page.route(`${API}/v1/metrics`, route => route.fulfill({ contentType: 'text/plain', body: '# TYPE up gauge\nup 1\n' }))

  await page.route(`${API}/v1/telemetry/metrics/stream**`, route => {
    const keys = new URL(route.request().url()).searchParams.getAll('series')
    let body = ': ok\n\n'
    if (keys.length > 32) mock.violations.push(`too many stream keys: ${keys.length}`)
    for (const key of keys) {
      const parts = key.split('|')
      if (parts.length < 3 || parts.length > 4 || !(Number(parts[2]) >= 10)
        || (parts.length === 4 && !['sum', 'avg', 'max'].includes(parts[3]))) {
        mock.violations.push(`bad stream key ${key}`)
        continue
      }
      const step = Number(parts[2])
      const t = Math.floor(pageNow() / 1000 / step) * step
      body += `event: bucket\ndata: ${JSON.stringify({ series: key, t: new Date(t * 1000).toISOString(), value: 55, min: null, max: null })}\n\n`
    }
    return route.fulfill(sse(body))
  })
  await page.route(`${API}/v1/telemetry/flow/stream**`, route => route.fulfill(sse(opts.flowStreamUnavailable
    ? `: ok\n\nevent: unavailable\ndata: ${JSON.stringify({ detail: 'Telemetry unavailable: connection refused' })}\n\n`
    : `: ok\n\nevent: flow\ndata: ${JSON.stringify(FLOW)}\n\n`)))

  await page.route(`${API}/v1/telemetry/metrics/series**`, async route => {
    const u = new URL(route.request().url())
    mock.series.push(u)
    if (opts.unavailable) {
      return route.fulfill(problem(503, 'ERR_UPSTREAM_UNAVAILABLE', 'Telemetry unavailable: connection refused'))
    }
    const step = Number(u.searchParams.get('step'))
    const fromMs = Date.parse(u.searchParams.get('from') ?? '')
    const toMs = Date.parse(u.searchParams.get('to') ?? '')
    const agg = u.searchParams.get('agg')
    // the newest chunk (reaching now) arrives late, so a zoom's step change applies before it is loaded
    if (opts.delayNewestMs && toMs > pageNow() - 15_000) await new Promise(r => setTimeout(r, opts.delayNewestMs))
    if (!(step >= 10) || step > 86_400 || Number.isNaN(fromMs) || Number.isNaN(toMs) || (toMs - fromMs) / 1000 / step > MAX_POINTS
      || (agg !== null && !['sum', 'avg', 'max'].includes(agg))) {
      mock.violations.push(`series ${u.search}`)
      return route.fulfill(problem(400, 'ERR_VALIDATION', 'bad series request'))
    }
    const from = Math.floor(fromMs / 1000 / step) * step
    const to = toMs / 1000
    const buckets = []
    for (let t = from; t < to; t += step) {
      const gap = Math.floor(t / step) % 17 === 0   // some empty buckets
      buckets.push({
        t: new Date(t * 1000).toISOString(),
        value: gap ? null : 50 + 40 * Math.sin(t / 600), min: null, max: null,
      })
    }
    return route.fulfill({
      json: {
        name: u.searchParams.get('name'), tags: {}, kind: agg ? 'GAUGE' : 'COUNTER', unit: null, stepSeconds: step,
        from: new Date(from * 1000).toISOString(), to: new Date(to * 1000).toISOString(), buckets,
      },
    })
  })

  await page.route(`${API}/v1/telemetry/traces**`, route => {
    const u = new URL(route.request().url())
    const m = /\/traces\/([^/]+)$/.exec(u.pathname)
    if (m) return route.fulfill({ json: traceView(m[1]) })
    const span = Date.parse(u.searchParams.get('to') ?? '') - Date.parse(u.searchParams.get('from') ?? '')
    if (!(span <= 7 * DAY_MS)) {
      mock.violations.push(`traces ${u.search}`)
      return route.fulfill(problem(400, 'ERR_VALIDATION', 'window too long'))
    }
    const now = Date.now()
    return route.fulfill({ json: TRACES.map((t, i) => ({ ...t, startTime: new Date(now - (i + 1) * 60_000).toISOString() })) })
  })
  await page.route(url => url.pathname === '/v1/telemetry/flow', route => {
    const u = new URL(route.request().url())
    const span = Date.parse(u.searchParams.get('to') ?? '') - Date.parse(u.searchParams.get('from') ?? '')
    if (!(span <= DAY_MS)) {
      mock.violations.push(`flow ${u.search}`)
      return route.fulfill(problem(400, 'ERR_VALIDATION', 'window too long'))
    }
    return route.fulfill({ json: FLOW })
  })
  return mock
}

const canvasOf = (page: Page, id = 'written') => page.getByTestId(`metric-chart-${id}`).locator('canvas').first()

async function chartBox(page: Page) {
  const box = await canvasOf(page).boundingBox()
  if (!box) throw new Error('chart not rendered')
  return box
}

async function dragRight(page: Page, times: number) {
  const box = await chartBox(page)
  const y = box.y + box.height / 2
  for (let i = 0; i < times; i++) {
    await page.mouse.move(box.x + box.width * 0.15, y)
    await page.mouse.down()
    await page.mouse.move(box.x + box.width * 0.85, y, { steps: 12 })
    await page.mouse.up()
  }
}

/** Wheel ticks out (each widens the view about 11 %): 20 take the 15 min default span past 2 h. */
async function wheelOut(page: Page, times = 20) {
  const box = await chartBox(page)
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  for (let i = 0; i < times; i++) await page.mouse.wheel(0, 400)   // wheel down zooms out
}

const nowSec = () => Math.floor(pageNow() / 1000)

/** Every chart's right edge is within a minute of now (the live pin, including the 2-bar margin). */
async function allPinnedToNow(page: Page, minSpan = 0) {
  return (await visibleRanges(page)).every(r => Math.abs(r.to - nowSec()) <= 60 && r.to - r.from > minSpan)
}

const CHART_IDS = ['written', 'consumed', 'lag', 'depth', 'write', 'batch']

/** The visible [from, to] (epoch s) and grid step each chart mirrors on its container. */
async function visibleRanges(page: Page) {
  return Promise.all(CHART_IDS.map(async id => {
    const el = page.getByTestId(`metric-canvas-${id}`)
    return {
      id,
      from: Number(await el.getAttribute('data-visible-from')),
      to: Number(await el.getAttribute('data-visible-to')),
      step: Number(await el.getAttribute('data-step')),
    }
  }))
}

test('wheel zoom changes the step', async ({ page }) => {
  const mock = await mockTelemetry(page)
  await page.goto('/metrics')
  await expect.poll(() => mock.series.length).toBeGreaterThan(0)
  expect(mock.series.every(u => u.searchParams.get('step') === '10')).toBe(true)
  await expect(page.getByTestId('metrics-step')).toHaveText('step 10s')

  await wheelOut(page)

  await expect.poll(() => mock.series.some(u => Number(u.searchParams.get('step')) > 10), { timeout: 15_000 }).toBe(true)
  await expect(page.getByTestId('metrics-step')).not.toHaveText('step 10s')
  expect(mock.violations).toEqual([])
})

test('after a wheel zoom every chart shows the same visible range', async ({ page }) => {
  const mock = await mockTelemetry(page)
  await page.goto('/metrics')
  await expect(canvasOf(page)).toBeVisible()
  await expect(page.getByTestId('metric-canvas-batch')).toHaveAttribute('data-visible-from', /.+/)

  await wheelOut(page)

  await expect(page.getByTestId('metrics-step')).not.toHaveText('step 10s')
  await expect.poll(async () => {
    const rs = await visibleRanges(page)
    const step = Math.max(...rs.map(r => r.step))
    const base = rs[0]
    return rs.every(r => Math.abs(r.from - base.from) <= step && Math.abs(r.to - base.to) <= step)
  }, { timeout: 15_000 }).toBe(true)
  const rs = await visibleRanges(page)
  // the zoom really happened on all of them: the span is wider than 1 h (the default is 15 min)
  expect(rs.every(r => r.to - r.from > 3600)).toBe(true)
  expect(mock.violations).toEqual([])
})

test('panning loads the adjacent chunk', async ({ page }) => {
  // 3000 s into a chunk the 15 min view sits mid-chunk: the previous chunk is not loaded yet
  await startClockIntoChunk(page, 3000)
  const mock = await mockTelemetry(page)
  await page.goto('/metrics')
  await expect.poll(() => mock.series.length).toBeGreaterThan(0)
  await expect(page.getByTestId('metric-canvas-written')).toHaveAttribute('data-visible-from', /.+/)
  const earliest = () => Math.min(...mock.series.map(u => Date.parse(u.searchParams.get('from')!)))
  const before = earliest()
  const visibleFromMs = async () => Number(await page.getByTestId('metric-canvas-written').getAttribute('data-visible-from')) * 1000

  // drag right (back in time) until the view starts before the earliest loaded chunk
  for (let i = 0; i < 10 && await visibleFromMs() >= before; i++) await dragRight(page, 1)
  expect(await visibleFromMs()).toBeLessThan(before)

  await expect.poll(earliest, { timeout: 15_000 }).toBeLessThan(before)
  await expect(page).toHaveURL(/from=/)
  expect(mock.violations).toEqual([])
})

// Several places in a chunk: Live used to start lightweight-charts' animated scroll, whose frames raced
// the re-pin and unpinned the window again, depending on where now fell.
for (const secondsIntoChunk of [30, 1000, 4000, 4900]) test(`Live re-pins the window (${secondsIntoChunk} s into a chunk)`, async ({ page }) => {
  await startClockIntoChunk(page, secondsIntoChunk)
  const mock = await mockTelemetry(page)
  await page.goto('/metrics')
  await expect(canvasOf(page)).toBeVisible()
  await expect(page.getByTestId('time-window-live')).toBeDisabled()

  await dragRight(page, 2)
  await expect(page).toHaveURL(/from=/)
  await expect(page).toHaveURL(/to=/)
  await expect(page.getByTestId('time-window-live')).toBeEnabled()

  // Frames and timers after the click run on the paused clock, in a fixed order.
  await page.clock.pauseAt(pageNow() + 1000)
  await page.getByTestId('time-window-live').click()
  await page.clock.runFor(2000)
  await page.clock.resume()
  await expect(page).not.toHaveURL(/from=/)
  await expect(page).not.toHaveURL(/to=/)
  await expect(page.getByTestId('time-window-bar')).toContainText('Live')
  await expect(page.getByTestId('time-window-live')).toBeDisabled()
  await expect.poll(() => allPinnedToNow(page), { timeout: 15_000 }).toBe(true)
  expect(mock.violations).toEqual([])
})

test('while live, a wheel zoom keeps the window pinned', async ({ page }) => {
  const mock = await mockTelemetry(page)
  await page.goto('/metrics')
  await expect(canvasOf(page)).toBeVisible()

  await wheelOut(page)
  await expect(page.getByTestId('metrics-step')).not.toHaveText('step 10s')
  // the 150 ms range debounce and any re-pin settle: every chart ends zoomed out (span over 1 h; the default is 15 min) and pinned to now
  await expect.poll(() => allPinnedToNow(page, 3600), { timeout: 15_000 }).toBe(true)

  await expect(page).not.toHaveURL(/from=/)
  await expect(page.getByTestId('time-window-live')).toBeDisabled()
  await expect(page.getByTestId('time-window-bar')).toContainText('Live')
  expect(mock.violations).toEqual([])
})

test('a wheel zoom while live stays pinned when the newest chunk is slow', async ({ page }) => {
  const mock = await mockTelemetry(page, { delayNewestMs: 400 })
  await page.goto('/metrics')
  await expect(canvasOf(page)).toBeVisible()

  await wheelOut(page)
  await expect(page.getByTestId('metrics-step')).not.toHaveText('step 10s')

  await expect.poll(() => allPinnedToNow(page, 3600), { timeout: 15_000 }).toBe(true)
  await expect(page).not.toHaveURL(/from=/)
  await expect(page).not.toHaveURL(/to=/)
  await expect(page.getByTestId('time-window-live')).toBeDisabled()
  expect(mock.violations).toEqual([])
})

test('the TradingView attribution logo is visible', async ({ page }) => {
  const mock = await mockTelemetry(page)
  await page.goto('/metrics')
  await expect(canvasOf(page)).toBeVisible()
  await expect(page.getByTestId('metric-chart-written').locator('a#tv-attr-logo')).toBeVisible()
  expect(mock.violations).toEqual([])
})

test('shows the telemetry-unavailable banner', async ({ page }) => {
  const mock = await mockTelemetry(page, { unavailable: true })
  await page.goto('/metrics')

  await expect(page.getByTestId('telemetry-unavailable')).toContainText('Telemetry unavailable')
  expect(mock.violations).toEqual([])
})

test('a stream "unavailable" event shows the banner on the telemetry flow tab', async ({ page }) => {
  const mock = await mockTelemetry(page, { flowStreamUnavailable: true })
  await page.goto('/cluster')
  await page.getByRole('button', { name: 'Telemetry Flow' }).click()

  await expect(page.getByTestId('telemetry-unavailable')).toContainText('connection refused')
  expect(mock.violations).toEqual([])
})

test('the nav Metrics link opens the new page and /metrics/prometheus still loads', async ({ page }) => {
  await mockTelemetry(page)
  await page.goto('/metrics/prometheus')
  await expect(page.getByRole('heading', { name: 'Metrics' })).toBeVisible()
  await expect(page.getByTestId('metrics-step')).toHaveCount(0)

  await page.getByTestId('sidebar-nav').getByRole('link', { name: 'Metrics' }).click()
  await expect(page).toHaveURL(/\/metrics$/)
  await expect(page.getByTestId('metrics-step')).toBeVisible()

  await page.getByRole('link', { name: /Prometheus/ }).click()
  await expect(page).toHaveURL(/\/metrics\/prometheus$/)
})

test('traces list opens the waterfall', async ({ page }) => {
  const mock = await mockTelemetry(page)
  await page.goto('/traces')
  const table = page.getByRole('table', { name: 'Traces in window' })
  await expect(table.getByRole('row')).toHaveCount(3)   // header + 2
  await expect(table).toContainText('joxette.compaction')
  await expect(table).toContainText('joxette.batch')

  await table.getByRole('row').nth(1).getByRole('link').click()
  await expect(page).toHaveURL(/\/traces\/aaaa1111aaaa1111aaaa1111aaaa1111$/)
  const waterfall = page.getByRole('list', { name: 'Trace waterfall' })
  await expect(waterfall).toBeVisible()
  await expect(waterfall.getByRole('listitem')).toHaveCount(2)
  expect(mock.violations).toEqual([])
})

test('Cluster telemetry flow tab renders the mocked nodes', async ({ page }) => {
  const mock = await mockTelemetry(page)
  await page.goto('/cluster')
  await page.getByRole('button', { name: 'Telemetry Flow' }).click()
  await expect(page.getByText('orders.events').first()).toBeVisible()
  await expect(page.getByText('node-a').first()).toBeVisible()
  await expect(page.getByText('general_orders_events').first()).toBeVisible()
  expect(mock.violations).toEqual([])
})

test('a past flow window longer than 24 h shows the capped banner', async ({ page }) => {
  const mock = await mockTelemetry(page)
  const to = Date.now() - 3_600_000
  const from = to - 3 * DAY_MS
  await page.goto(`/cluster?from=${new Date(from).toISOString()}&to=${new Date(to).toISOString()}`)
  await page.getByRole('button', { name: 'Telemetry Flow' }).click()
  await expect(page.getByTestId('flow-past-banner')).toContainText('Showing the last 24 h')
  await expect(page.getByText('orders.events').first()).toBeVisible()
  expect(mock.violations).toEqual([])
})

