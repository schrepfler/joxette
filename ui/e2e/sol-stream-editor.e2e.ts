import { expect, test, type Page } from '@playwright/test'

const API = 'http://localhost:8080'
// Mirrors src/components/stream/sequenceLayout.ts (importing it would pull in client.ts, which needs Vite's import.meta.env).
const HEADER_W = 120, BAR_TOP = 2, CHIP_STEP = 66
const DEFAULT_QUERY = 'match search >> * >> paid\nfilter MATCHED'

interface Mock {
  examples: { query: string; at: number; cursor: string | null }[]
  hints: string[]
  creates: Record<string, unknown>[]
  updates: Record<string, unknown>[]
  estimates: { url: string; body: Record<string, unknown> }[]
  replays: { url: string; body: Record<string, unknown> }[]
  /** The `sol-groups` requests: a recipe form's counts. */
  counts: { query: string; maxSequences: number }[]
  /** The writes to `sol-recipes`. */
  recipeWrites: { method: string; path: string; body: Record<string, unknown> | null }[]
}

const seg = (kind: string, label: string | null, element: number | null, from: number, to: number, ms = 1000) => ({
  kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs: ms, replayedMs: ms,
})
const iso = (secs: number[]) => secs.map((i) => new Date(Date.UTC(2026, 11, 1, 10, 0, i)).toISOString())
const rec = (events: string[]) => events.map((event, i) => ({ event, ts: iso([i])[0], topic: 'orders', partition: 0, offset: i }))
const node = (id: number, name: string, kind: string, element: number | null, count: number, children: unknown[] = []) => ({
  id, name, kind, element, count, originalMsSum: count * 1000, replayedMsSum: count * 1000, reaches: {}, children,
})

/**
 * A result for `query`: two matched entities. o-1: `search`, a two-event gap, `paid`, and its record stream has a removed
 * event. o-2: `home` (prefix), `search`, a one-event gap, `paid`. Model offsets are read from the query.
 */
function examplesFor(query: string) {
  const at = (needle: string) => { const i = query.indexOf(needle); return i < 0 ? 0 : i }
  /** Where the step of `event` is: `event`, or `Name(event)` once it has a name. */
  const span = (event: string): [number, number] => {
    const named = new RegExp(`\\b\\w+\\(${event}\\)`).exec(query)
    return named ? [named.index, named[0].length] : [at(event), event.length]
  }
  const row = (label: string | null, kind: string, element: number, [start, len]: [number, number], reached: number) => ({
    label, gap: kind === 'gap', count: 2, kind, element, sourceStart: start, sourceEnd: start + len,
    medianOriginalMs: null, p90OriginalMs: null, reached, optional: kind === 'gap',
  })
  const edge = (kind: string, count: number, reached: number) => ({
    label: null, gap: false, count, kind, element: null, sourceStart: null, sourceEnd: null,
    medianOriginalMs: null, p90OriginalMs: null, reached, optional: true,
  })
  const o1 = {
    entityId: 'o-1', events: ['search', 'view', 'view', 'paid'], tags: {}, matched: true, truncated: false,
    segments: [seg('tag', 'search', 0, 0, 1), seg('gap', null, 1, 1, 3), seg('tag', 'paid', 2, 3, 4)],
    timestamps: iso([0, 1, 2, 3]), originalTotalMs: 3000, replayedTotalMs: 3000,
    recorded: rec(['search', 'view', 'noise', 'view', 'paid']), recordedTruncated: false,
    sources: [0, 1, 3, 4], offsetsMs: [0, 1000, 2000, 3000], pathNodes: [5, 6, 7], recordedPathNodes: [8, 9, 10, 11],
    recordedKept: [true, true, false, true, true],
  }
  const o2 = {
    entityId: 'o-2', events: ['home', 'search', 'view', 'paid'], tags: {}, matched: true, truncated: false,
    segments: [seg('prefix', null, null, 0, 1), seg('tag', 'search', 0, 1, 2), seg('gap', null, 1, 2, 3), seg('tag', 'paid', 2, 3, 4)],
    timestamps: iso([0, 1, 2, 3]), originalTotalMs: 4000, replayedTotalMs: 4000,
    recorded: rec(['home', 'search', 'view', 'paid']), recordedTruncated: false,
    sources: [0, 1, 2, 3], offsetsMs: [0, 1000, 2000, 3000], pathNodes: [1, 2, 3, 4], recordedPathNodes: [12, 13, 14],
    recordedKept: [true, true, true, true],
  }
  return {
    totalSequences: 10, entityTotal: 250, matchedSequences: 2,
    model: [edge('prefix', 1, 10), row('search', 'tag', 0, span('search'), 7), row(null, 'gap', 1, [at('*'), 1], 7),
      row('paid', 'tag', 2, span('paid'), 2), edge('suffix', 0, 2)],
    examples: [o1, o2],
    originalTotalMs: 7000, replayedTotalMs: 7000, matchOperation: 1, next: [],
    sunburst: {
      replayed: node(0, '', 'root', null, 2, [
        node(1, 'home', 'event', null, 1, [node(2, 'search', 'tag', 0, 1, [node(3, '⋯', 'gap', 1, 1, [node(4, 'paid', 'tag', 2, 1)])])]),
        node(5, 'search', 'tag', 0, 1, [node(6, '⋯', 'gap', 1, 1, [node(7, 'paid', 'tag', 2, 1)])]),
      ]),
      recorded: node(0, '', 'root', null, 2, [
        node(8, 'search', 'tag', 0, 1, [node(9, '⋯', 'gap', 1, 1, [node(10, 'noise', 'event', null, 1, [node(11, 'paid', 'tag', 2, 1)])])]),
        node(12, 'home', 'event', null, 1, [node(13, 'search', 'tag', 0, 1, [node(14, 'paid', 'tag', 2, 1)])]),
      ]),
    },
  }
}

/** Page mode over 60 entities: two pages of 30 rows (o-1, o-2, then fillers), the second the last. */
function pagedFor(query: string, cursor: string | null) {
  const base = examplesFor(query)
  const filler = (from: number) => Array.from({ length: 28 }, (_, i) => ({ ...base.examples[0], entityId: `f-${from + i}` }))
  if (cursor === null) {
    return { ...base, totalSequences: 100, entityTotal: 250, matchedSequences: 30, examples: [...base.examples, ...filler(0)], nextCursor: 'c2', pagesScanned: 1 }
  }
  return {
    ...base, totalSequences: 250, entityTotal: 250, matchedSequences: 60, pagesScanned: 2,
    examples: [...filler(100), { ...base.examples[0], entityId: 'z-1' }, { ...base.examples[1], entityId: 'z-2' }],
  }
}

/** `ex` (o-2: one prefix event, then search, view, paid) with `n` prefix events. */
function withPrefix(ex: ReturnType<typeof examplesFor>['examples'][number], n: number) {
  const pre = Array.from({ length: n }, (_, i) => `p${i}`)
  const events = [...pre, 'search', 'view', 'paid']
  return {
    ...ex, events, timestamps: iso(events.map((_, i) => i % 60)),
    segments: [seg('prefix', null, null, 0, n), seg('tag', 'search', 0, n, n + 1), seg('gap', null, 1, n + 1, n + 2), seg('tag', 'paid', 2, n + 2, n + 3)],
    recorded: rec(events), sources: events.map((_, i) => i), offsetsMs: events.map((_, i) => i * 1000), recordedKept: events.map(() => true),
  }
}

/** `ex` (o-1: search, view, view, paid) as a `match split` sequence of three pieces. */
function asSplit(ex: ReturnType<typeof examplesFor>['examples'][number]) {
  return {
    ...ex, fields: { split_count: 3 },
    pieces: [{ from: 0, to: 1, fields: { split_index: 0 } }, { from: 1, to: 3, fields: { split_index: 1 } }, { from: 3, to: 4, fields: { split_index: 2 } }],
  }
}

/** The duration parameters of `sol`, as the server lists them. */
const durationParams = (sol: unknown) => [...String(sol).matchAll(/^param (\w+) = (\S+)/gm)].map(([, name, value]) => ({ name, type: 'duration', default: value }))

/** What `sol-hints` answers: both events have a plan, only `paid` an amount. */
const HINTS = {
  sampledPerEvent: 200, eventsCut: false,
  events: ['search', 'paid'].map((name) => ({ name, sampled: 200, fields: [
    { name: 'plan', kind: 'text', indexed: false, present: 1, distinct: 2, values: [{ value: 'pro', count: 140 }, { value: "O'Brien", count: 60 }] },
    ...(name === 'paid' ? [{ name: 'amount', kind: 'number', indexed: false, present: 0.92, distinct: 180, values: [], example: '12.5', min: 0.5, max: 940 }] : []),
  ] })),
}

const recipe = (id: string, name: string, template: string, appliesTo: string[], builtIn = true) => ({
  id, name, template, appliesTo, builtIn, createdAt: null, updatedAt: null,
  placeholders: [...new Map([...template.matchAll(/\{\{(\w+):(\w+)\}\}/g)].map(([, n, type]) => [n, { name: n, type }])).values()],
})

/** Mirrors the server's `BuiltInRecipes`. */
const BUILT_INS = [
  recipe('builtin-keep-where', 'Keep only entities where…', 'filter {{target:tag}}[0].{{field:field}} {{is:operator}} {{value:value}}', ['tag']),
  recipe('builtin-start-at', 'Start at this step', 'replace before({{target:tag}}) with null', ['tag']),
  recipe('builtin-stop-after', 'Stop after this step', 'replace after({{target:tag}}) with null', ['tag']),
  recipe('builtin-duration', 'Keep only slow or fast matches…', 'filter duration({{from:tag}}, {{target:tag}}) {{is:operator}} {{limit:duration}}', ['tag']),
  recipe('builtin-remove-repeats', 'Remove repeats of this event', 'collapse {{event:event}}', ['chip']),
]

async function setup(page: Page, opts: { paged?: boolean; longPrefix?: number; split?: boolean } = {}): Promise<Mock> {
  const m: Mock = { examples: [], hints: [], creates: [], updates: [], estimates: [], replays: [], counts: [], recipeWrites: [] }
  let saved: ReturnType<typeof recipe>[] = []
  const t0 = Date.now()
  let stored: Record<string, unknown> | null = null
  await page.route(`${API}/**`, (r) => r.fulfill({ json: [] }))
  await page.route(`${API}/v1/entities`, (r) => r.fulfill({ json: [{ entityType: 'order', buckets: 16 }] }))
  await page.route(`${API}/v1/entities/order`, (r) => r.fulfill({ json: { entityType: 'order', buckets: 16, retentionDays: 365 } }))
  await page.route(`${API}/v1/cassettes/entities/order?*`, (r) => r.fulfill({ json: { data: [], cursor: null, hasMore: false } }))
  await page.route(`${API}/v1/cassettes/entities/order/message-types**`, (r) => r.fulfill({ json: { messageTypes: ['search', 'paid'] } }))
  await page.route(`${API}/v1/cassettes/entities/order/fields**`, (r) => r.fulfill({ json: { fields: ['$.id'] } }))
  await page.route(`${API}/v1/cassettes/entities/order/sol-fields`, (r) => r.fulfill({ json: { indexFields: [] } }))
  await page.route(`${API}/v1/cassettes/entities/order/sol-hints**`, (r) => {
    m.hints.push(r.request().url())
    return r.fulfill({ json: HINTS })
  })
  await page.route(`${API}/v1/cassettes/entities/order/sol-examples**`, (r) => {
    const { query, cursor } = r.request().postDataJSON() as { query: string; cursor?: string | null }
    m.examples.push({ query, at: Date.now() - t0, cursor: cursor ?? null })
    const json = opts.paged ? pagedFor(query, cursor ?? null) : examplesFor(query)
    if (opts.longPrefix) json.examples[1] = withPrefix(json.examples[1], opts.longPrefix)
    if (opts.split) json.examples[0] = asSplit(json.examples[0])
    return r.fulfill({ json })
  })
  await page.route(`${API}/v1/cassettes/entities/order/sol-groups**`, (r) => {
    const body = r.request().postDataJSON() as { query: string; maxSequences: number }
    m.counts.push(body)
    return r.fulfill({ json: { ...groupsFor(body), scanned: 100, entityTotal: 250, remaining: 53, hasMore: true } })
  })
  await page.route(`${API}/v1/sol-recipes**`, (r) => {
    const req = r.request()
    const method = req.method()
    const path = new URL(req.url()).pathname
    if (method === 'GET') return r.fulfill({ json: [...BUILT_INS, ...saved] })
    const id = decodeURIComponent(path.slice('/v1/sol-recipes/'.length))
    const body = method === 'DELETE' ? null : req.postDataJSON() as { id?: string; name: string; template: string; appliesTo: string[] }
    m.recipeWrites.push({ method, path, body })
    if (!body) {
      saved = saved.filter((x) => x.id !== id)
      return r.fulfill({ status: 204 })
    }
    const next = recipe(body.id ?? id, body.name, body.template, body.appliesTo, false)
    saved = [...saved.filter((x) => x.id !== next.id), next]
    return r.fulfill({ status: method === 'POST' ? 201 : 200, json: next })
  })
  await page.route(`${API}/v1/streams**`, async (r) => {
    const req = r.request()
    const url = new URL(req.url())
    const path = url.pathname
    if (path === '/v1/streams' && req.method() === 'POST') {
      const body = req.postDataJSON() as Record<string, unknown>
      m.creates.push(body)
      stored = { ...body, createdAt: '2026-12-21T10:00:00Z', updatedAt: '2026-12-21T10:00:00Z', solParams: durationParams(body.sol) }
      return r.fulfill({ status: 201, json: stored })
    }
    if (path === '/v1/streams' && req.method() === 'GET') {
      return r.fulfill({ json: stored ? [stored] : [] })
    }
    if (path === '/v1/streams/s1' && req.method() === 'GET') return r.fulfill({ json: stored })
    if (path === '/v1/streams/s1' && req.method() === 'PUT') {
      const body = req.postDataJSON() as Record<string, unknown>
      m.updates.push(body)
      stored = { ...(stored ?? {}), ...body, solParams: durationParams(body.sol) }
      return r.fulfill({ json: stored })
    }
    if (path === '/v1/streams/s1/replay-estimate') {
      m.estimates.push({ url: req.url(), body: req.postDataJSON() as Record<string, unknown> })
      return r.fulfill({ json: { entities: 12, messages: 340, sampledEntities: 12, sampledMatched: 3, replayedMs: 5400, sampled: false } })
    }
    if (path === '/v1/streams/s1/replay-to-topic') {
      m.replays.push({ url: req.url(), body: req.postDataJSON() as Record<string, unknown> })
      const frame = (status: string, sent: number) =>
        `data: ${JSON.stringify({ status, targetTopic: 'out', sentCount: sent, errorCount: 0 })}\n\n`
      return r.fulfill({
        status: 200, headers: { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' },
        body: frame('in_progress', 2) + frame('in_progress', 5) + frame('completed', 7),
      })
    }
    return r.fulfill({ json: [] })
  })
  return m
}

const editorText = (page: Page) => page.locator('.cm-content').innerText()

test('stream editor: preview, edits, keyboard, save and replay', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order')

  // One preview, after the 300 ms debounce, with the default query.
  await expect.poll(() => m.examples.length).toBe(1)
  expect(m.examples[0].query).toBe(DEFAULT_QUERY)
  expect(m.examples[0].at).toBeGreaterThanOrEqual(300)
  await expect(page.getByTestId('sequence-canvas')).toBeVisible()
  await expect(page.getByTestId('preview-status')).toHaveText(/^all 10 entities scanned · 2 matched/)
  await expect(page.getByRole('button', { name: 'Load next 100' })).toHaveCount(0)

  // Typing fast sends one more request with the final text.
  await page.locator('.cm-content').click()
  await page.keyboard.press('ControlOrMeta+Home')
  await page.keyboard.press('End')
  await page.keyboard.type(' >> paid')
  await expect.poll(() => m.examples.length).toBe(2)
  await page.waitForTimeout(600)
  expect(m.examples).toHaveLength(2)
  const typed = 'match search >> * >> paid >> paid\nfilter MATCHED'
  expect(m.examples[1].query).toBe(typed)
  expect(await editorText(page)).toContain('>> paid >> paid')

  // Keyboard: Tab-reachable list, ArrowRight twice, Enter opens the menu on the third element.
  const list = page.getByRole('list', { name: 'Sequence elements' })
  await list.getByRole('button').first().focus()
  await page.keyboard.press('ArrowRight')
  await page.keyboard.press('ArrowRight')
  await expect(list.getByRole('button', { name: /^search, step 1 of 4/ })).toBeFocused()
  await page.keyboard.press('Enter')
  await expect(page.getByRole('menuitem', { name: /Open message/ })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(page.getByRole('menuitem', { name: /Open message/ })).toHaveCount(0)

  // Right-click the gap bar; the menu offers its timing.
  const box = (await page.getByTestId('sequence-canvas').boundingBox())!
  // Fold + align (the default) lines o-1's search up with o-2's, after o-2's one prefix event: search chip at
  // HEADER_W + one step (64 wide), the gap's bar starts one step later.
  await page.mouse.click(box.x + HEADER_W + 2 * CHIP_STEP + 20, box.y + BAR_TOP + 5, { button: 'right' })
  await page.getByRole('menuitem', { name: /Timing for this gap/ }).click()
  const panel = page.getByRole('group', { name: /^Timing / })
  await panel.getByRole('radio', { name: 'Cap at' }).check()
  await panel.getByLabel('Duration').fill('2s')
  await panel.getByRole('button', { name: 'Apply' }).click()
  const text = await editorText(page)
  expect(text).toContain('Gap1()*')
  expect(text).toContain('set Gap1.pace = least(Gap1.dt, 2s)')

  // Save creates the stream.
  await page.getByLabel('Name', { exact: true }).fill('Paid orders')
  await page.getByLabel('Id', { exact: true }).fill('s1')
  await expect(page.getByRole('button', { name: 'Replay to topic' })).toBeDisabled()
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  await expect.poll(() => m.creates.length).toBe(1)
  expect(m.creates[0]).toMatchObject({ id: 's1', name: 'Paid orders', entityType: 'order' })
  expect(String(m.creates[0].sol)).toContain('set Gap1.pace = least(Gap1.dt, 2s)')
  await expect(page).toHaveURL(/\/streams\/s1\/edit$/)

  // Replay: topic and window give the estimate; Start streams progress to completion.
  const replay = page.getByRole('button', { name: 'Replay to topic' })
  await expect(replay).toBeEnabled()
  await replay.click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('Target topic').fill('out')
  await dialog.getByLabel('From', { exact: true }).fill('2026-12-01T00:00')
  await dialog.getByLabel('To', { exact: true }).fill('2026-12-02T00:00')
  await expect(dialog.getByText(/12 entities · 340 messages/)).toBeVisible()
  expect(m.estimates.at(-1)!.url).toContain('speed=1')
  await dialog.getByRole('button', { name: 'Start' }).click()
  await expect(dialog.getByText(/Done · 7 sent/)).toBeVisible()
  expect(m.replays).toHaveLength(1)
  expect(m.replays[0].body).toMatchObject({ targetTopic: 'out' })
})

test('the entity-type page links its SOL view to the editor', async ({ page }) => {
  await setup(page)
  await page.goto('/entities/order')
  await page.getByRole('tab', { name: /SOL/ }).click()
  const link = page.getByRole('link', { name: 'New replay stream' })
  await expect(link).toHaveAttribute('href', /\/streams\/new\?entityType=order/)
  await link.click()
  await expect(page).toHaveURL(/\/streams\/new\?entityType=order/)
  await expect(page.getByTestId('sequence-root')).toBeVisible()
})

test('paths, radial: keep only this path writes the SOL and re-queries; the panel has a bounded height', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order&chart=radial')
  await expect.poll(() => m.examples.length).toBe(1)
  await page.getByRole('tab', { name: 'Paths' }).click()
  await expect(page.getByTestId('sunburst-canvas')).toBeVisible()

  const root = (await page.getByTestId('sunburst-root').boundingBox())!
  const viewport = page.viewportSize()!
  expect(root.height).toBeGreaterThan(0)
  expect(root.height).toBeLessThanOrEqual(Math.min(viewport.height, 720))

  await page.getByRole('treeitem', { name: /^home · / }).focus()
  await page.keyboard.press('Enter')
  await page.getByRole('menuitem', { name: /Keep only this path/ }).click()
  await expect.poll(editorText.bind(null, page)).toContain('match start >> home')
  await expect.poll(() => m.examples.length).toBe(2)
  expect(m.examples[1].query).toContain('match start >> home')
})

test('recorded toggle shows removed events; barcode lists both entities', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)
  const list = page.getByRole('list', { name: 'Sequence elements' })
  await expect(list.getByRole('button', { name: /removed by the query/ })).toHaveCount(0)
  await page.getByRole('button', { name: 'Recorded', exact: true }).click()
  await expect(list.getByRole('button', { name: /^noise, step 3 of 5, entity o-1, removed by the query/ })).toHaveCount(1)

  await page.getByRole('tab', { name: 'Barcode' }).click()
  await page.getByRole('button', { name: 'Replayed', exact: true }).click()
  await expect(list.getByRole('button', { name: 'entity o-1', exact: true })).toHaveCount(1)
  await expect(list.getByRole('button', { name: 'entity o-2', exact: true })).toHaveCount(1)
})

test('scrubber: seeking the playhead to the end logs a sent event', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)
  // Select row 2 from the keyboard: focus its hidden list button and press Space (Enter opens the row menu).
  const row2 = page.getByRole('list', { name: 'Sequence elements' }).getByRole('button', { name: 'entity o-2', exact: true })
  await row2.focus()
  await page.keyboard.press('Space')
  const panel = page.getByTestId('session-panel')
  await expect(panel.getByText('o-2 · how it replays')).toBeVisible()
  await panel.getByRole('slider', { name: 'Playhead' }).fill('4000')
  const rows = panel.getByRole('log').locator('[data-status]')
  await expect(rows.last()).toHaveAttribute('data-status', 'sent')
  await expect(rows.last()).toHaveAttribute('data-event', 'paid')
})

const scroller = (page: Page) => page.getByTestId('sequence-scroll')
const rowsDrawn = (page: Page) => page.getByTestId('sequence-canvas').getAttribute('data-rows')

test('scrolling to the end loads the next page; Back restores rows and offset from the cache', async ({ page }) => {
  const m = await setup(page, { paged: true })
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)
  await expect.poll(() => rowsDrawn(page)).toBe('30')
  await expect(page.getByTestId('preview-status')).toHaveText(/^100 of 250 entities scanned · 30 matched/)

  await scroller(page).evaluate((el) => { el.scrollTop = el.scrollHeight })
  await expect.poll(() => m.examples.length).toBe(2)
  expect(m.examples[1].cursor).toBe('c2')
  await expect.poll(() => rowsDrawn(page)).toBe('60')
  await expect(page).toHaveURL(/[?&]pages=2(&|$)/)
  await expect(page.getByTestId('preview-status')).toHaveText(/^all 250 entities scanned · 60 matched/)

  await scroller(page).evaluate((el) => { el.scrollTop = 600; el.dispatchEvent(new Event('scroll')) })
  await expect.poll(() => scroller(page).evaluate((el) => el.scrollTop)).toBe(600)

  await page.getByRole('link', { name: '← Streams' }).click()
  await expect(page).toHaveURL(/\/streams$/)
  await page.goBack()
  await expect(page).toHaveURL(/\/streams\/new\?entityType=order.*pages=2/)
  await expect.poll(() => rowsDrawn(page)).toBe('60')
  await expect.poll(() => scroller(page).evaluate((el) => el.scrollTop)).toBe(600)
  await page.waitForTimeout(600)
  expect(m.examples).toHaveLength(2)
})

test('a pasted link with sol= previews that query', async ({ page }) => {
  const m = await setup(page)
  const sol = 'match paid >> * >> search\nfilter MATCHED'
  await page.goto(`/streams/new?entityType=order&sol=${encodeURIComponent(sol)}&tab=barcode`)
  await expect.poll(() => m.examples.length).toBe(1)
  expect(m.examples[0].query).toBe(sol)
  expect(await editorText(page)).toContain('match paid >> * >> search')
  await expect(page.getByRole('tab', { name: 'Barcode' })).toHaveAttribute('aria-selected', 'true')
})

test('fold + align keeps the first tag of a long-prefix row in view; Full scrolls it out', async ({ page }) => {
  const m = await setup(page, { longPrefix: 300 })
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)
  const canvas = page.getByTestId('sequence-canvas')
  await expect(canvas).toHaveAttribute('data-align-x', /\d+/)
  const alignX = Number(await canvas.getAttribute('data-align-x'))
  const view = () => scroller(page).evaluate((el) => ({ left: el.scrollLeft, width: el.clientWidth }))
  await expect.poll(async () => { const v = await view(); return alignX >= v.left + HEADER_W && alignX + CHIP_STEP <= v.left + v.width }).toBe(true)

  await page.getByRole('group', { name: 'Row layout' }).getByRole('button', { name: 'Full', exact: true }).click()
  await expect(page).toHaveURL(/[?&]layout=full(&|$)/)
  await expect(canvas).not.toHaveAttribute('data-align-x')
  const v = await view()
  // o-2's first tag now follows its 300 prefix chips
  expect(v.left + v.width).toBeLessThan(HEADER_W + 300 * CHIP_STEP)
})

test('under align, a reload restores the scroll offset the align scroll would otherwise overwrite', async ({ page }) => {
  const m = await setup(page, { paged: true, longPrefix: 300 })
  await page.goto('/streams/new?entityType=order&layout=align')
  await expect.poll(() => m.examples.length).toBe(1)
  await expect.poll(() => scroller(page).evaluate((el) => el.scrollLeft)).toBeGreaterThan(0)
  await scroller(page).evaluate((el) => { el.scrollTop = el.scrollHeight })
  await expect.poll(() => m.examples.length).toBe(2)
  await expect(page).toHaveURL(/[?&]pages=2(&|$)/)
  await scroller(page).evaluate((el) => { el.scrollTop = 600; el.dispatchEvent(new Event('scroll')) })
  await expect.poll(() => scroller(page).evaluate((el) => el.scrollTop)).toBe(600)

  // a reload refetches page by page: page 1's align scroll fires a scroll event before the offset is restored
  await page.reload()
  await expect.poll(() => m.examples.length).toBe(4)
  await expect.poll(() => rowsDrawn(page)).toBe('60')
  await expect.poll(() => scroller(page).evaluate((el) => el.scrollTop)).toBe(600)
})

test('paths, tree: the default chart, centred, and keep only this path works from it', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order&tab=sunburst')
  await expect.poll(() => m.examples.length).toBe(1)
  await expect(page.getByRole('tab', { name: 'Paths' })).toHaveAttribute('aria-selected', 'true')
  const canvas = page.getByTestId('paths-tree-canvas')
  await expect(canvas).toBeVisible()
  await expect(page.getByRole('group', { name: 'Chart' }).getByRole('button', { name: 'Tree' })).toHaveAttribute('aria-pressed', 'true')
  const c = (await canvas.boundingBox())!
  const panel = (await page.getByRole('tabpanel', { name: 'Paths' }).boundingBox())!
  expect(Math.abs((c.x + c.width / 2) - (panel.x + panel.width / 2))).toBeLessThanOrEqual(2)

  await page.getByRole('treeitem', { name: /^home · / }).focus()
  await page.keyboard.press('Enter')
  await page.getByRole('menuitem', { name: /Keep only this path/ }).click()
  await expect.poll(editorText.bind(null, page)).toContain('match start >> home')
  await expect(page).toHaveURL(/[?&]tab=paths(&|$)/)
})

test('paths: the radial chart sits in the middle of its panel', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order&tab=paths&chart=radial')
  await expect.poll(() => m.examples.length).toBe(1)
  const c = (await page.getByTestId('sunburst-canvas').boundingBox())!
  const panel = (await page.getByRole('tabpanel', { name: 'Paths' }).boundingBox())!
  expect(Math.abs((c.x + c.width / 2) - (panel.x + panel.width / 2))).toBeLessThanOrEqual(2)
})

test('rows: marks, header and split pieces', async ({ page }) => {
  const m = await setup(page, { split: true })
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)
  const canvas = page.getByTestId('sequence-canvas')
  await expect(canvas).toHaveAttribute('data-marks', 'markers')
  await expect(page.getByTestId('seq-header')).toContainText('split_count')
  await expect(canvas).toHaveAttribute('data-rows', '2')
  await expect(page.getByTestId('preview-status')).not.toContainText('pieces of')

  const split = page.getByRole('group', { name: 'Split' })
  await expect(split.getByRole('button', { name: 'Dividers' })).toHaveAttribute('aria-pressed', 'true')
  await split.getByRole('button', { name: 'Rows' }).click()
  await expect(page).toHaveURL(/[?&]split=rows(&|$)/)
  await expect(canvas).toHaveAttribute('data-rows', '4')
  await expect(page.getByTestId('preview-status')).toContainText('4 pieces of 2 entities · ')

  // the Recorded view lays the rows as Off and disables the control
  await page.getByRole('button', { name: 'Recorded' }).click()
  await expect(split.getByRole('button', { name: 'Rows' })).toBeDisabled()
  await expect(split).toHaveAttribute('title', 'Split pieces show in the Replayed view')
  await expect(canvas).toHaveAttribute('data-rows', '2')
  await page.getByRole('button', { name: 'Replayed' }).click()

  await page.getByRole('group', { name: 'Marks' }).getByRole('button', { name: 'Bars' }).click()
  await expect(page).toHaveURL(/[?&]marks=bars(&|$)/)
  await expect(canvas).toHaveAttribute('data-marks', 'bars')
})

test('model: chain, drop-off and step highlight', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)
  const model = page.getByRole('list', { name: 'Sequence model' })
  const steps = model.getByRole('listitem')
  await expect(steps).toHaveCount(7)
  await expect(steps.nth(0)).toContainText('All')
  await expect(steps.nth(1)).toContainText('in 50% of matches')
  await expect(steps.nth(2)).toContainText('70%')
  await expect(steps.nth(3)).toContainText('Unnamed')
  await expect(steps.nth(3)).toContainText('in 100% of matches')
  await expect(steps.nth(4)).toContainText('20%')
  await expect(steps.nth(4)).toContainText('(\u221250 pts)')
  await expect(steps.nth(6)).toContainText('Matched')

  const rows = page.getByTestId('sequence-root')
  const paid = model.getByRole('button', { name: 'paid', exact: true })
  await expect(rows).not.toHaveAttribute('data-highlight')
  await paid.click()
  await expect(paid).toHaveAttribute('aria-pressed', 'true')
  await expect(rows).toHaveAttribute('data-highlight', '2')
  await page.getByRole('tab', { name: 'Barcode' }).click()
  await expect(rows).toHaveAttribute('data-highlight', '2')
  await page.getByRole('tab', { name: 'Paths' }).click()
  await expect(page.getByTestId('sunburst-root')).toHaveAttribute('data-highlight', '2')

  // Prefix from the keyboard, then Escape in the panel clears it.
  await model.getByRole('button', { name: 'Prefix', exact: true }).focus()
  await page.keyboard.press('Enter')
  await expect(page.getByTestId('sunburst-root')).toHaveAttribute('data-highlight', 'prefix')
  await page.keyboard.press('Escape')
  await expect(page.getByTestId('sunburst-root')).not.toHaveAttribute('data-highlight')
})

test('model: hidden screen-reader text does not make the page scroll', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 })
  await setup(page)
  // A pattern long enough that the model is taller than its column, which scrolls on its own.
  await page.route(`${API}/v1/cassettes/entities/order/sol-examples**`, (r) => {
    const json = examplesFor((r.request().postDataJSON() as { query: string }).query)
    return r.fulfill({ json: { ...json, model: [json.model[0], ...Array.from({ length: 9 }, () => json.model[1]), ...json.model.slice(2)] } })
  })
  await page.goto('/streams/new?entityType=order')
  const model = page.getByRole('list', { name: 'Sequence model' })
  await expect(model.getByRole('listitem')).toHaveCount(15)
  const { overflow, column } = await model.evaluate((ul) => {
    let col = ul.parentElement!
    while (getComputedStyle(col).overflowY !== 'auto') col = col.parentElement!
    const doc = document.scrollingElement!
    return { overflow: doc.scrollHeight - doc.clientHeight, column: col.scrollHeight - col.clientHeight }
  })
  expect(column).toBeGreaterThan(0)
  expect(overflow).toBe(0)
})

interface GroupsRequest { query: string; maxSequences: number; groupBy?: string; measure?: string }

/** `sol-groups` over the first `maxSequences` of 12,340 sequences: grouped by plan (default), by source, or by Matched. */
function groupsFor({ maxSequences, groupBy = 'plan', measure }: GroupsRequest) {
  const row = (value: unknown, share: number, matchedShare: number, original: number, replayed: number, avg: number | null) => {
    const units = Math.round(maxSequences * share)
    const sum = measure && avg !== null ? units * avg : null
    return {
      value, units, matched: Math.round(units * matchedShare), medianOriginalMs: original, medianReplayedMs: replayed,
      measureCount: sum === null ? 0 : units, sum, average: sum === null ? null : avg,
    }
  }
  const groups = groupBy === '#matched' ? [row(false, 0.58, 0, 9e6, 2e5, 90), row(true, 0.42, 1, 6e6, 15e4, 160)]
    : groupBy === 'source' ? [row('web', 0.7, 0.5, 7e6, 18e4, 120), row('a source whose name is much longer than any column should ever be', 0.3, 0.2, 8e6, 19e4, 121.5)]
    : [row('pro', 0.62, 0.21, 6_480_000, 171_000, 133.7), row('free', 0.34, 0.55, 10_920_000, 250_000, 89.5), row(null, 0.04, 0, 12_000, 12_000, null)]
  return {
    unit: 'sequence', hasMatch: true, matchedFilterSkipped: true, restored: 290, unitLimitReached: false,
    scanned: maxSequences, entityTotal: 12340, empty: 3, remaining: maxSequences - 3, hasMore: true,
    fields: [{ name: 'plan', kind: 'text' }, { name: 'source', kind: 'text' }, { name: 'amount', kind: 'number' }],
    groupBy, measure: measure ?? null, all: row(null, 1, 0.42, 7_800_000, 185_000, 120.5), groups, other: null, otherValues: 0,
  }
}

test('table: groups, sorting, scanning more, and a reload that keeps group and measure', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 })
  await setup(page)
  const requests: GroupsRequest[] = []
  await page.route(`${API}/v1/cassettes/entities/order/sol-groups**`, (r) => {
    const body = r.request().postDataJSON() as GroupsRequest
    requests.push(body)
    return r.fulfill({ json: groupsFor(body) })
  })
  const pageOverflow = () => page.evaluate(() => {
    const doc = document.scrollingElement!
    return [doc.scrollHeight - doc.clientHeight, doc.scrollWidth - doc.clientWidth]
  })
  await page.goto('/streams/new?entityType=order')
  await expect(page.getByTestId('sequence-canvas')).toBeVisible()
  expect(requests).toHaveLength(0)

  await page.getByRole('tab', { name: 'Table' }).click()
  const table = page.getByRole('table', { name: 'Sequences by plan' })
  const names = page.getByTestId('group-table').getByRole('rowheader')
  await expect(names).toHaveText(['All', 'pro', 'free', '(none)'])
  await expect(table.getByRole('row').nth(2)).toContainText('310')
  await expect(page.getByTestId('groups-status')).toHaveText(
    'Scanned 500 of 12,340 sequences, in ID order · 3 left out by the query · includes 290 sequences removed by filter MATCHED')
  await expect(page.getByRole('combobox', { name: 'Group by' })).toHaveValue('plan')
  expect(await pageOverflow()).toEqual([0, 0])

  // The arrow has its own slot: beside its title, never touching it, and sorting doesn't move a column.
  const widths = () => table.getByRole('columnheader').evaluateAll((hs) => hs.map((h) => h.getBoundingClientRect().width))
  const before = await widths()
  for (const i of [0, 4, 1]) {
    await table.getByRole('columnheader').nth(i).getByRole('button').click()
    expect(await widths()).toEqual(before)
  }
  const gap = await table.getByRole('columnheader', { name: 'Sequences' }).getByRole('button').evaluate((b) => {
    const text = (el: Element) => { const r = document.createRange(); r.selectNodeContents(el); return r.getBoundingClientRect() }
    return text(b.children[1]).left - text(b.children[0]).right
  })
  expect(gap).toBeGreaterThanOrEqual(3)

  await page.getByRole('columnheader', { name: 'Matched' }).getByRole('button').click()
  await expect(names).toHaveText(['All', 'free', 'pro', '(none)'])
  await expect(page.getByRole('columnheader', { name: 'Matched' })).toHaveAttribute('aria-sort', 'descending')

  await page.getByRole('combobox', { name: 'Group by' }).selectOption('source')
  await expect(names.nth(1)).toHaveText('web')
  await page.getByRole('combobox', { name: 'Measure' }).selectOption('amount')
  await expect(page.getByRole('columnheader', { name: 'Sum amount' })).toBeVisible()

  await page.getByRole('button', { name: 'Scan 500 more' }).click()
  await expect(page.getByTestId('groups-status')).toContainText('Scanned 1,000 of 12,340 sequences')
  expect(requests.at(-1)).toMatchObject({ maxSequences: 1000, groupBy: 'source', measure: 'amount' })

  await page.reload()
  await expect(page.getByRole('tab', { name: 'Table' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByRole('table', { name: 'Sequences by source' })).toBeVisible()
  await expect(page.getByRole('combobox', { name: 'Group by' })).toHaveValue('source')
  await expect(page.getByRole('combobox', { name: 'Measure' })).toHaveValue('amount')
  expect(requests.at(-1)).toMatchObject({ maxSequences: 500, groupBy: 'source', measure: 'amount' })
  expect(await pageOverflow()).toEqual([0, 0])
})

test('parameters: a tried value goes with the request only; Set as default writes it into the query', async ({ page }) => {
  await setup(page)
  const sol = "param cap = 5min // at most\nparam plan = 'pro'\nmatch search >> * >> paid\nset paid.pace = least(paid.dt, $cap)"
  const asked: { query: string; params?: Record<string, unknown> }[] = []
  await page.route(`${API}/v1/cassettes/entities/order/sol-examples**`, (r) => {
    const body = r.request().postDataJSON() as { query: string; params?: Record<string, unknown> }
    asked.push(body)
    const cap = /param cap = (\S+)/.exec(body.query)![1]
    return r.fulfill({ json: { ...examplesFor(body.query), params: [
      { name: 'cap', type: 'duration', default: cap }, { name: 'plan', type: 'string', default: 'pro' }] } })
  })
  await page.goto(`/streams/new?entityType=order&sol=${encodeURIComponent(sol)}`)
  const panel = page.getByRole('group', { name: 'Parameters' })
  const cap = panel.getByLabel('cap')
  await expect(cap).toHaveValue('5min')
  await expect(panel.getByLabel('plan')).toHaveValue('pro')
  expect(asked).toHaveLength(1)
  const url = page.url()
  // the column scrolls; the query is not squeezed to make room for the panel and the model
  expect((await page.getByTestId('sol-editor').boundingBox())!.height).toBeGreaterThanOrEqual(160)

  await cap.fill('2 mi')
  await expect(cap).toHaveAccessibleDescription('default 5min Use a duration like 2s, 5min, 1h')
  await expect(page.getByTestId('sequence-root')).toHaveAttribute('data-dimmed', 'true')
  await page.waitForTimeout(600)
  expect(asked).toHaveLength(1)

  await cap.fill('2min')
  await expect.poll(() => asked.length).toBe(2)
  expect(asked[1]).toMatchObject({ query: sol, params: { cap: '2min' } })
  await expect(page.getByTestId('sequence-root')).toHaveAttribute('data-dimmed', 'false')
  await expect(cap).toBeFocused()
  expect(page.url()).toBe(url)

  await panel.getByRole('button', { name: 'Set as default' }).click()
  await expect.poll(() => asked.length).toBe(3)
  expect(asked[2].query).toBe(sol.replace('5min', '2min'))
  expect(asked[2].params).toBeUndefined()
  await expect(cap).toHaveValue('2min')
  await expect(panel.getByRole('button', { name: 'Reset' })).toBeDisabled()

  await page.locator('.cm-content').click()
  await page.keyboard.press('ControlOrMeta+z')
  await expect.poll(editorText.bind(null, page)).toContain('param cap = 5min // at most')
  await expect(cap).toHaveValue('5min')
})

test('parameters: a gap capped with one, tried in the panel, then replayed with another value', async ({ page }) => {
  const m = await setup(page)
  const asked: { query: string; params?: Record<string, unknown> }[] = []
  await page.route(`${API}/v1/cassettes/entities/order/sol-examples**`, (r) => {
    const body = r.request().postDataJSON() as { query: string; params?: Record<string, unknown> }
    asked.push(body)
    return r.fulfill({ json: { ...examplesFor(body.query), params: durationParams(body.query) } })
  })
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => asked.length).toBe(1)

  await page.getByRole('button', { name: 'Cap… gap 1' }).click()
  const timing = page.getByRole('group', { name: /^Timing / })
  await timing.getByLabel('Use a parameter').check()
  await expect(timing.getByLabel('Parameter name')).toHaveValue('cap')
  await timing.getByRole('button', { name: 'Apply' }).click()
  await expect.poll(() => asked.length).toBe(2)
  const sol = 'param cap = 2s\nmatch search >> Gap1()* >> paid\nfilter MATCHED\nset Gap1.pace = least(Gap1.dt, $cap)'
  expect(asked[1].query).toBe(sol)
  expect(asked[1].params).toBeUndefined()

  const panel = page.getByRole('group', { name: 'Parameters' })
  await panel.getByLabel('cap').fill('5s')
  await expect.poll(() => asked.length).toBe(3)
  expect(asked[2]).toMatchObject({ query: sol, params: { cap: '5s' } })

  await page.getByLabel('Name', { exact: true }).fill('Paid orders')
  await page.getByLabel('Id', { exact: true }).fill('s1')
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  await expect(page).toHaveURL(/\/streams\/s1\/edit$/)
  expect(m.creates[0]).toMatchObject({ id: 's1', sol })
  expect(m.creates[0]).not.toHaveProperty('solParams')
  expect(m.creates[0]).not.toHaveProperty('params')

  // the created stream has its own page: the tried value is gone with the old one
  await expect(panel.getByLabel('cap')).toHaveValue('2s')
  await panel.getByLabel('cap').fill('5s')
  await page.getByRole('button', { name: 'Replay to topic' }).click()
  const dialog = page.getByRole('dialog', { name: /^Replay/ })
  await expect(dialog.getByLabel('cap')).toHaveValue('5s')
  await dialog.getByLabel('From', { exact: true }).fill('2026-12-01T00:00')
  await dialog.getByLabel('To', { exact: true }).fill('2026-12-02T00:00')
  await expect.poll(() => m.estimates.at(-1)?.body.params).toEqual({ cap: '5s' })

  await dialog.getByLabel('cap').fill('10')
  await expect(dialog.getByRole('button', { name: 'Start' })).toBeDisabled()
  await expect(dialog.getByText('cap: Use a duration like 2s, 5min, 1h')).toBeVisible()
  await dialog.getByLabel('cap').fill('10s')
  await expect.poll(() => m.estimates.at(-1)?.body.params).toEqual({ cap: '10s' })
  await dialog.getByRole('button', { name: 'Start' }).click()
  await expect(dialog.getByText(/Done · 7 sent/)).toBeVisible()
  expect(m.replays[0].body).toMatchObject({ params: { cap: '10s' } })
})

test('field hints: completing a field and a value writes the query', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)
  await expect.poll(() => m.hints.length).toBeGreaterThan(0)
  expect(new URL(m.hints[0]).searchParams.get('requestId')).toBeTruthy()

  const editor = page.locator('.cm-content')
  const popup = page.locator('.cm-tooltip-autocomplete')
  await editor.click()
  await page.keyboard.press('ControlOrMeta+a')
  await page.keyboard.insertText('match A(paid)\nfilter ')
  await page.keyboard.type('A.')
  await expect(popup.getByRole('option', { name: /^amount.*number · 92%/ })).toBeVisible()
  await page.keyboard.type('pl')
  await popup.getByRole('option', { name: /^plan.*text · 100%/ }).click()
  await expect.poll(() => editorText(page)).toContain('filter A[0].plan')

  await page.keyboard.type(' = ')
  await popup.getByRole('option', { name: /^'O''Brien'.*60 of 200/ }).click()
  const query = "match A(paid)\nfilter A[0].plan = 'O''Brien'"
  await expect.poll(() => m.examples.at(-1)!.query).toBe(query)
  await expect(page).toHaveURL(/[?&]sol=/)

  // inside the quotes the editor closes by itself
  await page.keyboard.type(" or A[0].plan = '")
  await popup.getByRole('option', { name: /^pro.*140 of 200/ }).click()
  await expect.poll(() => m.examples.at(-1)!.query).toBe(`${query} or A[0].plan = 'pro'`)

  // a field no sampled message has: a note, and the query still runs
  await page.keyboard.press('End')
  await page.keyboard.type(' or A[0].colour = 1')
  await expect.poll(() => m.examples.at(-1)!.query).toContain('A[0].colour = 1')
  await page.locator('.cm-lintRange-info').first().hover()
  await expect(page.locator('.cm-tooltip-lint')).toContainText("'colour' not seen in the 200 recent paid messages")
  await expect(page.getByTestId('sol-error')).toHaveCount(0)
})

test('parameters: a value picked from those of the compared field, in the panel and the replay dialog', async ({ page }) => {
  const m = await setup(page)
  const params = [{ name: 'plan', type: 'string', default: 'pro' }, { name: 'min', type: 'number', default: 1 }]
  const sol = "param plan = 'pro'\nparam min = 1.0\nmatch A(paid)\nfilter A[0].plan = $plan and $min <= A[0].amount"
  const asked: { params?: Record<string, unknown> }[] = []
  await page.route(`${API}/v1/cassettes/entities/order/sol-examples**`, (r) => {
    const body = r.request().postDataJSON() as { query: string; params?: Record<string, unknown> }
    asked.push(body)
    return r.fulfill({ json: { ...examplesFor(body.query), params } })
  })
  const stored = { id: 's1', name: 'Plans', entityType: 'order', entityId: 'o-1', sol, solParams: params, solOutput: 'events', output: 'events',
    createdAt: '2026-12-01T00:00:00Z', updatedAt: '2026-12-01T00:00:00Z' }
  await page.route(`${API}/v1/streams/s1`, (r) => r.fulfill({ json: stored }))
  await page.goto('/streams/s1/edit')

  const panel = page.getByRole('group', { name: 'Parameters' })
  const plan = panel.getByRole('combobox', { name: 'plan' })
  await expect(panel.getByLabel('min')).toHaveAccessibleDescription('default 1 0.5 to 940 in recent messages')
  await plan.click()
  await expect(page.getByRole('listbox').getByRole('option')).toHaveText(['pro140 of 200', "O'Brien60 of 200"])
  await page.getByRole('option', { name: /O'Brien/ }).click()
  await expect(plan).toHaveValue("O'Brien")
  await expect(plan).toBeFocused()
  await expect.poll(() => asked.at(-1)!.params).toEqual({ plan: "O'Brien" })

  await page.getByRole('button', { name: 'Replay to topic' }).click()
  const dialog = page.getByRole('dialog')
  const again = dialog.getByRole('combobox', { name: 'plan' })
  await expect(again).toHaveValue("O'Brien")
  await again.click()
  await again.press('ArrowDown')
  await expect(dialog.getByRole('option', { name: /^pro/ })).toHaveAttribute('aria-selected', 'true')
  await again.press('Escape')
  await expect(dialog.getByRole('listbox')).toHaveCount(0)
  await again.fill('gold')
  await expect.poll(() => m.estimates.at(-1)?.body).toMatchObject({ params: { plan: 'gold' } })
  await again.press('Escape')
  await expect(dialog).toHaveCount(0)
})

/** Opens the element menu of the first chip of `event` from the keyboard. */
async function openChipMenu(page: Page, event: string) {
  const list = page.getByRole('list', { name: 'Sequence elements' })
  await list.getByRole('button', { name: new RegExp(`^${event}, step `) }).first().focus()
  await page.keyboard.press('Enter')
  await expect(page.getByRole('menu')).toBeVisible()
}

test('recipes: keep only entities where, filled by keyboard, counted, added, and previewed again', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)

  await openChipMenu(page, 'search')
  await page.getByRole('menuitem', { name: /Keep only entities where/ }).focus()
  await page.keyboard.press('Enter')
  const form = page.getByRole('group', { name: 'Keep only entities where' })
  const field = form.getByLabel('field')
  await expect(field).toBeFocused()
  await expect(form.getByRole('button', { name: 'Add' })).toBeDisabled()

  await page.keyboard.type('plan')
  await page.keyboard.press('Tab')
  await expect(form.getByLabel('is')).toBeFocused()
  await expect(form.getByLabel('is')).toHaveValue('=')
  await page.keyboard.press('Tab')
  await expect(form.getByLabel('value')).toBeFocused()
  await page.keyboard.type('pro')

  const line = "filter Search[0].plan = 'pro'"
  const query = `match Search(search) >> * >> paid\nfilter MATCHED\n${line}`
  await expect(form.getByTestId('recipe-line')).toHaveText(line)
  await expect(form.getByTestId('recipe-effect')).toHaveText('53 of the first 100 entities stay')
  expect(m.counts.at(-1)).toMatchObject({ query, maxSequences: 100 })
  expect(await editorText(page)).toBe(DEFAULT_QUERY)
  expect(m.examples).toHaveLength(1)

  // Not pinned here: that the Enter which picks a suggestion of the field input doesn't add the line. The suggestions are the
  // browser's own datalist popup, which the driver's keys don't reach, headless or headed; check it by hand.
  await page.keyboard.press('Enter')
  await expect(form).toHaveCount(0)
  await expect.poll(() => editorText(page)).toBe(query)
  await expect.poll(() => m.examples.length).toBe(2)
  expect(m.examples[1].query).toBe(query)
})

test('recipes: remove repeats is added at once and undone with one undo', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)

  // `view` is in the gap: an event without a step of its own, so only the recipe that needs none is offered
  await openChipMenu(page, 'view')
  const item = page.getByRole('menuitem', { name: /Remove repeats of view/ })
  await expect(item).toContainText('collapse view')
  await expect(page.getByRole('menuitem', { name: /Keep only entities where|Start at|Stop after/ })).toHaveCount(0)
  await item.click()

  const query = `${DEFAULT_QUERY}\ncollapse view`
  await expect.poll(() => editorText(page)).toBe(query)
  await expect(page.getByRole('dialog')).toHaveCount(0)
  await expect.poll(() => m.examples.at(-1)!.query).toBe(query)

  await page.locator('.cm-content').click()
  await page.keyboard.press('ControlOrMeta+z')
  await expect.poll(() => editorText(page)).toBe(DEFAULT_QUERY)
})

test('recipes: a Timing edit saved as a recipe, used on another step, then deleted', async ({ page }) => {
  const m = await setup(page)
  await page.goto('/streams/new?entityType=order')
  await expect.poll(() => m.examples.length).toBe(1)

  await openChipMenu(page, 'search')
  await page.getByRole('menuitem', { name: /Timing for search/ }).click()
  const timing = page.getByRole('group', { name: /^Timing / })
  await timing.getByRole('radio', { name: 'Cap at' }).check()
  await timing.getByLabel('Duration').fill('2s')
  await timing.getByRole('button', { name: 'Apply' }).click()
  const capped = 'match Search(search) >> * >> paid\nfilter MATCHED\nset Search.pace = least(Search.dt, 2s)'
  await expect.poll(() => editorText(page)).toBe(capped)

  await page.getByRole('button', { name: 'Save as recipe…' }).click()
  const save = page.getByRole('dialog', { name: 'Save as recipe' })
  await save.getByLabel('Name').fill('Cap the wait')
  await save.getByRole('checkbox', { name: /duration 2s/ }).check()
  const template = 'set {{target:tag}}.pace = least({{target:tag}}.dt, {{duration:duration}})'
  await expect(save.getByTestId('recipe-template')).toHaveText(template)
  await save.getByRole('button', { name: 'Save', exact: true }).click()
  await expect(save).toHaveCount(0)
  expect(m.recipeWrites).toEqual([
    { method: 'POST', path: '/v1/sol-recipes', body: { id: 'cap-the-wait', name: 'Cap the wait', template, appliesTo: ['tag'] } },
  ])

  // on the other step, once the preview shows the edited query
  await expect.poll(() => m.examples.at(-1)!.query).toBe(capped)
  await expect(page.getByTestId('sequence-root')).toHaveAttribute('data-dimmed', 'false')
  await openChipMenu(page, 'paid')
  await page.getByRole('menuitem', { name: /^Cap the wait saved/ }).click()
  const form = page.getByRole('group', { name: 'Cap the wait' })
  await form.getByLabel('duration').fill('5s')
  await expect(form.getByTestId('recipe-line')).toHaveText('set Paid.pace = least(Paid.dt, 5s)')
  await page.keyboard.press('Enter')
  const both = 'match Search(search) >> * >> Paid(paid)\nfilter MATCHED\nset Search.pace = least(Search.dt, 2s)\nset Paid.pace = least(Paid.dt, 5s)'
  await expect.poll(() => editorText(page)).toBe(both)
  await expect.poll(() => m.examples.at(-1)!.query).toBe(both)
  await expect(page.getByTestId('sequence-root')).toHaveAttribute('data-dimmed', 'false')

  await openChipMenu(page, 'paid')
  await page.getByRole('menuitem', { name: 'Manage recipes…' }).click()
  const manage = page.getByRole('dialog', { name: 'Manage recipes' })
  await manage.getByRole('button', { name: 'Delete Cap the wait' }).click()
  expect(m.recipeWrites).toHaveLength(1)
  await manage.getByRole('button', { name: 'Delete', exact: true }).click()
  await expect(manage.getByText('No saved recipes')).toBeVisible()
  expect(m.recipeWrites.at(-1)).toEqual({ method: 'DELETE', path: '/v1/sol-recipes/cap-the-wait', body: null })
  await manage.getByRole('button', { name: 'Close' }).click()
  await expect(manage).toHaveCount(0)

  await openChipMenu(page, 'paid')
  await expect(page.getByRole('menuitem', { name: /Keep only entities where/ })).toBeVisible()
  await expect(page.getByRole('menuitem', { name: /Cap the wait|Manage recipes/ })).toHaveCount(0)
  // the query keeps the lines the recipe wrote
  expect(await editorText(page)).toBe(both)
})
