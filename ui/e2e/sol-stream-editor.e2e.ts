import { expect, test, type Page } from '@playwright/test'
import { EMPTY_SUNBURST } from '../src/components/sol-editor/testFixtures'

const API = 'http://localhost:8080'
// Mirrors src/components/stream/sequenceLayout.ts (importing it would pull in client.ts, which needs Vite's import.meta.env).
const HEADER_W = 120, BAR_TOP = 2, CHIP_STEP = 66
const DEFAULT_QUERY = 'match search >> * >> paid\nfilter MATCHED'

interface Mock {
  examples: { query: string; at: number }[]
  creates: Record<string, unknown>[]
  updates: Record<string, unknown>[]
  estimates: { url: string; body: Record<string, unknown> }[]
  replays: { url: string; body: Record<string, unknown> }[]
}

const seg = (kind: string, label: string | null, element: number | null, from: number, to: number) => ({
  kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs: 2000, replayedMs: 0,
})

/** A result for `query`: one matched entity, `search`, a two-event gap, `paid`, with model offsets read from the query. */
function examplesFor(query: string) {
  const at = (needle: string) => { const i = query.indexOf(needle); return i < 0 ? 0 : i }
  const row = (label: string | null, kind: string, element: number, start: number, len: number) => ({
    label, gap: kind === 'gap', count: 1, kind, element, sourceStart: start, sourceEnd: start + len,
    medianOriginalMs: null, p90OriginalMs: null,
  })
  return {
    totalSequences: 10, matchedSequences: 1,
    model: [row('search', 'tag', 0, at('search'), 6), row(null, 'gap', 1, at('*'), 1), row('paid', 'tag', 2, at('paid'), 4)],
    examples: [{
      entityId: 'o-1', events: ['search', 'view', 'view', 'paid'], tags: {}, matched: true, truncated: false,
      segments: [seg('tag', 'search', 0, 0, 1), seg('gap', null, 1, 1, 3), seg('tag', 'paid', 2, 3, 4)],
      timestamps: [0, 1, 2, 3].map((i) => new Date(Date.UTC(2026, 11, 1, 10, 0, i)).toISOString()),
      originalTotalMs: 3000, replayedTotalMs: 3000,
      recorded: [], recordedTruncated: false, sources: [], offsetsMs: [], pathNodes: [], recordedPathNodes: [],
    }],
    originalTotalMs: 3000, replayedTotalMs: 3000, matchOperation: 1, next: [], sunburst: EMPTY_SUNBURST,
  }
}

async function setup(page: Page): Promise<Mock> {
  const m: Mock = { examples: [], creates: [], updates: [], estimates: [], replays: [] }
  const t0 = Date.now()
  let stored: Record<string, unknown> | null = null
  await page.route(`${API}/**`, (r) => r.fulfill({ json: [] }))
  await page.route(`${API}/v1/entities`, (r) => r.fulfill({ json: [{ entityType: 'order', buckets: 16 }] }))
  await page.route(`${API}/v1/entities/order`, (r) => r.fulfill({ json: { entityType: 'order', buckets: 16, retentionDays: 365 } }))
  await page.route(`${API}/v1/cassettes/entities/order?*`, (r) => r.fulfill({ json: { data: [], cursor: null, hasMore: false } }))
  await page.route(`${API}/v1/cassettes/entities/order/message-types**`, (r) => r.fulfill({ json: { messageTypes: ['search', 'paid'] } }))
  await page.route(`${API}/v1/cassettes/entities/order/fields**`, (r) => r.fulfill({ json: { fields: ['$.id'] } }))
  await page.route(`${API}/v1/cassettes/entities/order/sol-examples`, (r) => {
    const query = (r.request().postDataJSON() as { query: string }).query
    m.examples.push({ query, at: Date.now() - t0 })
    return r.fulfill({ json: examplesFor(query) })
  })
  await page.route(`${API}/v1/streams**`, async (r) => {
    const req = r.request()
    const url = new URL(req.url())
    const path = url.pathname
    if (path === '/v1/streams' && req.method() === 'POST') {
      const body = req.postDataJSON() as Record<string, unknown>
      m.creates.push(body)
      stored = { ...body, createdAt: '2026-12-21T10:00:00Z', updatedAt: '2026-12-21T10:00:00Z' }
      return r.fulfill({ status: 201, json: stored })
    }
    if (path === '/v1/streams' && req.method() === 'GET') {
      return r.fulfill({ json: stored ? [stored] : [] })
    }
    if (path === '/v1/streams/s1' && req.method() === 'GET') return r.fulfill({ json: stored })
    if (path === '/v1/streams/s1' && req.method() === 'PUT') {
      const body = req.postDataJSON() as Record<string, unknown>
      m.updates.push(body)
      stored = { ...(stored ?? {}), ...body }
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
  // search chip at HEADER_W (64 wide), the gap's bar starts one step later.
  await page.mouse.click(box.x + HEADER_W + CHIP_STEP + 20, box.y + BAR_TOP + 5, { button: 'right' })
  await page.getByRole('menuitem', { name: /Timing for this gap/ }).click()
  const panel = page.getByRole('dialog', { name: 'Timing' })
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
