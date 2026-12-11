import { expect, test, type Page, type Route } from '@playwright/test'

// Mocked end-to-end flows for the entity matcher editor (/topics/$topic/matchers/$entityType). The backend is mocked per
// test with page.route, so only the Vite dev server runs (port 5179). Every API request must be mocked: an unmocked one
// fails the test (see the afterEach below).

const API = 'http://localhost:8080'
const T = Date.UTC(2026, 11, 7, 10, 0, 0)
const iso = (ms: number) => new Date(ms).toISOString()
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

export interface StoredMatcher { id: number; ordinal: number; messageType?: string; idSource: string; idExpression: string }

type PreviewBody = Record<string, any>
type PutEntry = { id?: number; messageType?: string; idSource: string; idExpression: string | null }

export interface Mock {
  /** The bodies of the preview requests, in order. */
  previews: PreviewBody[]
  /** The X-Joxette-Preview-Session header of each preview request (parallel to `previews`). */
  sessions: (string | null)[]
  puts: { body: PutEntry[]; ifMatch: string | null }[]
  version: string
  /** The list GET answers (and what a 412 reload shows); a test may replace it. */
  stored: StoredMatcher[]
  conflictOnce: boolean
  /** Status answers for the next preview requests, consumed in order (`undefined` or an absent entry = a normal answer). */
  previewFailures: ({ status: number; reason?: string; errorCode?: string; field?: string } | undefined)[]
  /** `joxette.index.read-enabled` as `/config/runtime` reports it (the index is enabled); a test may change it before the page loads. */
  indexReads: boolean
  /** Every API request no route claimed: a test fails when this is not empty. */
  unmocked: string[]
}

const STORED: StoredMatcher[] = [
  { id: 1, ordinal: 0, messageType: 'marketSet', idSource: 'value', idExpression: '$.marketSet.fixtureId' },
  { id: 2, ordinal: 1, idSource: 'header', idExpression: 'fixture-id' },
]

const message = (offset: number, type: string, id: string | null, winner: number | null) => ({
  partition: 0, offset, timestamp: iso(T + offset * 1000), entities: id ? { fixture: id } : {}, matched: {}, fields: {}, skipped: [],
  conflicts: [], indexFailed: false, winners: winner == null ? {} : { fixture: winner },
  stored: { messageType: type, entities: { fixture: id && type === 'marketSet' ? [id] : [] } }, storedIn: null,
})

/** A preview answer for the request's candidate: message 2 (coverage) is covered once a matcher reads $.coverage.fixtureId. */
export function previewFor(body: any) {
  const matchers: any[] = body.entities?.fixture ?? []
  const pos = (expr: string) => matchers.findIndex(m => m.idExpression === expr)
  const market = pos('$.marketSet.fixtureId')
  const coverage = pos('$.coverage.fixtureId')
  return {
    stamp: 's', fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true, currentPlanUsable: true,
    conflictCheck: 'all', warnings: [], windowTotal: null, sampleId: 's-1', sampledFrom: 'general', sampledAt: iso(T),
    messages: [
      message(1, 'marketSet', market >= 0 ? '14782025' : null, market >= 0 ? market : null),
      message(2, 'coverage', coverage >= 0 ? '14782025' : null, coverage >= 0 ? coverage : null),
    ],
    matcherHits: [
      ...(market >= 0 ? [{ type: 'fixture', ordinal: market, hits: 1 }] : []),
      ...(coverage >= 0 ? [{ type: 'fixture', ordinal: coverage, hits: 1 }] : []),
    ],
    compare: { status: 'ok', perType: { fixture: { changed: 0, gained: coverage >= 0 ? 1 : 0, lost: 0 } } },
    suggestions: coverage >= 0 ? [] : [
      { source: 'value', expression: '$.coverage.fixtureId', group: 'coverage', groupSize: 1, present: 1, distinct: 1, agreesWith: null, nameHint: true },
      { source: 'header', expression: 'x-trace', group: 'coverage', groupSize: 1, present: 1, distinct: 1, agreesWith: null, nameHint: false },
    ],
    suggestionsTruncated: false, suggestionsCapped: false,
  }
}

const problem = (status: number, extra: Record<string, unknown> = {}) => ({
  status, contentType: 'application/problem+json', json: { status, detail: `mock ${status}`, ...extra },
})
/** ETag is exposed to the cross-origin page, as the real server's CORS config does. */
const etag = (version: string) => ({ ETag: `"${version}"`, 'Access-Control-Expose-Headers': 'ETag' })

export async function setup(page: Page, options: { conflictOnce?: boolean } = {}): Promise<Mock> {
  const mock: Mock = {
    previews: [], sessions: [], puts: [], version: 'v1', stored: structuredClone(STORED), conflictOnce: options.conflictOnce ?? false,
    previewFailures: [], indexReads: false, unmocked: [],
  }
  // registered first, matches last: anything no other route claims is recorded and fails the test
  await page.route(`${API}/**`, (route: Route) => {
    mock.unmocked.push(`${route.request().method()} ${route.request().url()}`)
    return route.fulfill(problem(404))
  })
  await page.route(`${API}/v1/topics/feed`, route => route.fulfill({ json: { topic: 'feed', mode: 'both', paused: false, active: true } }))
  await page.route(`${API}/v1/config/runtime`, route => route.fulfill({
    json: { deployment: { index: { enabled: true, readEnabled: mock.indexReads } }, domain: {} },
  }))
  await page.route(`${API}/v1/entities/fixture/sources/feed/matchers`, async route => {
    if (route.request().method() === 'PUT') {
      const body: PutEntry[] = route.request().postDataJSON()
      mock.puts.push({ body, ifMatch: route.request().headers()['if-match'] ?? null })
      if (mock.conflictOnce) {
        mock.conflictOnce = false
        mock.version = 'v2'
        return route.fulfill(problem(412, { errorCode: 'ERR_PRECONDITION_FAILED', currentVersion: 'v2', detail: 'changed' }))
      }
      mock.version = 'v3'
      return route.fulfill({ json: body.map((m, i) => ({ ...m, id: m.id ?? 10 + i, ordinal: i })), headers: etag('v3') })
    }
    return route.fulfill({ json: { version: mock.version, matchers: mock.stored }, headers: etag(mock.version) })
  })
  await page.route(`${API}/v1/cassettes/topics/feed/fields**`, route => route.fulfill({
    json: { fields: ['$.key', '$.value.coverage.fixtureId', '$.value.marketSet.fixtureId'] },
  }))
  await page.route(`${API}/v1/timeline/range**`, route => route.fulfill({ json: { from: iso(T), to: iso(T + 3_600_000) } }))
  await page.route(`${API}/v1/timeline/header-keys**`, route => route.fulfill({ json: { keys: [], sampled: 0 } }))
  await page.route(`${API}/v1/timeline/record**`, route => route.fulfill({
    json: { value: '{"coverage":{"fixtureId":"14782025"}}', headers: [{ key: 'x-trace', value: 't1' }] },
  }))
  await page.route(`${API}/v1/topics/feed/index/preview`, route => {
    const body: PreviewBody = route.request().postDataJSON()
    mock.previews.push(body)
    mock.sessions.push(route.request().headers()['x-joxette-preview-session'] ?? null)
    const failure = mock.previewFailures.shift()
    if (failure) {
      return route.fulfill(problem(failure.status, {
        ...(failure.reason ? { reason: failure.reason } : {}), ...(failure.errorCode ? { errorCode: failure.errorCode } : {}),
        ...(failure.field ? { errors: [{ field: failure.field, message: 'bad' }] } : {}),
      }))
    }
    return route.fulfill({ json: previewFor(body) })
  })
  // the mock is shared with the afterEach below through the page
  mocks.set(page, mock)
  return mock
}

const mocks = new WeakMap<Page, Mock>()

test.afterEach(({ page }) => {
  expect(mocks.get(page)?.unmocked ?? [], 'API requests nothing mocked').toEqual([])
})

const rows = (page: Page) => page.locator('li[data-key]')
const first = (mock: Mock) => expect.poll(() => mock.previews.length).toBeGreaterThan(0)

test.describe('entity matcher editor', () => {
  test('picking a field in a message adds a matcher and re-previews the same sample', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    expect(mock.previews[0]).toMatchObject({ sample: 500, spread: 'newest', compare: true, suggest: { type: 'fixture' } })
    expect(mock.sessions[0]).toMatch(UUID)
    await expect(page.getByTestId('coverage-ids').locator('dd')).toHaveText(/^1 of 2 /)
    await page.getByRole('table', { name: 'Previewed messages' }).getByRole('button', { name: 'Select message 0:2' }).click()
    await page.getByRole('button', { name: 'Use as matcher: $.coverage.fixtureId' }).click()
    await expect(rows(page)).toHaveCount(3)
    await expect.poll(() => mock.previews.at(-1)?.sampleId).toBe('s-1')
    expect(mock.previews.at(-1)?.entities.fixture).toHaveLength(3)
    expect(new Set(mock.sessions).size).toBe(1)
    await expect(page.getByTestId('coverage-ids').locator('dd')).toHaveText(/^2 of 2 /)
    await expect(page.getByText('1 unsaved change')).toBeVisible()
  })

  test('the preview lanes draw on a canvas with a height (the stage stretches to the lanes box)', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    const canvas = page.getByTestId('stream-canvas').first()
    await expect(canvas).toBeAttached()
    await expect.poll(async () => (await canvas.boundingBox())?.height ?? 0).toBeGreaterThan(200)
  })

  test('clicking a lane mark floats its message (folding JSON); Esc closes it; Open in a tab gives it a tab', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    await expect(page.getByLabel('Mark shapes')).toContainText('no fixture id')
    const canvas = page.getByTestId('stream-canvas').first()
    await expect.poll(async () => (await canvas.boundingBox())?.height ?? 0).toBeGreaterThan(200)
    const box = (await canvas.boundingBox())!
    // The sample spans T+1s..T+2s, padded by 1 s each side: message 1 sits at a third of the width. Find its lane.
    const card = page.getByRole('dialog', { name: 'Message' })
    let lastY = 0
    for (let y = 28 + 18; y < box.height && !(await card.isVisible()); y += 36) {
      lastY = y
      await canvas.click({ position: { x: box.width / 3, y } })
    }
    await expect(card).toContainText('Partition 0 · offset 1')
    await expect(card.getByLabel('Value')).toContainText('"fixtureId": "14782025"')
    await card.getByRole('button', { name: 'Collapse "coverage"' }).click()
    await expect(card.getByLabel('Value')).toContainText('{…}  1 key')
    await page.keyboard.press('Escape')
    await expect(card).toHaveCount(0)
    // Open in a tab: the tables stay one tab away, the message gets its own tab with its picks.
    await canvas.click({ position: { x: box.width / 3, y: lastY } })
    await card.getByRole('button', { name: 'Open in a tab' }).click()
    await expect(card).toHaveCount(0)
    await expect(page.getByRole('tab', { name: '0:1' })).toHaveAttribute('aria-selected', 'true')
    await expect(page.getByRole('tabpanel')).toContainText('Partition 0 · offset 1')
    await expect(page.getByRole('table', { name: 'Previewed messages' })).toHaveCount(0)
    await page.getByRole('tab', { name: 'Messages' }).click()
    await expect(page.getByRole('table', { name: 'Previewed messages' })).toBeVisible()
    await page.getByRole('tab', { name: '0:1' }).click()
    await page.getByRole('button', { name: 'Close message 0:1' }).click()
    await expect(page.getByRole('tab', { name: '0:1' })).toHaveCount(0)
    await expect(page.getByRole('table', { name: 'Previewed messages' })).toBeVisible()
  })

  test('the hits & misses lanes link to the timeline by matcher only when index reads are on', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    await expect(page.getByRole('table', { name: 'Previewed messages' })).toBeVisible()
    await expect(page.getByRole('link', { name: 'Open in timeline by matcher' })).toHaveCount(0)

    mock.indexReads = true
    await page.reload()
    const link = page.getByRole('link', { name: 'Open in timeline by matcher' })
    await expect(link).toBeVisible()
    await expect(link).toHaveAttribute('href', /\/timeline\?.*p0\.lanes=matcher%3Afixture/)
  })

  test('suggestions can be dismissed and accepted', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    await page.getByRole('button', { name: 'Dismiss x-trace' }).click()
    await expect(page.getByRole('button', { name: 'Accept x-trace' })).toHaveCount(0)
    await page.getByRole('button', { name: 'Accept $.coverage.fixtureId' }).click()
    await expect(rows(page)).toHaveCount(3)
    await expect(rows(page).nth(2)).toHaveAttribute('aria-label', 'Matcher 3, #3')
  })

  test('reorder by keyboard and by drag', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    const firstRow = page.getByRole('listitem', { name: 'Matcher 1, marketSet' })
    await firstRow.focus()
    await page.keyboard.press('Alt+ArrowDown')
    await expect(rows(page).nth(1)).toHaveAttribute('aria-label', 'Matcher 2, marketSet')
    await expect.poll(() => mock.previews.at(-1)?.entities.fixture.map((m: any) => m.id)).toEqual([2, 1])
    const beforeDrag = mock.previews.length
    await page.getByRole('button', { name: 'Reorder matcher 2, marketSet' })
      .dragTo(page.getByRole('listitem', { name: 'Matcher 1, #1' }), { targetPosition: { x: 20, y: 2 } })
    await expect(rows(page).first()).toHaveAttribute('aria-label', 'Matcher 1, marketSet')
    // back in the stored order: not a change, and the preview of that draft is already cached (no new request)
    await expect(page.getByText('unsaved change')).toHaveCount(0)
    await expect(page.getByRole('button', { name: 'Save 2 matchers' })).toBeDisabled()
    expect(mock.previews).toHaveLength(beforeDrag)
  })

  test('Save waits for the preview of the draft, sends If-Match; a 412 offers Review, Keep mine, Load theirs', async ({ page }) => {
    const mock = await setup(page, { conflictOnce: true })
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    await page.getByRole('listitem', { name: 'Matcher 1, marketSet' }).focus()
    await page.keyboard.press('Alt+ArrowDown')
    await page.getByRole('button', { name: 'Save 2 matchers' }).click()
    const dialog = page.getByRole('dialog', { name: 'Save 2 matchers for fixture?' })
    await expect(dialog).toContainText('They apply to messages recorded from now on')
    await dialog.getByRole('button', { name: 'Save', exact: true }).click()
    const conflict = page.getByRole('dialog', { name: 'These matchers were changed after you opened them' })
    await expect(conflict.getByRole('button')).toHaveText(['Review', 'Keep mine', 'Load theirs'])
    await expect(conflict.getByRole('button', { name: 'Review' })).toBeFocused()
    await conflict.getByRole('button', { name: 'Keep mine' }).click()
    await expect.poll(() => mock.puts.length).toBe(2)
    expect(mock.puts[0].ifMatch).toBe('"v1"')
    expect(mock.puts[1].ifMatch).toBe('"v2"')
    expect(mock.puts[1].body).toEqual([
      { id: 2, idSource: 'header', idExpression: 'fixture-id' },
      { id: 1, messageType: 'marketSet', idSource: 'value', idExpression: '$.marketSet.fixtureId' },
    ])
    await expect(page.getByText('Saved. The rules apply to messages recorded from now on.')).toBeVisible()
    await expect(page.getByText('unsaved change')).toHaveCount(0)
  })

  test('the Save summary is for this exact draft: Save stays disabled until its preview arrives', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    await expect(page.getByTestId('coverage-ids').locator('dd')).toHaveText(/^1 of 2 /)
    // hold the preview of the next draft until released
    let release!: () => void
    const held = new Promise<void>(r => { release = r })
    await page.route(`${API}/v1/topics/feed/index/preview`, async route => {
      const body: PreviewBody = route.request().postDataJSON()
      mock.previews.push(body)
      mock.sessions.push(route.request().headers()['x-joxette-preview-session'] ?? null)
      await held
      await route.fulfill({ json: previewFor(body) })
    })
    await page.getByRole('button', { name: 'Accept $.coverage.fixtureId' }).click()
    await page.getByRole('button', { name: 'Save 3 matchers' }).click()
    const dialog = page.getByRole('dialog', { name: 'Save 3 matchers for fixture?' })
    await expect(dialog.getByText('Waiting for the preview of this draft')).toBeVisible()
    await expect(dialog.getByRole('button', { name: 'Save', exact: true })).toBeDisabled()
    release()
    await expect(dialog.getByText('Waiting for the preview of this draft')).toHaveCount(0)
    await expect(dialog.getByRole('button', { name: 'Save', exact: true })).toBeEnabled()
    await expect(dialog).toContainText('1 of the 2 previewed messages would get a different fixture id than the one stored')
  })

  test('a 409 superseded is re-sent once; a 410 on the sample id samples again', async ({ page }) => {
    const mock = await setup(page)
    mock.previewFailures.push({ status: 409, reason: 'superseded', errorCode: 'ERR_CONFLICT' })
    await page.goto('/topics/feed/matchers/fixture')
    await expect(page.getByTestId('coverage-ids').locator('dd')).toHaveText(/^1 of 2 /)
    expect(mock.previews).toHaveLength(2)
    expect(mock.previews[1]).toEqual(mock.previews[0])
    // the hook keeps one session per open editor: the re-send carries the same UUID
    expect(mock.sessions[0]).toMatch(UUID)
    expect(mock.sessions[1]).toMatch(UUID)
    expect(mock.sessions[1]).toBe(mock.sessions[0])
    // the sample is gone on the server: the next draft's request carries its id, gets 410, and sends a fresh sample request
    const before = mock.previews.length
    mock.previewFailures.push({ status: 410, errorCode: 'ERR_SAMPLE_EXPIRED' })
    await page.getByRole('button', { name: 'Accept $.coverage.fixtureId' }).click()
    await expect(page.getByTestId('coverage-ids').locator('dd')).toHaveText(/^2 of 2 /)
    expect(mock.previews.slice(before)).toHaveLength(2)
    expect(mock.previews[before].sampleId).toBe('s-1')
    expect(mock.previews[before + 1]).toMatchObject({ sample: 500, spread: 'newest' })
    expect(mock.previews[before + 1].sampleId).toBeUndefined()
    expect(mock.sessions.slice(before).every(x => x === mock.sessions[0])).toBe(true)
    await expect.poll(() => mock.previews.length).toBe(before + 2)
    await expect(page.getByText('Waiting')).toHaveCount(0)
    expect(mock.previews).toHaveLength(before + 2)
  })

  test('panning the lanes into the past samples the new view once, when the panning stops', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await expect(page.getByTestId('coverage-ids').locator('dd')).toHaveText(/^1 of 2 /)
    const before = mock.previews.length
    const canvas = page.getByTestId('stream-canvas').first()
    await expect.poll(async () => (await canvas.boundingBox())?.height ?? 0).toBeGreaterThan(200)
    await canvas.scrollIntoViewIfNeeded()
    const box = (await canvas.boundingBox())!
    // two drags to the right (into the past) in quick succession: one sample, of where the view ended up
    for (const dx of [150, 150]) {
      await page.mouse.move(box.x + 200, box.y + 100)
      await page.mouse.down()
      await page.mouse.move(box.x + 200 + dx, box.y + 100, { steps: 5 })
      await page.mouse.up()
    }
    await expect.poll(() => mock.previews.length).toBe(before + 1)
    const sampled = mock.previews.at(-1)!
    expect(sampled).toMatchObject({ sample: 2000, spread: 'even' })
    // the sample spanned T+1s..T+2s padded to T..T+3s: 300 of the canvas' px back is about a third of that earlier
    expect(Date.parse(sampled.from)).toBeLessThan(T)
    expect(Date.parse(sampled.to)).toBeLessThan(T + 3000)
    await expect(page).toHaveURL(/data=window/)
    await page.waitForTimeout(1000)
    expect(mock.previews).toHaveLength(before + 1)
  })

  test('Timeline window waits for the recorded range, then samples the window evenly once', async ({ page }) => {
    const mock = await setup(page)
    let range!: () => void
    const held = new Promise<void>(r => { range = r })
    await page.route(`${API}/v1/timeline/range**`, async route => {
      await held
      await route.fulfill({ json: { from: iso(T), to: iso(T + 3_600_000) } })
    })
    await page.goto('/topics/feed/matchers/fixture?data=window')
    await expect(page.getByText('Reading the recorded range')).toBeVisible()
    expect(mock.previews).toHaveLength(0)
    range()
    await expect(page.getByTestId('coverage-ids').locator('dd')).toHaveText(/^1 of 2 /)
    expect(mock.previews).toHaveLength(1)
    await expect.poll(() => mock.previews.length).toBe(1)
    expect(mock.previews[0]).toMatchObject({ sample: 2000, spread: 'even', compare: true })
    expect(Date.parse(mock.previews[0].from)).toBeGreaterThanOrEqual(T)
    expect(Date.parse(mock.previews[0].to)).toBeGreaterThan(Date.parse(mock.previews[0].from))
    // exactly one preview per sample: nothing late arrives after the first answer
    await expect(page.getByRole('button', { name: 'Refresh sample' })).toBeEnabled()
    expect(mock.previews).toHaveLength(1)
  })

  test('Load theirs after a 412 shows their list and no unsaved change; Review keeps the rebased draft', async ({ page }) => {
    const mock = await setup(page, { conflictOnce: true })
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    // theirs: only the header matcher survives
    mock.stored = [{ id: 2, ordinal: 0, idSource: 'header', idExpression: 'fixture-id' }]
    const conflictTitle = 'These matchers were changed after you opened them'
    const save = async () => {
      await page.getByRole('button', { name: /^Save \d matchers?$/ }).click()
      await page.getByRole('dialog', { name: /^Save \d matchers? for fixture\?$/ }).getByRole('button', { name: 'Save', exact: true }).click()
    }
    await page.getByRole('listitem', { name: 'Matcher 1, marketSet' }).focus()
    await page.keyboard.press('Alt+ArrowDown')
    await save()
    const conflict = page.getByRole('dialog', { name: conflictTitle })
    await conflict.getByRole('button', { name: 'Review' }).click()
    await expect(conflict).toHaveCount(0)
    await expect(page.getByText('Your draft is now based on their list')).toBeVisible()
    await expect(page.getByText(/\d unsaved change/)).toBeVisible()
    expect(mock.puts).toHaveLength(1)
    // saving again conflicts again: this time take theirs
    mock.conflictOnce = true
    await save()
    await page.getByRole('dialog', { name: conflictTitle }).getByRole('button', { name: 'Load theirs' }).click()
    await expect(rows(page)).toHaveCount(mock.stored.length)
    await expect(rows(page).first()).toHaveAttribute('aria-label', 'Matcher 1, #1')
    await expect(page.getByText('unsaved change')).toHaveCount(0)
    await expect(page.getByRole('button', { name: 'Save 1 matcher' })).toBeDisabled()
    expect(mock.puts).toHaveLength(2)
  })

  test('picking an autocomplete suggestion only fills the expression; Enter adds the matcher', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    const before = mock.previews.length
    const input = page.getByRole('combobox', { name: 'New matcher expression' })
    await input.fill('coverage')
    await page.getByRole('option', { name: '$.coverage.fixtureId' }).click()
    await expect(input).toHaveValue('$.coverage.fixtureId')
    await expect(rows(page)).toHaveCount(2)
    await expect(page.getByText('unsaved change')).toHaveCount(0)
    expect(mock.previews).toHaveLength(before)
    await input.press('Enter')
    await expect(rows(page)).toHaveCount(3)
    await expect(page.getByText('1 unsaved change')).toBeVisible()
    await expect.poll(() => mock.previews.at(-1)?.entities.fixture.at(-1)?.idExpression).toBe('$.coverage.fixtureId')
  })

  test('with an unsaved draft, leaving the page asks; selecting a message or switching to the window does not', async ({ page }) => {
    const mock = await setup(page)
    await page.route(`${API}/v1/entities/fixture`, route => route.fulfill({ json: { entityType: 'fixture', buckets: 16 } }))
    await page.route(`${API}/v1/entities/fixture/sources`, route => route.fulfill({
      json: [{ entityType: 'fixture', topic: 'feed', mode: 'both', matchers: STORED, matchersVersion: 'v1' }],
    }))
    await page.route(/\/v1\/cassettes\/entities\/fixture(\?|$)/, route => route.fulfill({ json: { data: [], hasMore: false, cursor: null } }))
    const dialogs: string[] = []
    let leave = false
    page.on('dialog', dialog => {
      dialogs.push(dialog.message())
      void (leave ? dialog.accept() : dialog.dismiss())
    })
    await page.goto('/topics/feed/matchers/fixture')
    await first(mock)
    await page.getByRole('listitem', { name: 'Matcher 1, marketSet' }).focus()
    await page.keyboard.press('Alt+ArrowDown')
    await expect(page.getByText(/unsaved change/)).toBeVisible()

    // the editor's own search writes replace the URL in place: no confirm
    await page.getByRole('table', { name: 'Previewed messages' }).getByRole('button', { name: 'Select message 0:2' }).click()
    await expect(page).toHaveURL(/[?&]sel=/)
    await page.getByRole('group', { name: 'Preview data' }).getByRole('button', { name: 'Timeline window' }).click()
    await expect(page).toHaveURL(/[?&]data=window/)
    await expect.poll(() => mock.previews.at(-1)?.spread).toBe('even')
    expect(dialogs).toEqual([])

    // the breadcrumb leaves the page: the confirm asks; dismissing it keeps the editor and the draft
    const breadcrumb = page.getByRole('navigation', { name: 'Breadcrumb' }).getByRole('link', { name: 'fixture' })
    await breadcrumb.click()
    await expect.poll(() => dialogs.length).toBe(1)
    expect(dialogs[0]).toContain('Leave the matcher editor?')
    await expect(page).toHaveURL(/\/topics\/feed\/matchers\/fixture/)
    await expect(page.getByText(/unsaved change/)).toBeVisible()

    leave = true
    await breadcrumb.click()
    await expect(page).toHaveURL(/\/entities\/fixture$/)
    expect(dialogs).toHaveLength(2)
  })

  test('the Sources card opens the editor', async ({ page }) => {
    const mock = await setup(page)
    await page.route(`${API}/v1/entities/fixture`, route => route.fulfill({ json: { entityType: 'fixture', buckets: 16 } }))
    await page.route(`${API}/v1/entities/fixture/sources`, route => route.fulfill({
      json: [{ entityType: 'fixture', topic: 'feed', mode: 'both', matchers: STORED, matchersVersion: 'v1' }],
    }))
    await page.route(/\/v1\/cassettes\/entities\/fixture(\?|$)/, route => route.fulfill({ json: { data: [], hasMore: false, cursor: null } }))
    await page.goto('/entities/fixture')
    await page.getByRole('link', { name: 'Edit matchers' }).click()
    await expect(page).toHaveURL(/\/topics\/feed\/matchers\/fixture/)
    await first(mock)
  })
})

// ---- P2: tagging rules, indexed fields, the playground redirect and the broker-page handover ----

const exposeEtag = (version: string) => ({ ETag: `"${version}"`, 'Access-Control-Expose-Headers': 'ETag' })
const STATUS_FIELD = { name: 'status', source: 'value', expression: '$.status', type: 'string' }

export interface TopicMock extends Mock {
  /** Tagging list: what the GET answers (bare array, version in the ETag header only). */
  tagging: any[]
  taggingVersion: string
  taggingGets: number
  /** Index plan: the stored fields and `fieldsVersion`. */
  fields: any[]
  fieldsVersion: string
  planGets: number
  planEntities: { type: string; matchers: any[] }[]
  fieldPuts: { body: any[]; ifMatch: string | null }[]
  /** The next `/config/runtime` answers: a body, a status, or held until `releaseRuntime()`. */
  runtime: { index?: Record<string, unknown> | null; status?: number; hold?: Promise<void> }
  runtimeGets: number
}

const indexRuntime = (over: Record<string, unknown> = {}) => ({
  enabled: true, readEnabled: false, conflictCheck: 'all', conflictSampleEvery: 64, conflictWarnIntervalSeconds: 60,
  maxFieldsPerTopic: 16, maxMembers: 32, ...over,
})

/**
 * Topic-level editors (tagging rules, indexed fields) on top of P1-25's `setup`: its unmocked guard, topic, range,
 * header-keys and field-path routes stay; the preview answers a tagging/fields draft; the list routes are the topic's own.
 */
export async function setupTopicLevel(page: Page): Promise<TopicMock> {
  const base = await setup(page)
  const mock: TopicMock = Object.assign(base, {
    tagging: [] as any[], taggingVersion: 't1', taggingGets: 0, fields: [STATUS_FIELD] as any[], fieldsVersion: 'f1', planGets: 0,
    planEntities: [] as { type: string; matchers: any[] }[], fieldPuts: [] as { body: any[]; ifMatch: string | null }[],
    runtime: { index: indexRuntime() } as TopicMock['runtime'], runtimeGets: 0,
  })
  let nextId = 20
  await page.route(`${API}/v1/topics/feed/matchers`, route => {
    if (route.request().method() === 'PUT') {
      const body: any[] = route.request().postDataJSON()
      mock.puts.push({ body, ifMatch: route.request().headers()['if-match'] ?? null })
      mock.tagging = body.map((r, i) => ({ topic: 'feed', ...r, id: r.id ?? nextId++, ordinal: i, messageType: r.messageType ?? null, idExpression: r.idExpression ?? null }))
      mock.taggingVersion = `t${mock.puts.length + 1}`
      return route.fulfill({ json: mock.tagging, headers: exposeEtag(mock.taggingVersion) })
    }
    mock.taggingGets++
    return route.fulfill({ json: mock.tagging, headers: exposeEtag(mock.taggingVersion) })
  })
  await page.route(`${API}/v1/topics/feed/index`, route => {
    mock.planGets++
    return route.fulfill({ json: {
      enabled: true, stamp: 's', fields: mock.fields, storedFields: mock.fields, fieldsVersion: mock.fieldsVersion,
      entities: mock.planEntities, variantShredding: true,
    } })
  })
  await page.route(`${API}/v1/topics/feed/index/fields`, route => {
    const body: any[] = route.request().postDataJSON()
    mock.fieldPuts.push({ body, ifMatch: route.request().headers()['if-match'] ?? null })
    mock.fields = body
    mock.fieldsVersion = `f${mock.fieldPuts.length + 1}`
    return route.fulfill({ json: body, headers: exposeEtag(mock.fieldsVersion) })
  })
  await page.route(`${API}/v1/config/runtime`, async route => {
    mock.runtimeGets++
    if (mock.runtime.hold) await mock.runtime.hold
    if (mock.runtime.status) return route.fulfill(problem(mock.runtime.status))
    const index = mock.runtime.index
    return route.fulfill({ json: { deployment: index === null ? {} : { index }, domain: {} } })
  })
  await page.route(`${API}/v1/topics/feed/index/preview`, route => {
    const body: PreviewBody = route.request().postDataJSON()
    mock.previews.push(body)
    mock.sessions.push(route.request().headers()['x-joxette-preview-session'] ?? null)
    const rules: any[] = body.messageTypes ?? []
    const firstKey = rules.findIndex(r => r.labelFrom === 'firstKey')
    const byHeader = rules.findIndex(r => r.labelFrom === 'value' && r.idSource === 'header')
    const fields: any[] = body.fields ?? []
    const code = fields.find(f => f.name === 'code')
    const types = ['marketSet', 'resultSet']
    const winner = firstKey >= 0 ? firstKey : byHeader
    return route.fulfill({ json: {
      stamp: 's', fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true, currentPlanUsable: true,
      conflictCheck: 'all', warnings: code?.type === 'long' ? [{ field: 'fields.code', reason: "field 'code' is string on sibling topic other" }] : [],
      windowTotal: null, sampleId: 's-1', sampledFrom: 'general', sampledAt: iso(T), matcherHits: [],
      messages: types.map((k, i) => ({
        partition: 0, offset: i + 1, timestamp: iso(T + i * 1000), entities: {}, matched: {}, winners: {}, fields: { status: 'LIVE' },
        skipped: i === 1 && code ? ['code'] : [], conflicts: [], indexFailed: false, stored: { messageType: null, entities: null }, storedIn: null,
        messageType: winner >= 0 ? k : null, messageTypeOrdinal: winner >= 0 ? winner : null,
        fieldIssues: i === 1 && code ? { code: 'coerced' } : {},
      })),
      typeHits: winner >= 0 ? [{ ordinal: winner, hits: 2 }] : [],
      suggestions: [
        ...(firstKey < 0 ? [{ source: 'value', expression: null, group: '(all)', groupSize: 2, present: 2, distinct: 2, agreesWith: null,
          nameHint: false, labelFrom: 'firstKey', purity: null, entropy: 1 }] : []),
        ...(byHeader < 0 ? [{ source: 'header', expression: 'x-type', group: '(all)', groupSize: 2, present: 2, distinct: 2, agreesWith: null,
          nameHint: false, labelFrom: 'value', purity: 0.975, entropy: null }] : []),
      ],
      suggestionsTruncated: false, suggestionsCapped: false,
    } })
  })
  return mock
}

const saveDialog = (page: Page, title: string) => page.getByRole('dialog', { name: title })

test.describe('tagging rules editor', () => {
  test('discriminator suggestions are accepted at once; Save sends labelFrom with If-Match; the saved list is cached', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    await page.goto('/topics/feed/tagging')
    await first(mock)
    expect(mock.previews[0]).toMatchObject({ sample: 500, spread: 'newest', suggest: { kind: 'messageType' }, messageTypes: [] })
    await expect(page.getByText('No tagging rules: messages get no message type.')).toBeVisible()
    await expect(page.getByText(/purity 97\.5 %/)).toBeVisible()
    await page.getByRole('button', { name: 'Accept first object key' }).click()
    await expect(rows(page)).toHaveCount(1)
    await expect.poll(() => mock.previews.at(-1)?.messageTypes).toEqual([{ messageType: null, labelFrom: 'firstKey', idSource: 'value', idExpression: null }])
    await expect(page.getByTestId('tagging-types').locator('dd')).toHaveText('2')
    await expect(page.getByText('marketSet · resultSet · 2 of 2')).toBeVisible()
    await page.getByRole('button', { name: 'Accept x-type' }).click()
    await expect(rows(page)).toHaveCount(2)
    await expect.poll(() => mock.previews.at(-1)?.messageTypes).toEqual([
      { messageType: null, labelFrom: 'firstKey', idSource: 'value', idExpression: null },
      { messageType: null, labelFrom: 'value', idSource: 'header', idExpression: 'x-type' },
    ])
    await page.getByRole('button', { name: 'Save 2 rules' }).click()
    const dialog = saveDialog(page, 'Save 2 tagging rules for feed?')
    await expect(dialog).toContainText('They apply to messages recorded from now on')
    await dialog.getByRole('button', { name: 'Save', exact: true }).click()
    await expect(page.getByText('Saved. The rules apply to messages recorded from now on.')).toBeVisible()
    expect(mock.puts).toHaveLength(1)
    expect(mock.puts[0].ifMatch).toBe('"t1"')
    expect(mock.puts[0].body).toEqual([
      { labelFrom: 'firstKey', idSource: 'value', idExpression: null },
      { labelFrom: 'value', idSource: 'header', idExpression: 'x-type' },
    ])
    await expect(page.getByText('unsaved change')).toHaveCount(0)
    // the editor adopted the PUT's list and version (onSaved): the next save is conditional on the new ETag
    await page.getByRole('button', { name: 'Delete rule 2, label from value' }).click()
    await page.getByRole('button', { name: 'Save 1 rule' }).click()
    await saveDialog(page, 'Save 1 tagging rule for feed?').getByRole('button', { name: 'Save', exact: true }).click()
    await expect.poll(() => mock.puts.length).toBe(2)
    expect(mock.puts[1].ifMatch).toBe('"t2"')
    expect(mock.puts[1].body).toEqual([{ id: 20, labelFrom: 'firstKey', idSource: 'value', idExpression: null }])
  })

  test('a stored literal rule keeps its id; a hand-added value rule is saved after it', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    mock.tagging = [{ topic: 'feed', id: 7, ordinal: 0, messageType: 'marketSet', labelFrom: 'literal', idSource: 'value', idExpression: '$.marketSet' }]
    await page.goto('/topics/feed/tagging')
    await first(mock)
    await expect(rows(page)).toHaveCount(1)
    await page.getByLabel('New rule label from').selectOption('value')
    await page.getByLabel('New rule source').selectOption('header')
    const expression = page.getByRole('combobox', { name: 'New rule expression' })
    await expression.fill('__TypeId__')
    await expression.press('Enter')
    await expect(rows(page)).toHaveCount(2)
    await expect.poll(() => mock.previews.at(-1)?.messageTypes.at(-1)).toEqual({ messageType: null, labelFrom: 'value', idSource: 'header', idExpression: '__TypeId__' })
    await page.getByRole('button', { name: 'Save 2 rules' }).click()
    await saveDialog(page, 'Save 2 tagging rules for feed?').getByRole('button', { name: 'Save', exact: true }).click()
    await expect.poll(() => mock.puts.length).toBe(1)
    expect(mock.puts[0].ifMatch).toBe('"t1"')
    expect(mock.puts[0].body).toEqual([
      { id: 7, messageType: 'marketSet', labelFrom: 'literal', idSource: 'value', idExpression: '$.marketSet' },
      { labelFrom: 'value', idSource: 'header', idExpression: '__TypeId__' },
    ])
  })
})

test.describe('indexed fields editor', () => {
  test('waits for /config/runtime before opening, then shows the caps', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    let release!: () => void
    mock.runtime.hold = new Promise<void>(r => { release = r })
    await page.goto('/topics/feed/index-fields')
    await expect.poll(() => mock.runtimeGets).toBe(1)
    await expect.poll(() => mock.planGets).toBeGreaterThan(0)
    // the plan is there but the caps are not: no editor, no preview
    await expect(page.getByTestId('fields-counter')).toHaveCount(0)
    expect(mock.previews).toHaveLength(0)
    release()
    await expect(page.getByTestId('fields-counter')).toHaveText('1 of 16 fields · 1 of 32 members')
    await first(mock)
  })

  test('without a usable /config/runtime the editor opens on the defaults (one retry), no members cap', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    mock.runtime = { status: 500 }
    await page.goto('/topics/feed/index-fields')
    await expect(page.getByTestId('fields-counter')).toHaveText('1 of 16 fields', { timeout: 15_000 })
    expect(mock.runtimeGets).toBe(2)
    await first(mock)
  })

  test('a runtime without the index block still opens the editor (the preview decides whether indexing is on)', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    mock.runtime = { index: null }
    await page.goto('/topics/feed/index-fields')
    await first(mock)
    await expect(page.getByTestId('fields-counter')).toHaveText('1 of 16 fields')
    await expect(page.getByText('nothing is written until the metadata index is enabled')).toHaveCount(0)
  })

  test('index off: a banner says nothing is written; the entity types the topic feeds count towards the members', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    mock.runtime = { index: indexRuntime({ enabled: false, maxMembers: 3 }) }
    mock.planEntities = [{ type: 'fixture', matchers: [] }]
    await page.goto('/topics/feed/index-fields')
    await first(mock)
    await expect(page.getByText('Indexed fields are stored in the config but nothing is written until the metadata index is enabled.')).toBeVisible()
    await expect(page.getByTestId('fields-counter')).toHaveText('1 of 16 fields · 2 of 3 members (1 entity type counts one)')
    await page.getByLabel('New field name').fill('code')
    await page.getByLabel('New field expression').fill('$.code')
    await page.getByRole('button', { name: 'Add' }).click()
    await expect(page.getByTestId('fields-counter')).toHaveText('2 of 16 fields · 3 of 3 members (1 entity type counts one)')
    await page.getByLabel('New field name').fill('extra')
    await page.getByLabel('New field expression').fill('$.extra')
    await page.getByRole('button', { name: 'Add' }).click()
    await expect(page.getByTestId('fields-counter')).toContainText('4 of 3 members')
    await expect(page.getByText('Over the cap: remove 1 field to save')).toBeAttached()
    await expect(page.getByRole('button', { name: 'Save 3 fields' })).toBeDisabled()
  })

  test('a stored field keeps its type; renaming back restores it; a refused type blocks Save; Save is conditional on fieldsVersion', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    await page.goto('/topics/feed/index-fields')
    await first(mock)
    await page.getByRole('button', { name: /^Edit .*status/ }).click()
    await expect(page.getByLabel('Type', { exact: true })).toBeDisabled()
    // a rename frees the type (a new field name); renaming back puts the stored type back and locks it again
    await page.getByLabel('Name', { exact: true }).fill('state')
    await page.getByRole('button', { name: 'Apply' }).click()
    await expect(page.getByText(/Renaming creates a new field/)).toBeVisible()
    await page.getByRole('button', { name: /^Edit .*state/ }).click()
    await page.getByLabel('Type', { exact: true }).selectOption('long')
    await page.getByLabel('Name', { exact: true }).fill('status')
    await expect(page.getByLabel('Type', { exact: true })).toHaveValue('long')
    await page.getByRole('button', { name: 'Apply' }).click()
    await page.getByRole('button', { name: /^Edit .*status/ }).click()
    await expect(page.getByLabel('Type', { exact: true })).toBeDisabled()
    await expect(page.getByLabel('Type', { exact: true })).toHaveValue('string')
    await page.getByRole('button', { name: 'Cancel' }).click()
    await expect(page.getByText('unsaved change')).toHaveCount(0)
    // a type the write would refuse (409) blocks Save on its row
    await page.getByLabel('New field name').fill('code')
    await page.getByLabel('New field expression').fill('$.code')
    await page.getByLabel('New field type').selectOption('long')
    await page.getByRole('button', { name: 'Add' }).click()
    await expect(page.getByText("field 'code' is string on sibling topic other")).toBeVisible()
    await expect(page.getByRole('button', { name: 'Save 2 fields' })).toBeDisabled()
    await expect(page.getByText('code skipped: coerced')).toHaveCount(0)
    await page.getByRole('button', { name: 'Delete field 2, code' }).click()
    await expect(page.getByRole('button', { name: 'Save 1 field' })).toBeDisabled()
    await page.getByLabel('New field name').fill('codeText')
    await page.getByLabel('New field expression').fill('$.code')
    await page.getByRole('button', { name: 'Add' }).click()
    // the fields editor has no save summary: Save sends at once
    await page.getByRole('button', { name: 'Save 2 fields' }).click()
    await expect.poll(() => mock.fieldPuts.length).toBe(1)
    expect(mock.fieldPuts[0].ifMatch).toBe('"f1"')
    expect(mock.fieldPuts[0].body).toEqual([
      STATUS_FIELD,
      { name: 'codeText', source: 'value', expression: '$.code', type: 'string' },
    ])
    // onSaved: the cached plan carries the new fieldsVersion, so the next save is conditional on it
    await expect(page.getByText('unsaved change')).toHaveCount(0)
    await page.getByRole('button', { name: 'Delete field 2, codeText' }).click()
    await page.getByRole('button', { name: 'Save 1 field' }).click()
    await expect.poll(() => mock.fieldPuts.length).toBe(2)
    expect(mock.fieldPuts[1].ifMatch).toBe('"f2"')
  })

  test('per-message field issues show on the selected message', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    await page.goto('/topics/feed/index-fields')
    await first(mock)
    await page.getByLabel('New field name').fill('code')
    await page.getByLabel('New field expression').fill('$.code')
    await page.getByRole('button', { name: 'Add' }).click()
    await expect.poll(() => mock.previews.at(-1)?.fields?.map((f: any) => f.name)).toEqual(['status', 'code'])
    await page.getByRole('table', { name: 'Previewed messages' }).getByRole('button', { name: 'Select message 0:2' }).click()
    await expect(page.getByText('code skipped: coerced')).toBeVisible()
  })
})

const PEEKED = {
  partition: 0, offset: 7, timestamp: iso(T), key: 'k-1', value: '{"marketSet":{"fixtureId":"secret-14782025"}}', valueEncoding: 'utf8',
  headers: [{ key: 'x-type', value: 'marketSet' }],
}

/** The broker topic page's own routes (peek, brokers, entity types) on top of the topic-level setup. */
async function setupBrokerPage(page: Page) {
  const mock = await setupTopicLevel(page)
  await page.route(`${API}/v1/brokers/b1/topics/feed/peek**`, route => route.fulfill({ json: [PEEKED] }))
  await page.route(`${API}/v1/brokers`, route => route.fulfill({ json: [
    { brokerId: 'default', bootstrapServers: 'localhost:9092', securityProtocol: 'PLAINTEXT' },
    { brokerId: 'b1', bootstrapServers: 'b1:9092', securityProtocol: 'PLAINTEXT' },
  ] }))
  await page.route(`${API}/v1/entities`, route => route.fulfill({ json: [] }))
  return mock
}

const openMessageMenu = async (page: Page) => {
  await page.getByRole('table', { name: 'Recent messages on this topic' }).getByText('k-1').click()
  await page.getByRole('button', { name: 'Build a rule from this message…' }).click()
}

test.describe('playground redirect and message handover', () => {
  test('the old playground URL redirects (replace) to the tagging editor and passes a handed-over message on', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    await page.goto('/topics/feed/tagging')
    await first(mock)
    await page.evaluate(() => {
      window.history.pushState({ key: 'k', value: '{"marketSet":{}}', valueEncoding: 'utf8', headers: [] }, '', '/brokers/b1/topics/feed/playground')
      window.dispatchEvent(new PopStateEvent('popstate', { state: window.history.state }))
    })
    await expect(page).toHaveURL(/\/topics\/feed\/tagging\?data=message$/)
    await expect.poll(() => mock.previews.at(-1)?.messages).toEqual([{ key: null, value: '{"marketSet":{}}', headers: [] }])
    // replaced, not pushed: going back leaves the editor's own entry, not a second visit of the playground
    await page.goBack()
    await expect(page).toHaveURL(/\/topics\/feed\/tagging$/)
  })

  test('the playground URL without a message lands on the tagging editor on recorded messages', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    await page.goto('/brokers/b1/topics/feed/playground')
    await expect(page).toHaveURL(/\/topics\/feed\/tagging$/)
    await first(mock)
    expect(mock.previews[0].messages).toBeUndefined()
    expect(mock.previews[0]).toMatchObject({ sample: 500, spread: 'newest' })
  })

  test('Build a rule from this message hands it over in router state, never in the URL; a fresh load drops it with a note', async ({ page }) => {
    const mock = await setupBrokerPage(page)
    await page.goto('/brokers/b1/topics/feed')
    await openMessageMenu(page)
    await page.getByRole('menuitem', { name: 'Message tagging rules' }).click()
    await expect(page).toHaveURL(/\/topics\/feed\/tagging\?data=message$/)
    const url = page.url()
    expect(url).not.toContain('marketSet')
    expect(url).not.toContain('secret-14782025')
    expect(url).not.toContain('k-1')
    await expect.poll(() => mock.previews.at(-1)?.messages).toEqual([{ key: 'k-1', value: PEEKED.value, headers: PEEKED.headers }])
    expect(mock.previews.at(-1)).not.toHaveProperty('sample')
    await expect(page.getByText('The handed-over message is no longer available')).toHaveCount(0)
    // the same link opened fresh (a new tab, a pasted link) has no router state: Latest 500 and a note
    const before = mock.previews.length
    await page.goto('about:blank')
    await page.goto(url)
    await expect.poll(() => mock.previews.length).toBeGreaterThan(before)
    await expect(page.getByText('The handed-over message is no longer available')).toBeVisible()
    expect(mock.previews.at(-1)).toMatchObject({ sample: 500, spread: 'newest' })
    expect(mock.previews.at(-1)!.messages).toBeUndefined()
  })

  test('an unrecorded topic offers to record it, with the broker preselected', async ({ page }) => {
    const mock = await setupBrokerPage(page)
    await page.route(`${API}/v1/topics/feed`, route => route.fulfill(problem(404, { errorCode: 'ERR_NOT_FOUND' })))
    await page.goto('/brokers/b1/topics/feed')
    await expect(page.getByRole('link', { name: 'Edit tagging rules' })).toHaveCount(0)
    await page.getByRole('table', { name: 'Recent messages on this topic' }).getByText('k-1').click()
    await expect(page.getByRole('button', { name: 'Build a rule from this message…' })).toHaveCount(0)
    await page.getByRole('button', { name: 'Record this topic to build rules' }).click()
    const dialog = page.getByRole('dialog', { name: 'Add Topic' })
    await expect(dialog.getByLabel('Topic *')).toHaveValue('feed')
    await expect(dialog.locator('select').nth(1)).toHaveValue('b1')
    expect(mock.previews).toHaveLength(0)
  })

  test('the topic page links to both editors with read-only summaries of the stored rules', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    mock.tagging = [{ topic: 'feed', id: 7, ordinal: 0, messageType: 'marketSet', labelFrom: 'literal', idSource: 'value', idExpression: '$.marketSet' }]
    // the topic page's own chrome: stats, records, brokers and an empty timeline
    await page.route(`${API}/v1/cassettes/topics/feed/stats`, route => route.fulfill({ json: { tableName: 'general_feed', rowCount: 0, estimatedSizeBytes: 0, flushedSizeBytes: 0, inlinedRows: 0 } }))
    await page.route(/\/v1\/cassettes\/topics\/feed(\?|$)/, route => route.fulfill({ json: { data: [], hasMore: false, cursor: null } }))
    await page.route(`${API}/v1/brokers`, route => route.fulfill({ json: [] }))
    await page.route(`${API}/v1/timeline/fields**`, route => route.fulfill({ json: { fields: [], entityTypes: [], hasMessageTypes: false } }))
    await page.route(`${API}/v1/timeline/density**`, route => route.fulfill({ json: {
      from: iso(T), to: iso(T + 3_600_000), stepSeconds: 30, lanesBy: 'topic', colourBy: 'none', lanes: [], other: null } }))
    await page.route(`${API}/v1/timeline/events**`, route => route.fulfill({ json: { events: [], cursor: null, hasMore: false } }))
    await page.route(`${API}/v1/timeline/follow**`, route => route.fulfill({ status: 200, contentType: 'text/event-stream', body: ': ok\n\n' }))
    await page.route(`${API}/v1/entities`, route => route.fulfill({ json: [] }))
    await page.goto('/topics/feed')
    await page.getByRole('tab', { name: 'Settings' }).click()
    await expect(page.getByRole('table', { name: 'Tagging rules' })).toContainText('marketSet')
    await expect(page.getByRole('table', { name: 'Stored indexed fields' })).toContainText('status')
    await page.getByRole('link', { name: 'Edit tagging rules' }).click()
    // the app's time window travels along in the query
    await expect(page).toHaveURL(/\/topics\/feed\/tagging(\?|$)/)
    await first(mock)
    await expect(rows(page)).toHaveCount(1)
  })
})
