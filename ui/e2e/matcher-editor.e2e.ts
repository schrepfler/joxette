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
    previewFailures: [], unmocked: [],
  }
  // registered first, matches last: anything no other route claims is recorded and fails the test
  await page.route(`${API}/**`, (route: Route) => {
    mock.unmocked.push(`${route.request().method()} ${route.request().url()}`)
    return route.fulfill(problem(404))
  })
  await page.route(`${API}/v1/topics/feed`, route => route.fulfill({ json: { topic: 'feed', mode: 'both', paused: false, active: true } }))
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
    await expect(page.getByText('1 of 2 messages get a fixture id')).toBeVisible()
    await page.getByRole('table', { name: 'Previewed messages' }).getByRole('button', { name: 'Select message 0:2' }).click()
    await page.getByRole('button', { name: 'Use as matcher: $.coverage.fixtureId' }).click()
    await expect(rows(page)).toHaveCount(3)
    await expect.poll(() => mock.previews.at(-1)?.sampleId).toBe('s-1')
    expect(mock.previews.at(-1)?.entities.fixture).toHaveLength(3)
    expect(new Set(mock.sessions).size).toBe(1)
    await expect(page.getByText('2 of 2 messages get a fixture id')).toBeVisible()
    await expect(page.getByText('1 unsaved change')).toBeVisible()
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
    await expect(page.getByText('1 of 2 messages get a fixture id')).toBeVisible()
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
    await expect(page.getByText('1 of 2 messages get a fixture id')).toBeVisible()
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
    await expect(page.getByText('2 of 2 messages get a fixture id')).toBeVisible()
    expect(mock.previews.slice(before)).toHaveLength(2)
    expect(mock.previews[before].sampleId).toBe('s-1')
    expect(mock.previews[before + 1]).toMatchObject({ sample: 500, spread: 'newest' })
    expect(mock.previews[before + 1].sampleId).toBeUndefined()
    expect(mock.sessions.slice(before).every(x => x === mock.sessions[0])).toBe(true)
    await expect.poll(() => mock.previews.length).toBe(before + 2)
    await expect(page.getByText('Waiting')).toHaveCount(0)
    expect(mock.previews).toHaveLength(before + 2)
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
    await expect(page.getByText('1 of 2 messages get a fixture id')).toBeVisible()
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
