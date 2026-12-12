// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { useState } from 'react'
import { streamTimelineApi } from '../../api/streamTimeline'
import { DEFAULT_SPAN_MS, goLive } from '../../stores/timeWindow'
import { useEditorWindow } from './editorWindow'
import type { EditorSearch } from './editorSearch'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { ApiProblem, ruleEditorApi, type PreviewResponseBody } from '../../api/ruleEditor'
import { draftStorageKey, newDraft, saveDraft, type DraftRule } from '../../lib/ruleDraft'
import { entityMatcherKind, indexedFieldKind } from '../../lib/ruleKinds'
import { messageViews, saveSummary } from '../../lib/previewModel'
import { RuleEditor, serverIssues, type RuleEditorProps, type StoredList } from './RuleEditor'
import { configApi, topicsApi } from '../../api/client'
import { rerouteApi } from '../../lib/rerouteJobs'
import { entityRuleStats, entityVerdict } from './EntityPreview'

const kind = entityMatcherKind('fixture')
const stored = (id: number, name: string | null, expression: string): DraftRule =>
  ({ key: `id:${id}`, id, name, source: 'value', expression, origin: 'stored' })
const v1: StoredList = { version: 'v1', rules: [stored(1, 'marketSet', '$.m')] }
const preview = (extra: Partial<PreviewResponseBody> = {}): PreviewResponseBody => ({
  stamp: 's', messages: [], matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true,
  currentPlanUsable: true, conflictCheck: 'all', warnings: [], windowTotal: null, sampleId: 's-1', sampledFrom: 'general',
  sampledAt: null, compare: { status: 'ok', perType: {} }, suggestions: [], suggestionsTruncated: false, suggestionsCapped: false, typeHits: [],
  ...extra,
})

function baseProps(): RuleEditorProps {
  return {
    kind, topic: 'feed', scope: 'fixture', storageKey: draftStorageKey('entity', 'feed', 'fixture'), title: <h1>Matchers</h1>,
    stored: v1, storedError: null,
    save: vi.fn(async (rules: DraftRule[]) => ({ version: 'v2', rules: rules.map((r, i) => ({ ...r, id: r.id ?? 10 + i, key: `id:${r.id ?? 10 + i}`, origin: 'stored' as const })) })),
    reload: vi.fn(async () => v1),
    suggest: { type: 'fixture' }, pick: { mode: 'jayway', noun: 'matcher' }, recordSource: { kind: 'topics', topics: ['feed'] },
    valuePaths: [], headerKeys: async () => [], views: ['hits', 'entity'],
    search: { view: 'hits', data: 'latest', sel: null, show: 'all' }, onSearch: vi.fn(), supplied: null,
    window: { from: 0, to: 1 }, emptyText: 'No matchers',
    summary: ({ draft, preview: resp, labels }) => saveSummary({ type: 'fixture', resp, labels, count: draft.rules.length, renameOnly: false, renames: [] }),
    stats: (resp, draft) => entityRuleStats(resp, draft, 'fixture', kind),
    verdict: (v, _resp, labels) => (v ? entityVerdict(v, 'fixture', labels) : []),
    ruleFromSuggestion: s => ({ name: null, source: s.source, expression: s.expression }),
    renderPreview: () => <div>preview body</div>,
    onSaved: vi.fn(), onDirtyChange: vi.fn(),
  }
}

function setup(extra: Partial<RuleEditorProps> = {}) {
  const props: RuleEditorProps = { ...baseProps(), ...extra }
  render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}><RuleEditor {...props} /></QueryClientProvider>)
  return props
}

/** The summary's Save waits for the preview of this exact draft. */
async function confirmSave() {
  const button = await screen.findByRole('button', { name: 'Save' }) as HTMLButtonElement
  await waitFor(() => expect(button.disabled).toBe(false))
  fireEvent.click(button)
}

beforeEach(() => sessionStorage.clear())
afterEach(() => { cleanup(); vi.restoreAllMocks() })

describe('RuleEditor', () => {
  it('previews the stored list, then the draft at once after an add', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    setup()
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))
    expect(spy.mock.calls[0][1]).toMatchObject({ entities: { fixture: [{ id: 1, idSource: 'value', idExpression: '$.m' }] }, sample: 500, compare: true })
    fireEvent.change(screen.getByLabelText('New matcher source'), { target: { value: 'key' } })
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))
    expect(spy.mock.calls[1][1]).toMatchObject({ sampleId: 's-1' })
    expect(screen.getByText('1 unsaved change')).toBeTruthy()
  })

  it('saves through the summary with If-Match and clears the session draft', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const props = setup()
    fireEvent.change(screen.getByLabelText('New matcher source'), { target: { value: 'key' } })
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 2 matchers' }))
    await confirmSave()
    await waitFor(() => expect(props.save).toHaveBeenCalledTimes(1))
    expect((props.save as ReturnType<typeof vi.fn>).mock.calls[0][1]).toBe('v1')
    await waitFor(() => expect(props.onSaved).toHaveBeenCalled())
    expect(sessionStorage.getItem(props.storageKey)).toBeNull()
  })

  it('the summary waits for the preview of this exact draft before Save is enabled', async () => {
    let answer: (r: PreviewResponseBody) => void = () => {}
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValueOnce(preview())
      .mockImplementationOnce(() => new Promise(resolve => { answer = resolve }))
    setup()
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    const save = await screen.findByRole('button', { name: 'Save' }) as HTMLButtonElement
    expect(save.disabled).toBe(true)
    expect(screen.getByText('Waiting for the preview of this draft…')).toBeTruthy()
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))
    answer(preview())
    await waitFor(() => expect(save.disabled).toBe(false))
  })

  it('a second click while saving does not save twice', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    let done: (l: StoredList) => void = () => {}
    const save = vi.fn(() => new Promise<StoredList>(resolve => { done = resolve }))
    setup({ save })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    await confirmSave()
    const again = screen.getByRole('button', { name: 'Saving…' })
    fireEvent.click(again)
    expect(save).toHaveBeenCalledTimes(1)
    done({ version: 'v2', rules: [] })
    await waitFor(() => expect(screen.getByText(/^Saved\./)).toBeTruthy())
  })

  it('a 412 opens the conflict dialog; Keep mine saves again on their version', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const save = vi.fn()
      .mockRejectedValueOnce(new ApiProblem(412, { errorCode: 'ERR_PRECONDITION_FAILED', currentVersion: 'v3' }))
      .mockResolvedValueOnce({ version: 'v4', rules: [] })
    setup({ save, reload: vi.fn(async () => ({ version: 'v3', rules: [] })) })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    await confirmSave()
    fireEvent.click(await screen.findByRole('button', { name: 'Keep mine' }))
    await waitFor(() => expect(save).toHaveBeenCalledTimes(2))
    expect(save.mock.calls[1][1]).toBe('v3')
  })

  it('a 401 from the preview switches to read-only mode', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockRejectedValue(new ApiProblem(401, { errorCode: 'ERR_UNAUTHORIZED' }))
    setup()
    expect(await screen.findByText(/Changes need an API key on this deployment/)).toBeTruthy()
    expect(screen.queryByRole('button', { name: 'Add' })).toBeNull()
  })

  it('a fields 503 stamp-not-registered is treated as saved', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const reload = vi.fn(async () => v1)
    setup({ save: vi.fn().mockRejectedValue(new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', reason: 'stamp-not-registered' })), reload })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    await confirmSave()
    expect(await screen.findByText('Saved; this node records the topic without metadata until its next reload')).toBeTruthy()
    expect(reload).toHaveBeenCalled()
  })

  it('any other 503 keeps the draft and offers Retry', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    setup({ save: vi.fn().mockRejectedValue(new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE' })) })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    await confirmSave()
    expect(await screen.findByText(/Not saved: the service is unavailable/)).toBeTruthy()
    expect(screen.getByRole('button', { name: 'Retry' })).toBeTruthy()
    expect(screen.getByText('1 unsaved change')).toBeTruthy()
  })

  it('a save 400 marks the row it names and keeps the draft', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    setup({
      stored: { version: 'v1', rules: [stored(1, 'marketSet', '$.m'), stored(2, null, '$.x')] },
      save: vi.fn().mockRejectedValue(new ApiProblem(400, {
        errorCode: 'ERR_VALIDATION', detail: 'invalid', errors: [{ field: 'entities.fixture[0].idExpression', message: 'bad path' }],
      })),
    })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 1 matcher' }))
    await confirmSave()
    expect(await screen.findByText('bad path')).toBeTruthy()
    expect(screen.getByRole('listitem', { name: 'Matcher 1, #1' }).textContent).toContain('bad path')
    expect(screen.getByText('1 unsaved change')).toBeTruthy()
  })

  it('a save 400 naming no list position is shown above the list and blocks Save until the draft changes', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    setup({
      save: vi.fn().mockRejectedValue(new ApiProblem(400, {
        errorCode: 'ERR_VALIDATION', detail: 'invalid', errors: [{ field: 'idSource', message: 'must be value for labelFrom firstKey' }],
      })),
    })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    await confirmSave()
    const alerts = await screen.findAllByRole('alert')
    expect(alerts.map(a => a.textContent)).toContain('idSource: must be value for labelFrom firstKey')
    const status = screen.getByRole('status', { name: 'Save status' })
    expect(status.textContent?.trim()).toBe('Not saved — see the list')
    expect((screen.getByRole('button', { name: 'Save 0 matchers' }) as HTMLButtonElement).disabled).toBe(true)
  })

  it('a session draft on an old base opens the conflict choice', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const old = newDraft('v0', [stored(1, 'marketSet', '$.m')])
    saveDraft(draftStorageKey('entity', 'feed', 'fixture'), { ...old, rules: [stored(1, 'renamed', '$.m')] })
    setup()
    expect(await screen.findByRole('dialog', { name: 'These matchers were changed after you opened them' })).toBeTruthy()
    // the stored session draft stays until the user decides
    expect(sessionStorage.getItem(draftStorageKey('entity', 'feed', 'fixture'))).toContain('renamed')
  })

  it('restores a session draft on the current base', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    saveDraft(draftStorageKey('entity', 'feed', 'fixture'), { ...newDraft('v1', v1.rules), rules: [stored(1, 'renamed', '$.m')] })
    setup()
    expect(await screen.findByText('1 unsaved change')).toBeTruthy()
    expect(screen.queryByRole('dialog')).toBeNull()
  })

  it('says quietly when the draft could not be persisted', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('full') })
    setup()
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    expect(await screen.findByText(/Draft not kept for a reload/)).toBeTruthy()
  })

  it("a suggestion's Edit fills the add row once; Accept adds at once", async () => {
    const suggestion = { source: 'value' as const, expression: '$.fid', group: 'coverage', groupSize: 5, present: 5, distinct: 5, agreesWith: null, nameHint: false, labelFrom: null, purity: null, entropy: null }
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview({ suggestions: [suggestion] }))
    setup()
    fireEvent.click(await screen.findByRole('button', { name: 'Edit $.fid' }))
    expect((screen.getByLabelText('New matcher expression') as HTMLInputElement).value).toBe('$.fid')
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    await waitFor(() => expect((screen.getByLabelText('New matcher expression') as HTMLInputElement).value).toBe(''))
    const calls = spy.mock.calls.length
    fireEvent.click(screen.getByRole('button', { name: 'Accept $.fid' }))
    expect(screen.getByRole('listitem', { name: 'Matcher 3, #3' })).toBeTruthy()
    await waitFor(() => expect(spy.mock.calls.length).toBe(calls + 1))
  })
})

describe('RuleEditor fix round 1', () => {
  it('Discard asks about 1 unsaved change', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    setup()
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Discard' }))
    expect(await screen.findByText('Discard 1 unsaved change?')).toBeTruthy()
  })

  it('the list is read-only while a Retry save is in flight', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    let done: (l: StoredList) => void = () => {}
    const save = vi.fn()
      .mockRejectedValueOnce(new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE' }))
      .mockImplementationOnce(() => new Promise<StoredList>(resolve => { done = resolve }))
    setup({ save, stored: { version: 'v1', rules: [stored(1, 'marketSet', '$.m'), stored(2, null, '$.x')] } })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 1 matcher' }))
    await confirmSave()
    fireEvent.click(await screen.findByRole('button', { name: 'Retry' }))
    await waitFor(() => expect(save).toHaveBeenCalledTimes(2))
    expect(screen.queryByRole('button', { name: 'Add' })).toBeNull()
    expect((screen.getByRole('button', { name: 'Delete matcher 1, #1' }) as HTMLButtonElement).disabled).toBe(true)
    done({ version: 'v2', rules: [stored(2, null, '$.x')] })
    expect(await screen.findByRole('button', { name: 'Add' })).toBeTruthy()
  })

  it('a preview 400 on a non-rule field is a preview error and does not block Save', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockRejectedValue(new ApiProblem(400, {
      errorCode: 'ERR_VALIDATION', detail: 'invalid', errors: [{ field: 'from', message: 'from must be before to' }],
    }))
    setup()
    expect(await screen.findByText(/The preview failed: from must be before to/)).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    expect((screen.getByRole('button', { name: 'Save 0 matchers' }) as HTMLButtonElement).disabled).toBe(false)
  })

  it('Keep mine on a restored stale draft goes through the save summary', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const old = newDraft('v0', [stored(1, 'marketSet', '$.m')])
    saveDraft(draftStorageKey('entity', 'feed', 'fixture'), { ...old, rules: [stored(1, 'renamed', '$.m')] })
    const props = setup()
    fireEvent.click(await screen.findByRole('button', { name: 'Keep mine' }))
    expect(await screen.findByRole('dialog', { name: 'Save 1 matcher for fixture?' })).toBeTruthy()
    expect(props.save).not.toHaveBeenCalled()
  })

  it('Keep mine on a restored draft the preview marked invalid says why nothing was saved', async () => {
    // the preview's 400 names a rule: a server issue the client checks behind Keep mine don't see
    vi.spyOn(ruleEditorApi, 'preview').mockRejectedValue(new ApiProblem(400, {
      errorCode: 'ERR_VALIDATION', detail: 'invalid', errors: [{ field: 'entities.fixture[0].idExpression', message: 'bad path' }],
    }))
    const old = newDraft('v0', [stored(1, 'marketSet', '$.m')])
    saveDraft(draftStorageKey('entity', 'feed', 'fixture'), { ...old, rules: [stored(1, 'renamed', '$.m')] })
    const props = setup()
    expect(await screen.findByText('bad path')).toBeTruthy()
    fireEvent.click(await screen.findByRole('button', { name: 'Keep mine' }))
    const status = screen.getByRole('status', { name: 'Save status' })
    await waitFor(() => expect(status.textContent?.trim()).toBe('Not saved — see the list'))
    expect(screen.queryByRole('dialog')).toBeNull()
    expect(props.save).not.toHaveBeenCalled()
  })

  it('Keep mine is disabled when the restored draft has errors', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const old = newDraft('v0', [stored(1, 'marketSet', '$.m')])
    saveDraft(draftStorageKey('entity', 'feed', 'fixture'), { ...old, rules: [stored(1, 'marketSet', '')] })
    setup()
    expect((await screen.findByRole('button', { name: 'Keep mine' }) as HTMLButtonElement).disabled).toBe(true)
  })

  it('labelled list and preview sections and one persistent save status region', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    setup()
    expect(screen.getByRole('region', { name: 'Matchers' })).toBeTruthy()
    expect(screen.getByRole('region', { name: 'Preview' })).toBeTruthy()
    const status = screen.getByRole('status', { name: 'Save status' })
    expect(status.textContent).toBe('')
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    await confirmSave()
    await waitFor(() => expect(within(status).getByText(/^Saved\./)).toBeTruthy())
    expect(screen.getByRole('status', { name: 'Save status' })).toBe(status)
  })

  it('entering window mode sends exactly one preview, after the range answers', async () => {
    goLive(DEFAULT_SPAN_MS)
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    let answer: (r: { from: string | null; to: string | null }) => void = () => {}
    vi.spyOn(streamTimelineApi, 'range').mockImplementation(() => new Promise(resolve => { answer = resolve }))
    function Harness() {
      const [search, setSearch] = useState<EditorSearch>({ view: 'hits', data: 'latest', sel: null, show: 'all' })
      const [refresh, setRefresh] = useState(0)
      const win = useEditorWindow({ kind: 'topics', topics: ['feed'] }, search.data === 'window', refresh)
      return <RuleEditorHarness search={search} onSearch={patch => setSearch(s => ({ ...s, ...patch }))} window={win}
        onRefreshWindow={() => setRefresh(r => r + 1)} />
    }
    function RuleEditorHarness(extra: Partial<RuleEditorProps>) {
      return <RuleEditor {...baseProps()} {...extra} />
    }
    render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}><Harness /></QueryClientProvider>)
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))
    fireEvent.click(screen.getByRole('button', { name: 'Timeline window' }))
    await new Promise(r => setTimeout(r, 50))
    expect(spy).toHaveBeenCalledTimes(1)
    answer({ from: new Date(Date.now() - 3_600_000).toISOString(), to: null })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))
    await new Promise(r => setTimeout(r, 50))
    expect(spy).toHaveBeenCalledTimes(2)
    expect(spy.mock.calls[1][1]).toMatchObject({ sample: 2000, spread: 'even' })
    const from = spy.mock.calls[1][1].from
    await new Promise(r => setTimeout(r, 5))
    fireEvent.click(screen.getByRole('button', { name: 'Refresh sample' }))
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(3))
    expect(spy.mock.calls[2][1].to).not.toBe(spy.mock.calls[1][1].to)
    expect(spy.mock.calls[2][1].from).toBe(from)
  })
})

describe('serverIssues', () => {
  const draft = newDraft('v1', [stored(1, 'a', '$.a'), stored(2, null, '$.b')])
  const problem = (field: string) => new ApiProblem(400, { errorCode: 'ERR_VALIDATION', errors: [{ field, message: 'm' }] })

  it.each([
    ['entities.fixture[1].idExpression', 'id:2', 'expression'],
    ['entities.fixture[0].idSource', 'id:1', 'source'],
    ['entities.fixture[1].id', 'id:2', 'expression'],
    ['entities.fixture[0].messageType', 'id:1', 'name'],
    ['entities.fixture[1]', 'id:2', 'source'],
    ['entities.fixture', '', 'list'],
    ['entities.fixture[7].idExpression', '', 'list'],
    ['fields[0].name', 'id:1', 'name'],
    ['fields', '', 'list'],
    ['messageTypes[1]', 'id:2', 'source'],
  ])('%s lands on %s (%s)', (field, key, on) => {
    expect(serverIssues(problem(field), draft)).toEqual([{ key, field: on, message: 'm', severity: 'error' }])
  })

  it.each([['from'], ['sampleId'], ['sample'], [null]])('a 400 on %s is not a rule issue', field => {
    const p = new ApiProblem(400, { errorCode: 'ERR_VALIDATION', errors: field ? [{ field, message: 'm' }] : undefined })
    expect(serverIssues(p, draft)).toEqual([])
  })

  it('nothing without a problem', () => {
    expect(serverIssues(null, draft)).toEqual([])
  })
})

describe('entityVerdict', () => {
  const resp = (stored: string[] | null, id: string | null, winner: number | null) => preview({
    messages: [{
      partition: 0, offset: 1, timestamp: '2026-12-10T10:00:00Z', entities: id ? { fixture: id } : {}, matched: {}, fields: {},
      skipped: [], conflicts: [], indexFailed: false, winners: winner == null ? {} : { fixture: winner },
      stored: { messageType: 'm', entities: stored == null ? null : { fixture: stored } }, storedIn: null, messageType: null, messageTypeOrdinal: null, fieldIssues: {},
    }],
  })

  it.each([
    [['14782025'], '14782025', 0, ['marketSet', ''], 'fixture 14782025 by #1 (marketSet) · stored 14782025'],
    [null, '7', 1, ['marketSet', ''], 'fixture 7 by #2'],
    [['13375496'], null, null, [], 'no fixture id · stored 13375496 (would be lost)'],
    [[], null, null, [], 'no fixture id · nothing stored'],
  ] as const)('stored %j, draft %s', (s, id, winner, labels, line) => {
    const v = messageViews(resp(s ? [...s] : null, id, winner), 'fixture')[0]
    expect(entityVerdict(v, 'fixture', [...labels])[0]).toBe(line)
  })
})

describe('RuleEditor for indexed fields', () => {
  const fields = indexedFieldKind(16)
  const field = (name: string): DraftRule => ({ key: `name:${name}`, name, source: 'value', expression: '$.a', type: 'long', origin: 'stored' })

  it("locks a stored field's type while it keeps its name, and hands the draft to the banners", async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const banners = vi.fn((_resp: PreviewResponseBody | null, draft: { rules: DraftRule[] }) => <div>{draft.rules.length} in the draft</div>)
    setup({
      kind: fields, scope: '', storageKey: draftStorageKey('fields', 'feed'), stored: { version: 'f1', rules: [field('code')] },
      suggest: undefined, views: ['hits'], banners, stats: () => ({ stats: new Map(), conflicts: new Map() }), verdict: () => [],
    })
    expect(screen.getByText('1 in the draft')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Edit field 1, code' }))
    expect((screen.getByLabelText('Type') as HTMLSelectElement).disabled).toBe(true)
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'codeV2' } })
    fireEvent.click(screen.getByRole('button', { name: 'Apply' }))
    fireEvent.click(screen.getByRole('button', { name: 'Edit field 1, codeV2' }))
    expect((screen.getByLabelText('Type') as HTMLSelectElement).disabled).toBe(false)
  })
})

describe('RuleEditor re-route', () => {
  const rerouteJob = (over: object = {}) => ({
    id: 'j1', topic: 'feed', from: null, to: null, wholeTopic: true, scope: ['index'], sourceTypes: [], status: 'RUNNING', node: null,
    createdAt: '2026-12-12T10:00:00Z', startedAt: null, finishedAt: null,
    progress: { chunksDone: 0, messagesTotal: 10, messagesDone: 5, currentChunk: null, segment: null, etaSeconds: null },
    counts: { pauses: 0, pausedMillis: 0 }, knownEntitiesApproximate: false, knownEntitiesStale: false,
    confirmPreLedgerErasures: false, cancelRequested: false, error: null, ...over,
  })
  function stubApis(jobs: object[]) {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    vi.spyOn(rerouteApi, 'list').mockResolvedValue(jobs as never)
    vi.spyOn(rerouteApi, 'get').mockResolvedValue(jobs[0] as never)
    vi.spyOn(configApi, 'getRuntime').mockResolvedValue({ deployment: { catalogBackend: 'embedded' }, domain: {} } as never)
    vi.spyOn(topicsApi, 'get').mockResolvedValue({ topic: 'feed', mode: 'both', paused: false, active: true })
    vi.spyOn(streamTimelineApi, 'range').mockResolvedValue({ from: null, to: null })
  }

  it('sends the editor versions as expected, prefills the window and shows the 412 reason', async () => {
    stubApis([])
    const start = vi.spyOn(rerouteApi, 'start').mockRejectedValue(new ApiProblem(412, { detail: 'The matchers changed since you loaded them', reason: 'stale-expected' }))
    setup()
    fireEvent.click(await screen.findByRole('button', { name: 'Re-route a window…' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Start' }))
    await waitFor(() => expect(start).toHaveBeenCalled())
    expect(start.mock.calls[0][0]).toMatchObject({
      topic: 'feed', from: '1970-01-01T00:00:00.000Z', to: '1970-01-01T00:00:00.001Z',
      expected: { matchersVersions: { fixture: 'v1' } },
    })
    expect((await screen.findByRole('alert')).textContent).toContain('The matchers changed since you loaded them (stale-expected)')
  })

  it('shows the progress of the topic\'s active job above the editor', async () => {
    stubApis([rerouteJob(), rerouteJob({ id: 'old', status: 'SUCCEEDED' })])
    setup()
    const panel = await screen.findByRole('region', { name: 'Re-route progress' })
    expect(within(panel).getByText('RUNNING')).toBeTruthy()
    expect(within(panel).getByText('5 of 10 messages')).toBeTruthy()
  })

  it('shows no progress panel when every job is finished', async () => {
    stubApis([rerouteJob({ status: 'SUCCEEDED' })])
    setup()
    await screen.findByRole('button', { name: 'Re-route a window…' })
    expect(screen.queryByRole('region', { name: 'Re-route progress' })).toBeNull()
  })
})
