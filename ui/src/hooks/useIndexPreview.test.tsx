// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, renderHook } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactElement, ReactNode } from 'react'
import { ApiProblem, ruleEditorApi, type PreviewResponseBody } from '../api/ruleEditor'
import { useIndexPreview } from './useIndexPreview'

const response = (sampleId: string | null, n = 1): PreviewResponseBody => ({
  stamp: 's', messages: Array.from({ length: n }, (_, i) => ({
    partition: 0, offset: i, timestamp: '2026-12-07T10:00:00Z', entities: {}, matched: {}, fields: {}, skipped: [], conflicts: [],
    indexFailed: false, winners: {}, stored: null, storedIn: null, messageType: null, messageTypeOrdinal: null, fieldIssues: {},
  })), matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: false, currentPlanUsable: true,
  conflictCheck: 'all', warnings: [], windowTotal: null, sampleId, sampledFrom: 'general', sampledAt: null, compare: null,
  suggestions: [], suggestionsTruncated: false, suggestionsCapped: false, typeHits: [],
})

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

let wrapper: (p: { children: ReactNode }) => ReactElement

beforeEach(() => {
  vi.useFakeTimers()
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  wrapper = ({ children }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>
})

afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
})

async function tick(ms: number) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms) })
}

/** Advances the fake clock in 10 ms steps until `check` passes (at most `maxMs`). */
async function until(check: () => void, maxMs = 2000) {
  for (let t = 0; t < maxMs; t += 10) {
    try {
      check()
      return
    } catch {
      await tick(10)
    }
  }
  check()
}

const opts = (candidateKey: string, immediateToken = 0) => ({
  topic: 'feed', kind: 'entity', scope: 'fixture', candidate: { entities: { fixture: [] } }, candidateKey,
  mode: { data: 'latest' } as const, suggest: { type: 'fixture' }, immediateToken, enabled: true,
})

describe('useIndexPreview', () => {
  it('debounces edits by 400 ms and reuses the sample by id under one UUID session', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValueOnce(response('s-1')).mockResolvedValue(response('s-1', 2))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b'))
    await tick(200)
    rerender(opts('c'))   // restarts the debounce
    await tick(399)
    expect(spy).toHaveBeenCalledTimes(1)
    await tick(1)
    await until(() => expect(spy).toHaveBeenCalledTimes(2))
    expect(spy.mock.calls[1][1]).toMatchObject({ sampleId: 's-1' })
    expect(spy.mock.calls[1][1]).not.toHaveProperty('sample')
    expect(spy.mock.calls[0][2]!.session).toMatch(UUID)
    expect(spy.mock.calls[0][2]!.session).toBe(spy.mock.calls[1][2]!.session)
  })

  it('is current only once the answer is for this exact draft (not while the edit is in its debounce)', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(response('s-1'))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.current).toBe(true))
    rerender(opts('b'))
    expect(result.current.stale).toBe(false)   // the previous key's answer is still fresh
    expect(result.current.current).toBe(false)
    await tick(400)
    await until(() => expect(result.current.current).toBe(true))
  })

  it('an immediate change is sent without waiting', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(response('s-1'))
    const { rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(spy).toHaveBeenCalledTimes(1))
    rerender(opts('b', 1))
    await tick(10)
    await until(() => expect(spy).toHaveBeenCalledTimes(2), 100)
  })

  it('does nothing while disabled', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(response('s-1'))
    renderHook(p => useIndexPreview(p), { wrapper, initialProps: { ...opts('a'), enabled: false } })
    await tick(1000)
    expect(spy).not.toHaveBeenCalled()
  })

  it('a newer draft aborts the older request, whose late answer is dropped', async () => {
    const signals: AbortSignal[] = []
    let resolveFirst: (r: PreviewResponseBody) => void = () => {}
    const spy = vi.spyOn(ruleEditorApi, 'preview')
      .mockImplementationOnce((_t, _b, o) => {
        signals.push(o!.signal!)
        return new Promise<PreviewResponseBody>(resolve => { resolveFirst = resolve })
      })
      .mockImplementationOnce(async (_t, _b, o) => {
        signals.push(o!.signal!)
        return response('s-2')
      })
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(signals).toHaveLength(1))
    rerender(opts('b', 1))
    await until(() => expect(result.current.data?.sampleId).toBe('s-2'))
    expect(signals[0].aborted).toBe(true)
    await act(async () => {
      resolveFirst(response('late'))
      await vi.advanceTimersByTimeAsync(10)
    })
    expect(result.current.data?.sampleId).toBe('s-2')
    expect(result.current.stale).toBe(false)
    spy.mockResolvedValueOnce(response('s-2', 2))
    rerender(opts('c', 2))
    await until(() => expect(spy).toHaveBeenCalledTimes(3))
    expect(spy.mock.calls[2][1]).toMatchObject({ sampleId: 's-2' })
  })

  it('re-samples silently when the sample expired', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(new ApiProblem(410, { errorCode: 'ERR_SAMPLE_EXPIRED', reason: 'sample-expired' }))
      .mockResolvedValueOnce(response('s-2'))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b', 1))
    await until(() => expect(result.current.data?.sampleId).toBe('s-2'))
    expect(spy.mock.calls[1][1]).toMatchObject({ sampleId: 's-1' })
    expect(spy.mock.calls[2][1]).toMatchObject({ sample: 500, spread: 'newest' })
    expect(spy.mock.calls[2][1]).not.toHaveProperty('sampleId')
    expect(result.current.error).toBeNull()
  })

  it('re-samples only once: a second 410 is an error, not a loop', async () => {
    const expired = () => new ApiProblem(410, { errorCode: 'ERR_SAMPLE_EXPIRED', reason: 'sample-expired' })
    const spy = vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(expired())
      .mockRejectedValue(expired())
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b', 1))
    await until(() => expect(result.current.error).not.toBeNull())
    await tick(1000)
    expect(spy).toHaveBeenCalledTimes(3)
  })

  it('re-sends the live request once on a superseded answer', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(new ApiProblem(409, { errorCode: 'ERR_CONFLICT', reason: 'superseded' }))
      .mockResolvedValueOnce(response('s-1', 3))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b', 1))
    await until(() => expect(result.current.data?.messages).toHaveLength(3))
    expect(spy).toHaveBeenCalledTimes(3)
    expect(spy.mock.calls[2][1]).toEqual(spy.mock.calls[1][1])
    expect(result.current.stale).toBe(false)
    expect(result.current.error).toBeNull()
  })

  it('a second superseded answer is an error with retry, the last result stays stale', async () => {
    const superseded = () => new ApiProblem(409, { errorCode: 'ERR_CONFLICT', reason: 'superseded' })
    const spy = vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(superseded())
      .mockRejectedValueOnce(superseded())
      .mockResolvedValueOnce(response('s-1', 3))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b', 1))
    await until(() => expect(result.current.error).not.toBeNull())
    await tick(500)
    expect(spy).toHaveBeenCalledTimes(3)
    expect(result.current.stale).toBe(true)
    expect(result.current.data?.messages).toHaveLength(1)
    act(() => result.current.retry())
    await until(() => expect(result.current.data?.messages).toHaveLength(3))
    expect(result.current.error).toBeNull()
  })

  it('a 400 on sampleId (topic mode changed) re-samples once', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(new ApiProblem(400, { errorCode: 'ERR_VALIDATION', errors: [{ field: 'sampleId', message: 'belongs to another topic or sample source' }] }))
      .mockResolvedValueOnce(response('s-2'))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b', 1))
    await until(() => expect(result.current.data?.sampleId).toBe('s-2'))
    expect(spy.mock.calls[2][1]).toMatchObject({ sample: 500, spread: 'newest' })
    expect(spy.mock.calls[2][1]).not.toHaveProperty('sampleId')
    expect(result.current.invalid).toBeNull()
  })

  it('undo after a silent re-sample evaluates the earlier draft on the new sample', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(new ApiProblem(410, { errorCode: 'ERR_SAMPLE_EXPIRED', reason: 'sample-expired' }))
      .mockResolvedValueOnce(response('s-2'))
      .mockResolvedValueOnce(response('s-2', 4))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b', 1))
    await until(() => expect(result.current.data?.sampleId).toBe('s-2'))
    rerender(opts('a', 2))   // undo: draft a was answered on s-1, which is gone
    await until(() => expect(result.current.data?.messages).toHaveLength(4))
    expect(spy).toHaveBeenCalledTimes(4)
    expect(spy.mock.calls[3][1]).toMatchObject({ sampleId: 's-2' })
  })

  it('undo to a draft of the same sample is served from the cache', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValueOnce(response('s-1')).mockResolvedValueOnce(response('s-1', 2))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b', 1))
    await until(() => expect(result.current.data?.messages).toHaveLength(2))
    rerender(opts('a', 2))
    await until(() => expect(result.current.data?.messages).toHaveLength(1))
    await tick(500)
    expect(spy).toHaveBeenCalledTimes(2)
  })

  it('a reopened editor (new session) does not reuse the closed one\'s results', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(response('s-1'))
    const first = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(first.result.current.data?.sampleId).toBe('s-1'))
    first.unmount()
    const second = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(spy).toHaveBeenCalledTimes(2))
    expect(spy.mock.calls[1][2]!.session).not.toBe(spy.mock.calls[0][2]!.session)
    expect(spy.mock.calls[1][1]).toMatchObject({ sample: 500 })
    await until(() => expect(second.result.current.data?.sampleId).toBe('s-1'))
  })

  it('a 400 marks the draft invalid and keeps the earlier preview, stale', async () => {
    vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(new ApiProblem(400, { errorCode: 'ERR_VALIDATION', errors: [{ field: 'entities.fixture[0].idExpression', message: 'x' }] }))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data).not.toBeNull())
    rerender(opts('b', 1))
    await until(() => expect(result.current.invalid?.field).toBe('entities.fixture[0].idExpression'))
    expect(result.current.invalid?.fieldMessage).toBe('x')
    expect(result.current.error).toBeNull()
    expect(result.current.stale).toBe(true)
    expect(result.current.data?.sampleId).toBe('s-1')
  })

  it.each([401, 403])('a %i switches to read-only mode', async status => {
    vi.spyOn(ruleEditorApi, 'preview').mockRejectedValue(new ApiProblem(status, { errorCode: 'ERR_UNAUTHORIZED' }))
    const { result } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.unauthorized).toBe(true))
    expect(result.current.error).toBeNull()
  })

  it('a 503 is an error that retry() sends again', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview')
      .mockRejectedValueOnce(new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE' }))
      .mockResolvedValueOnce(response('s-1'))
    const { result } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.error).not.toBeNull())
    expect(result.current.data).toBeNull()
    act(() => result.current.retry())
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    expect(result.current.error).toBeNull()
    expect(spy).toHaveBeenCalledTimes(2)
  })

  it('Refresh sample asks for a new sample', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(response('s-1'))
    const { result } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    act(() => result.current.refreshSample())
    await until(() => expect(spy).toHaveBeenCalledTimes(2))
    expect(spy.mock.calls[1][1]).toMatchObject({ sample: 500 })
    expect(spy.mock.calls[1][1]).not.toHaveProperty('sampleId')
  })
})
