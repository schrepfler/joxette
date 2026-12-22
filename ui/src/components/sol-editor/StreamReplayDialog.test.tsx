// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { ReplayEstimate, ReplayProgress, SolHints, StreamDefinition, StreamReplayRequest } from '../../api/client'
import { StreamReplayDialog } from './StreamReplayDialog'

interface EstimateCall { body: StreamReplayRequest; speed: number; signal?: AbortSignal; resolve(e: ReplayEstimate): void }
let estimates: EstimateCall[]
let replay: { id: string; speed: number; body: StreamReplayRequest; cb: { onProgress(p: ReplayProgress): void; onDone(): void; onError(e: Error): void }; ctrl: AbortController } | null

vi.mock('../../api/client', async (importOriginal) => {
  const orig = await importOriginal<typeof import('../../api/client')>()
  return {
    ...orig,
    streamsApi: {
      ...orig.streamsApi,
      estimate: vi.fn((_id: string, body: StreamReplayRequest, speed: number, signal?: AbortSignal) =>
        new Promise<ReplayEstimate>((resolve) => { estimates.push({ body, speed, signal, resolve }) })),
    },
    streamStreamReplay: vi.fn((id: string, speed: number, body: StreamReplayRequest, cb: NonNullable<typeof replay>['cb']) => {
      const ctrl = new AbortController()
      replay = { id, speed, body, cb, ctrl }
      return ctrl
    }),
  }
})

const stream: StreamDefinition = {
  id: 'orders', name: 'Orders', entityType: 'order', sol: 'match a >> * >> b', solOutput: 'events', output: 'events',
  createdAt: '2026-12-01T00:00:00Z', updatedAt: '2026-12-01T00:00:00Z',
}
const est: ReplayEstimate = { entities: 1240, messages: 18300, sampledEntities: 500, sampledMatched: 300, replayedMs: 22 * 60000, sampled: false }

beforeEach(() => {
  vi.useFakeTimers()
  estimates = []
  replay = null
})
afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.clearAllMocks()
})

const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })
const start = () => screen.getByRole('button', { name: 'Start' }) as HTMLButtonElement
const field = (label: string) => screen.getByLabelText(label) as HTMLInputElement
const set = (label: string, value: string) => fireEvent.change(field(label), { target: { value } })
const localIso = (v: string) => new Date(v).toISOString()

function setup(entityId?: string) {
  const onClose = vi.fn()
  render(<StreamReplayDialog stream={stream} entityId={entityId} onClose={onClose} />)
  return { onClose }
}

describe('StreamReplayDialog', () => {
  it('has the target, partition strategy, speed, window, restamp and entity id fields', () => {
    setup()
    expect(field('Target topic').tagName).toBe('INPUT')
    const strategies = Array.from((screen.getByLabelText('Partition strategy') as HTMLSelectElement).options).map((o) => o.text)
    expect(strategies).toEqual(['Default', 'Preserve', 'Modulo'])
    expect((screen.getByLabelText('Speed') as HTMLSelectElement).value).toBe('1')
    expect(field('From').type).toBe('datetime-local')
    expect(field('To').type).toBe('datetime-local')
    expect(field('Restamp').type).toBe('checkbox')
    expect(field('Entity id').readOnly).toBe(false)
  })

  it('prefills the entity id read-only when passed', () => {
    setup('e-1')
    expect(field('Entity id').value).toBe('e-1')
    expect(field('Entity id').readOnly).toBe(true)
  })

  it.each([
    ['', ''],
    ['2026-01-01T00:00', ''],
    ['2026-01-01T00:00', '2026-02-02T00:00'],
    ['2026-01-10T00:00', '2026-01-01T00:00'],
  ])('a type-wide replay from %j to %j disables Start', (from, to) => {
    setup()
    set('Target topic', 'out')
    set('From', from)
    set('To', to)
    expect(start().disabled).toBe(true)
    expect(screen.getByText('Pick a window of at most 31 days')).toBeTruthy()
  })

  it('fixes the entity to the id the stream is bound to', () => {
    render(<StreamReplayDialog stream={{ ...stream, entityId: 'b-1' }} entityId="x-9" onClose={vi.fn()} />)
    expect(field('Entity id').value).toBe('b-1')
    expect(field('Entity id').readOnly).toBe(true)
  })

  it('starts at the speed it is given', async () => {
    render(<StreamReplayDialog stream={stream} initialSpeed={5} onClose={vi.fn()} />)
    expect((screen.getByLabelText('Speed') as HTMLSelectElement).value).toBe('5')
  })

  it('prefills a type-wide window from the stream source', () => {
    const from = '2026-01-01T00:00:00.000Z'
    const to = '2026-01-08T00:00:00.000Z'
    render(<StreamReplayDialog stream={{ ...stream, source: { from, to } }} onClose={() => {}} />)
    set('Target topic', 'out')
    expect(start().disabled).toBe(false)
    fireEvent.click(start())
    expect(replay!.body).toEqual({ targetTopic: 'out', partitionStrategy: 'DEFAULT', from, to })
  })

  it('estimates valid fields, debounced and aborting the previous request', async () => {
    setup()
    set('Target topic', 'out')
    set('From', '2026-01-01T00:00')
    set('To', '2026-01-31T00:00')
    await advance(299)
    expect(estimates).toHaveLength(0)
    await advance(1)
    expect(estimates).toHaveLength(1)
    expect(estimates[0].body).toMatchObject({ from: localIso('2026-01-01T00:00'), to: localIso('2026-01-31T00:00') })
    set('To', '2026-01-30T00:00')
    await advance(300)
    expect(estimates).toHaveLength(2)
    expect(estimates[0].signal?.aborted).toBe(true)
    await act(async () => { estimates[1].resolve(est) })
    expect(screen.getByText('≈ 1,240 entities · 18,300 messages · replays in ~22m')).toBeTruthy()
    expect(screen.queryByText(/estimated from/)).toBeNull()
  })

  it('notes a sampled estimate', async () => {
    setup('e-1')
    await advance(300)
    await act(async () => { estimates[0].resolve({ ...est, sampled: true }) })
    expect(screen.getByText(/estimated from 500 sessions/)).toBeTruthy()
  })

  it('starts with restamp, shows progress, and stops', async () => {
    setup('e-1')
    set('Target topic', 'out')
    fireEvent.change(screen.getByLabelText('Partition strategy'), { target: { value: 'MODULO' } })
    fireEvent.click(field('Restamp'))
    expect(start().disabled).toBe(false)
    fireEvent.click(start())
    expect(replay!.id).toBe('orders')
    expect(replay!.speed).toBe(1)
    expect(replay!.body).toEqual({ targetTopic: 'out', partitionStrategy: 'MODULO', entityId: 'e-1', transforms: { restamp: true } })
    act(() => { replay!.cb.onProgress({ status: 'in_progress', targetTopic: 'out', sentCount: 42, errorCount: 0 }) })
    expect(screen.getByText(/42 sent/)).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Stop' }))
    expect(replay!.ctrl.signal.aborted).toBe(true)
  })

  it('sends the window as instants in the local zone', () => {
    setup()
    set('Target topic', 'out')
    set('From', '2026-01-01T00:00')
    set('To', '2026-01-02T12:30')
    fireEvent.click(start())
    expect(replay!.body).toEqual({
      targetTopic: 'out', partitionStrategy: 'DEFAULT', from: localIso('2026-01-01T00:00'), to: localIso('2026-01-02T12:30'),
    })
  })

  it.each([
    ['HTTP 400: {"title":"Bad Request","detail":"targetTopic: PRESERVE needs equal partition counts"}', 'targetTopic: PRESERVE needs equal partition counts'],
    ['Replay failed: broker gone', 'Replay failed: broker gone'],
    ['HTTP 502: <html>bad gateway</html>', 'HTTP 502: <html>bad gateway</html>'],
  ])('shows an error %j as failed', (raw, shown) => {
    setup('e-1')
    fireEvent.click(start())
    act(() => { replay!.cb.onError(new Error(raw)) })
    expect(screen.getByRole('alert').textContent).toContain(shown)
    expect(screen.getByText(/Failed/)).toBeTruthy()
    expect(start().disabled).toBe(false)
  })
})

describe('StreamReplayDialog parameters', () => {
  const withParams: StreamDefinition = {
    ...stream, entityId: 'e-1', solParams: [
      { name: 'cap', type: 'duration', default: '5min' },
      { name: 'plan', type: 'string', default: 'pro' },
      { name: 'on', type: 'boolean', default: true },
    ],
  }
  const open = (initialParams?: Record<string, string | number | boolean>, s = withParams) =>
    render(<StreamReplayDialog stream={s} initialParams={initialParams} onClose={vi.fn()} />)
  const values = () => [...screen.getByRole('group', { name: 'Parameters' }).querySelectorAll('input')]
    .map((i) => `${i.labels![0].textContent}=${i.type === 'checkbox' ? i.checked : i.value}`)

  it.each([['none', undefined], ['an empty list', []]])('a stream with %s shows nothing', (_, solParams) => {
    open({ cap: '2min' }, { ...withParams, solParams })
    expect(screen.queryByRole('group', { name: 'Parameters' })).toBeNull()
    fireEvent.click(start())
    expect(replay!.body).not.toHaveProperty('params')
  })

  it('lists the defaults and sends none of them', async () => {
    open()
    expect(values()).toEqual(['cap=5min', 'plan=pro', 'on=true'])
    await advance(300)
    expect(estimates[0].body).toEqual({ entityId: 'e-1' })
    fireEvent.click(start())
    expect(replay!.body).toEqual({ partitionStrategy: 'DEFAULT', entityId: 'e-1' })
  })

  it('starts from the given values; one the stream does not declare is not sent', async () => {
    open({ cap: '2min', on: false, gone: 1 })
    expect(values()).toEqual(['cap=2min', 'plan=pro', 'on=false'])
    await advance(300)
    expect(estimates[0].body.params).toEqual({ cap: '2min', on: false })
    fireEvent.click(start())
    expect(replay!.body.params).toEqual({ cap: '2min', on: false })
  })

  it('a changed value asks for a new estimate, debounced; a stale answer is ignored', async () => {
    open()
    await advance(300)
    set('cap', '1min')
    await advance(299)
    expect(estimates).toHaveLength(1)
    await advance(1)
    expect(estimates).toHaveLength(2)
    expect(estimates[1].body).toEqual({ entityId: 'e-1', params: { cap: '1min' } })
    expect(estimates[0].signal?.aborted).toBe(true)
    await act(async () => { estimates[0].resolve({ ...est, entities: 7 }) })
    expect(screen.queryByText(/7 entities/)).toBeNull()
    await act(async () => { estimates[1].resolve(est) })
    expect(screen.getByText(/1,240 entities/)).toBeTruthy()
    // the same length written differently is the same value
    set('cap', '60s')
    set('cap', '1min')
    await advance(300)
    fireEvent.click(start())
    expect(replay!.body.params).toEqual({ cap: '1min' })
  })

  it('an invalid value disables Start, is the reason shown, and is not estimated', async () => {
    open({ cap: '2mi' })
    expect(field('cap').value).toBe('2mi')
    await advance(1000)
    expect(estimates).toHaveLength(0)
    expect(start().disabled).toBe(true)
    expect(start().title).toBe('cap: Use a duration like 2s, 5min, 1h')
    expect(screen.getByText('cap: Use a duration like 2s, 5min, 1h')).toBeTruthy()
    expect(field('cap').getAttribute('aria-invalid')).toBe('true')
    set('cap', '2min')
    expect(start().disabled).toBe(false)
    await advance(300)
    expect(estimates).toHaveLength(1)
  })

  it('the inputs are disabled while a replay runs', () => {
    open()
    fireEvent.click(start())
    expect(['cap', 'plan', 'on'].map((n) => field(n).disabled)).toEqual([true, true, true])
    fireEvent.click(screen.getByRole('button', { name: 'Stop' }))
    expect(field('cap').disabled).toBe(false)
  })

  describe('with field hints', () => {
    const compared = { ...withParams, sol: "param plan = 'pro'\nmatch A(paid)\nfilter A[0].plan = $plan" }
    const hints: SolHints = { sampledPerEvent: 200, eventsCut: false, events: [{ name: 'paid', sampled: 200, fields: [
      { name: 'plan', kind: 'text', indexed: false, present: 1, distinct: 2, values: [{ value: 'pro', count: 140 }, { value: 'free', count: 60 }] },
    ] }] }

    it("offers the values of the field its saved query compares, and replays with a picked one", async () => {
      render(<StreamReplayDialog stream={compared} hints={hints} onClose={vi.fn()} />)
      fireEvent.focus(field('plan'))
      fireEvent.mouseDown(screen.getByRole('option', { name: /free/ }))
      expect(values()).toEqual(['cap=5min', 'plan=free', 'on=true'])
      fireEvent.click(start())
      expect(replay!.body.params).toEqual({ plan: 'free' })
    })

    it('Escape closes the list first, then the dialog', () => {
      const onClose = vi.fn()
      render(<StreamReplayDialog stream={compared} hints={hints} onClose={onClose} />)
      fireEvent.focus(field('plan'))
      fireEvent.keyDown(field('plan'), { key: 'Escape' })
      expect(screen.queryByRole('listbox')).toBeNull()
      expect(onClose).not.toHaveBeenCalled()
      fireEvent.keyDown(field('plan'), { key: 'Escape' })
      expect(onClose).toHaveBeenCalledTimes(1)
    })

    it('without them Escape in an input closes it at once', () => {
      const onClose = vi.fn()
      render(<StreamReplayDialog stream={compared} onClose={onClose} />)
      fireEvent.focus(field('plan'))
      fireEvent.keyDown(field('plan'), { key: 'Escape' })
      expect(onClose).toHaveBeenCalledTimes(1)
    })
  })
})
