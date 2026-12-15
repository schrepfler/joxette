import { describe, expect, it, vi } from 'vitest'
import { ApiProblem } from './problem'
import { ERASE_RETRY_WINDOW_MS, EraseGaveUp, eraseWithRetry } from './eraseRetry'

const busy = (status: number, reason: string, retryAfterSeconds: number | null = 5) =>
  new ApiProblem(status, { status, reason, detail: `busy: ${reason}` }, retryAfterSeconds)

/** A fake clock whose sleep advances time instantly. */
function fakeClock() {
  let t = 1_000_000
  const sleeps: number[] = []
  return {
    sleeps,
    now: () => t,
    sleep: vi.fn(async (ms: number) => { sleeps.push(ms); t += ms }),
  }
}

describe('eraseWithRetry', () => {
  it.each([
    [503, 'maintenance-busy'],
    [503, 'erasure-running'],
    [409, 'table-locked'],
  ])('retriesEachRetryableReasonThenSucceeds: %i %s', async (status, reason) => {
    const clock = fakeClock()
    const attempt = vi.fn()
      .mockRejectedValueOnce(busy(status, reason))
      .mockResolvedValueOnce({ deleted: 3 })
    const onWaiting = vi.fn()

    await expect(eraseWithRetry(attempt, { now: clock.now, sleep: clock.sleep, onWaiting })).resolves.toEqual({ deleted: 3 })

    expect(attempt).toHaveBeenCalledTimes(2)
    expect(onWaiting).toHaveBeenCalledTimes(1)
    expect(onWaiting.mock.calls[0][0].reason).toBe(reason)
    expect(clock.sleeps).toEqual([5000])
  })

  it('honoursRetryAfter', async () => {
    const clock = fakeClock()
    const attempt = vi.fn().mockRejectedValueOnce(busy(503, 'maintenance-busy', 2)).mockResolvedValueOnce('ok')

    await eraseWithRetry(attempt, { now: clock.now, sleep: clock.sleep })

    expect(clock.sleeps).toEqual([2000])
  })

  it('waitsFiveSecondsWithoutRetryAfter', async () => {
    const clock = fakeClock()
    const attempt = vi.fn().mockRejectedValueOnce(busy(503, 'maintenance-busy', null)).mockResolvedValueOnce('ok')

    await eraseWithRetry(attempt, { now: clock.now, sleep: clock.sleep })

    expect(clock.sleeps).toEqual([5000])
  })

  it.each([
    ['503 erasure-not-recorded', new ApiProblem(503, { status: 503, reason: 'erasure-not-recorded' })],
    ['409 without a reason', new ApiProblem(409, { status: 409 })],
    ['500', new ApiProblem(500, null)],
    ['a plain Error', new Error('network down')],
  ])('doesNotRetryOtherErrors: %s', async (_name, error) => {
    const clock = fakeClock()
    const attempt = vi.fn().mockRejectedValue(error)

    await expect(eraseWithRetry(attempt, { now: clock.now, sleep: clock.sleep })).rejects.toBe(error)

    expect(attempt).toHaveBeenCalledTimes(1)
    expect(clock.sleep).not.toHaveBeenCalled()
  })

  it('givesUpAfterThreeMinutes', async () => {
    const clock = fakeClock()
    const attempt = vi.fn().mockRejectedValue(busy(503, 'maintenance-busy'))

    const result = eraseWithRetry(attempt, { now: clock.now, sleep: clock.sleep })

    await expect(result).rejects.toBeInstanceOf(EraseGaveUp)
    await expect(result).rejects.toMatchObject({ last: { reason: 'maintenance-busy' } })
    // attempts at 0, 5, ..., 180 s: after a retryable failure it gives up once 3 min have passed
    expect(ERASE_RETRY_WINDOW_MS).toBe(180_000)
    expect(attempt).toHaveBeenCalledTimes(37)
  })

  it.each([
    ['a success', (resolve: (v: unknown) => void) => resolve({ deleted: 1 })],
    ['a non-busy error', (_r: unknown, reject: (e: unknown) => void) => reject(new ApiProblem(500, null))],
  ])('anAnswerAfterAbortRejectsWithTheAbortReason: %s', async (_name, settle) => {
    // review I1: the user left the page while the DELETE was in flight; its late answer must not reach the page
    const controller = new AbortController()
    let finish: (() => void) | undefined
    const attempt = vi.fn((signal?: AbortSignal) => new Promise((resolve, reject) => {
      expect(signal).toBe(controller.signal)
      finish = () => settle(resolve, reject)
    }))
    const clock = fakeClock()

    const result = eraseWithRetry(attempt, { now: clock.now, sleep: clock.sleep, signal: controller.signal })
    controller.abort(new DOMException('left the page', 'AbortError'))
    finish?.()

    await expect(result).rejects.toMatchObject({ name: 'AbortError' })
  })

  it('stopsWhenAborted', async () => {
    const controller = new AbortController()
    let t = 0
    const attempt = vi.fn().mockRejectedValue(busy(503, 'maintenance-busy'))
    const sleep = vi.fn(async (ms: number, signal?: AbortSignal) => {
      controller.abort(new DOMException('left the page', 'AbortError'))
      t += ms
      if (signal?.aborted) throw signal.reason
    })

    await expect(eraseWithRetry(attempt, { now: () => t, sleep, signal: controller.signal }))
      .rejects.toMatchObject({ name: 'AbortError' })

    expect(attempt).toHaveBeenCalledTimes(1)
  })
})
