import { ApiProblem } from './problem'

/** Busy answers of `DELETE /cassettes/entities/{type}/{id}` the UI repeats (design 2026-12-15-maintenance-wait). */
export const RETRYABLE_ERASE: ReadonlyArray<{ status: number; reason: string }> = [
  { status: 503, reason: 'maintenance-busy' },
  { status: 503, reason: 'erasure-running' },
  { status: 409, reason: 'table-locked' },
]

/** How long the UI keeps repeating a busy erase, from the first attempt. */
export const ERASE_RETRY_WINDOW_MS = 180_000

const DEFAULT_RETRY_AFTER_SECONDS = 5

/** The erase was still busy when the retry window ran out; `last` is its last answer. */
export class EraseGaveUp extends Error {
  readonly last: ApiProblem

  constructor(last: ApiProblem) {
    super(last.message)
    this.name = 'EraseGaveUp'
    this.last = last
  }
}

const isRetryable = (e: unknown): e is ApiProblem =>
  e instanceof ApiProblem && RETRYABLE_ERASE.some(r => r.status === e.status && r.reason === e.reason)

function abortableSleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) { reject(signal.reason); return }
    const timer = setTimeout(() => { signal?.removeEventListener('abort', onAbort); resolve() }, ms)
    const onAbort = () => { clearTimeout(timer); reject(signal?.reason) }
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

export interface EraseRetryOptions {
  signal?: AbortSignal
  /** Called after each busy answer, before waiting; `attemptNo` counts from 1. */
  onWaiting?: (e: ApiProblem, attemptNo: number) => void
  now?: () => number
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>
}

/**
 * Runs `attempt`, repeating it while the server answers busy ({@link RETRYABLE_ERASE}), waiting `Retry-After`
 * (default 5 s) between tries. After a busy answer it gives up, with {@link EraseGaveUp}, once
 * {@link ERASE_RETRY_WINDOW_MS} have passed since the first attempt. Any other error is rethrown at once; an aborted
 * `signal` rejects with its reason, also when an answer arrives after the abort; `attempt` gets the signal.
 */
export async function eraseWithRetry<T>(attempt: (signal?: AbortSignal) => Promise<T>, opts: EraseRetryOptions = {}): Promise<T> {
  const now = opts.now ?? Date.now
  const sleep = opts.sleep ?? abortableSleep
  const start = now()
  for (let attemptNo = 1; ; attemptNo++) {
    if (opts.signal?.aborted) throw opts.signal.reason
    let result: T
    try {
      result = await attempt(opts.signal)
    } catch (e) {
      // aborted meanwhile (the user left): no answer reaches the caller, whatever it was
      if (opts.signal?.aborted) throw opts.signal.reason
      if (!isRetryable(e)) throw e
      if (now() - start >= ERASE_RETRY_WINDOW_MS) throw new EraseGaveUp(e)
      opts.onWaiting?.(e, attemptNo)
      await sleep((e.retryAfterSeconds ?? DEFAULT_RETRY_AFTER_SECONDS) * 1000, opts.signal)
      continue
    }
    if (opts.signal?.aborted) throw opts.signal.reason
    return result
  }
}
