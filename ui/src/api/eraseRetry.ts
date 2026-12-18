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

/** Statuses a proxy answers with when the server didn't answer in time or at all; repeated when the body is no problem body. */
export const RETRYABLE_GATEWAY_STATUSES: ReadonlyArray<number> = [502, 503, 504]

/** The erase was still failing retryably when the retry window ran out; `last` is its last failure. */
export class EraseGaveUp extends Error {
  readonly last: Error

  constructor(last: Error) {
    super(last.message)
    this.name = 'EraseGaveUp'
    this.last = last
  }

  /** The server's reason for its last busy answer; null when the last failure came from a proxy or the network. */
  get reason(): string | null {
    return this.last instanceof ApiProblem ? this.last.reason : null
  }

  /** The last failure was a proxy error or a network failure: the server's answer never arrived. */
  get unreachable(): boolean {
    return this.reason === null
  }
}

/**
 * A failure worth repeating: a busy answer ({@link RETRYABLE_ERASE}), a 502/503/504 without a problem body (a proxy's
 * answer: the erase may still be running behind it), or a network failure (fetch rejects with a TypeError). The erase
 * is idempotent, so repeating it is safe.
 */
const isRetryable = (e: unknown): e is Error => {
  if (e instanceof ApiProblem) {
    return RETRYABLE_ERASE.some(r => r.status === e.status && r.reason === e.reason)
      || (e.body === null && RETRYABLE_GATEWAY_STATUSES.includes(e.status))
  }
  return e instanceof TypeError
}

const retryAfterMs = (e: Error): number =>
  ((e instanceof ApiProblem ? e.retryAfterSeconds : null) ?? DEFAULT_RETRY_AFTER_SECONDS) * 1000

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
  /** Called after each retryable failure, before waiting; `attemptNo` counts from 1. */
  onWaiting?: (e: Error, attemptNo: number) => void
  now?: () => number
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>
}

/**
 * Runs `attempt`, repeating it while it fails retryably (busy, proxy or network; see `isRetryable`), waiting
 * `Retry-After` (default 5 s) between tries. It starts no attempt once {@link ERASE_RETRY_WINDOW_MS} have passed since
 * the first one and gives up with {@link EraseGaveUp} instead; an attempt started just before can still run up to the
 * server's request budget (45 s) past it. Any other error is rethrown at once; an aborted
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
      const wait = retryAfterMs(e)
      if (now() - start + wait >= ERASE_RETRY_WINDOW_MS) throw new EraseGaveUp(e)
      opts.onWaiting?.(e, attemptNo)
      await sleep(wait, opts.signal)
      continue
    }
    if (opts.signal?.aborted) throw opts.signal.reason
    return result
  }
}
