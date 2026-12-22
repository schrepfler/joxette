import type { SolParam } from '../components/sol-editor/solParams'

/** An RFC 7807 problem body as `GlobalExceptionHandler` writes it (docs/error-handling.md). */
export interface ProblemBody {
  type?: string
  title?: string
  status?: number
  detail?: string
  errorCode?: string
  /** Machine-readable sub-case: `superseded`, `sample-expired`, `stamp-not-registered`, `concurrent-write`, ... */
  reason?: string
  /** On 412 ERR_PRECONDITION_FAILED (absent for `reason: "concurrent-write"`). */
  currentVersion?: string
  /** On the 400 for `confirmPreLedgerErasures`: ISO-8601 instant the erasure ledger became complete (absent when none is installed). */
  completeFrom?: string
  /** On ERR_SOL_PARSE: character offset of the error in the query. */
  position?: number
  /** On ERR_SOL_PARAM: the offending parameter name. */
  param?: string
  /** On ERR_SOL_PARAM: the query's declared parameters. */
  params?: SolParam[]
  errors?: { field: string; message: string }[]
}

/** A non-2xx answer with its problem body (null when the body was not JSON). */
export class ApiProblem extends Error {
  readonly status: number
  readonly body: ProblemBody | null
  /** The `Retry-After` header in whole seconds; null when absent or not a number. */
  readonly retryAfterSeconds: number | null

  constructor(status: number, body: ProblemBody | null, retryAfterSeconds: number | null = null) {
    super(body?.detail ?? `HTTP ${status}`)
    this.name = 'ApiProblem'
    this.status = status
    this.body = body
    this.retryAfterSeconds = retryAfterSeconds
  }

  get errorCode(): string | null { return this.body?.errorCode ?? null }
  /** Character offset of a SOL parse error; null when absent. */
  get position(): number | null { return this.body?.position ?? null }
  get reason(): string | null { return this.body?.reason ?? null }
  /** The first `errors[]` field, e.g. `entities.fixture[1].idExpression` or `fields[0].name`. */
  get field(): string | null { return this.body?.errors?.[0]?.field ?? null }
  /** The message of that first field error. */
  get fieldMessage(): string | null { return this.body?.errors?.[0]?.message ?? null }
}

/** What the server said went wrong: the first field's message when it names one. */
export const problemText = (e: Error): string => (e instanceof ApiProblem && e.fieldMessage) || e.message

export const isProblem = (e: unknown, status?: number): e is ApiProblem =>
  e instanceof ApiProblem && (status === undefined || e.status === status)

/** A failed response as an {@link ApiProblem}: its JSON problem body (null when not JSON, e.g. a proxy's error page) and `Retry-After` seconds. */
export async function problemFrom(res: Response): Promise<ApiProblem> {
  const text = await res.text().catch(() => '')
  let body: ProblemBody | null = null
  try {
    const parsed: unknown = text ? JSON.parse(text) : null
    if (parsed && typeof parsed === 'object') body = parsed as ProblemBody
  } catch {
    body = null
  }
  const header = res.headers.get('Retry-After')
  const seconds = header !== null && /^\d+$/.test(header.trim()) ? Number(header.trim()) : null
  // a non-JSON body (e.g. a proxy's HTML error page) is dropped: the message is `HTTP <status> <statusText>`
  const statusLine = `HTTP ${res.status}${res.statusText ? ` ${res.statusText}` : ''}`
  const problem = new ApiProblem(res.status, body, seconds)
  if (!body?.detail) problem.message = statusLine
  return problem
}
