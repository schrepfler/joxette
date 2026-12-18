import { describe, expect, it } from 'vitest'
import { problemFrom } from './problem'
import { cassettesApi } from './client'
import { vi, afterEach } from 'vitest'

describe('problemFrom', () => {
  it('readsTheProblemBodyAndRetryAfter', async () => {
    const res = new Response(JSON.stringify({ status: 503, reason: 'maintenance-busy', detail: 'busy' }),
      { status: 503, headers: { 'Content-Type': 'application/problem+json', 'Retry-After': '5' } })

    const p = await problemFrom(res)

    expect(p.status).toBe(503)
    expect(p.reason).toBe('maintenance-busy')
    expect(p.message).toBe('busy')
    expect(p.retryAfterSeconds).toBe(5)
  })

  it('dropsANonJsonBody_soAProxyPageNeverReachesAToast', async () => {
    // review M1: a proxy's 504 is an HTML page
    const p = await problemFrom(new Response('<html><body><h1>504 Gateway Time-out</h1></body></html>',
      { status: 504, statusText: 'Gateway Timeout' }))

    expect(p.status).toBe(504)
    expect(p.body).toBeNull()
    expect(p.reason).toBeNull()
    expect(p.message).toBe('HTTP 504 Gateway Timeout')
    expect(p.retryAfterSeconds).toBeNull()
  })
})

describe('cassettesApi.deleteEntity', () => {
  afterEach(() => vi.unstubAllGlobals())

  it('throwsAnApiProblemWithTheReason', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(
      JSON.stringify({ status: 409, reason: 'table-locked', detail: 'locked' }),
      { status: 409, headers: { 'Retry-After': '5' } })))

    await expect(cassettesApi.deleteEntity('order', 'o-1')).rejects.toMatchObject({
      name: 'ApiProblem', status: 409, reason: 'table-locked', retryAfterSeconds: 5,
    })
  })
})
