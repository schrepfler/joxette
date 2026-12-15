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

  it('keepsANonJsonBodyAsTheDetail', async () => {
    const p = await problemFrom(new Response('gateway timeout', { status: 504, statusText: 'Gateway Timeout' }))

    expect(p.status).toBe(504)
    expect(p.reason).toBeNull()
    expect(p.message).toContain('gateway timeout')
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
