// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { PreviewResponseBody } from '../../api/ruleEditor'
import { IndexedFieldsSummary, TaggingRulesSummary } from './TopicRuleSummaries'

vi.mock('@tanstack/react-router', () => ({
  Link: ({ children, to, params }: { children: React.ReactNode; to: string; params: { topic: string } }) =>
    <a href={to.replace('$topic', params.topic)}>{children}</a>,
}))
const api = vi.hoisted(() => ({ getTaggingRules: vi.fn(), getIndexPlan: vi.fn() }))
vi.mock('../../api/ruleEditor', async importOriginal => ({ ...(await importOriginal<object>()), ruleEditorApi: api }))

const preview = (types: (string | null)[], windowTotal: number | null = null): PreviewResponseBody => ({
  stamp: null, matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: false, currentPlanUsable: true,
  conflictCheck: 'all', warnings: [], windowTotal, sampleId: 's', sampledFrom: 'general', sampledAt: null, compare: null, suggestions: [],
  suggestionsTruncated: false, suggestionsCapped: false, typeHits: [],
  messages: types.map((t, i) => ({
    partition: 0, offset: i, timestamp: '2026-12-07T10:00:00Z', entities: {}, matched: {}, fields: {}, skipped: [], conflicts: [],
    indexFailed: false, winners: {}, stored: { messageType: null }, storedIn: null, messageType: t, messageTypeOrdinal: t ? 0 : null,
    fieldIssues: {},
  })),
})

function renderIt(qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })) {
  render(<QueryClientProvider client={qc}><TaggingRulesSummary topic="feed" /></QueryClientProvider>)
  return qc
}

afterEach(() => { cleanup(); vi.clearAllMocks() })

describe('TaggingRulesSummary', () => {
  it('lists the stored rules read-only, in order, with the editor link', async () => {
    api.getTaggingRules.mockResolvedValue({ version: 'v1', items: [
      { topic: 'feed', id: 4, ordinal: 0, messageType: 'order', labelFrom: 'literal', idSource: 'value', idExpression: '$.order' },
      { topic: 'feed', id: 2, ordinal: 1, messageType: null, labelFrom: 'value', idSource: 'header', idExpression: '__TypeId__' },
      { topic: 'feed', id: 9, ordinal: 2, messageType: null, labelFrom: 'firstKey', idSource: 'value', idExpression: null },
    ] })
    renderIt()
    const table = await screen.findByRole('table', { name: 'Tagging rules' })
    const rows = within(table).getAllByRole('row').slice(1).map(r => r.textContent)
    expect(rows).toEqual(['1ordervalue$.order', '2label from valueheader__TypeId__', '3first object keyvalue'])
    expect(screen.queryByRole('button')).toBeNull()
    expect(screen.getByRole('link', { name: 'Edit tagging rules' }).getAttribute('href')).toBe('/topics/feed/tagging')
  })

  it('is a region named by its heading, with column headers', async () => {
    api.getTaggingRules.mockResolvedValue({ version: 'v1', items: [
      { topic: 'feed', id: 4, ordinal: 0, messageType: 'order', labelFrom: 'literal', idSource: 'value', idExpression: '$.order' },
    ] })
    renderIt()
    const table = await screen.findByRole('table', { name: 'Tagging rules' })
    const region = screen.getByRole('region', { name: 'Message tagging rules' })
    const heading = within(region).getByRole('heading', { level: 3, name: 'Message tagging rules' })
    expect(region.getAttribute('aria-labelledby')).toBe(heading.id)
    expect(region.hasAttribute('aria-label')).toBe(false)
    expect(within(table).getAllByRole('columnheader').map(th => [th.textContent, th.getAttribute('scope')])).toEqual([
      ['#', 'col'], ['Label', 'col'], ['Source', 'col'], ['Expression', 'col'],
    ])
  })

  it('says so when there are none, and shows an error when they cannot be read', async () => {
    api.getTaggingRules.mockResolvedValueOnce({ version: 'v0', items: [] })
    renderIt()
    expect(await screen.findByText('No tagging rules yet: messages get no message type.')).toBeTruthy()
    cleanup()
    api.getTaggingRules.mockRejectedValueOnce(new Error('boom'))
    renderIt()
    expect((await screen.findByRole('alert')).textContent).toContain('boom')
  })

  it("shows the editor's last cached preview of this topic, else nothing", async () => {
    api.getTaggingRules.mockResolvedValue({ version: 'v1', items: [] })
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    qc.setQueryData(['index-preview', 'session', 'other', 'tagging', '', 'latest', 0, 'k'], preview(['x']))
    qc.setQueryData(['index-preview', 'session', 'feed', 'entity', 'fixture', 'latest', 0, 'k'], preview(['y']))
    renderIt(qc)
    await screen.findByText(/No tagging rules yet/)
    expect(screen.queryByText(/^Preview/)).toBeNull()
    cleanup()
    qc.setQueryData(['index-preview', 'session', 'feed', 'tagging', '', 'latest', 0, 'k1'], preview(['a', 'b', 'c', null]), { updatedAt: 2000 })
    renderIt(qc)
    expect((await screen.findByText(/^Preview of your last draft \(latest 500\)/)).textContent)
      .toBe('Preview of your last draft (latest 500): 3 types found · 1 messages without a type · open preview')
    cleanup()
    qc.setQueryData(['index-preview', 'session', 'feed', 'tagging', '', 'window', 0, 'k2'], preview(['a'], 900), { updatedAt: 3000 })
    renderIt(qc)
    expect((await screen.findByText(/^Preview/)).textContent).toContain('Preview of your last draft (timeline window): 1 types found')
  })
})

describe('IndexedFieldsSummary', () => {
  const plan = (extra: object = {}) => ({
    enabled: true, stamp: 's', fields: [], entities: [], variantShredding: true, fieldsVersion: 'f1', storedFields: [
      { name: 'status', source: 'value', expression: '$.status', type: 'string' },
      { name: 'price', source: 'value', expression: '$.price', type: 'double' },
      { name: 'origin', source: 'header', expression: 'x-origin', type: 'string' },
    ], ...extra,
  })
  const renderFields = () => render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
    <IndexedFieldsSummary topic="feed" /></QueryClientProvider>)

  it('lists the stored fields read-only with their timeline hint and the editor link', async () => {
    api.getIndexPlan.mockResolvedValue(plan())
    renderFields()
    const table = await screen.findByRole('table', { name: 'Stored indexed fields' })
    expect(screen.getByRole('region', { name: 'Indexed fields' })).toBeTruthy()
    const rows = within(table).getAllByRole('row').slice(1).map(r => Array.from(r.querySelectorAll('td')).map(td => td.textContent))
    expect(rows).toEqual([
      ['status', 'string', 'value', '$.status', 'can stand in for a timeline dimension'],
      ['price', 'double', 'value', '$.price', 'stored for queries, but the timeline will keep decoding this path'],
      ['origin', 'string', 'header', 'x-origin', 'can stand in for a timeline dimension'],
    ])
    expect(screen.queryByRole('button')).toBeNull()
    expect(screen.getByRole('link', { name: 'Edit indexed fields' }).getAttribute('href')).toBe('/topics/feed/index-fields')
  })

  it('says when there are none, and when the index is off', async () => {
    api.getIndexPlan.mockResolvedValue(plan({ enabled: false, storedFields: [] }))
    renderFields()
    expect(await screen.findByText('No indexed fields.')).toBeTruthy()
    expect(screen.getByText('Indexed fields are stored in the config but nothing is written until the metadata index is enabled.')).toBeTruthy()
    expect(screen.getByRole('link', { name: 'Edit indexed fields' })).toBeTruthy()
  })

  it('a plan without fieldsVersion (an older backend) is an error', async () => {
    api.getIndexPlan.mockResolvedValue(plan({ fieldsVersion: undefined }))
    renderFields()
    expect((await screen.findByRole('alert')).textContent).toContain('fieldsVersion')
  })
})
