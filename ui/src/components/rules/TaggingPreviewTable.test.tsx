// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import type { PreviewMessageResult, PreviewResponseBody } from '../../api/ruleEditor'
import { newDraft } from '../../lib/ruleDraft'
import type { EditorSearch } from './editorSearch'
import type { PreviewContext } from './RuleEditor'
import { effectiveShow, TaggingPreview } from './TaggingPreview'

const msg = (offset: number, stored: string | null, draft: string | null, extra: Partial<PreviewMessageResult> = {}): PreviewMessageResult => ({
  partition: 0, offset, timestamp: new Date(Date.parse('2026-12-07T10:00:00Z') + offset * 1000).toISOString(), entities: {}, matched: {},
  fields: {}, skipped: [], conflicts: [], indexFailed: false, winners: {}, stored: { messageType: stored, entities: null }, storedIn: null,
  messageType: draft, messageTypeOrdinal: draft ? 0 : null, fieldIssues: {}, ...extra,
})
const resp = (messages: PreviewMessageResult[], extra: Partial<PreviewResponseBody> = {}): PreviewResponseBody => ({
  stamp: null, messages, matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: false,
  currentPlanUsable: true, conflictCheck: 'all', warnings: [], windowTotal: 5000, sampleId: null, sampledFrom: 'general', sampledAt: null,
  compare: null, suggestions: [], suggestionsTruncated: false, suggestionsCapped: false, typeHits: [], ...extra,
})

function ctxOf(preview: PreviewResponseBody, search: Partial<EditorSearch> = {}, onSearch = vi.fn(), onSelect = vi.fn(), onOpen = vi.fn()): PreviewContext {
  return {
    preview, stale: false, draft: newDraft('v', []), labels: [], search: { view: 'hits', data: 'window', sel: null, show: 'all', ...search },
    onSearch, selectedKey: '0:3', onSelect, mode: { data: 'window', from: 0, to: 1 }, requested: 2000, onOpen, messageCard: () => null, messagesTabs: t => t, lanesView: null,
  }
}

const wrap = (ui: ReactNode) => render(<QueryClientProvider client={new QueryClient()}>{ui}</QueryClientProvider>)

beforeEach(() => {
  // jsdom lays nothing out: give the scroll box a height so the virtualizer renders rows
  vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(360)
  vi.spyOn(HTMLElement.prototype, 'offsetWidth', 'get').mockReturnValue(800)
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null)
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals() })

describe('TaggingPreview messages table', () => {
  it('renders a bounded window of virtual rows out of 2000, with the P1 table semantics', () => {
    const onOpen = vi.fn()
    const many = resp(Array.from({ length: 2000 }, (_, i) => msg(i, 'a', i % 2 ? 'a' : 'b')))
    wrap(<TaggingPreview ctx={ctxOf(many, {}, vi.fn(), vi.fn(), onOpen)} topic="feed" />)
    const table = screen.getByRole('table', { name: 'Previewed messages' })
    expect(table.getAttribute('aria-rowcount')).toBe('2001')
    expect(within(table).getAllByRole('columnheader').map(h => [h.textContent, h.getAttribute('scope')])).toEqual([
      ['Time', 'col'], ['Partition:offset', 'col'], ['Stored type', 'col'], ['Draft type', 'col'], ['Marker', 'col'],
    ])
    const rows = within(table).getAllByRole('row').slice(1).filter(r => r.getAttribute('aria-hidden') !== 'true')
    expect(rows.length).toBeGreaterThan(0)
    expect(rows.length).toBeLessThan(60)
    expect(rows[0].getAttribute('aria-rowindex')).toBe('2')
    expect(within(table).getByRole('button', { name: 'Select message 0:3' }).getAttribute('aria-pressed')).toBe('true')
    fireEvent.click(within(table).getByRole('button', { name: 'Select message 0:4' }))
    expect(onOpen).toHaveBeenLastCalledWith('0:4')
    expect(screen.getByText('2,000 messages')).toBeTruthy()
  })

  it('show=changed with nothing compared: the select and the table both fall back to all', () => {
    const onSearch = vi.fn()
    const e = resp([msg(1, 'm', 'x', { storedIn: 'fixture' }), msg(2, null, null, { storedIn: 'fixture' })], { sampledFrom: 'entity' })
    wrap(<TaggingPreview ctx={ctxOf(e, { show: 'changed' }, onSearch)} topic="feed" />)
    const select = screen.getByLabelText('Show') as HTMLSelectElement
    expect(select.value).toBe('all')
    expect((screen.getByRole('option', { name: 'changed from stored' }) as HTMLOptionElement).disabled).toBe(true)
    expect(screen.getByText('2 messages')).toBeTruthy()
    fireEvent.change(select, { target: { value: 'misses' } })
    expect(onSearch).toHaveBeenCalledWith({ show: 'misses' })
  })

  it('show=changed with compared rows filters to the changed ones', () => {
    wrap(<TaggingPreview ctx={ctxOf(resp([msg(1, 'a', 'a'), msg(2, 'a', 'b')]), { show: 'changed' })} topic="feed" />)
    expect((screen.getByLabelText('Show') as HTMLSelectElement).value).toBe('changed')
    expect(screen.getByText('1 of 2 messages')).toBeTruthy()
  })

  it.each([
    ['all', true, 'all'], ['misses', false, 'misses'], ['conflicts', true, 'all'], ['changed', true, 'changed'], ['changed', false, 'all'],
  ] as const)('effectiveShow(%s, compared=%s) = %s', (show, compared, expected) => {
    expect(effectiveShow(show, compared)).toBe(expected)
  })
})
