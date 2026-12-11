// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import type { PreviewMessageResult, PreviewResponseBody } from '../../api/ruleEditor'
import { draftReducer, newDraft, type DraftRule } from '../../lib/ruleDraft'
import type { EditorSearch } from './editorSearch'
import {
  fieldBlocking, fieldRows, fieldStats, fieldVerdict, FieldsCounter, FieldsPreview, timelineHint,
} from './FieldsPreview'
import type { PreviewContext } from './RuleEditor'

const f = (name: string, source: DraftRule['source'], expression: string | null, type: DraftRule['type']): DraftRule =>
  ({ key: `name:${name}`, name, source, expression, type, origin: 'stored' })
let offset = 0
const msg = (fields: Record<string, unknown>, issues: Record<string, string> = {}): PreviewMessageResult => ({
  partition: 0, offset: ++offset, timestamp: '2026-12-07T10:00:00Z', entities: {}, matched: {}, fields, skipped: Object.keys(issues),
  conflicts: [], indexFailed: false, winners: {}, stored: { messageType: null }, storedIn: null, messageType: null, messageTypeOrdinal: null,
  fieldIssues: issues,
})
const resp = (messages: PreviewMessageResult[], warnings: { field: string; reason: string }[] = []): PreviewResponseBody => ({
  stamp: 's', messages, matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true,
  currentPlanUsable: true, conflictCheck: 'all', warnings, windowTotal: null, sampleId: 's-1', sampledFrom: 'general', sampledAt: null,
  compare: null, suggestions: [], suggestionsTruncated: false, suggestionsCapped: false, typeHits: [],
})

beforeEach(() => {
  // jsdom lays nothing out: give the scroll box a height so the virtualizer renders rows
  vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(360)
  vi.spyOn(HTMLElement.prototype, 'offsetWidth', 'get').mockReturnValue(800)
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
})
afterEach(() => { cleanup(); offset = 0; vi.restoreAllMocks(); vi.unstubAllGlobals() })

describe('FieldsPreview model', () => {
  it.each([
    [f('a', 'value', '$.a', 'string'), true],
    [f('a', 'value', '$.a', 'long'), true],
    [f('a', 'value', '$.a', 'boolean'), true],
    [f('a', 'value', '$.a', 'double'), false],
    [f('a', 'value', '$.a', 'timestamp'), false],
    [f('a', 'header', 'x', 'string'), true],
    [f('a', 'header', 'x', 'long'), false],
    [f('a', 'key', null, 'string'), true],
    [f('a', 'key', null, 'boolean'), false],
  ] as const)('timeline hint %#', (rule, substitutes) => {
    expect(timelineHint(rule).startsWith('can stand in')).toBe(substitutes)
  })

  it('per field: presence, skips by reason and sample values', () => {
    const rows = fieldRows(resp([msg({ status: 'LIVE' }), msg({ status: 'OPEN' }), msg({}, { status: 'non_scalar' }), msg({ status: 'LIVE' })]),
      [f('status', 'value', '$.status', 'string')])
    expect(rows[0]).toMatchObject({ key: 'name:status', name: 'status', present: 3, n: 4, skipped: { non_scalar: 1 }, samples: ['"LIVE"', '"OPEN"'] })
  })

  it('reads a draft name trimmed, as the preview request sends it', () => {
    const rows = fieldRows(resp([msg({ status: 1 })]), [f(' status ', 'value', '$.status', 'long')])
    expect(rows[0]).toMatchObject({ name: 'status', present: 1 })
  })

  it('write refusals block their row; renames warn', () => {
    const d = draftReducer(newDraft('v', [f('code', 'value', '$.code', 'long')]), { type: 'edit', key: 'name:code', patch: { name: 'codeV2' } })
    const issues = fieldBlocking(resp([], [{ field: 'fields.codeV2', reason: 'type long conflicts with string on sibling topic x' }]), d)
    expect(issues).toEqual([
      { key: 'name:code', field: 'type', message: 'type long conflicts with string on sibling topic x', severity: 'error' },
      { key: 'name:code', field: 'name', message: "Renaming creates a new field: readers treat 'codeV2' as a new field", severity: 'warning' },
    ])
  })

  it('rename, retype and rename back leaves nothing to block', () => {
    let d = newDraft('v', [f('code', 'value', '$.code', 'long')])
    d = draftReducer(d, { type: 'edit', key: 'name:code', patch: { name: 'codeV2' } })
    d = draftReducer(d, { type: 'edit', key: 'name:code', patch: { type: 'double' } })
    d = draftReducer(d, { type: 'edit', key: 'name:code', patch: { name: 'code', type: 'double' } })
    expect(d.rules[0].type).toBe('long')
    expect(fieldBlocking(resp([]), d)).toEqual([])
  })

  it('a refusal finds its row case-insensitively (the backend compares names so); other warnings are not rows', () => {
    const d = newDraft('v', [f('sportId', 'value', '$.s', 'long')])
    const issues = fieldBlocking(resp([], [{ field: 'fields.sportid', reason: 'was declared string' }, { field: 'entities', reason: 'mode' }]), d)
    expect(issues).toEqual([{ key: 'name:sportId', field: 'type', message: 'was declared string', severity: 'error' }])
    expect(fieldBlocking(null, d)).toEqual([])
  })

  it('the verdict lists values and skips', () => {
    expect(fieldVerdict(msg({ status: 'LIVE' }, { code: 'invalid' }))).toEqual(['status = "LIVE"', 'code skipped: invalid'])
  })

  it('a failed index build is part of the verdict', () => {
    expect(fieldVerdict({ ...msg({}), indexFailed: true })).toEqual(['building the metadata failed; ingest would record this message without metadata'])
  })

  it('row stats: presence and skips per field, nothing without a preview', () => {
    const d = newDraft('v', [f('status', 'value', '$.status', 'string'), f('code', 'value', '$.code', 'long')])
    const { stats } = fieldStats(resp([msg({ status: 'A' }, { code: 'coerced' }), msg({ status: 'B' })]), d)
    expect(stats.get('name:status')).toBe('in 2 of 2 messages')
    expect(stats.get('name:code')).toBe('in 0 of 2 messages · skipped 1 (coerced 1)')
    expect(fieldStats(null, d).stats.size).toBe(0)
  })
})

describe('FieldsCounter', () => {
  it.each([
    [{ fields: 7, maxFields: 16, maxMembers: 32, entityTypes: 2 }, '7 of 16 fields · 9 of 32 members (2 entity types count one each)', null],
    [{ fields: 1, maxFields: 16, maxMembers: 32, entityTypes: 1 }, '1 of 16 fields · 2 of 32 members (1 entity type counts one)', null],
    [{ fields: 3, maxFields: 16, maxMembers: 32, entityTypes: 0 }, '3 of 16 fields · 3 of 32 members', null],
    [{ fields: 3, maxFields: 16, maxMembers: null, entityTypes: 2 }, '3 of 16 fields', null],
    [{ fields: 31, maxFields: 40, maxMembers: 32, entityTypes: 2 }, '31 of 40 fields · 33 of 32 members (2 entity types count one each)',
      'Over the cap: remove 1 field to save'],
    [{ fields: 18, maxFields: 16, maxMembers: null, entityTypes: 0 }, '18 of 16 fields', 'Over the cap: remove 2 fields to save'],
  ])('%o', (p, text, over) => {
    const { container } = render(<FieldsCounter {...p} />)
    expect(screen.queryByRole('status')).toBeNull()
    expect(container.querySelector('[data-testid="fields-counter"]')!.textContent).toBe(text)
    const alert = container.querySelector('[aria-live="polite"]')
    expect(alert?.textContent || null).toBe(over)
  })
})

describe('FieldsPreview', () => {
  const search: EditorSearch = { view: 'hits', data: 'latest', sel: null, show: 'all' }
  function ctx(preview: PreviewResponseBody | null, rules: DraftRule[], extra: Partial<PreviewContext> = {}): PreviewContext {
    const draft = newDraft('v', rules)
    return {
      preview, stale: false, draft, labels: rules.map(r => r.name ?? ''), search, onSearch: vi.fn(), selectedKey: null, onSelect: vi.fn(),
      mode: { data: 'latest' }, requested: 500, onOpen: vi.fn(), messageCard: () => null, messagesTabs: t => t, lanesView: null, ...extra,
    }
  }

  it('waits for the first preview', () => {
    render(<FieldsPreview ctx={ctx(null, [])} />)
    expect(screen.getByText('Loading the preview…')).toBeTruthy()
  })

  it('shows one row per draft field and the messages, filterable to the ones missing a field', () => {
    const c = ctx(resp([msg({ status: 'LIVE', code: 3 }), msg({ status: 'OPEN' }, { code: 'coerced' })]),
      [f('status', 'value', '$.status', 'string'), f('code', 'value', '$.code', 'double')])
    render(<FieldsPreview ctx={c} />)
    const table = screen.getByRole('table', { name: 'Indexed fields in the preview' })
    const rows = within(table).getAllByRole('row').slice(1).map(r => Array.from(r.querySelectorAll('td')).map(td => td.textContent))
    expect(rows).toEqual([
      ['status', 'string', '100 % (2 of 2)', '0', '"LIVE", "OPEN"', 'can stand in for a timeline dimension'],
      ['code', 'double', '50 % (1 of 2)', 'coerced 1', '3', 'stored for queries, but the timeline will keep decoding this path'],
    ])
    expect(screen.getByRole('table', { name: 'Previewed messages' })).toBeTruthy()
    fireEvent.change(screen.getByRole('combobox', { name: 'Show' }), { target: { value: 'misses' } })
    expect(c.onSearch).toHaveBeenCalledWith({ show: 'misses' })
  })

  it('the misses filter keeps messages missing, skipping or coercing a field', () => {
    const c = ctx(resp([msg({ status: 'LIVE' }), msg({}, { status: 'invalid' }), msg({}), msg({ status: '1' }, { status: 'coerced' })]),
      [f('status', 'value', '$.status', 'string')], { search: { ...search, show: 'misses' } })
    render(<FieldsPreview ctx={c} />)
    expect(screen.getByText('3 of 4 messages')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Select message 0:2' }))
    expect(c.onOpen).toHaveBeenCalledWith('0:2')
  })
})
