// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { ruleEditorApi, type PreviewSuggestion } from '../../api/ruleEditor'
import { entityLanes, hitsLanes, matcherLabel, type MessageView } from '../../lib/previewModel'
import { CoverageTable } from './CoverageTable'
import { cardLeft, entityLaneCaption, hitsLaneCaption, MarkShapeKey, PreviewLanes, sampleView, storedElsewhere } from './PreviewLanes'
import { filterViews, PreviewMessagesTable } from './PreviewMessagesTable'
import { JsonValue } from './JsonValue'
import { SelectedMessagePanel } from './SelectedMessagePanel'
import { dismissedKey, SuggestionsPanel } from './SuggestionsPanel'

const wrap = (ui: ReactNode) => render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>{ui}</QueryClientProvider>)

const view = (offset: number, extra: Partial<MessageView> = {}): MessageView => ({
  key: `0:${offset}`, messageType: 'marketSet', draftId: '1', winner: 0, conflicts: [], storedIds: null, changed: null,
  result: {
    partition: 0, offset, timestamp: `2026-12-07T10:00:0${offset % 10}Z`, entities: {}, matched: {}, fields: {}, skipped: [], conflicts: [],
    indexFailed: false, winners: {}, stored: null, storedIn: null, messageType: null, messageTypeOrdinal: null, fieldIssues: {},
  },
  ...extra,
})

beforeEach(() => {
  localStorage.clear()
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

describe('SelectedMessagePanel', () => {
  const supplied = {
    key: 'order-1', value: '{"coverage":{"fixtureId":"14782025","live":true},"order id":"o","a":{"b":{"c":{"d":{"e":{"f":{"g":1}}}}}}}',
    headers: [{ key: 'x-fixture-id', value: '9' }, { key: 'bad key!', value: '1' }],
  }

  it('offers every scalar line, header and the key as a matcher', () => {
    const onPick = vi.fn()
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null} supplied={supplied}
      verdict={[]} pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={onPick} readOnly={false} />)
    fireEvent.click(screen.getByRole('button', { name: 'Use as matcher: $.coverage.fixtureId' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: null, source: 'value', expression: '$.coverage.fixtureId' })
    expect(screen.getByRole('button', { name: "Use as matcher: $['order id']" })).toBeTruthy()
    expect(screen.getByRole('button', { name: 'Use as matcher: $.a.b.c.d.e.f.g' })).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Use header x-fixture-id' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: null, source: 'header', expression: 'x-fixture-id' })
    fireEvent.click(screen.getByRole('button', { name: 'Use the key' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: null, source: 'key', expression: null })
  })

  it('for indexed fields: only allowlisted paths of at most 6 steps, with a proposed name and type', () => {
    const onPick = vi.fn()
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null} supplied={supplied}
      verdict={[]} pick={{ mode: 'field', noun: 'field', takenNames: ['fixtureId'] }} onPick={onPick} readOnly={false} />)
    fireEvent.click(screen.getByRole('button', { name: 'Use as field: $.coverage.live' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: 'live', source: 'value', expression: '$.coverage.live', type: 'boolean' })
    fireEvent.click(screen.getByRole('button', { name: 'Use as field: $.coverage.fixtureId' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: 'fixtureId2', source: 'value', expression: '$.coverage.fixtureId', type: 'string' })
    expect(screen.queryByRole('button', { name: /order id/ })).toBeNull()
    expect(screen.queryByRole('button', { name: /\$\.a\.b\.c\.d\.e\.f\.g/ })).toBeNull()
    expect(screen.queryByRole('button', { name: 'Use header bad key!' })).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Use header x-fixture-id' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: 'xFixtureId', source: 'header', expression: 'x-fixture-id', type: 'string' })
    fireEvent.click(screen.getByRole('button', { name: 'Use the key' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: 'key', source: 'key', expression: null, type: 'string' })
  })

  it('a value that is not JSON offers key and header picks only', () => {
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null}
      supplied={{ key: null, value: 'plain text', headers: [] }} verdict={['no fixture id']}
      pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={() => {}} readOnly={false} />)
    expect(screen.getByText('value-source rules need a JSON value')).toBeTruthy()
    expect(screen.getByText('no fixture id')).toBeTruthy()
    expect(screen.getByText('plain text')).toBeTruthy()
    expect(screen.queryByRole('button', { name: /Use as matcher/ })).toBeNull()
    expect(screen.getByRole('button', { name: 'Use the key' })).toBeTruthy()
  })

  it('read-only offers no picks', () => {
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null} supplied={supplied}
      verdict={[]} pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={() => {}} readOnly />)
    expect(screen.queryAllByRole('button', { name: /^Use / })).toHaveLength(0)
  })

  it('a sampled message is fetched by position, from the entity type that holds it', async () => {
    const record = vi.spyOn(ruleEditorApi, 'record').mockResolvedValue({ value: '{"id":"7"}', headers: [] })
    const v = view(3, { result: { ...view(3).result, storedIn: 'fixture' } })
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={v} supplied={null}
      verdict={['fixture 7 by #1']} pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={() => {}} readOnly={false} />)
    expect(await screen.findByRole('button', { name: 'Use as matcher: $.id' })).toBeTruthy()
    expect(record).toHaveBeenCalledWith('feed', { kind: 'entityType', type: 'fixture' },
      { partition: 0, offset: 3, timestamp: v.result.timestamp }, expect.anything())
    expect(screen.getByText(/Partition 0 · offset 3/)).toBeTruthy()
  })

  it('a sampled message that is gone (404) says so', async () => {
    vi.spyOn(ruleEditorApi, 'record').mockResolvedValue(null)
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={view(4)} supplied={null}
      verdict={[]} pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={() => {}} readOnly={false} />)
    expect(await screen.findByText('message no longer stored')).toBeTruthy()
  })

  it('a failed fetch says so', async () => {
    vi.spyOn(ruleEditorApi, 'record').mockRejectedValue(new Error('boom'))
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={view(5)} supplied={null}
      verdict={[]} pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={() => {}} readOnly={false} />)
    expect(await screen.findByText('Could not load the message: boom')).toBeTruthy()
  })

  it('the "+N more" fold is a toggle, and items past the limit can be expanded and picked', () => {
    const onPick = vi.fn()
    const value = JSON.stringify({ ids: Array.from({ length: 52 }, (_, i) => i) })
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null}
      supplied={{ key: null, value, headers: [] }} verdict={[]}
      pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={onPick} readOnly={false} />)
    expect(screen.queryByRole('button', { name: 'Use as matcher: $.ids[51]' })).toBeNull()
    const more = screen.getByRole('button', { name: '+2 more' })
    expect(more.getAttribute('aria-expanded')).toBe('false')
    fireEvent.click(more)
    expect(screen.getByRole('button', { name: 'show fewer' }).getAttribute('aria-expanded')).toBe('true')
    fireEvent.click(screen.getByRole('button', { name: 'Use as matcher: $.ids[51]' }))
    expect(onPick).toHaveBeenCalledWith({ name: null, source: 'value', expression: '$.ids[51]' })
  })

  it('in field mode a header pick proposes the type from the header value', () => {
    const onPick = vi.fn()
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null}
      supplied={{ key: null, value: '{}', headers: [{ key: 'x-count', value: '42' }, { key: 'x-at', value: '2026-12-07T10:00:00Z' }] }}
      verdict={[]} pick={{ mode: 'field', noun: 'field', takenNames: [] }} onPick={onPick} readOnly={false} />)
    fireEvent.click(screen.getByRole('button', { name: 'Use header x-at' }))
    expect(onPick).toHaveBeenLastCalledWith(expect.objectContaining({ source: 'header', expression: 'x-at', type: 'timestamp' }))
    fireEvent.click(screen.getByRole('button', { name: 'Use header x-count' }))
    expect(onPick).toHaveBeenLastCalledWith(expect.objectContaining({ source: 'header', expression: 'x-count', type: 'string' }))
  })

  it('explains the missing field picks once, in text a screen reader reads', () => {
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null}
      supplied={{ key: null, value: '{"order id":"o"}', headers: [] }} verdict={[]}
      pick={{ mode: 'field', noun: 'field', takenNames: [] }} onPick={() => {}} readOnly={false} />)
    expect(screen.getByText(/outside the indexed-field path subset/).closest('[aria-hidden="true"]')).toBeNull()
  })

  it('changing the selected view aborts the in-flight record request', async () => {
    const signals: AbortSignal[] = []
    vi.spyOn(ruleEditorApi, 'record').mockImplementation((_t, _s, _p, signal) => {
      signals.push(signal as AbortSignal)
      return new Promise(() => {})
    })
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const el = (v: MessageView) => (
      <QueryClientProvider client={client}>
        <SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={v} supplied={null} verdict={[]}
          pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={() => {}} readOnly={false} />
      </QueryClientProvider>
    )
    const { rerender } = render(el(view(1)))
    await waitFor(() => expect(signals).toHaveLength(1))
    rerender(el(view(2)))
    await waitFor(() => expect(signals).toHaveLength(2))
    expect(signals[0].aborted).toBe(true)
    expect(signals[1].aborted).toBe(false)
  })

  it('nothing selected', () => {
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null} supplied={null}
      verdict={[]} pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={() => {}} readOnly={false} />)
    expect(screen.getByText('Select a message to see it here.')).toBeTruthy()
  })
})

describe('matcherLabel', () => {
  it('numbers from 1 and appends a non-blank name', () => {
    expect(matcherLabel(['marketSet', '', ' '], 0)).toBe('#1 · marketSet')
    expect(matcherLabel(['marketSet', '', ' '], 1)).toBe('#2')
    expect(matcherLabel(['marketSet', '', ' '], 2)).toBe('#3')
    expect(matcherLabel([], 4)).toBe('#5')
  })
})

describe('SuggestionsPanel', () => {
  const s: PreviewSuggestion = { source: 'value', expression: '$.coverage.fixtureId', group: 'coverage', groupSize: 23, present: 23,
    distinct: 9, agreesWith: { ordinal: 0, agreeing: 40, compared: 40 }, nameHint: true, labelFrom: null, purity: null, entropy: null }

  it('renders, accepts, edits and dismisses (remembered per topic and type)', () => {
    const onAccept = vi.fn()
    const onEdit = vi.fn()
    wrap(<SuggestionsPanel topic="feed" scope="fixture" suggestions={[s]} truncated={false} onAccept={onAccept} onEdit={onEdit} />)
    expect(screen.getByText('value · in 23 of 23 coverage messages · 9 distinct ids · agrees with matcher 1')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Accept $.coverage.fixtureId' }))
    expect(onAccept).toHaveBeenCalledWith(s)
    fireEvent.click(screen.getByRole('button', { name: 'Edit $.coverage.fixtureId' }))
    expect(onEdit).toHaveBeenCalledWith(s)
    fireEvent.click(screen.getByRole('button', { name: 'Dismiss $.coverage.fixtureId' }))
    expect(screen.queryByText('$.coverage.fixtureId')).toBeNull()
    cleanup()
    wrap(<SuggestionsPanel topic="feed" scope="fixture" suggestions={[s]} truncated={false} onAccept={onAccept} onEdit={onEdit} />)
    expect(screen.queryByText('$.coverage.fixtureId')).toBeNull()
    cleanup()
    wrap(<SuggestionsPanel topic="feed" scope="order" suggestions={[s]} truncated={false} onAccept={onAccept} onEdit={onEdit} />)
    expect(screen.getByText('$.coverage.fixtureId')).toBeTruthy()
    expect(JSON.parse(localStorage.getItem(dismissedKey('feed', 'fixture'))!)).toHaveLength(1)
  })

  it('names the key and omits agreement when there is none', () => {
    const key: PreviewSuggestion = { ...s, source: 'key', expression: null, agreesWith: null, group: '(no type)', groupSize: 5, present: 5, distinct: 1 }
    wrap(<SuggestionsPanel topic="feed" scope="fixture" suggestions={[key]} truncated={false} onAccept={() => {}} onEdit={() => {}} />)
    expect(screen.getByText('the key')).toBeTruthy()
    expect(screen.getByText('key · in 5 of 5 (no type) messages · 1 distinct id')).toBeTruthy()
    expect(screen.getByRole('button', { name: 'Accept the key' })).toBeTruthy()
  })

  it.each([
    [true, false, 'Suggestions skipped: the preview used most of its 10 s budget.'],
    [false, true, "Some fields weren't examined, so a suggestion may be missing."],
  ])('truncated=%s capped=%s', (truncated, capped, text) => {
    wrap(<SuggestionsPanel topic="feed" scope="fixture" suggestions={[]} truncated={truncated} capped={capped} onAccept={() => {}} onEdit={() => {}} />)
    expect(screen.getByText(text)).toBeTruthy()
  })

  it.each([
    ['a firstKey discriminator, by purity', { source: 'value', expression: null, labelFrom: 'firstKey', purity: 0.976, entropy: null },
      'first object key', 'value · in 480 of 500 messages · 4 distinct values · purity 97.6 %'],
    ['a value discriminator, by entropy', { source: 'header', expression: '__TypeId__', labelFrom: 'value', purity: null, entropy: 0.82 },
      '__TypeId__', 'header · in 480 of 500 messages · 4 distinct values · entropy 0.82'],
  ] as const)('%s', (_n, d, name, text) => {
    const disc: PreviewSuggestion = { ...s, ...d, group: '(all)', groupSize: 500, present: 480, distinct: 4, agreesWith: null, nameHint: false }
    const onAccept = vi.fn()
    wrap(<SuggestionsPanel topic="feed" scope="tagging" suggestions={[disc]} truncated={false} onAccept={onAccept} onEdit={() => {}} />)
    expect(screen.getByText(name)).toBeTruthy()
    expect(screen.getByText(text)).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: `Accept ${name}` }))
    expect(onAccept).toHaveBeenCalledWith(disc)
  })

  it('a firstKey and a key suggestion are told apart and dismissed separately', () => {
    const base = { ...s, group: '(all)', groupSize: 5, present: 5, distinct: 2, agreesWith: null, nameHint: false, purity: null, entropy: 1 }
    const firstKey: PreviewSuggestion = { ...base, source: 'value', expression: null, labelFrom: 'firstKey' }
    const key: PreviewSuggestion = { ...base, source: 'key', expression: null, labelFrom: 'value' }
    wrap(<SuggestionsPanel topic="feed" scope="tagging-dismiss" suggestions={[firstKey, key]} truncated={false} onAccept={() => {}} onEdit={() => {}} />)
    fireEvent.click(screen.getByRole('button', { name: 'Dismiss first object key' }))
    expect(screen.getByText('the key')).toBeTruthy()
    expect(screen.queryByText('first object key')).toBeNull()
  })

  it('empty', () => {
    wrap(<SuggestionsPanel topic="feed" scope="fixture" suggestions={[]} truncated={false} onAccept={() => {}} onEdit={() => {}} />)
    expect(screen.getByText('No suggestions for this sample.')).toBeTruthy()
  })

  it('read-only: only Dismiss', () => {
    wrap(<SuggestionsPanel topic="feed" scope="fixture" suggestions={[s]} truncated={false} readOnly onAccept={() => {}} onEdit={() => {}} />)
    expect((screen.getByRole('button', { name: 'Accept $.coverage.fixtureId' }) as HTMLButtonElement).disabled).toBe(true)
    expect((screen.getByRole('button', { name: 'Edit $.coverage.fixtureId' }) as HTMLButtonElement).disabled).toBe(true)
    expect((screen.getByRole('button', { name: 'Dismiss $.coverage.fixtureId' }) as HTMLButtonElement).disabled).toBe(false)
  })
})

describe('CoverageTable and the messages filter', () => {
  it('a row filters the messages table to its type; a second click clears it', () => {
    const onSelect = vi.fn()
    const rows = [{ messageType: 'coverage', messages: 23, caughtBy: [{ label: '#1 · marketSet', count: 3 }], uncovered: 20,
      conflicts: [{ count: 2, later: '#3', winner: '#1' }] }]
    const { rerender } = render(<CoverageTable rows={rows} selected={null} onSelect={onSelect} />)
    expect(screen.getAllByRole('columnheader').map(h => h.textContent)).toEqual(['Message type', 'Messages', 'Caught by', 'Uncovered', 'Conflicts'])
    expect(screen.getByText('#1 · marketSet · 3')).toBeTruthy()
    expect(screen.getByText('2 (#3 gives another id)')).toBeTruthy()
    const button = screen.getByRole('button', { name: 'Show the coverage messages' })
    expect(button.getAttribute('aria-pressed')).toBe('false')
    fireEvent.click(button)
    expect(onSelect).toHaveBeenLastCalledWith('coverage')
    rerender(<CoverageTable rows={rows} selected="coverage" onSelect={onSelect} />)
    expect(screen.getByRole('button', { name: 'Show the coverage messages' }).getAttribute('aria-pressed')).toBe('true')
    fireEvent.click(screen.getByRole('button', { name: 'Show the coverage messages' }))
    expect(onSelect).toHaveBeenLastCalledWith(null)
  })

  it.each([
    ['all', null, [1, 2, 3, 4]],
    ['misses', null, [2]],
    ['conflicts', null, [3]],
    ['changed', null, [4]],
    ['all', 'coverage', [2]],
    ['all', '(none)', [5]],
  ] as const)('show=%s type=%s', (show, type, offsets) => {
    const views = [view(1), view(2, { winner: null, draftId: null, messageType: 'coverage' }),
      view(3, { conflicts: [{ later: 1, winner: 0, laterId: '9', winnerId: '1' }] }), view(4, { changed: 'changed' })]
    const all = type === '(none)' ? [...views, view(5, { messageType: null })] : views
    expect(filterViews(all, show, type).map(v => v.result.offset)).toEqual(type === '(none)' ? [5] : offsets)
  })
})

describe('PreviewMessagesTable', () => {
  // jsdom lays nothing out: give the scroll box a height so the virtualizer renders rows
  beforeEach(() => {
    vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(360)
    vi.spyOn(HTMLElement.prototype, 'offsetWidth', 'get').mockReturnValue(800)
  })

  const views = [
    view(1, { storedIds: ['1'] }),
    view(2, { winner: null, draftId: null, messageType: 'coverage', storedIds: ['5'], changed: 'lost' }),
    view(3, { winner: 1, conflicts: [{ later: 2, winner: 1, laterId: '9', winnerId: '1' }], storedIds: [] , changed: 'gained' }),
  ]

  it('one row per message, with the deciding matcher, stored ids and markers; Enter or a click selects', () => {
    const onSelect = vi.fn()
    render(<PreviewMessagesTable views={views} labels={['marketSet', '']} show="all" messageType={null} selectedKey="0:2" onSelect={onSelect}
      compareNote={null} />)
    const table = screen.getByRole('table', { name: 'Previewed messages' })
    expect(within(table).getAllByRole('columnheader').map(h => h.textContent)).toEqual(
      ['Time', 'Partition:offset', 'Message type', 'Draft id', 'Deciding matcher', 'Stored id(s)', 'Marker'])
    const rows = within(table).getAllByRole('row').slice(1)
    expect(rows.map(r => within(r).getAllByRole('cell').map(c => c.textContent))).toEqual([
      ['10:00:01.000', '0:1', 'marketSet', '1', '#1 · marketSet', '1', ''],
      ['10:00:02.000', '0:2', 'coverage', '—', '—', '5', 'miss · lost'],
      ['10:00:03.000', '0:3', 'marketSet', '1', '#2', 'none', 'conflict · gained'],
    ])
    expect(screen.getByRole('button', { name: 'Select message 0:2' }).getAttribute('aria-pressed')).toBe('true')
    fireEvent.click(screen.getByRole('button', { name: 'Select message 0:3' }))
    expect(onSelect).toHaveBeenLastCalledWith('0:3')
    fireEvent.click(rows[0])
    expect(onSelect).toHaveBeenLastCalledWith('0:1')
    expect(screen.getByText('3 messages')).toBeTruthy()
  })

  it('stored ids that were not compared: the caller says why, never 0 changed', () => {
    render(<PreviewMessagesTable views={[view(1)]} labels={[]} show="all" messageType={null} selectedKey={null} onSelect={() => {}}
      compareNote="stored ids not compared — the window is too large" />)
    expect(screen.getByText('stored ids not compared — the window is too large')).toBeTruthy()
    expect(within(screen.getAllByRole('row')[1]).getAllByRole('cell')[5].textContent).toBe('—')
  })

  it('the filters: show and the message type chip', () => {
    const onShow = vi.fn()
    const onType = vi.fn()
    render(<PreviewMessagesTable views={views} labels={[]} show="misses" messageType="coverage" selectedKey={null} onSelect={() => {}}
      compareNote={null} onShow={onShow} onMessageType={onType} />)
    expect(screen.getByText('1 of 3 messages')).toBeTruthy()
    fireEvent.change(screen.getByLabelText('Show'), { target: { value: 'conflicts' } })
    expect(onShow).toHaveBeenCalledWith('conflicts')
    fireEvent.click(screen.getByRole('button', { name: 'Clear the coverage filter' }))
    expect(onType).toHaveBeenCalledWith(null)
  })

  it("'changed' can't be chosen when nothing was compared", () => {
    render(<PreviewMessagesTable views={[view(1)]} labels={[]} show="all" messageType={null} selectedKey={null} onSelect={() => {}}
      compareNote="stored ids not compared — the lookup failed" onShow={() => {}} />)
    expect((screen.getByRole('option', { name: 'changed from stored' }) as HTMLOptionElement).disabled).toBe(true)
  })
})

describe('PreviewLanes', () => {
  const views = [
    view(1, { storedIds: ['1'] }), view(2, { storedIds: ['8'], changed: 'changed' }),
    view(3, { winner: null, draftId: null, messageType: 'coverage', storedIds: ['5'], changed: 'lost' }),
    view(4, { conflicts: [{ later: 1, winner: 0, laterId: '9', winnerId: '1' }] }),
  ]

  it('sampleView spans the sample with a margin; an empty sample gets the last minute', () => {
    const lanes = hitsLanes('feed', views, ['marketSet'])
    const v = sampleView(lanes)
    expect(v.t0).toBe(Date.parse('2026-12-07T10:00:01Z') - 1000)
    expect(v.t1).toBe(Date.parse('2026-12-07T10:00:04Z') + 1000)
    const empty = sampleView([])
    expect(empty.t1 - empty.t0).toBe(60_000)
  })

  it('captions: hits per message type, and per entity the messages that had another id stored', () => {
    const [market, coverage] = hitsLanes('feed', views, ['marketSet'])
    expect(hitsLaneCaption(market)).toBe('marketSet · 3 matched · 1 conflict')
    expect(hitsLaneCaption(coverage)).toBe('coverage · 0 matched · 1 uncovered')
    const lanes = entityLanes('feed', views, ['marketSet'], 'fixture')
    expect(storedElsewhere(lanes[0], views)).toBe(1)
    expect(entityLaneCaption(lanes[0], views, true)).toBe('1 · 3 messages · 1 message had another id stored')
    expect(entityLaneCaption(lanes[0], views, false)).toBe('1 · 3 messages')
    expect(entityLaneCaption(lanes[1], views, true)).toBe('No fixture id · 1 message')
  })

  it('renders the gutter with captions over an aria-hidden canvas; lanes hide locally', () => {
    vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null)
    vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockReturnValue(
      { x: 0, y: 0, left: 0, top: 0, width: 800, height: 300, right: 800, bottom: 300, toJSON: () => ({}) } as DOMRect)
    const lanes = hitsLanes('feed', views, ['marketSet'])
    wrap(<PreviewLanes topic="feed" lanes={lanes} caption={hitsLaneCaption} selectedKey={null} onSelect={() => {}}
      markOf={() => null} marks={{ plain: "id found", hollow: "no id" }} legendLabel="deciding matcher" ariaLabel="Hits and misses" />)
    const region = screen.getByRole('region', { name: 'Hits and misses' })
    expect(within(region).getByTestId('stream-lane-marketSet').getAttribute('aria-label')).toBe('marketSet · 3 matched · 1 conflict')
    expect(screen.getByTestId('stream-canvas').closest('[aria-hidden="true"]')).toBeTruthy()
    expect(screen.getByRole('group', { name: 'Colour legend: deciding matcher' })).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: /^Hide coverage/ }))
    expect(screen.queryByTestId('stream-lane-coverage')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Show 1 hidden lane' }))
    return waitFor(() => expect(screen.getByTestId('stream-lane-coverage')).toBeTruthy())
  })
})

describe('lane mark card and key', () => {
  it.each([
    [100, 1000, 112],
    [0, 1000, 12],
    [900, 1000, 560], // kept inside the lanes: 1000 - 440
    [100, 300, 0], // narrower than the card: flush left
  ])('cardLeft(%i, width %i) = %i', (x, width, left) => {
    expect(cardLeft(x, width)).toBe(left)
  })

  it.each([
    [{ plain: 'fixture id found', hollow: 'no fixture id', outline: 'matchers disagree on the id' }, ['fixture id found', 'no fixture id', 'matchers disagree on the id']],
    [{ plain: 'type found', hollow: 'no type' }, ['type found', 'no type']],
  ])('names each mark shape: %j', (marks, texts) => {
    render(<MarkShapeKey marks={marks} />)
    const key = screen.getByLabelText('Mark shapes')
    expect([...key.querySelectorAll('span')].map(s => s.textContent)).toEqual(texts)
  })
})

describe('JsonValue folding', () => {
  const raw = '{"coverage":{"fixtureId":"14782025","live":true},"list":[1,2]}'
  it('collapses and expands one node, and all of them', () => {
    render(<JsonValue raw={raw} />)
    const value = screen.getByRole('group', { name: 'Value' })
    expect(value.textContent).toContain('"fixtureId"')
    fireEvent.click(screen.getByRole('button', { name: 'Collapse "coverage"' }))
    expect(value.textContent).not.toContain('"fixtureId"')
    expect(value.textContent).toContain('{…}  2 keys')
    expect(screen.getByRole('button', { name: 'Expand "coverage"' }).getAttribute('aria-expanded')).toBe('false')
    fireEvent.click(screen.getByRole('button', { name: 'Expand "coverage"' }))
    expect(value.textContent).toContain('"fixtureId"')
    fireEvent.click(screen.getByRole('button', { name: 'Collapse all' }))
    expect(value.textContent).toContain('[…]  2 items')
    expect(value.textContent).not.toContain('"fixtureId"')
    fireEvent.click(screen.getByRole('button', { name: 'Expand all' }))
    expect(value.textContent).toContain('"fixtureId"')
  })

  it('shows a non-JSON value as text, with no fold controls', () => {
    render(<JsonValue raw="plain text" textNote={<div>not JSON</div>} />)
    expect(screen.getByText('plain text')).toBeTruthy()
    expect(screen.queryByRole('button', { name: 'Collapse all' })).toBeNull()
  })
})
