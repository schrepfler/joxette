import { describe, expect, it } from 'vitest'
import type { PreviewMessageResult, PreviewResponseBody } from '../api/ruleEditor'
import {
  colourOf, coverageRows, coverageStats, entityLanes, hasMessageTypes, hitsLanes, markFor, matcherLanes, messageViews, MORE_LANE,
  NO_ID_LANE, OTHER_LANE, ruleStats,
  sampleLine, saveSummary, statLine,
} from './previewModel'

const msg = (offset: number, type: string | null, id: string | null, winner: number | null,
  extra: Partial<PreviewMessageResult> = {}): PreviewMessageResult => ({
  partition: 0, offset, timestamp: new Date(Date.UTC(2026, 11, 7, 10, 1) + offset * 1000).toISOString(),
  entities: id == null ? {} : { fixture: id }, matched: {}, fields: {}, skipped: [], conflicts: [], indexFailed: false,
  winners: winner == null ? {} : { fixture: winner }, stored: { messageType: type, entities: null }, storedIn: null, messageType: null, messageTypeOrdinal: null, fieldIssues: {}, ...extra,
})

const resp = (messages: PreviewMessageResult[], extra: Partial<PreviewResponseBody> = {}): PreviewResponseBody => ({
  stamp: 's', messages, matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true,
  currentPlanUsable: true, conflictCheck: 'all', warnings: [], windowTotal: null, sampleId: null, sampledFrom: null,
  sampledAt: null, compare: null, suggestions: [], suggestionsTruncated: false, suggestionsCapped: false, typeHits: [], ...extra,
})

const labels = ['marketSet', '#2', 'fixture']

describe('previewModel', () => {
  it.each([
    [['1'], '1', null],
    [['8'], '7', 'changed'],
    [[], '9', 'gained'],
    [['3'], null, 'lost'],
    [null, '1', null],
  ] as const)('stored %j, draft %s → %s', (stored, draft, changed) => {
    const m = msg(1, 'marketSet', draft, draft == null ? null : 0,
      { stored: { messageType: 'marketSet', entities: stored == null ? null : { fixture: [...stored] } } })
    expect(messageViews(resp([m]), 'fixture')[0].changed).toBe(changed)
  })

  it('labels 0-based winners as 1-based positions', () => {
    const views = messageViews(resp([msg(1, 'm', '1', 0), msg(2, 'm', '1', 2)]), 'fixture')
    expect(views.map(v => colourOf(v, []))).toEqual(['#1', '#3'])
    expect(coverageRows(views, []).flatMap(r => r.caughtBy.map(c => c.label))).toEqual(['#1', '#3'])
    expect(coverageRows(messageViews(resp([msg(1, 'm', '1', 0)]), 'fixture'), ['marketSet'])[0].caughtBy[0].label)
      .toBe('#1 · marketSet')
  })

  it.each([
    ['timeout' as const], ['unavailable' as const],
  ])('a %s compare is not rendered as 0 changed', status => {
    const views = messageViews(resp([msg(1, 'a', '1', 0)]), 'fixture')
    expect(coverageStats(views, 'fixture', { status, perType: {} }).map(s => s.label)).not.toContain('would change from stored')
  })

  it('lanes per deciding matcher in list order, then the misses; events keep the matcher colour', () => {
    const views = messageViews(resp([
      msg(1, null, '1', 2), msg(2, null, '1', 0), msg(3, null, null, null), msg(4, null, '2', 0),
      msg(5, null, '3', 0, { conflicts: [{ type: 'fixture', winnerOrdinal: 0, winnerId: '3', ordinal: 2, id: '9' }] }),
    ]), 'fixture')
    const lanes = matcherLanes('feed', views, labels, 'fixture')
    expect(lanes.map(l => [l.key, l.label, l.total, l.conflicts])).toEqual([
      ['matcher:0', 'marketSet', 3, 1], ['matcher:2', 'fixture', 1, 0], [NO_ID_LANE, 'No fixture id', 1, 0],
    ])
    expect(lanes[0].events.map(e => e.colour)).toEqual(['marketSet', 'marketSet', 'marketSet'])
    expect(lanes[2].events.map(e => e.colour)).toEqual(['miss'])
  })

  // The canvas hit test binary-searches a lane's events by time: a newest-first sample ("latest 500") must still click.
  it.each([
    ['matcherLanes', (v: ReturnType<typeof messageViews>) => matcherLanes('feed', v, labels, 'fixture')],
    ['hitsLanes', (v: ReturnType<typeof messageViews>) => hitsLanes('feed', v, labels)],
    ['entityLanes', (v: ReturnType<typeof messageViews>) => entityLanes('feed', v, labels, 'fixture')],
  ] as const)('%s orders each lane\'s events by time, whatever the sample order', (_name, build) => {
    const views = messageViews(resp([msg(5, 'm', '1', 0), msg(3, 'm', '1', 0), msg(4, 'm', null, null), msg(1, 'm', '1', 0), msg(2, 'm', null, null)]), 'fixture')
    for (const l of build(views)) {
      const times = l.events.map(e => Date.parse(e.timestamp))
      expect(times).toEqual([...times].sort((a, b) => a - b))
    }
  })

  it.each([
    [[null, null], false],
    [[null, 'marketSet'], true],
  ] as const)('message types %j → hasMessageTypes %s', (types, expected) => {
    expect(hasMessageTypes(messageViews(resp(types.map((t, i) => msg(i, t, '1', 0))), 'fixture'))).toBe(expected)
  })

  it('lanes per stored type: top 12 by count, then other', () => {
    const messages: PreviewMessageResult[] = []
    for (let t = 0; t < 14; t++) for (let i = 0; i <= 14 - t; i++) messages.push(msg(t * 100 + i, `t${t}`, 'x', 0))
    const lanes = hitsLanes('feed', messageViews(resp(messages), 'fixture'), labels)
    expect(lanes).toHaveLength(13)
    expect(lanes[0].key).toBe('t0')
    expect(lanes[12]).toMatchObject({ key: OTHER_LANE, isOther: true, otherValues: 2, total: 5 })
  })

  it('hits are coloured by the deciding matcher, misses are hollow, conflicts outlined', () => {
    const views = messageViews(resp([
      msg(1, 'marketSet', '1', 0),
      msg(2, null, null, null),
      msg(3, 'marketSet', '1', 0, { conflicts: [{ type: 'fixture', winnerOrdinal: 0, winnerId: '1', ordinal: 2, id: '99' }] }),
    ]), 'fixture')
    const lanes = hitsLanes('feed', views, labels)
    const events = lanes.flatMap(l => l.events)
    expect(events.map(e => e.colour)).toEqual(['marketSet', 'marketSet', 'miss'])
    const mark = markFor(views)
    expect(events.map(mark)).toEqual([null, 'outline', 'hollow'])
    expect(lanes.find(l => l.key === 'marketSet')).toMatchObject({ matched: 2, uncovered: 0, conflicts: 1 })
    expect(lanes.find(l => l.key === '(none)')).toMatchObject({ matched: 0, uncovered: 1 })
  })

  it('by entity: top 20 ids, then "+N more", then no id', () => {
    const messages: PreviewMessageResult[] = []
    for (let i = 0; i < 23; i++) messages.push(msg(i, 'm', `id${i}`, 0))
    messages.push(msg(99, 'm', 'id0', 1))
    messages.push(msg(100, null, null, null))
    const lanes = entityLanes('feed', messageViews(resp(messages), 'fixture'), labels, 'fixture')
    expect(lanes).toHaveLength(22)
    expect(lanes[0]).toMatchObject({ key: 'id0', total: 2, entityId: 'id0' })
    expect(lanes[20]).toMatchObject({ key: MORE_LANE, label: '+ 3 more', total: 3 })
    expect(lanes[21]).toMatchObject({ key: NO_ID_LANE, label: 'No fixture id', total: 1 })
  })

  it('coverage rows per stored type with the deciding matchers and conflicts', () => {
    const views = messageViews(resp([
      msg(1, 'marketSet', '1', 0), msg(2, 'marketSet', '2', 0), msg(3, 'coverage', null, null),
      msg(4, 'marketSet', '1', 0, { conflicts: [{ type: 'fixture', winnerOrdinal: 0, winnerId: '1', ordinal: 2, id: '99' }] }),
    ]), 'fixture')
    expect(coverageRows(views, labels)).toEqual([
      { messageType: 'marketSet', messages: 3, caughtBy: [{ label: '#1 · marketSet', count: 3 }], uncovered: 0,
        conflicts: [{ count: 1, later: 'fixture', winner: 'marketSet' }] },
      { messageType: 'coverage', messages: 1, caughtBy: [], uncovered: 1, conflicts: [] },
    ])
  })

  it('summarises coverage', () => {
    const views = messageViews(resp([
      msg(1, 'a', '1', 0, { stored: { messageType: 'a', entities: { fixture: ['2'] } } }), msg(2, 'b', null, null),
    ]), 'fixture')
    const row = (c: Parameters<typeof coverageStats>[2]) => coverageStats(views, 'fixture', c).map(s => [s.label, s.value, s.hint ?? null, s.tone])
    expect(row({ status: 'ok', perType: { fixture: { changed: 1, gained: 0, lost: 0 } } })).toEqual([
      ['messages with a fixture id', '1 of 2 (50.0 %)', null, 'neutral'],
      ['uncovered', '1', 'in 1 message type', 'warn'],
      ['conflicts', '0', null, 'neutral'],
      ['would change from stored', '1', '1 changed · 0 gained · 0 lost', undefined],
    ])
    expect(row(null)).toHaveLength(3)
  })

  it('per-rule stats and their line', () => {
    const r = resp([], { matcherHits: [{ type: 'fixture', ordinal: 0, hits: 412 }, { type: 'other', ordinal: 0, hits: 9 }] })
    expect(ruleStats(r, 'fixture').get(0)).toEqual({ hits: 412, conflicts: 0 })
    expect(statLine('marketSet', 412, 500)).toBe('marketSet · 412 of 500 messages')
    expect(statLine('marketSet', 1, 1)).toBe('marketSet · 1 of 1 message')
  })

  it('singular counts in the coverage line and the save summary', () => {
    const r = resp([
      msg(1, 'coverage', null, null, { conflicts: [{ type: 'fixture', winnerOrdinal: 0, winnerId: '1', ordinal: 2, id: '9' }] }),
    ], { compare: { status: 'ok', perType: { fixture: { changed: 1, gained: 0, lost: 0 } } } })
    expect(coverageStats(messageViews(r, 'fixture'), 'fixture', null).map(s => `${s.value} ${s.label}`))
      .toEqual(['0 of 1 (0.0 %) messages with a fixture id', '1 uncovered', '1 conflict'])
    expect(saveSummary({ type: 'fixture', resp: r, labels, count: 3, renameOnly: false, renames: [] }).lines).toEqual([
      'They apply to messages recorded from now on. Data already stored keeps the ids it was recorded with.',
      '1 of the 1 previewed message would get a different fixture id than the one stored',
      'Matcher 3 conflicts with matcher 1 on 1 message — matcher 1 still wins',
      '1 coverage message stays without a fixture id',
    ])
  })

  it.each([
    ['latest', resp([msg(1, null, null, null), msg(60, null, null, null)]), 500, '2 latest messages · 10:01–10:02 UTC'],
    ['latest', resp([msg(1, null, null, null)]), 500, '1 latest message · 10:01–10:01 UTC'],
    ['window', resp([msg(1, null, null, null), msg(2, null, null, null)], { windowTotal: null }), 2000, 'sampled 2 messages, evenly spread'],
    ['window', resp([msg(1, null, null, null)], { windowTotal: 71782 }), 2000, 'sampled 1 message, evenly spread over 71,782 rows'],
    ['latest', resp([msg(1, null, null, null)], { truncated: true, truncatedReason: 'bytes' }), 500,
      '1 latest message · 10:01–10:01 UTC · only the newest 1 fitted: values exceed 64 MiB'],
    ['window', resp([msg(1, null, null, null)], { windowTotal: 10, truncated: true, truncatedReason: 'bytes' }), 2000,
      'sampled 1 message, evenly spread over 10 rows · Sample thinned to 1 message: values exceed 64 MiB'],
    ['latest', resp([msg(1, null, null, null)], { truncated: true, truncatedReason: 'time' }), 500,
      '1 latest message · 10:01–10:01 UTC · Evaluated 1 of 500 messages within 10 s'],
    ['latest', resp([msg(1, null, null, null)], { sampledFrom: 'entity' }), 500,
      '1 latest message · 10:01–10:01 UTC · only messages that matched an entity when recorded (unmatched ones were not stored)'],
  ] as const)('sample line (%s)', (mode, r, requested, line) => {
    expect(sampleLine(r, mode, requested)).toBe(line)
  })

  it('sample line: a multi-day sample shows dates, ordered numerically', () => {
    const at = (iso: string) => ({ ...msg(1, null, null, null), timestamp: iso })
    const r = resp([at('2026-12-10T09:00:00Z'), at('2026-12-09T23:30:00Z'), at('2026-12-09T08:00:00+02:00')])
    expect(sampleLine(r, 'latest', 500)).toBe('3 latest messages · 2026-12-09 06:00–2026-12-10 09:00 UTC')
    const same = resp([at('2026-12-10T09:00:00Z'), at('2026-12-10T08:00:00Z')])
    expect(sampleLine(same, 'latest', 500)).toBe('2 latest messages · 08:00–09:00 UTC')
    const offset = resp([at('2026-12-10T10:00:00+02:00'), at('2026-12-10T09:30:00Z')])
    expect(sampleLine(offset, 'latest', 500)).toBe('2 latest messages · 08:00–09:30 UTC')
  })

  it('a rule named like a position placeholder keeps its name; unnamed rules are explicit', () => {
    const views = messageViews(resp([msg(1, 'm', '1', 0), msg(2, 'm', '1', 1), msg(3, 'm', '1', 2)]), 'fixture')
    expect(coverageRows(views, ['#vip', '', undefined as unknown as string])[0].caughtBy.map(c => c.label))
      .toEqual(['#1 · #vip', '#2', '#3'])
  })

  it('save summary: compare, conflicts and uncovered types', () => {
    const r = resp([
      msg(1, 'marketSet', '1', 0, { conflicts: [{ type: 'fixture', winnerOrdinal: 0, winnerId: '1', ordinal: 2, id: '9' }] }),
      msg(2, 'coverage', null, null),
    ], { compare: { status: 'ok', perType: { fixture: { changed: 20, gained: 5, lost: 2 } } } })
    const s = saveSummary({ type: 'fixture', resp: r, labels, count: 3, renameOnly: false, renames: [] })
    expect(s.title).toBe('Save 3 matchers for fixture?')
    expect(s.lines).toEqual([
      'They apply to messages recorded from now on. Data already stored keeps the ids it was recorded with.',
      '27 of the 2 previewed messages would get a different fixture id than the one stored',
      'Matcher 3 conflicts with matcher 1 on 1 message — matcher 1 still wins',
      '1 coverage message stays without a fixture id',
    ])
    expect(s.compareDetail).toBe('20 changed · 5 gained · 2 lost')
  })

  it('save summary: truncated and compare skipped', () => {
    const r = resp([msg(1, 'a', '1', 0)], { truncated: true, truncatedReason: 'time', compare: { status: 'timeout', perType: {} } })
    expect(saveSummary({ type: 'fixture', resp: r, labels, count: 1, renameOnly: false, renames: [] }).lines[1])
      .toBe('Stored ids not compared (the window is too large) · of the 1 evaluated')
  })

  it('save summary: rename only', () => {
    const s = saveSummary({ type: 'fixture', resp: null, labels, count: 3, renameOnly: true,
      renames: [{ from: 'marketSet', to: 'marketSet v2', position: 1 }] })
    expect(s.lines).toEqual(["New fixture rows recorded from now on get the message type 'marketSet v2' instead of 'marketSet'"])
  })
})
