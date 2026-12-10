// @vitest-environment jsdom
import { beforeEach, describe, expect, it, vi } from 'vitest'
import {
  changeCount, clearDraft, draftReducer, draftStorageKey, isDirty, isRenameOnly, loadDraft, newDraft, rebaseOnto,
  removedRules, renames, rowMarker, saveDraft, type Draft, type DraftRule,
} from './ruleDraft'

const stored = (id: number, name: string | null, expression: string): DraftRule =>
  ({ key: `id:${id}`, id, name, source: 'value', expression, origin: 'stored' })

const base = [stored(1, 'marketSet', '$.marketSet.fixtureId'), stored(2, null, '$.resultSet.fixtureId'), stored(3, 'fixture', '$.id')]
const d0: Draft = newDraft('v1', base)

describe('draftReducer', () => {
  it.each([
    ['add appends', { type: 'add', rule: { name: null, source: 'header', expression: 'x-id' }, key: 'n1' } as const, ['id:1', 'id:2', 'id:3', 'n1']],
    ['add inserts at a position', { type: 'add', rule: { name: null, source: 'key', expression: null }, at: 0, key: 'n1' } as const, ['n1', 'id:1', 'id:2', 'id:3']],
    ['delete removes', { type: 'delete', key: 'id:2' } as const, ['id:1', 'id:3']],
    ['move to an index', { type: 'move', key: 'id:3', to: 0 } as const, ['id:3', 'id:1', 'id:2']],
    ['move past the end clamps', { type: 'move', key: 'id:1', to: 9 } as const, ['id:2', 'id:3', 'id:1']],
  ])('%s', (_name, action, keys) => {
    expect(draftReducer(d0, action).rules.map(r => r.key)).toEqual(keys)
  })

  it('an edit back to the stored values is not dirty', () => {
    const edited = draftReducer(d0, { type: 'edit', key: 'id:1', patch: { name: 'other' } })
    expect(isDirty(edited)).toBe(true)
    expect(rowMarker(edited, edited.rules[0])).toBe('edited')
    const reverted = draftReducer(edited, { type: 'edit', key: 'id:1', patch: { name: 'marketSet' } })
    expect(isDirty(reverted)).toBe(false)
  })

  it('an empty name equals no name', () => {
    expect(isDirty(draftReducer(d0, { type: 'edit', key: 'id:2', patch: { name: '' } }))).toBe(false)
  })

  it('undo of a delete keeps the id and the position', () => {
    const deleted = draftReducer(d0, { type: 'delete', key: 'id:2' })
    expect(removedRules(deleted).map(r => r.id)).toEqual([2])
    const undone = draftReducer(deleted, { type: 'undoDelete', key: 'id:2' })
    expect(undone.rules.map(r => r.id)).toEqual([1, 2, 3])
    expect(isDirty(undone)).toBe(false)
  })

  it('re-adding a deleted expression creates a rule without an id', () => {
    const d = draftReducer(draftReducer(d0, { type: 'delete', key: 'id:2' }),
      { type: 'add', rule: { name: null, source: 'value', expression: '$.resultSet.fixtureId' }, key: 'n1' })
    expect(d.rules.at(-1)).toMatchObject({ key: 'n1', origin: 'added' })
    expect(d.rules.at(-1)?.id).toBeUndefined()
    expect(changeCount(d)).toBe(2)
  })

  it('marks moved rows', () => {
    const moved = draftReducer(d0, { type: 'move', key: 'id:3', to: 0 })
    expect(moved.rules.map(r => rowMarker(moved, r))).toEqual(['moved', 'moved', 'moved'])
    const inserted = draftReducer(d0, { type: 'add', rule: { name: null, source: 'key', expression: null }, at: 0, key: 'n' })
    expect(inserted.rules.map(r => rowMarker(inserted, r))).toEqual(['added', null, null, null])
  })

  it('discard restores the base', () => {
    const d = draftReducer(draftReducer(d0, { type: 'delete', key: 'id:1' }), { type: 'discard' })
    expect(d.rules).toEqual(base)
  })

  it('detects a rename-only draft', () => {
    const renamed = draftReducer(d0, { type: 'edit', key: 'id:1', patch: { name: 'marketSet v2' } })
    expect(isRenameOnly(renamed)).toBe(true)
    expect(renames(renamed)).toEqual([{ from: 'marketSet', to: 'marketSet v2', position: 1 }])
    expect(isRenameOnly(draftReducer(renamed, { type: 'move', key: 'id:3', to: 0 }))).toBe(false)
    expect(isRenameOnly(d0)).toBe(false)
  })
})

describe('rebaseOnto (412 Keep mine / Review)', () => {
  it('rules whose stored id is gone are re-created without an id', () => {
    const mine = draftReducer(d0, { type: 'edit', key: 'id:2', patch: { name: 'resultSet' } })
    const theirs = [stored(1, 'marketSet', '$.marketSet.fixtureId'), stored(3, 'fixture', '$.id'), stored(4, null, '$.new')]
    const { draft, recreated } = rebaseOnto(mine, 'v2', theirs)
    expect(draft.baseVersion).toBe('v2')
    expect(recreated.map(r => r.name)).toEqual(['resultSet'])
    expect(draft.rules[1]).toMatchObject({ origin: 'added', name: 'resultSet' })
    expect(draft.rules[1].id).toBeUndefined()
    expect(draft.rules[0].key).toBe('id:1')
  })
})

describe('session storage', () => {
  beforeEach(() => sessionStorage.clear())

  it('round-trips a draft under its key', () => {
    const key = draftStorageKey('entity', 'feed', 'fixture')
    expect(key).toBe('joxette:rule-draft:entity:feed:fixture')
    expect(draftStorageKey('tagging', 'feed')).toBe('joxette:rule-draft:tagging:feed')
    saveDraft(key, d0)
    expect(loadDraft(key)).toEqual(d0)
    clearDraft(key)
    expect(loadDraft(key)).toBeNull()
  })

  it.each([
    ['a non-object rule', { ...d0, rules: [1] }],
    ['a rule without a key', { ...d0, rules: [{ source: 'value', origin: 'added' }] }],
    ['a bad source', { ...d0, base: [{ key: 'a', source: 'x', origin: 'stored' }] }],
    ['a bad origin', { ...d0, rules: [{ key: 'a', source: 'key', origin: 'z' }] }],
    ['an unknown labelFrom', { ...d0, rules: [{ key: 'a', source: 'value', origin: 'added', labelFrom: 'regex' }] }],
    ['a non-string labelFrom', { ...d0, rules: [{ key: 'a', source: 'value', origin: 'added', labelFrom: 1 }] }],
    ['an unknown field type', { ...d0, base: [{ key: 'a', source: 'value', origin: 'stored', type: 'int' }] }],
  ])('drops and clears a draft with %s', (_n, bad) => {
    sessionStorage.setItem('k', JSON.stringify(bad))
    expect(loadDraft('k')).toBeNull()
    expect(sessionStorage.getItem('k')).toBeNull()
  })

  it.each([
    ['without labelFrom or type (an older draft)', { key: 'a', source: 'value', origin: 'added', name: null, expression: '$.a' }],
    ['with null labelFrom and type', { key: 'a', source: 'value', origin: 'added', labelFrom: null, type: null }],
    ['with every labelFrom and field type', { key: 'a', source: 'value', origin: 'added', labelFrom: 'firstKey', type: 'timestamp' }],
  ])('loads a draft rule %s', (_n, rule) => {
    const d = { ...d0, rules: [rule] }
    sessionStorage.setItem('k', JSON.stringify(d))
    expect(loadDraft('k')).toEqual(d)
  })

  it('saveDraft reports whether it persisted', () => {
    expect(saveDraft('k', d0)).toBe(true)
    const spy = vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('full') })
    expect(saveDraft('k', d0)).toBe(false)
    spy.mockRestore()
  })

  it('treats labelFrom absent as literal', () => {
    const e = draftReducer(d0, { type: 'edit', key: 'id:1', patch: { labelFrom: 'literal' } })
    expect(isDirty(e)).toBe(false)
    expect(isDirty(draftReducer(d0, { type: 'edit', key: 'id:1', patch: { labelFrom: 'value' } }))).toBe(true)
  })

  it('ignores a malformed entry', () => {
    sessionStorage.setItem('k', '{"baseVersion":1}')
    expect(loadDraft('k')).toBeNull()
  })

  it('tolerates unavailable or full storage', () => {
    const spy = vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('QuotaExceededError') })
    expect(() => saveDraft('k', d0)).not.toThrow()
    spy.mockRestore()
    const get = vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => { throw new Error('denied') })
    expect(loadDraft('k')).toBeNull()
    get.mockRestore()
    sessionStorage.setItem('k', 'null')
    expect(loadDraft('k')).toBeNull()
  })
})
