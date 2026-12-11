import { describe, expect, it } from 'vitest'
import { FIELD_NAME, indexedFieldKind, issuesFor, TAGGING_LABEL, taggingKind } from './ruleKinds'
import { draftReducer, lockedFieldTypes, newDraft, renamedFields, type DraftRule } from './ruleDraft'

const tagging = taggingKind()
const fields = indexedFieldKind(16)
const t = (key: string, labelFrom: DraftRule['labelFrom'], name: string | null, source: DraftRule['source'], expression: string | null): DraftRule =>
  ({ key, name, labelFrom, source, expression, origin: 'added' })
const f = (key: string, name: string, source: DraftRule['source'], expression: string | null, type: DraftRule['type'] = 'string'): DraftRule =>
  ({ key, name, source, expression, type, origin: 'stored' })

describe('taggingKind', () => {
  it('maps stored rules and sends entries', () => {
    const rules = tagging.fromStored([{ topic: 'feed', id: 3, ordinal: 0, messageType: null, labelFrom: 'firstKey', idSource: 'value', idExpression: null }])
    expect(rules).toEqual([{ key: 'id:3', id: 3, name: null, labelFrom: 'firstKey', source: 'value', expression: null, origin: 'stored' }])
    expect(tagging.toEntries([...rules, t('n', 'literal', ' order ', 'value', '$.orderId')])).toEqual([
      { id: 3, labelFrom: 'firstKey', idSource: 'value', idExpression: null },
      { messageType: 'order', labelFrom: 'literal', idSource: 'value', idExpression: '$.orderId' },
    ])
  })

  it('keeps a stored key rule\'s expression so the list as stored round-trips', () => {
    const rules = tagging.fromStored([{ topic: 'feed', id: 4, ordinal: 0, messageType: 'k', labelFrom: 'literal', idSource: 'key', idExpression: 'legacy' }])
    expect(tagging.toEntries(rules)).toEqual([{ id: 4, messageType: 'k', labelFrom: 'literal', idSource: 'key', idExpression: 'legacy' }])
  })

  it('labels rules by their label source', () => {
    expect(tagging.label(t('a', 'literal', 'order', 'value', '$.a'), 0)).toBe('order')
    expect(tagging.label(t('a', 'value', null, 'header', '__TypeId__'), 1)).toBe('label from value')
    expect(tagging.label(t('a', 'firstKey', null, 'value', null), 2)).toBe('first object key')
  })

  it('builds the preview candidate', () => {
    expect(tagging.candidate([t('a', 'value', null, 'header', '__TypeId__')])).toEqual({
      messageTypes: [{ messageType: null, labelFrom: 'value', idSource: 'header', idExpression: '__TypeId__' }],
    })
  })

  it.each([
    ['a literal rule needs a label', [t('a', 'literal', ' ', 'value', '$.a')], 'a', 'name'],
    ['firstKey reads the value', [t('a', 'firstKey', null, 'header', null)], 'a', 'source'],
    ['same source, expression and label source is a duplicate', [t('a', 'literal', 'x', 'value', '$.a'), t('b', 'literal', 'y', 'value', '$.a')], 'b', 'expression'],
    ['two firstKey rules are duplicates whatever the expression', [t('a', 'firstKey', null, 'value', null), t('b', 'firstKey', null, 'value', '$.x')], 'b', 'expression'],
    ['a value rule needs an expression', [t('a', 'value', null, 'value', ' ')], 'a', 'expression'],
  ] as const)('%s', (_n, rules, key, field) => {
    expect(issuesFor(tagging.validate([...rules]), key).some(i => i.field === field && i.severity === 'error')).toBe(true)
  })

  it('the same expression with another label source is fine', () => {
    expect(tagging.validate([t('a', 'literal', 'x', 'value', '$.a'), t('b', 'value', null, 'value', '$.a')])).toEqual([])
  })

  it('caps the list at 32 rules', () => {
    const rules = Array.from({ length: 33 }, (_, i) => t(`k${i}`, 'literal', `l${i}`, 'value', `$.a${i}`))
    expect(tagging.cap).toBe(32)
    expect(tagging.validate(rules).some(i => i.field === 'list' && i.severity === 'error')).toBe(true)
  })

  it.each([
    ['marketSet', true], ['a.b:c/d-e_f', true], ['x'.repeat(128), true],
    ['', false], ['x'.repeat(129), false], ['has space', false], ['ü', false],
  ])('TAGGING_LABEL %s → %s (TaggingLabels.LABEL)', (label, ok) => {
    expect(TAGGING_LABEL.test(label)).toBe(ok)
  })
})

describe('indexedFieldKind', () => {
  it('maps stored fields keyed by name and sends entries', () => {
    const rules = fields.fromStored([{ name: 'status', source: 'value', expression: '$.status', type: 'string' }])
    expect(rules[0]).toMatchObject({ key: 'name:status', name: 'status', type: 'string', origin: 'stored' })
    expect(fields.toEntries(rules)).toEqual([{ name: 'status', source: 'value', expression: '$.status', type: 'string' }])
  })

  it('builds the preview candidate', () => {
    expect(fields.candidate([f('a', 'k', 'key', 'ignored', 'long')])).toEqual({ fields: [{ name: 'k', source: 'key', expression: null, type: 'long' }] })
  })

  it.each([
    ['a name is required', [f('a', '', 'value', '$.a')], 'a', 'name'],
    ['the name pattern', [f('a', 'Status', 'value', '$.a')], 'a', 'name'],
    ['names are unique case-insensitively', [f('a', 'status', 'value', '$.a'), f('b', 'staTus', 'value', '$.b')], 'b', 'name'],
    ['a path of at most 6 steps', [f('a', 'deep', 'value', '$.a.b.c.d.e.f.g')], 'a', 'expression'],
    ['no filters or wildcards', [f('a', 'x', 'value', '$..a')], 'a', 'expression'],
    ['header keys', [f('a', 'h', 'header', 'bad key')], 'a', 'expression'],
  ] as const)('%s', (_n, rules, key, field) => {
    expect(issuesFor(fields.validate([...rules]), key).some(i => i.field === field && i.severity === 'error')).toBe(true)
  })

  it('caps the list at maxFields', () => {
    const k = indexedFieldKind(1)
    expect(k.cap).toBe(1)
    expect(k.validate([f('a', 'one', 'value', '$.a'), f('b', 'two', 'value', '$.b')]).some(i => i.field === 'list')).toBe(true)
  })

  it('FIELD_NAME is TopicIndexPlan.FIELD_NAME', () => {
    expect(FIELD_NAME.test('a' + 'b'.repeat(62))).toBe(true)
    expect(FIELD_NAME.test('a' + 'b'.repeat(63))).toBe(false)
    expect(FIELD_NAME.test('_a')).toBe(false)
  })

  it('the same value under two names is only a warning', () => {
    const issues = fields.validate([f('a', 'one', 'value', '$.a'), f('b', 'two', 'value', '$.a')])
    expect(issues).toEqual([{ key: 'b', field: 'expression', message: 'same value as #1 under another name', severity: 'warning' }])
  })

  it('stored fields keep their type locked until renamed', () => {
    const d0 = newDraft('v', [f('name:status', 'status', 'value', '$.status'), f('name:code', 'code', 'value', '$.code', 'long')])
    expect([...lockedFieldTypes(d0)]).toEqual(['name:status', 'name:code'])
    const renamed = draftReducer(d0, { type: 'edit', key: 'name:code', patch: { name: 'codeV2' } })
    expect([...lockedFieldTypes(renamed)]).toEqual(['name:status'])
    expect(renamedFields(renamed).map(r => r.name)).toEqual(['codeV2'])
  })

  it.each([
    ['a case-only change', 'statusCode', true],
    ['surrounding blanks', ' statuscode ', true],
    ['a new name', 'statusCodeV2', false],
  ])('%s keeps the type lock as the backend compares names case-insensitively', (_n, name, kept) => {
    const d0 = newDraft('v', [f('name:statuscode', 'statuscode', 'value', '$.s', 'long')])
    const d = draftReducer(d0, { type: 'edit', key: 'name:statuscode', patch: { name } })
    expect(lockedFieldTypes(d).has('name:statuscode')).toBe(kept)
    expect(renamedFields(d).length).toBe(kept ? 0 : 1)
  })

  it('rename, retype, rename back: the row is locked again with its stored type, so nothing blocks it', () => {
    const d0 = newDraft('v', [f('name:code', 'code', 'value', '$.code', 'long')])
    let d = draftReducer(d0, { type: 'edit', key: 'name:code', patch: { name: 'codeV2' } })
    d = draftReducer(d, { type: 'edit', key: 'name:code', patch: { type: 'double' } })
    expect(d.rules[0].type).toBe('double')
    // the edit form submits every field: the type it showed (double) comes back with the old name
    d = draftReducer(d, { type: 'edit', key: 'name:code', patch: { name: 'Code', source: 'value', expression: '$.code', type: 'double' } })
    expect(lockedFieldTypes(d).has('name:code')).toBe(true)
    expect(d.rules[0]).toMatchObject({ name: 'Code', type: 'long' })
    expect(renamedFields(d)).toEqual([])
  })

  it('a locked row keeps its stored type whatever an edit sends', () => {
    const d0 = newDraft('v', [f('name:code', 'code', 'value', '$.code', 'long')])
    const d = draftReducer(d0, { type: 'edit', key: 'name:code', patch: { type: 'string', expression: '$.c2' } })
    expect(d.rules[0]).toMatchObject({ type: 'long', expression: '$.c2' })
  })

  it('caps entity types + fields at maxMembers when it is known', () => {
    const rules = [f('a', 'one', 'value', '$.a'), f('b', 'two', 'value', '$.b')]
    expect(indexedFieldKind(16, { maxMembers: 3, entityTypes: 1 }).validate(rules)).toEqual([])
    expect(indexedFieldKind(16, { maxMembers: 3, entityTypes: 2 }).validate(rules)).toEqual([{
      key: '', field: 'list', severity: 'error',
      message: 'entity types + fields may not exceed 3 (this topic feeds 2 entity types)',
    }])
    expect(indexedFieldKind(16).validate(rules)).toEqual([])
  })
})
