import { ruleEditorApi } from '../api/ruleEditor'
import type { DraftRule } from './ruleDraft'
import { taggingKind } from './ruleKinds'

/** The tagging editor's stored list (shared with the topic page's summary: one cache entry, one shape). */
export const taggingListKey = (topic: string) => ['rule-list', 'tagging', topic] as const

/** The topic's stored tagging rules as draft rules, with their list version (the GET's `ETag`). */
export async function fetchTaggingList(topic: string): Promise<{ version: string; rules: DraftRule[] }> {
  const r = await ruleEditorApi.getTaggingRules(topic)
  return { version: r.version, rules: taggingKind().fromStored(r.items) }
}
