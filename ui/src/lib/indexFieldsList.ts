import { ruleEditorApi, type IndexPlan } from '../api/ruleEditor'
import type { DraftRule } from './ruleDraft'
import { indexedFieldKind } from './ruleKinds'

/** The topic's index plan (shared by the fields editor, its topic-page summary and the entity editor's invalidation). */
export const indexPlanKey = (topic: string) => ['topics', topic, 'index'] as const

/** A plan carrying the stored field list's version (`fieldsVersion`, the fields PUT's `If-Match`). */
export type VersionedIndexPlan = IndexPlan & { fieldsVersion: string }

/** The plan; one without `fieldsVersion` (an older backend) is refused, so no save can go out unconditionally. */
export async function fetchIndexPlan(topic: string): Promise<VersionedIndexPlan> {
  const plan = await ruleEditorApi.getIndexPlan(topic)
  if (plan.fieldsVersion == null) throw new Error('GET index plan answered without fieldsVersion (an older backend?)')
  return plan as VersionedIndexPlan
}

/** The stored fields (not this node's applied plan) as draft rules, with their list version. */
export function storedFieldList(plan: VersionedIndexPlan): { version: string; rules: DraftRule[] } {
  return { version: plan.fieldsVersion, rules: indexedFieldKind(0).fromStored(plan.storedFields ?? plan.fields) }
}
