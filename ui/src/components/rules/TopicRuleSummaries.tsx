import { Link } from '@tanstack/react-router'
import { useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query'
import { ruleEditorApi, type PreviewResponseBody } from '../../api/ruleEditor'
import { taggingKind } from '../../lib/ruleKinds'
import { ErrorMessage } from '../ErrorMessage'
import { LoadingSpinner } from '../LoadingSpinner'
import type { StoredList } from './RuleEditor'
import { taggingSummary, taggingViews } from './TaggingPreview'

/** The tagging editor's stored list (shared with the topic page's summary: one cache entry, one shape). */
export const taggingListKey = (topic: string) => ['rule-list', 'tagging', topic] as const

export async function fetchTaggingList(topic: string): Promise<StoredList> {
  const r = await ruleEditorApi.getTaggingRules(topic)
  return { version: r.version, rules: taggingKind().fromStored(r.items) }
}

/**
 * The tagging editor's most recent cached preview of `topic` (`useIndexPreview` keys:
 * `['index-preview', session, topic, kind, scope, …]`), or null. Supplied-message previews are skipped.
 */
export function latestTaggingPreview(qc: QueryClient, topic: string): PreviewResponseBody | null {
  const hits = qc.getQueryCache().findAll({
    predicate: q => q.queryKey[0] === 'index-preview' && q.queryKey[2] === topic && q.queryKey[3] === 'tagging',
  }).filter(q => {
    const d = q.state.data as PreviewResponseBody | undefined
    return d != null && d.messages.every(m => m.stored != null)
  })
  hits.sort((a, b) => a.state.dataUpdatedAt - b.state.dataUpdatedAt)
  return (hits.at(-1)?.state.data as PreviewResponseBody | undefined) ?? null
}

/** Spec 3.1: the topic's tagging rules, read-only, with "Edit tagging rules" and the editor's last cached preview. */
export function TaggingRulesSummary({ topic }: { topic: string }) {
  const qc = useQueryClient()
  const kind = taggingKind()
  const rules = useQuery({ queryKey: taggingListKey(topic), queryFn: () => fetchTaggingList(topic) })
  const cached = latestTaggingPreview(qc, topic)
  const list = rules.data?.rules ?? []
  return (
    <section aria-label="Message tagging rules">
      <h3>Message tagging rules</h3>
      <p>Rules run in order; the first one that yields a label sets the message type.</p>
      {rules.error ? (
        <ErrorMessage message={`Could not load the tagging rules: ${(rules.error as Error).message}`} />
      ) : rules.isLoading ? (
        <LoadingSpinner />
      ) : list.length === 0 ? (
        <p>No tagging rules yet: messages get no message type.</p>
      ) : (
        <table className="re-table" aria-label="Tagging rules">
          <thead><tr><th>#</th><th>Label</th><th>Source</th><th>Expression</th></tr></thead>
          <tbody>
            {list.map((r, i) => (
              <tr key={r.key}>
                <td>{i + 1}</td>
                <td>{kind.label(r, i)}</td>
                <td>{r.source}</td>
                <td><code>{r.expression ?? ''}</code></td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {cached && (
        <p>Preview ({cached.windowTotal != null ? 'timeline window' : 'latest 500'}): {taggingSummary(taggingViews(cached), false)} ·{' '}
          <Link to="/topics/$topic/tagging" params={{ topic }}>open preview</Link></p>
      )}
      <Link to="/topics/$topic/tagging" params={{ topic }}>Edit tagging rules</Link>
    </section>
  )
}

/**
 * Spec 3.1: the topic's indexed fields, read-only. P2-8 adds the editor and its "Edit indexed fields" link (the
 * `/topics/$topic/index-fields` route does not exist yet).
 */
export function IndexedFieldsSummary({ topic }: { topic: string }) {
  const plan = useQuery({ queryKey: ['topics', topic, 'index'], queryFn: () => ruleEditorApi.getIndexPlan(topic) })
  const fields = plan.data?.storedFields ?? plan.data?.fields ?? []
  return (
    <section aria-label="Indexed fields">
      <h3>Indexed fields</h3>
      {plan.error ? (
        <ErrorMessage message={`Could not load the indexed fields: ${(plan.error as Error).message}`} />
      ) : plan.isLoading ? (
        <LoadingSpinner />
      ) : fields.length === 0 ? <p>No indexed fields.</p> : (
        <ul>{fields.map(f => <li key={f.name}><code>{f.name}</code> · {f.type} · {f.source} {f.expression ?? ''}</li>)}</ul>
      )}
    </section>
  )
}
