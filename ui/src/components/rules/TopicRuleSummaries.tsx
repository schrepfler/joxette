import { Link } from '@tanstack/react-router'
import { useId } from 'react'
import { useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query'
import type { PreviewResponseBody } from '../../api/ruleEditor'
import { fetchIndexPlan, indexPlanKey, storedFieldList } from '../../lib/indexFieldsList'
import { taggingKind } from '../../lib/ruleKinds'
import { fetchTaggingList, taggingListKey } from '../../lib/taggingList'
import { ErrorMessage } from '../ErrorMessage'
import { LoadingSpinner } from '../LoadingSpinner'
import { timelineHint } from './FieldsPreview'
import { taggingSummary, taggingViews } from './TaggingPreview'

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
  const headingId = useId()
  const qc = useQueryClient()
  const kind = taggingKind()
  const rules = useQuery({ queryKey: taggingListKey(topic), queryFn: () => fetchTaggingList(topic) })
  const cached = latestTaggingPreview(qc, topic)
  const list = rules.data?.rules ?? []
  return (
    <section aria-labelledby={headingId}>
      <h3 id={headingId}>Message tagging rules</h3>
      <p>Rules run in order; the first one that yields a label sets the message type.</p>
      {rules.error ? (
        <ErrorMessage message={`Could not load the tagging rules: ${(rules.error as Error).message}`} />
      ) : rules.isLoading ? (
        <LoadingSpinner />
      ) : list.length === 0 ? (
        <p>No tagging rules yet: messages get no message type.</p>
      ) : (
        <table className="re-table" aria-label="Tagging rules">
          <thead><tr><th scope="col">#</th><th scope="col">Label</th><th scope="col">Source</th><th scope="col">Expression</th></tr></thead>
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
        <p>Preview of your last draft ({cached.windowTotal != null ? 'timeline window' : 'latest 500'}): {taggingSummary(taggingViews(cached), false)} ·{' '}
          <Link to="/topics/$topic/tagging" params={{ topic }}>open preview</Link></p>
      )}
      <Link to="/topics/$topic/tagging" params={{ topic }}>Edit tagging rules</Link>
    </section>
  )
}

/** Spec 3.1: the topic's stored indexed fields, read-only, with their timeline hint and "Edit indexed fields". */
export function IndexedFieldsSummary({ topic }: { topic: string }) {
  const headingId = useId()
  const plan = useQuery({ queryKey: indexPlanKey(topic), queryFn: () => fetchIndexPlan(topic) })
  const fields = plan.data ? storedFieldList(plan.data).rules : []
  return (
    <section aria-labelledby={headingId}>
      <h3 id={headingId}>Indexed fields</h3>
      <p>Typed values copied into each row's metadata.</p>
      {plan.data && !plan.data.enabled && (
        <p>Indexed fields are stored in the config but nothing is written until the metadata index is enabled.</p>
      )}
      {plan.error ? (
        <ErrorMessage message={`Could not load the indexed fields: ${(plan.error as Error).message}`} />
      ) : plan.isLoading ? (
        <LoadingSpinner />
      ) : fields.length === 0 ? <p>No indexed fields.</p> : (
        <table className="re-table" aria-label="Stored indexed fields">
          <thead><tr><th scope="col">Name</th><th scope="col">Type</th><th scope="col">Source</th><th scope="col">Expression</th><th scope="col">Timeline</th></tr></thead>
          <tbody>
            {fields.map(f => (
              <tr key={f.key}>
                <td><code>{f.name}</code></td>
                <td>{f.type}</td>
                <td>{f.source}</td>
                <td><code>{f.expression ?? ''}</code></td>
                <td>{timelineHint(f)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      <Link to="/topics/$topic/index-fields" params={{ topic }}>Edit indexed fields</Link>
    </section>
  )
}
