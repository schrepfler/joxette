import { Link } from '@tanstack/react-router'
import { useQueries, useQuery } from '@tanstack/react-query'
import { entitiesApi } from '../../api/client'

/** Spec 3.1: the topic Settings view's "Entity sources": one editor link per entity type the topic feeds. */
export function TopicEntitySources({ topic }: { topic: string }) {
  const types = useQuery({ queryKey: ['entities'], queryFn: () => entitiesApi.list() })
  const sources = useQueries({
    queries: (types.data ?? []).map(t => ({
      queryKey: ['entities', t.entityType, 'sources'],
      queryFn: () => entitiesApi.getSources(t.entityType),
    })),
  })
  const fed = (types.data ?? []).filter((_, i) => sources[i]?.data?.some(s => s.topic === topic))
  return (
    <section aria-label="Entity sources">
      <h3>Entity sources</h3>
      {fed.length === 0 && <p>This topic feeds no entity type.</p>}
      <ul>
        {fed.map(t => (
          <li key={t.entityType}>
            <Link to="/topics/$topic/matchers/$entityType" params={{ topic, entityType: t.entityType }}>
              Edit matchers · {t.entityType}
            </Link>
          </li>
        ))}
      </ul>
    </section>
  )
}
