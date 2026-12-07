import { describe, expect, it } from 'vitest'
import topicTimeline from './topics/$topic_.timeline.tsx?raw'
import entityTimeline from './entities/$entityType/$entityId_.timeline.tsx?raw'
import entityTypeTimeline from './entities/$entityType/timeline.tsx?raw'
import entityTypePage from './entities/$entityType/index.tsx?raw'
import datasetTimelines from '../components/stream/DatasetTimelines.tsx?raw'
import layout from '../components/Layout.tsx?raw'

// Importing the whole route tree outlasts the default 5 s when the full suite runs in parallel.
describe('stream timeline routes', { timeout: 30_000 }, () => {
  it('serves /timeline', async () => {
    const { Route } = await import('./timeline')
    expect(Route.options.component).toBeDefined()
  })
  it('puts both timeline pages on StreamTimeline with their default lanes', () => {
    // The full pages and the pages' Timeline tabs share these components.
    expect(topicTimeline).toContain('<TopicTimeline')
    expect(entityTimeline).toContain('<EntityTimeline')
    expect(datasetTimelines).toContain('<StreamTimeline')
    expect(datasetTimelines).toContain('defaultLanesBy="partition"')
    expect(datasetTimelines).toContain('defaultLanesBy="topic"')
    expect(topicTimeline + entityTimeline).not.toContain('CassetteTimeline')
  })
  it('locks /entities/<type>/timeline to every entity of the type, one lane per entity, with no summary', async () => {
    const { Route } = await import('./entities/$entityType/timeline')
    expect(Route.options.component).toBeDefined()
    expect(entityTypeTimeline).toContain("createFileRoute('/entities/$entityType/timeline')")
    expect(entityTypeTimeline).toContain("({ kind: 'entityType', type: entityType })")
    expect(entityTypeTimeline).toContain('defaultLanesBy={`entity:${entityType}`}')
    expect(entityTypeTimeline).toContain('lockSource')
    expect(entityTypeTimeline).not.toContain('summary=')
    expect(entityTypePage).toContain('to="/entities/$entityType/timeline"')
    expect(entityTypePage).toContain('Timeline of all {entityType} entities')
  })

  it.each([
    ['/entities/order/timeline', '/entities/$entityType/timeline'],
    ['/entities/order/o-1', '/entities/$entityType/$entityId'],
    ['/entities/order/o-1/timeline', '/entities/$entityType/$entityId_/timeline'],
    ['/entities/order', '/entities/$entityType/'],
    // The known limit: an entity whose id is `timeline` keeps only its own timeline page.
    ['/entities/order/timeline/timeline', '/entities/$entityType/$entityId_/timeline'],
  ])('routes %s to %s (the static timeline segment outranks an entity id)', async (path, id) => {
    const { createMemoryHistory, createRouter } = await import('@tanstack/react-router')
    const { routeTree } = await import('../routeTree.gen')
    const router = createRouter({ routeTree, history: createMemoryHistory({ initialEntries: [path] }) })
    expect(router.matchRoutes(path).at(-1)?.routeId).toBe(id)
  })

  it('links /timeline from the nav', () => {
    expect(layout).toContain("{ to: '/timeline',     label: 'Timeline',   shortcut: 'g i' }")
    expect(layout).toContain("sequence: ['G', 'I']")
  })
})
