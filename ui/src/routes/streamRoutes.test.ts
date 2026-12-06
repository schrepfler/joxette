import { describe, expect, it } from 'vitest'
import topicTimeline from './topics/$topic_.timeline.tsx?raw'
import entityTimeline from './entities/$entityType/$entityId_.timeline.tsx?raw'
import layout from '../components/Layout.tsx?raw'

describe('stream timeline routes', () => {
  it('serves /timeline', async () => {
    const { Route } = await import('./timeline')
    expect(Route.options.component).toBeDefined()
  })
  it('puts both timeline pages on StreamTimeline with their default lanes', () => {
    expect(topicTimeline).toContain('<StreamTimeline')
    expect(topicTimeline).toContain('defaultLanesBy="partition"')
    expect(entityTimeline).toContain('<StreamTimeline')
    expect(entityTimeline).toContain('defaultLanesBy="topic"')
    expect(topicTimeline + entityTimeline).not.toContain('CassetteTimeline')
  })
  it('links /timeline from the nav', () => {
    expect(layout).toContain("{ to: '/timeline',     label: 'Timeline',   shortcut: 'g i' }")
    expect(layout).toContain("sequence: ['G', 'I']")
  })
})
