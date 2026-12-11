import { createFileRoute, redirect } from '@tanstack/react-router'
import { playgroundRedirect } from '../../components/rules/useSuppliedMessage'

/** Retired in P2 (spec 3.3): kept one release as a redirect to the topic's tagging editor, a handed-over message passed on. */
export const Route = createFileRoute('/brokers/$brokerId_/topics/$topic_/playground')({
  beforeLoad: ({ params, location }) => {
    const to = playgroundRedirect(params.topic, location.state)
    throw redirect({ href: to.href, state: to.state as never, replace: true })
  },
})
