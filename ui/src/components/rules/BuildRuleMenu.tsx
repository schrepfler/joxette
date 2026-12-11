import { useId, useMemo, useRef, useState } from 'react'
import { useNavigate } from '@tanstack/react-router'
import { useQueries, useQuery } from '@tanstack/react-query'
import { entitiesApi, topicsApi, type PeekMessage } from '../../api/client'
import { AddTopicModal } from '../AddTopicModal'
import { RowMenu } from './RuleList'
import { handoverState, handoverTooLarge } from './useSuppliedMessage'
import './rules.css'

/** `topicsApi.get` rejects with `Error("HTTP <status> …")`: only a 404 means Joxette doesn't record the topic. */
const isNotFound = (e: unknown) => e instanceof Error && /^HTTP 404\b/.test(e.message)

/**
 * Spec 3.3: from a peeked message to an editor (tagging rules, or entity matchers of a type the topic feeds). `brokerId`
 * is the broker the message was peeked on, preselected when the topic is recorded from here.
 */
export function BuildRuleMenu({ topic, message, brokerId }: { topic: string; message: PeekMessage; brokerId?: string }) {
  const navigate = useNavigate()
  const [open, setOpen] = useState(false)
  const trigger = useRef<HTMLButtonElement | null>(null)
  const noteId = useId()
  const [adding, setAdding] = useState(false)
  const recorded = useQuery({ queryKey: ['topics', topic], queryFn: () => topicsApi.get(topic), retry: false })
  const types = useQuery({ queryKey: ['entities'], queryFn: () => entitiesApi.list() })
  const sources = useQueries({
    queries: (types.data ?? []).map(t => ({ queryKey: ['entities', t.entityType, 'sources'], queryFn: () => entitiesApi.getSources(t.entityType) })),
  })
  const fed = (types.data ?? []).filter((_, i) => sources[i]?.data?.some(s => s.topic === topic)).map(t => t.entityType)
  const tooLarge = useMemo(() => handoverTooLarge(message), [message])
  const checkFailed = recorded.isError && !isNotFound(recorded.error)
  // the message goes in history state only: hrefs carry the topic, type and data=message, never message contents
  const go = (href: string) => {
    setOpen(false)
    void navigate({ href, state: handoverState(message) as never })
  }
  if (recorded.isError && !checkFailed) {
    return (
      <>
        <button type="button" onClick={() => setAdding(true)}>Record this topic to build rules</button>
        {adding && <AddTopicModal defaultTopic={topic} defaultBrokerId={brokerId} onClose={() => setAdding(false)} />}
      </>
    )
  }
  const enc = encodeURIComponent
  return (
    <div style={{ position: 'relative', display: 'inline-block' }}>
      <button ref={trigger} type="button" aria-haspopup="menu" aria-expanded={open} disabled={tooLarge || checkFailed}
        aria-describedby={tooLarge || checkFailed ? noteId : undefined} onClick={() => setOpen(o => !o)}>
        Build a rule from this message…
      </button>
      {checkFailed && (
        <span id={noteId} role="alert" style={{ marginLeft: 8, fontSize: 12 }}>
          Couldn't check whether Joxette records this topic: {(recorded.error as Error).message}
        </span>
      )}
      {tooLarge && !checkFailed && (
        <span id={noteId} style={{ marginLeft: 8, fontSize: 12 }}>
          Its value is over 1 MiB, the preview's limit for one message: build rules on recorded messages instead.
        </span>
      )}
      {open && (
        <RowMenu label="Build a rule from this message" trigger={trigger} onClose={() => setOpen(false)} items={[
          { label: 'Message tagging rules', disabled: false, run: () => go(`/topics/${enc(topic)}/tagging?data=message`) },
          ...fed.map(t => ({ label: `Entity matchers · ${t}`, disabled: false, run: () => go(`/topics/${enc(topic)}/matchers/${enc(t)}?data=message`) })),
        ]} />
      )}
    </div>
  )
}
