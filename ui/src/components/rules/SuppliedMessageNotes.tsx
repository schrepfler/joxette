import type { SuppliedMessage } from '../../api/ruleEditor'

/** Notes about a message handed over from the broker page (spec 3.3), shown with the editor's banners. */
export function SuppliedMessageNotes({ data, handed }: {
  data: 'latest' | 'window' | 'message'
  handed: { message: SuppliedMessage | null; binary: boolean }
}) {
  if (data !== 'message') return null
  if (!handed.message) {
    return (
      <div className="re-banner" role="status">
        The handed-over message is no longer available (it is kept only while navigating, never in the link): the
        preview shows the latest messages. Pick a message on the broker topic page again to preview it.
      </div>
    )
  }
  if (handed.binary) return <div className="re-banner warn">binary value: value rules can't be tested on it (key and header rules can)</div>
  return null
}
