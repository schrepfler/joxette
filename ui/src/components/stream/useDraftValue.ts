import { useEffect, useState } from 'react'

/**
 * The text being typed into a box that shows a committed `value`: null while nothing is typed. `edit` takes new text
 * (and clears the invalid mark), `markInvalid` flags text that was refused, `restore` drops the text. When `value`
 * changes under the box (the URL, a list loading) the text is dropped, so the box shows the new value.
 */
export function useDraftValue<T>(value: T) {
  const [draft, setDraft] = useState<string | null>(null)
  const [invalid, setInvalid] = useState(false)
  useEffect(() => {
    setDraft(null)
    setInvalid(false)
  }, [value])
  const edit = (text: string) => {
    setDraft(text)
    setInvalid(false)
  }
  const restore = () => {
    setDraft(null)
    setInvalid(false)
  }
  return { draft, invalid, edit, restore, markInvalid: () => setInvalid(true) }
}
