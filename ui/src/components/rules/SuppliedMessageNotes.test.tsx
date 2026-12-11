// @vitest-environment jsdom
import { afterEach, describe, expect, it } from 'vitest'
import { cleanup, render, screen } from '@testing-library/react'
import { SuppliedMessageNotes } from './SuppliedMessageNotes'

afterEach(cleanup)

const msg = { key: null, value: null, headers: [] }

describe('SuppliedMessageNotes', () => {
  it.each([
    ['nothing in another mode', 'latest' as const, { message: null, binary: false }, null],
    ['nothing for a text message', 'message' as const, { message: { ...msg, value: '{}' }, binary: false }, null],
    ['the binary note', 'message' as const, { message: msg, binary: true }, /binary value: value rules can't be tested on it/],
    ['the lost-message note after a reload', 'message' as const, { message: null, binary: false }, /handed-over message is no longer available/],
  ])('%s', (_n, data, handed, text) => {
    const { container } = render(<SuppliedMessageNotes data={data} handed={handed} />)
    if (text) expect(screen.getByText(text)).toBeTruthy()
    else expect(container.textContent).toBe('')
  })
})
