// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { MessageView } from '../../lib/previewModel'
import { afterClose, MAX_MESSAGE_TABS, MESSAGES_TAB, MessageTabs, openTab } from './MessageTabs'

afterEach(cleanup)

const v = (key: string): MessageView => ({ key, result: { timestamp: '2026-12-11T10:00:00Z' }, messageType: null } as unknown as MessageView)
const keys = (tabs: MessageView[]) => tabs.map(t => t.key)

describe('openTab', () => {
  it('appends a new message and keeps an open one in place', () => {
    const tabs = openTab(openTab([], v('0:1'), '0:1'), v('0:2'), '0:2')
    expect(keys(tabs)).toEqual(['0:1', '0:2'])
    expect(keys(openTab(tabs, v('0:1'), '0:1'))).toEqual(['0:1', '0:2'])
  })

  it(`keeps at most ${MAX_MESSAGE_TABS}, closing the oldest that is not shown`, () => {
    let tabs: MessageView[] = []
    for (let i = 0; i < MAX_MESSAGE_TABS; i++) tabs = openTab(tabs, v(`0:${i}`), `0:${i}`)
    expect(keys(openTab(tabs, v('0:new'), '0:0'))).toEqual([...keys(tabs).filter(k => k !== '0:1'), '0:new'])
    expect(keys(openTab(tabs, v('0:new'), MESSAGES_TAB))).toEqual([...keys(tabs).slice(1), '0:new'])
  })
})

describe('afterClose', () => {
  const tabs = [v('a'), v('b'), v('c')]
  it.each([
    ['b', 'b', 'c'], // the shown tab closes: its right neighbour
    ['c', 'c', 'b'], // the last one: its left neighbour
    ['a', 'c', 'c'], // another tab closes: the shown one stays
  ])('closing %s while %s is shown shows %s', (key, shown, next) => {
    expect(afterClose(tabs, key, shown)).toBe(next)
  })
  it('closing the only message tab goes back to the messages', () => {
    expect(afterClose([v('a')], 'a', 'a')).toBe(MESSAGES_TAB)
  })
})

describe('MessageTabs', () => {
  const setup = (shown: string) => {
    const onShow = vi.fn()
    const onClose = vi.fn()
    render(
      <MessageTabs messagesLabel="Messages" tabs={[v('0:1'), v('0:2')]} shown={shown} closable={k => k !== '0:1'}
        onShow={onShow} onClose={onClose} renderMessage={t => <div>message {t.key}</div>}>
        <div>the tables</div>
      </MessageTabs>,
    )
    return { onShow, onClose }
  }

  it('shows the tables under the messages tab and a message under its tab', () => {
    setup(MESSAGES_TAB)
    expect(screen.getByRole('tabpanel').textContent).toBe('the tables')
    expect(screen.getByRole('tab', { name: 'Messages' }).getAttribute('aria-selected')).toBe('true')
    cleanup()
    setup('0:2')
    expect(screen.getByRole('tabpanel').textContent).toBe('message 0:2')
    expect(screen.getByRole('tabpanel').getAttribute('aria-labelledby')).toBe(screen.getByRole('tab', { name: '0:2' }).id)
  })

  it('closes by its button or Delete, and only closable tabs', () => {
    const { onClose } = setup('0:2')
    expect(screen.queryByRole('button', { name: 'Close message 0:1' })).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Close message 0:2' }))
    expect(onClose).toHaveBeenCalledWith('0:2')
    fireEvent.keyDown(screen.getByRole('tab', { name: '0:2' }), { key: 'Delete' })
    expect(onClose).toHaveBeenCalledTimes(2)
  })

  it.each([
    ['ArrowRight', '0:2', MESSAGES_TAB],
    ['ArrowLeft', MESSAGES_TAB, '0:2'],
    ['Home', '0:2', MESSAGES_TAB],
    ['End', MESSAGES_TAB, '0:2'],
  ])('%s from %s shows %s', (key, from, to) => {
    const { onShow } = setup(from)
    fireEvent.keyDown(screen.getByRole('tablist'), { key })
    expect(onShow).toHaveBeenCalledWith(to)
  })
})
