import { useId } from 'react'
import { DropdownMenu } from 'radix-ui'
import type { SunMenuItem } from './elementMenus'

export interface ElementMenuProps {
  items: SunMenuItem[]
  anchor: DOMRect
  onPick(item: SunMenuItem): void
  onClose(): void
}

const itemStyle = { display: 'grid', gap: 2, padding: '4px 10px', cursor: 'pointer', outline: 'none' } as const

export function ElementMenu({ items, anchor, onPick, onClose }: ElementMenuProps) {
  const id = useId()
  const groups: { name: string; items: SunMenuItem[] }[] = [
    { name: 'View', items: items.filter((i) => i.group === 'view') },
    { name: 'Next event', items: items.filter((i) => i.group === 'next') },
    { name: 'SOL', items: items.filter((i) => i.group === 'sol') },
    { name: 'Recipes', items: items.filter((i) => i.group === 'recipe') },
  ].filter((g) => g.items.length > 0)
  return (
    <DropdownMenu.Root open onOpenChange={(open) => { if (!open) onClose() }}>
      <DropdownMenu.Trigger asChild>
        <span aria-hidden style={{ position: 'fixed', left: anchor.left, top: anchor.top, width: 1, height: 1, opacity: 0, pointerEvents: 'none' }} />
      </DropdownMenu.Trigger>
      <DropdownMenu.Portal>
        <DropdownMenu.Content align="start" sideOffset={4} onCloseAutoFocus={(e) => e.preventDefault()}
          style={{ background: 'var(--surface-paper)', border: '1px solid var(--rule)', minWidth: 220, zIndex: 50, padding: '4px 0',
            // saved recipes have no limit: the list scrolls rather than leaving the window
            maxHeight: 'var(--radix-dropdown-menu-content-available-height)', overflowY: 'auto' }}>
          {groups.map((g, gi) => (
            <DropdownMenu.Group key={g.name}>
              {gi > 0 && <DropdownMenu.Separator style={{ height: 1, background: 'var(--rule)', margin: '4px 0' }} />}
              <DropdownMenu.Label style={{ padding: '2px 10px', fontSize: 11, color: 'var(--ink-secondary)' }}>{g.name}</DropdownMenu.Label>
              {g.items.map((item) => {
                // a reason that is all the item says is shown once
                const why = item.disabledReason !== item.label ? item.disabledReason : undefined
                return (
                // A disabled item stays focusable (Radix would skip it) so keyboard and screen-reader users hear why.
                <DropdownMenu.Item key={item.id} aria-disabled={item.disabledReason !== undefined ? true : undefined}
                  aria-describedby={why !== undefined ? `${id}-${item.id}-why` : undefined}
                  onSelect={(e) => { if (item.disabledReason !== undefined) e.preventDefault(); else onPick(item) }}
                  style={{ ...itemStyle, opacity: item.disabledReason ? 0.55 : 1, cursor: item.disabledReason ? 'not-allowed' : 'pointer' }}>
                  <span>
                    {item.label}
                    {item.saved && <span style={{ fontSize: 11, color: 'var(--ink-secondary)' }}> saved</span>}
                  </span>
                  {item.disabledReason
                    ? why && <span id={`${id}-${item.id}-why`} style={{ fontSize: 11, color: 'var(--ink-secondary)' }}>{why}</span>
                    : item.preview && <code style={{ fontFamily: 'var(--font-mono)', fontSize: 11, color: 'var(--ink-secondary)' }}>{item.preview}</code>}
                </DropdownMenu.Item>
                )
              })}
            </DropdownMenu.Group>
          ))}
        </DropdownMenu.Content>
      </DropdownMenu.Portal>
    </DropdownMenu.Root>
  )
}
