import { DropdownMenu } from 'radix-ui'
import type { MenuItem } from './elementMenus'

export interface ElementMenuProps {
  items: MenuItem[]
  anchor: DOMRect
  onPick(item: MenuItem): void
  onClose(): void
}

const itemStyle = { display: 'grid', gap: 2, padding: '4px 10px', cursor: 'pointer', outline: 'none' } as const

export function ElementMenu({ items, anchor, onPick, onClose }: ElementMenuProps) {
  const groups: { name: string; items: MenuItem[] }[] = [
    { name: 'View', items: items.filter((i) => i.group === 'view') },
    { name: 'SOL', items: items.filter((i) => i.group === 'sol') },
  ].filter((g) => g.items.length > 0)
  return (
    <DropdownMenu.Root open onOpenChange={(open) => { if (!open) onClose() }}>
      <DropdownMenu.Trigger asChild>
        <span aria-hidden style={{ position: 'fixed', left: anchor.left, top: anchor.top, width: 1, height: 1, opacity: 0, pointerEvents: 'none' }} />
      </DropdownMenu.Trigger>
      <DropdownMenu.Portal>
        <DropdownMenu.Content align="start" sideOffset={4} onCloseAutoFocus={(e) => e.preventDefault()}
          style={{ background: 'var(--surface-paper)', border: '1px solid var(--rule)', minWidth: 220, zIndex: 50, padding: '4px 0' }}>
          {groups.map((g, gi) => (
            <DropdownMenu.Group key={g.name}>
              {gi > 0 && <DropdownMenu.Separator style={{ height: 1, background: 'var(--rule)', margin: '4px 0' }} />}
              <DropdownMenu.Label style={{ padding: '2px 10px', fontSize: 11, color: 'var(--ink-secondary)' }}>{g.name}</DropdownMenu.Label>
              {g.items.map((item) => (
                <DropdownMenu.Item key={item.id} disabled={item.disabledReason !== undefined} title={item.disabledReason}
                  onSelect={() => onPick(item)}
                  style={{ ...itemStyle, opacity: item.disabledReason ? 0.55 : 1 }}>
                  <span>{item.label}</span>
                  {item.disabledReason
                    ? <span style={{ fontSize: 11, color: 'var(--ink-secondary)' }}>{item.disabledReason}</span>
                    : item.preview && <code style={{ fontFamily: 'var(--font-mono)', fontSize: 11, color: 'var(--ink-secondary)' }}>{item.preview}</code>}
                </DropdownMenu.Item>
              ))}
            </DropdownMenu.Group>
          ))}
        </DropdownMenu.Content>
      </DropdownMenu.Portal>
    </DropdownMenu.Root>
  )
}
