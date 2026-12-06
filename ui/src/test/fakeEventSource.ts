import { vi } from 'vitest'

type Listener = (e: MessageEvent) => void

/** Minimal EventSource for hook tests: emit named events, open/fail the connection. */
export class FakeEventSource {
  static instances: FakeEventSource[] = []
  readonly url: string
  onopen: ((e: Event) => void) | null = null
  onerror: ((e: Event) => void) | null = null
  closed = false
  private readonly listeners = new Map<string, Set<Listener>>()

  constructor(url: string | URL) {
    this.url = String(url)
    FakeEventSource.instances.push(this)
  }

  addEventListener(name: string, l: Listener): void {
    if (!this.listeners.has(name)) this.listeners.set(name, new Set())
    this.listeners.get(name)!.add(l)
  }

  removeEventListener(name: string, l: Listener): void {
    this.listeners.get(name)?.delete(l)
  }

  close(): void {
    this.closed = true
  }

  open(): void {
    this.onopen?.(new Event('open'))
  }

  fail(): void {
    this.onerror?.(new Event('error'))
  }

  emit(name: string, data: unknown): void {
    const e = new MessageEvent(name, { data: typeof data === 'string' ? data : JSON.stringify(data) })
    this.listeners.get(name)?.forEach(l => l(e))
  }

  static install(): void {
    FakeEventSource.instances = []
    vi.stubGlobal('EventSource', FakeEventSource)
  }

  static latest(): FakeEventSource {
    const s = FakeEventSource.instances.at(-1)
    if (!s) throw new Error('no EventSource was created')
    return s
  }
}
