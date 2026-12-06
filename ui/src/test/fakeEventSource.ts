import { vi } from 'vitest'

type Listener = (e: MessageEvent) => void

/** Minimal EventSource for hook tests: emit named events, open/fail the connection. */
export class FakeEventSource {
  static instances: FakeEventSource[] = []
  readonly url: string
  onopen: ((e: Event) => void) | null = null
  onerror: ((e: Event) => void) | null = null
  closed = false
  /** 0 connecting, 1 open, 2 closed (the browser gave up; no automatic reconnect). */
  readyState = 0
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
    this.readyState = 2
  }

  open(): void {
    this.readyState = 1
    this.onopen?.(new Event('open'))
  }

  /** A connection error; `closed` = the browser will not retry (readyState CLOSED). */
  fail(closed = false): void {
    this.readyState = closed ? 2 : 0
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
