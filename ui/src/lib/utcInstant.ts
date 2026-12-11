/** `YYYY-MM-DD hh:mm:ss UTC`, whatever offset and precision the instant was written with; '—' for null or unparseable. */
export function fmtUtcInstant(iso: string | null): string {
  if (iso === null) return '—'
  const t = Date.parse(iso)
  if (!Number.isFinite(t)) return '—'
  return `${new Date(t).toISOString().slice(0, 19).replace('T', ' ')} UTC`
}
