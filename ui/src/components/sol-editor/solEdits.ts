// Pure SOL text edits for the replay-stream editor. Every function takes the query
// text and returns changes against it (offsets into the ORIGINAL text, ascending,
// non-overlapping) or a refusal with a reason the UI shows. Tokens are found with a
// small scanner that skips string literals and comments, never with regexes over raw text.

export interface TextChange {
  from: number;
  to: number;
  insert: string;
}
export interface SolEdit {
  changes: TextChange[];
  /** The name the target now has. */
  tag?: string;
}
export type Refusal = { refused: string };
export interface ElementRef {
  kind: 'tag' | 'gap';
  label: string | null;
  sourceStart: number;
  sourceEnd: number;
}
export type TimingRule =
  | { kind: 'cut' }
  | { kind: 'cap'; ms: number }
  | { kind: 'fixed'; ms: number }
  | { kind: 'scale'; factor: number };
export type TimingScope = 'this' | 'from-here';

export const isRefusal = (x: unknown): x is Refusal =>
  typeof x === 'object' && x !== null && 'refused' in x && typeof (x as Refusal).refused === 'string';

const STALE: Refusal = { refused: 'The query changed — run the preview again' };

// --- scanner -----------------------------------------------------------------------------

type TokKind = 'ident' | 'string' | 'comment' | 'number' | 'punct';
interface Tok {
  kind: TokKind;
  text: string;
  start: number;
  end: number;
}

function scan(query: string): Tok[] {
  const toks: Tok[] = [];
  let i = 0;
  const n = query.length;
  while (i < n) {
    const c = query[i];
    if (/\s/.test(c)) {
      i++;
    } else if (c === '/' && query[i + 1] === '/') {
      let j = i;
      while (j < n && query[j] !== '\n') j++;
      toks.push({ kind: 'comment', text: query.slice(i, j), start: i, end: j });
      i = j;
    } else if (c === "'") {
      let j = i + 1;
      while (j < n && query[j] !== "'") j += query[j] === '\\' ? 2 : 1;
      j = Math.min(n, j + 1);
      toks.push({ kind: 'string', text: query.slice(i, j), start: i, end: j });
      i = j;
    } else if (/[A-Za-z_]/.test(c)) {
      let j = i + 1;
      while (j < n && /\w/.test(query[j])) j++;
      toks.push({ kind: 'ident', text: query.slice(i, j), start: i, end: j });
      i = j;
    } else if (/\d/.test(c)) {
      const m = /^\d+(?:\.\d+)?[A-Za-z]*/.exec(query.slice(i))!;
      toks.push({ kind: 'number', text: m[0], start: i, end: i + m[0].length });
      i += m[0].length;
    } else {
      const two = query.slice(i, i + 2);
      const text = ['>>', '!=', '<=', '>=', '=='].includes(two) ? two : c;
      toks.push({ kind: 'punct', text, start: i, end: i + text.length });
      i += text.length;
    }
  }
  return toks;
}

const STATEMENT_KEYWORDS = new Set(['match', 'filter', 'set', 'replace', 'combine', 'param']);
const KEYWORDS = new Set([
  'match', 'filter', 'set', 'replace', 'combine', 'param', 'split', 'with', 'null', 'if', 'and', 'or',
  'not', 'in', 'between', 'true', 'false', 'start', 'end', 'by', 'as', 'where', 'then', 'else',
]);
const IMPLICIT = new Set(['PREFIX', 'SUFFIX', 'MATCHED', 'SEQ']);
const RESERVED_DIMS = new Set(['name', 'ts', 'topic', 'partition', 'offset', 'recorded_at', 'key', 'entity_id', 'message_type', 'dt', 'pace']);
const FUNCTIONS = new Set([
  'after', 'abs', 'all', 'any', 'array_extract', 'array_position', 'array_remove', 'array_to_string', 'avg',
  'ceiling', 'coalesce', 'concat', 'date', 'datepart', 'datetime', 'duration', 'edit_distance', 'flatten',
  'floor', 'geo_area', 'geo_centroid', 'geo_contains', 'geo_distance', 'geo_intersection', 'geo_overlap',
  'greatest', 'if', 'least', 'length', 'log', 'lower', 'max', 'min', 'now', 'position', 'rand',
  'regex_count', 'regex_replace', 'regex_substr', 'round', 'strlen', 'sum', 'time_bucket', 'time', 'unique',
  'upper',
]);
const IDENT = /^[A-Za-z_]\w*$/;

/** Whether `name` can stand as an event in a match pattern (an identifier, not a keyword). */
export function isPatternEvent(name: string): boolean {
  return IDENT.test(name) && !KEYWORDS.has(name);
}

function forbiddenName(name: string): boolean {
  return KEYWORDS.has(name) || IMPLICIT.has(name) || RESERVED_DIMS.has(name) || FUNCTIONS.has(name);
}

interface Statement {
  keyword: string;
  toks: Tok[]; // comments removed
}

function statements(query: string, toks: Tok[]): Statement[] {
  const out: Statement[] = [];
  for (const t of toks) {
    if (t.kind === 'comment') continue;
    const lineStart = query.slice(query.lastIndexOf('\n', t.start - 1) + 1, t.start).trim() === '';
    if (t.kind === 'ident' && STATEMENT_KEYWORDS.has(t.text) && lineStart) {
      out.push({ keyword: t.text, toks: [t] });
    } else if (out.length > 0) {
      out[out.length - 1].toks.push(t);
    }
  }
  return out;
}

interface PatternEl {
  start: number;
  end: number;
  text: string;
  /** Position of this element within its match statement's pattern, and that pattern's length. */
  index: number;
  count: number;
  /** Offsets of the elements around it, for collapsing. */
  prev?: PatternEl;
  next?: PatternEl;
}

/** Index in `st.toks` where the pattern begins and the `if` that ends it (or length). */
function patternRange(st: Statement): [number, number] {
  let from = 1;
  if (st.toks[1]?.kind === 'ident' && st.toks[1].text === 'split') from = 2;
  let depth = 0;
  let to = st.toks.length;
  for (let i = from; i < st.toks.length; i++) {
    const t = st.toks[i];
    if (t.text === '(' || t.text === '{') depth++;
    else if (t.text === ')' || t.text === '}') depth--;
    else if (depth === 0 && t.kind === 'ident' && t.text === 'if') {
      to = i;
      break;
    }
  }
  return [from, to];
}

function patternsOf(query: string): PatternEl[][] {
  const result: PatternEl[][] = [];
  for (const st of statements(query, scan(query))) {
    if (st.keyword !== 'match') continue;
    const [from, to] = patternRange(st);
    const groups: Tok[][] = [[]];
    let depth = 0;
    for (let i = from; i < to; i++) {
      const t = st.toks[i];
      if (t.text === '(' || t.text === '{') depth++;
      else if (t.text === ')' || t.text === '}') depth--;
      if (depth === 0 && t.text === '>>') groups.push([]);
      else groups[groups.length - 1].push(t);
    }
    const els: PatternEl[] = groups
      .filter((g) => g.length > 0)
      .map((g, index, all) => ({
        start: g[0].start,
        end: g[g.length - 1].end,
        text: query.slice(g[0].start, g[g.length - 1].end),
        index,
        count: all.length,
      }));
    els.forEach((e, i) => {
      e.prev = els[i - 1];
      e.next = els[i + 1];
    });
    result.push(els);
  }
  return result;
}

const ELEMENT = /^(?:(\*)|([A-Za-z_]\w*)(\([^()]*\))?(?:[+*?]|\{[^{}]*\})?)$/;

interface Parsed {
  gap: boolean;
  /** Tag name when the element is `Name(...)`. */
  tag: string | null;
  /** The bare event when the element is a plain event name. */
  bare: string | null;
  anchor: boolean;
}

function parseElement(text: string): Parsed | null {
  const m = ELEMENT.exec(text);
  if (!m) return null;
  if (m[1]) return { gap: true, tag: null, bare: null, anchor: false };
  const id = m[2];
  if (m[3] !== undefined) return { gap: id !== null && m[3] === '()', tag: id, bare: null, anchor: false };
  return { gap: false, tag: null, bare: id, anchor: id === 'start' || id === 'end' };
}

function findElement(query: string, el: ElementRef): { pe: PatternEl; parsed: Parsed } | Refusal {
  for (const pattern of patternsOf(query)) {
    for (const pe of pattern) {
      if (pe.start === el.sourceStart && pe.end === el.sourceEnd) {
        const parsed = parseElement(pe.text);
        return parsed ? { pe, parsed } : STALE;
      }
    }
  }
  return STALE;
}

// --- public helpers ----------------------------------------------------------------------

export function formatSolDuration(ms: number): string {
  const v = Math.max(0, Math.round(ms));
  if (v === 0) return '0s';
  if (v % 86400000 === 0) return `${v / 86400000}d`;
  if (v % 3600000 === 0) return `${v / 3600000}h`;
  if (v % 60000 === 0) return `${v / 60000}min`;
  return `${Number((v / 1000).toFixed(3))}s`;
}

export function solString(value: string): string | Refusal {
  if (/['\\:]/.test(value)) {
    return { refused: `SOL can't write ${JSON.stringify(value)} as a string (it contains ', \\ or :)` };
  }
  return `'${value}'`;
}

export function patternTags(query: string): string[] {
  const tags: string[] = [];
  for (const st of statements(query, scan(query))) {
    if (st.keyword !== 'match') continue;
    const [from, to] = patternRange(st);
    let depth = 0;
    for (let i = from; i < to; i++) {
      const t = st.toks[i];
      if (t.text === '(' || t.text === '{') depth++;
      else if (t.text === ')' || t.text === '}') depth--;
      else if (depth === 0 && t.kind === 'ident' && st.toks[i + 1]?.text === '(' && !KEYWORDS.has(t.text) && !tags.includes(t.text)) {
        tags.push(t.text);
      }
    }
  }
  return tags;
}

/** Ranges of the tokens that reference or define the tag `name` (not events, strings, comments). */
function tagTokens(query: string, name: string): Tok[] {
  const found: Tok[] = [];
  for (const st of statements(query, scan(query))) {
    if (st.keyword === 'param') continue;
    const [pFrom, pTo] = st.keyword === 'match' ? patternRange(st) : [0, 0];
    const stack: boolean[] = []; // true = a tag constructor's parens (its content is event names)
    st.toks.forEach((t, i) => {
      if (t.text === '(') {
        const prev = st.toks[i - 1];
        stack.push(prev?.kind === 'ident' && !FUNCTIONS.has(prev.text) && !KEYWORDS.has(prev.text) && st.toks[i - 2]?.text !== '.');
        return;
      }
      if (t.text === ')') {
        stack.pop();
        return;
      }
      if (t.kind !== 'ident' || t.text !== name) return;
      if (stack.some(Boolean)) return;
      const prev = st.toks[i - 1];
      if (prev && (prev.text === '.' || prev.text === '$')) return;
      const inPattern = st.keyword === 'match' && i >= pFrom && i < pTo;
      if (inPattern && st.toks[i + 1]?.text !== '(') return; // a bare name in a pattern is an event
      found.push(t);
    });
  }
  return found;
}

function allIdents(query: string): Set<string> {
  return new Set(scan(query).filter((t) => t.kind === 'ident').map((t) => t.text));
}

function freshName(base: string, taken: Set<string>): string {
  if (!taken.has(base) && !forbiddenName(base)) return base;
  for (let i = 2; ; i++) {
    if (!taken.has(base + i)) return base + i;
  }
}

export function appendLine(query: string, line: string): TextChange {
  return { from: query.trimEnd().length, to: query.length, insert: `\n${line}` };
}

export function nameElement(query: string, el: ElementRef): SolEdit | Refusal {
  const found = findElement(query, el);
  if (isRefusal(found)) return found;
  const { pe, parsed } = found;
  if (parsed.anchor) return { refused: `"${pe.text}" is an anchor and can't be named` };
  if (parsed.tag !== null) return { changes: [], tag: parsed.tag };
  const taken = allIdents(query);
  if (parsed.gap) {
    let i = 1;
    while (taken.has(`Gap${i}`)) i++;
    const tag = `Gap${i}`;
    return { changes: [{ from: pe.start, to: pe.start, insert: `${tag}()` }], tag };
  }
  const event = parsed.bare!;
  const tag = freshName(event[0].toUpperCase() + event.slice(1), taken);
  return { changes: [{ from: pe.start, to: pe.start + event.length, insert: `${tag}(${event})` }], tag };
}

function timingLine_(target: string, rule: TimingRule): string {
  switch (rule.kind) {
    case 'cut':
      return `set ${target}.pace = 0s`;
    case 'cap':
      return `set ${target}.pace = least(${target}.dt, ${formatSolDuration(rule.ms)})`;
    case 'fixed':
      return `set ${target}.pace = ${formatSolDuration(rule.ms)}`;
    case 'scale':
      return `set ${target}.pace = ${target}.dt / ${rule.factor}`;
  }
}

export function timingLine(target: string, rule: TimingRule): string {
  return timingLine_(target, rule);
}

function ruleRefusal(rule: TimingRule): Refusal | null {
  if (rule.kind === 'scale' && !(Number.isFinite(rule.factor) && rule.factor > 0)) {
    return { refused: 'The speed-up factor must be greater than 0' };
  }
  if ((rule.kind === 'cap' || rule.kind === 'fixed') && !(Number.isFinite(rule.ms) && rule.ms >= 0)) {
    return { refused: 'The duration must be 0 or more' };
  }
  return null;
}

export function timingEdit(
  query: string,
  target: ElementRef | 'PREFIX' | 'SUFFIX',
  scope: TimingScope,
  rule: TimingRule,
): SolEdit | Refusal {
  const bad = ruleRefusal(rule);
  if (bad) return bad;
  let tag: string;
  let changes: TextChange[] = [];
  if (target === 'PREFIX' || target === 'SUFFIX') {
    tag = target;
  } else {
    const named = nameElement(query, target);
    if (isRefusal(named)) return named;
    tag = named.tag!;
    changes = named.changes;
  }
  const ref = scope === 'this' ? tag : `after(${tag})`;
  return { changes: [...changes, appendLine(query, timingLine(ref, rule))], tag };
}

export function renameTag(query: string, from: string, to: string): SolEdit | Refusal {
  if (!IDENT.test(to)) return { refused: `"${to}" is not a valid name` };
  if (forbiddenName(to)) return { refused: `"${to}" is reserved` };
  if (!patternTags(query).includes(from)) return { refused: `There is no tag ${from}` };
  if (from === to) return { changes: [], tag: to };
  if (allIdents(query).has(to)) return { refused: `"${to}" is already used in the query` };
  const changes = tagTokens(query, from).map((t) => ({ from: t.start, to: t.end, insert: to }));
  return { changes, tag: to };
}

export function removeFromPattern(query: string, el: ElementRef): SolEdit | Refusal {
  const found = findElement(query, el);
  if (isRefusal(found)) return found;
  const { pe, parsed } = found;
  if (parsed.anchor) return { refused: `"${pe.text}" is an anchor and can't be removed` };
  if (parsed.gap && parsed.tag === null) return { refused: 'This is already a gap' };
  if (parsed.tag !== null) {
    const others = tagTokens(query, parsed.tag).filter((t) => t.start < pe.start || t.start >= pe.end);
    if (others.length > 0) return { refused: `Remove the lines using ${parsed.tag} first` };
  }
  const bareGap = (e?: PatternEl) => e !== undefined && e.text === '*';
  if (bareGap(pe.next)) return { changes: [{ from: pe.start, to: pe.next!.start, insert: '' }] };
  if (bareGap(pe.prev)) return { changes: [{ from: pe.prev!.end, to: pe.end, insert: '' }] };
  return { changes: [{ from: pe.start, to: pe.end, insert: '*' }] };
}

export function addToPattern(
  query: string,
  where: { kind: 'prefix' | 'suffix' | 'gap'; el?: ElementRef; firstStart?: number; lastEnd?: number },
  event: string,
): SolEdit | Refusal {
  if (!isPatternEvent(event)) {
    return { refused: `SOL can't write "${event}" as an event name in a pattern` };
  }
  if (where.kind === 'gap') {
    if (!where.el) return STALE;
    const found = findElement(query, where.el);
    if (isRefusal(found)) return found;
    if (found.pe.text !== '*') return { refused: 'Only an unnamed gap can take an event' };
    return { changes: [{ from: found.pe.start, to: found.pe.end, insert: `* >> ${event} >> *` }] };
  }
  const patterns = patternsOf(query).filter((p) => p.length > 0);
  if (where.kind === 'prefix') {
    if (!patterns.some((p) => p[0].start === where.firstStart)) return STALE;
    return { changes: [{ from: where.firstStart!, to: where.firstStart!, insert: `${event} >> * >> ` }] };
  }
  if (!patterns.some((p) => p[p.length - 1].end === where.lastEnd)) return STALE;
  return { changes: [{ from: where.lastEnd!, to: where.lastEnd!, insert: ` >> * >> ${event}` }] };
}

export function onlySessionsWith(query: string, event: string): SolEdit | Refusal {
  const s = solString(event);
  if (isRefusal(s)) return s;
  return { changes: [appendLine(query, `filter ${s} in SEQ.name`)] };
}

export function excludeEntity(query: string, entityId: string): SolEdit | Refusal {
  const s = solString(entityId);
  if (isRefusal(s)) return s;
  return { changes: [appendLine(query, `filter SEQ.entity_id != ${s}`)] };
}

export function dropPrefix(query: string): SolEdit {
  return { changes: [appendLine(query, 'replace PREFIX with null')] };
}

export function removeElementEvents(query: string, el: ElementRef): SolEdit | Refusal {
  const named = nameElement(query, el);
  if (isRefusal(named)) return named;
  return { changes: [...named.changes, appendLine(query, `replace ${named.tag} with null`)], tag: named.tag };
}

export interface PathStep {
  name: string;
  kind: 'event' | 'tag' | 'gap';
  element: number | null;
}

/**
 * Narrows the single `match` to one sunburst path: `start >> <prefix events> >>` before the first pattern element
 * and ` >> <suffix events>` after the last. A path ending inside the prefix gets `start >> e1 >> … >> * >> `.
 * A path whose first element is not the pattern's first (that element matched nothing) is refused.
 */
export function keepOnlyPath(
  query: string,
  path: PathStep[],
  pattern: { firstStart: number; lastEnd: number; elements: number[] },
): SolEdit | Refusal {
  if (patternsOf(query).length !== 1) return { refused: 'Only for queries with one match' };
  const reshaped = statements(query, scan(query)).some(
    (st) => st.keyword === 'replace' && (st.toks[1]?.text === 'PREFIX' || st.toks[1]?.text === 'SUFFIX'));
  if (reshaped) return { refused: 'Not available while the query reshapes the prefix or suffix' };
  const prefix: string[] = [];
  const suffix: string[] = [];
  const elements: number[] = [];
  for (const step of path) {
    if (step.kind === 'event') {
      if (!isPatternEvent(step.name)) return { refused: `"${step.name}" can't be written as a pattern event` };
      (elements.length === 0 ? prefix : suffix).push(step.name);
    } else if (step.element !== null) {
      elements.push(step.element);
    }
  }
  const orderRefusal = { refused: "This path's order differs from the pattern" };
  // An element that matched no events is absent from the path: the elements only need to ascend in pattern order.
  const order = elements.map((e) => pattern.elements.indexOf(e));
  if (order.some((o, i) => o < 0 || (i > 0 && o <= order[i - 1]))) return orderRefusal;
  // The prefix is written before the pattern's first element, so the path must contain it.
  if (order.length > 0 && order[0] !== 0) return { refused: "This path starts after the pattern's first element" };
  if (path.length === 0) return { changes: [] };

  const hasStart = /\bstart\s*>>\s*$/.test(query.slice(0, pattern.firstStart));
  const lead = (hasStart ? '' : 'start >> ') + prefix.map((e) => `${e} >> `).join('') + (elements.length === 0 ? '* >> ' : '');
  const changes: TextChange[] = [];
  if (lead !== '') changes.push({ from: pattern.firstStart, to: pattern.firstStart, insert: lead });
  if (suffix.length > 0) changes.push({ from: pattern.lastEnd, to: pattern.lastEnd, insert: suffix.map((e) => ` >> ${e}`).join('') });
  return { changes };
}
