// Pure SOL text edits for the replay-stream editor. Every function takes the query
// text and returns changes against it (offsets into the ORIGINAL text, ascending,
// non-overlapping) or a refusal with a reason the UI shows. Tokens are found with a
// small scanner that cuts the text as the server's lexer (TokenStream.java) does, never with regexes over raw text.

import { parseParam, solDurationMs, type ParamValue, type SolParam } from './solParams';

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
  /** `text`: the literal to write instead of `ms` formatted. With `param`, it is the default of a new parameter of that name. */
  | { kind: 'cap'; ms: number; text?: string; param?: string }
  | { kind: 'fixed'; ms: number; text?: string; param?: string }
  | { kind: 'scale'; factor: number };
export type TimingScope = 'this' | 'from-here';

export const isRefusal = (x: unknown): x is Refusal =>
  typeof x === 'object' && x !== null && 'refused' in x && typeof (x as Refusal).refused === 'string';

const STALE: Refusal = { refused: 'The query changed — run the preview again' };

// --- scanner -----------------------------------------------------------------------------

/** `word` is anything else the lexer reads as one word: `$cap`, `@A`, `2fa` is a `number`, non-Latin letters. */
type TokKind = 'ident' | 'string' | 'comment' | 'number' | 'word' | 'punct';
export interface Tok {
  kind: TokKind;
  text: string;
  start: number;
  end: number;
  /** A string whose closing quote is missing: it runs to the end of the text. */
  unclosed?: true;
}

// The lexer's whitespace is ASCII only, so a no-break space belongs to a word.
const SPACE = /[ \t\n\v\f\r]/;
const TOKEN = /(\/\/[^\n]*)|(>>|<=|>=|!=)|(\d+\.\d+[A-Za-z]*)|([()[\]{},.^*+?/=<>\-|:])|([^ \t\n\v\f\r()[\]{},.^*+?/=<>\-|:']+)/y;
const IDENT = /^[A-Za-z_]\w*$/;

/** Offset after the string starting at `start` (`''` inside is a quote), or -1 when it is never closed. */
function stringEnd(text: string, start: number): number {
  for (let i = start + 1; ; i += 2) {
    i = text.indexOf("'", i);
    if (i < 0) return -1;
    if (text[i + 1] !== "'") return i + 1;
  }
}

/** The tokens of a SOL text, comments included. A quoted text is one token, whatever it contains. */
export function scanSol(query: string): Tok[] {
  const toks: Tok[] = [];
  let i = 0;
  while (i < query.length) {
    if (SPACE.test(query[i])) {
      i++;
      continue;
    }
    if (query[i] === "'") {
      const end = stringEnd(query, i);
      const tok: Tok = { kind: 'string', text: query.slice(i, end < 0 ? undefined : end), start: i, end: end < 0 ? query.length : end };
      if (end < 0) tok.unclosed = true;
      toks.push(tok);
      i = tok.end;
      continue;
    }
    TOKEN.lastIndex = i;
    const m = TOKEN.exec(query)!; // the groups cover every character but whitespace and a quote
    const text = m[0];
    const kind: TokKind = m[1] ? 'comment' : m[3] ? 'number' : m[5] === undefined ? 'punct'
      : IDENT.test(text) ? 'ident' : /^\d/.test(text) ? 'number' : 'word';
    toks.push({ kind, text, start: i, end: i + text.length });
    i += text.length;
  }
  return toks;
}

/** What a token says: a quoted text without its quotes, any other token as it is. */
export function unquoted(t: Tok): string {
  return t.kind === 'string' ? t.text.slice(1, t.unclosed ? undefined : -1).replaceAll("''", "'") : t.text;
}

/** `query` with comments and the inside of quoted texts blanked, offsets kept: safe to search with regexes. */
export function maskSol(query: string): string {
  let out = '';
  let at = 0;
  for (const t of scanSol(query)) {
    if (t.kind !== 'comment' && t.kind !== 'string') continue;
    const from = t.kind === 'string' ? t.start + 1 : t.start;
    const to = t.kind === 'string' && !t.unclosed ? t.end - 1 : t.end;
    out += query.slice(at, from) + ' '.repeat(to - from);
    at = to;
  }
  return out + query.slice(at);
}

const STATEMENT_KEYWORDS = new Set(['match', 'filter', 'set', 'replace', 'combine', 'param']);
const KEYWORDS = new Set([
  'match', 'filter', 'set', 'replace', 'combine', 'param', 'split', 'with', 'null', 'if', 'and', 'or',
  'not', 'in', 'between', 'true', 'false', 'start', 'end', 'by', 'as', 'where', 'then', 'else',
]);
const IMPLICIT = new Set(['PREFIX', 'SUFFIX', 'MATCHED', 'SEQ']);
export const RESERVED_DIMS = new Set(['name', 'ts', 'topic', 'partition', 'offset', 'recorded_at', 'key', 'entity_id', 'message_type', 'dt', 'pace']);
const FUNCTIONS = new Set([
  'after', 'before', 'abs', 'all', 'any', 'array_extract', 'array_position', 'array_remove', 'array_to_string', 'avg',
  'ceiling', 'coalesce', 'concat', 'date', 'datepart', 'datetime', 'duration', 'edit_distance', 'flatten',
  'floor', 'geo_area', 'geo_centroid', 'geo_contains', 'geo_distance', 'geo_intersection', 'geo_overlap',
  'greatest', 'if', 'least', 'length', 'log', 'lower', 'max', 'min', 'now', 'position', 'rand',
  'regex_count', 'regex_replace', 'regex_substr', 'round', 'strlen', 'sum', 'time_bucket', 'time', 'unique',
  'upper',
]);

// Read in any case where a pattern element starts: they end the pattern.
const PATTERN_ENDS = new Set([...STATEMENT_KEYWORDS, 'if']);
// Read in any case where an expression starts: a tag of that name can't be referenced.
const LITERALS = new Set(['true', 'false', 'null']);

/**
 * `name` as an event in a pattern: bare when the parser reads it as that one event name anywhere in a pattern, else quoted
 * (dots, spaces, keywords, `*`, the empty name, …; quotes never change what is matched).
 */
export function patternEvent(name: string): string {
  const plain = IDENT.test(name) && !KEYWORDS.has(name) && !PATTERN_ENDS.has(name.toLowerCase());
  return plain ? name : solString(name);
}

function forbiddenName(name: string): boolean {
  const lower = name.toLowerCase();
  return KEYWORDS.has(name) || PATTERN_ENDS.has(lower) || LITERALS.has(lower)
    || IMPLICIT.has(name) || RESERVED_DIMS.has(name) || FUNCTIONS.has(name);
}

export interface Statement {
  keyword: string;
  toks: Tok[]; // comments removed
}

/** After one of these a pattern or a list goes on, on the next line too. */
const GOES_ON = new Set(['>>', '|', ',', '(']);

/**
 * Whether the word `collapse` at a line start opens a statement, given the two tokens before it (comments left out) and
 * the next one on its line. `collapse` is also a name, of an event, a tag or a dimension, so unlike the keywords it needs
 * a name after it, and doesn't start a statement where the line before goes on. The highlighting uses this too.
 */
export function opensCollapse(beforePrev: string | undefined, prev: string | undefined, next: Tok | undefined): boolean {
  const opensPattern = prev === 'match' || (prev === 'split' && beforePrev === 'match');
  return isName(next) && !opensPattern && !GOES_ON.has(prev ?? '');
}

/** Whether `code[i]` starts a `collapse` statement. */
function startsCollapse(query: string, code: Tok[], i: number): boolean {
  const [t, next] = [code[i], code[i + 1]];
  if (t.text !== 'collapse' || next === undefined || query.slice(t.end, next.start).includes('\n')) return false;
  return opensCollapse(code[i - 2]?.text, code[i - 1]?.text, next);
}

export function statements(query: string, toks: Tok[]): Statement[] {
  const out: Statement[] = [];
  const code = toks.filter((t) => t.kind !== 'comment');
  for (const [i, t] of code.entries()) {
    const lineStart = query.slice(query.lastIndexOf('\n', t.start - 1) + 1, t.start).trim() === '';
    if (t.kind === 'ident' && lineStart && (STATEMENT_KEYWORDS.has(t.text) || startsCollapse(query, code, i))) {
      out.push({ keyword: t.text, toks: [t] });
    } else if (out.length > 0) {
      out[out.length - 1].toks.push(t);
    }
  }
  return out;
}

export interface PatternEl {
  start: number;
  end: number;
  text: string;
  toks: Tok[];
  /** Position of this element within its match statement's pattern, and that pattern's length. */
  index: number;
  count: number;
  /** Offsets of the elements around it, for collapsing. */
  prev?: PatternEl;
  next?: PatternEl;
}

/** Index in `st.toks` where the pattern begins and the `if` that ends it (or length). */
export function patternRange(st: Statement): [number, number] {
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

export function patternsOf(query: string): PatternEl[][] {
  const result: PatternEl[][] = [];
  for (const st of statements(query, scanSol(query))) {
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
        toks: g,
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

interface Parsed {
  gap: boolean;
  /** Tag name when the element is `Name(...)`. */
  tag: string | null;
  /** The event token when the element is a plain event name. */
  bare: Tok | null;
  anchor: boolean;
  /** The element is exactly one event, tagged or not: no quantifier, alternative or exclusion. */
  single: boolean;
}

export const isName = (t: Tok | undefined): t is Tok => t !== undefined && t.kind !== 'punct' && t.kind !== 'comment';

function parseElement(toks: Tok[]): Parsed | null {
  if (toks.length === 1 && toks[0].text === '*') return { gap: true, tag: null, bare: null, anchor: false, single: false };
  const [name] = toks;
  if (!isName(name)) return null;
  const tagged = toks[1]?.text === '(';
  if (tagged && name.kind !== 'ident') return null;
  const close = tagged ? toks.findIndex((t) => t.text === ')') : 0;
  if (close < 0) return null;
  const inside = tagged ? toks.slice(2, close) : [];
  const quantifier = toks.slice(close + 1);
  const quantified = quantifier.length > 0;
  if (quantified && !(quantifier.length === 1 && ['+', '*', '?'].includes(quantifier[0].text))
    && !(quantifier[0].text === '{' && quantifier.findIndex((t) => t.text === '}') === quantifier.length - 1)) return null;
  if (tagged) {
    return { gap: inside.length === 0, tag: name.text, bare: null, anchor: false, single: !quantified && inside.length === 1 && isName(inside[0]) };
  }
  const anchor = name.text === 'start' || name.text === 'end';
  return { gap: false, tag: null, bare: name, anchor, single: !quantified && !anchor };
}

/** What a pattern element's text is: whether it has a tag, and whether it is exactly one event. */
export function describeElement(text: string): { named: boolean; single: boolean } {
  const toks = scanSol(text).filter((t) => t.kind !== 'comment');
  return { named: toks[0]?.kind === 'ident' && toks[1]?.text === '(', single: parseElement(toks)?.single ?? false };
}

export function findElement(query: string, el: ElementRef): { pe: PatternEl; parsed: Parsed } | Refusal {
  for (const pattern of patternsOf(query)) {
    for (const pe of pattern) {
      if (pe.start === el.sourceStart && pe.end === el.sourceEnd) {
        const parsed = parseElement(pe.toks);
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

/** `value` as SOL text; a quote inside is written twice. */
export function solString(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

/** Whether a `collapse` statement can start at `pos`, the first text of its line. */
export function collapseCanStart(query: string, pos: number): boolean {
  const probe = `${query.slice(0, pos)}collapse x`;
  const st = statements(probe, scanSol(probe)).at(-1);
  return st?.keyword === 'collapse' && st.toks[0].start === pos;
}

/** Where the event name that `pos` is typing after `collapse` starts (`pos` itself when nothing is typed yet), or null. */
export function collapseNameStart(query: string, pos: number): number | null {
  const lineStart = query.lastIndexOf('\n', pos - 1) + 1;
  const m = /^([ \t]*)collapse([ \t]*)('[^']*|[^ \t']*)$/.exec(query.slice(lineStart, pos));
  // a quote needs no space before it: `pos` may be that quote's own position
  if (!m || (m[2] === '' && !(m[3] || query.slice(pos)).startsWith("'"))) return null;
  return collapseCanStart(query, lineStart + m[1].length) ? pos - m[3].length : null;
}

/** Whether `pos` lies in the pattern of a `match` (before its condition and the next statement). */
export function inPattern(query: string, pos: number): boolean {
  const before = query.slice(0, pos);
  const st = statements(before, scanSol(before)).at(-1);
  return st?.keyword === 'match' && patternRange(st)[1] === st.toks.length;
}

/**
 * Where the unquoted event text before `pos` starts: the first character after the last `>>`, `|`, `,`, `(`, `^` or the
 * `match [split]` of the pattern `pos` is in, or after its `collapse` (`pos` itself when nothing is typed yet). Null outside
 * a pattern and a `collapse`.
 */
export function eventTextStart(query: string, pos: number): number | null {
  const collapsed = collapseNameStart(query, pos);
  if (collapsed !== null) return collapsed;
  if (!inPattern(query, pos)) return null;
  const before = query.slice(0, pos);
  const { toks } = statements(before, scanSol(before)).at(-1)!;
  let at = toks.length - 1;
  const first = toks[1]?.text === 'split' ? 1 : 0; // the last keyword of `match` or `match split`
  while (at > first && !['>>', '|', ',', '(', '^'].includes(toks[at].text)) at--;
  return toks[at + 1]?.start ?? pos;
}

/** The tokens that name events in the patterns of a query, quoted ones included (compare them {@link unquoted}). */
export function patternEventTokens(query: string): Tok[] {
  const found: Tok[] = [];
  for (const pe of patternsOf(query).flat()) {
    const open = pe.toks.findIndex((t) => t.text === '(');
    if (open < 0) {
      const [t] = pe.toks;
      if (isName(t) && t.text !== 'start' && t.text !== 'end') found.push(t);
      continue;
    }
    const close = pe.toks.findIndex((t) => t.text === ')');
    found.push(...pe.toks.slice(open + 1, close < 0 ? undefined : close).filter(isName));
  }
  return found;
}

/** The tokens that name events after `collapse`, quoted ones included. */
export function collapseEventTokens(query: string): Tok[] {
  return statements(query, scanSol(query)).filter((st) => st.keyword === 'collapse').map((st) => st.toks[1]);
}

/**
 * The labels of the main pattern's elements (the first after those that only choose entities), in order: the tag, or the event's name for a bare event (the engine tags it
 * so). Gaps, anchors and untagged groups have none. Reads unfinished elements too (`match A(`).
 */
export function patternLabels(query: string): string[] {
  const labels = (patternsOf(query)[leadingFilters(query)] ?? []).map((pe) => pe.toks[0])
    .filter((t) => isName(t) && !t.unclosed && t.text !== 'start' && t.text !== 'end').map(unquoted);
  return [...new Set(labels)];
}

export function patternTags(query: string): string[] {
  const tags: string[] = [];
  for (const st of statements(query, scanSol(query))) {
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

/** Where a `replace` statement's replacement lies in its tokens: after `with`, up to `dims`. */
function replacementRange(st: Statement): { withAt: number; end: number } {
  const withAt = st.toks[2]?.text === '(' ? 5 : 2 // `replace after(X) with`
  // right after `with` or `>>`, `dims` is the name of a tag
  const dims = st.toks.findIndex((t, i) => i > withAt + 1 && t.text === 'dims' && st.toks[i - 1].text !== '>>')
  return { withAt, end: dims < 0 ? st.toks.length : dims }
}

/** Ranges of the tokens that reference or define the tag `name` (not events, strings, comments). */
function tagTokens(query: string, name: string): Tok[] {
  const found: Tok[] = [];
  for (const st of statements(query, scanSol(query))) {
    if (st.keyword === 'param' || st.keyword === 'collapse') continue; // no tags: `collapse` names an event
    const [pFrom, pTo] = st.keyword === 'match' ? patternRange(st) : [0, 0];
    const replacement = st.keyword === 'replace' ? replacementRange(st) : null;
    const replaces = (i: number) => replacement !== null && i > replacement.withAt && i < replacement.end;
    const stack: boolean[] = []; // true = parens whose content is event names
    st.toks.forEach((t, i) => {
      if (t.text === '(') {
        const prev = st.toks[i - 1];
        // in a replacement every `(` holds an event's name, with or without a constructor name before it
        stack.push(replaces(i)
          || (prev?.kind === 'ident' && !FUNCTIONS.has(prev.text) && !KEYWORDS.has(prev.text) && st.toks[i - 2]?.text !== '.'));
        return;
      }
      if (t.text === ')') {
        stack.pop();
        return;
      }
      // `X(@A)` copies the tag: one word inside the parentheses, the name after its `@`. Without a constructor
      // name, `(@A)` is an event called `@A`.
      if (t.text === `@${name}` && st.toks[i - 1]?.text === '(' && replaces(i - 2) && st.toks[i - 2].kind === 'ident') {
        found.push({ kind: 'ident', text: name, start: t.start + 1, end: t.end });
        return;
      }
      if (t.kind !== 'ident' || t.text !== name) return;
      if (stack.some(Boolean)) return;
      const prev = st.toks[i - 1];
      if (prev?.text === '.') return; // a field
      const inPattern = st.keyword === 'match' && i >= pFrom && i < pTo;
      if (inPattern && st.toks[i + 1]?.text !== '(') return; // a bare name in a pattern is an event
      found.push(t);
    });
  }
  return found;
}

/** Every name in use: words, and event names in quotes (a bare one is a tag of its own). */
function allNames(query: string): Set<string> {
  const names = scanSol(query).filter((t) => t.kind === 'ident').map((t) => t.text);
  return new Set([...names, ...patternEventTokens(query).map(unquoted)]);
}

/** A tag for `event`: its Latin letters and digits, `_` for the rest; starts with `Event` when no letter can start it. */
function tagBase(event: string): string {
  let base = event;
  if (!IDENT.test(event)) {
    base = event.normalize('NFD').replace(/\p{M}/gu, '').replace(/[^A-Za-z0-9]+/g, '_').replace(/^_+|_+$/g, '');
  }
  if (!/[A-Za-z]/.test(base)) base = base.replace(/^_+|_+$/g, '');
  if (base === '') return 'Event';
  return /^\d/.test(base) ? `Event_${base}` : base[0].toUpperCase() + base.slice(1);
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

/** The name a step goes by (its tag, or the event of a bare one); null for a gap, an anchor or a group without a tag. */
export function stepName(pe: PatternEl): string | null {
  const parsed = parseElement(pe.toks)
  if (!parsed || parsed.gap || parsed.anchor || pe.toks.some((t) => t.text === '^')) return null
  return parsed.tag ?? unquoted(parsed.bare!)
}

/** The tag an element goes by: its own, or a bare event's name; null for an anchor and an element without either. */
export function boundName(pe: PatternEl): string | null {
  const parsed = parseElement(pe.toks)
  if (!parsed || parsed.anchor) return null
  return parsed.tag ?? (parsed.bare ? unquoted(parsed.bare) : null)
}

/** A free tag to suggest for a group that has none. */
export function suggestedGroupName(query: string): string {
  return freshName('A', allNames(query))
}

/** What can stand before the name where a tag is used; a `.` or `[` after it is a use too. */
const BEFORE_TAG_USE = new Set(['(', ',', 'replace', 'with', '>>'])

/** The uses of the bare event `pe` as a tag (the engine tags it by its name), which naming it would leave dangling. */
function bareTagUses(query: string, pe: PatternEl, name: string): Tok[] {
  const patterns = patternsOf(query)
  const at = patterns.findIndex((p) => p.some((e) => e.start === pe.start))
  // a later element of the same name is the one they mean
  if (patterns[at].some((e) => e.start > pe.start && stepName(e) === name)) return []
  const nextMatch = patterns[at + 1]?.[0]?.start ?? query.length
  const isUse = usedAsTag(query)
  return tagUses(query, name).filter((t) => t.start >= pe.end && t.start < nextMatch && isUse(t))
}

/** Whether what stands around a token says it is a tag, not a function call or a word of SOL. */
function usedAsTag(query: string): (t: Tok) => boolean {
  const toks = scanSol(query).filter((t) => t.kind !== 'comment')
  return (t) => {
    if (query[t.start - 1] === '@') return true
    const i = toks.findIndex((x) => x.start === t.start)
    const next = toks[i + 1]?.text
    return next !== '(' && (next === '.' || next === '[' || BEFORE_TAG_USE.has(toks[i - 1]?.text))
  }
}

/**
 * Where the server's parser reads `name`, a word of SOL too, as the tag of that name: as a target, inside `after(…)` and
 * `before(…)`, as a copy in a replacement, and in an expression unless it is a literal or an operator there.
 */
function readAsTag(lines: string, name: string): (t: Tok) => boolean {
  const sts = statements(lines, scanSol(lines))
  return (t) => {
    if (lines[t.start - 1] === '@') return true
    const st = sts.find((s) => s.toks.some((x) => x.start === t.start))!
    const i = st.toks.findIndex((x) => x.start === t.start)
    const [before, prev, next] = [st.toks[i - 2]?.text, st.toks[i - 1]?.text, st.toks[i + 1]?.text]
    if (i === 0 || next === '(') return false // the statement's keyword, a function or a constructor
    if (prev === '(' && next === ')' && (before === 'after' || before === 'before')) return true
    const path = next === '.' || next === '['
    if (st.keyword === 'set' && i === 1) return path // without a path it is a dimension
    if (st.keyword === 'replace') {
      const { withAt, end } = replacementRange(st)
      if (i === 1) return true
      if (i === withAt) return false
      // `with null` removes; anywhere else in a replacement a word is a copy of the tag
      if (i === withAt + 1) return t.text !== 'null'
      if (i > withAt && i < end) return prev === '>>'
      // a target after `dims`
      if (path && (i === end + 1 || (i > end && prev === ','))) return true
    }
    // an expression: a literal or `not` is the parser's own, and so is an operator anywhere but where an operand starts
    if (LITERALS.has(name.toLowerCase()) || name === 'not') return false
    return path || prev === '(' || prev === ','
  }
}

/** The uses of the step `name` in `lines`: for a word of SOL, only where the parser reads it as the tag. */
export function tagUses(lines: string, name: string): Tok[] {
  if (IMPLICIT.has(name)) return []
  const lower = name.toLowerCase()
  if (KEYWORDS.has(name) || PATTERN_ENDS.has(lower) || LITERALS.has(lower)) {
    return tagTokens(lines, name).filter(readAsTag(lines, name))
  }
  const code = scanSol(lines).filter((t) => t.kind !== 'comment')
  const isUse = usedAsTag(lines)
  return tagTokens(lines, name).filter((t) => {
    // after a number it is a unit: `5 s`
    if (code[code.findIndex((x) => x.start === t.start) - 1]?.kind === 'number') return false
    // a function's name is a tag only where one is used
    return !FUNCTIONS.has(name) || isUse(t)
  })
}

/** Gives the element a name it doesn't have yet, none of `taken`. */
export function nameElement(query: string, el: ElementRef, taken: Iterable<string> = []): SolEdit | Refusal {
  const found = findElement(query, el);
  if (isRefusal(found)) return found;
  const { pe, parsed } = found;
  if (parsed.anchor) return { refused: `"${pe.text}" is an anchor and can't be named` };
  if (parsed.tag !== null) return { changes: [], tag: parsed.tag };
  const used = new Set([...allNames(query), ...taken]);
  if (parsed.gap) {
    let i = 1;
    while (used.has(`Gap${i}`)) i++;
    const tag = `Gap${i}`;
    return { changes: [{ from: pe.start, to: pe.start, insert: `${tag}()` }], tag };
  }
  const event = parsed.bare!;
  const tag = freshName(tagBase(unquoted(event)), used);
  const uses = bareTagUses(query, pe, unquoted(event)).map((t) => ({ from: t.start, to: t.end, insert: tag }));
  return { changes: [{ from: event.start, to: event.end, insert: `${tag}(${event.text})` }, ...uses], tag };
}

const waitLiteral = (rule: { ms: number; text?: string }) => rule.text ?? formatSolDuration(rule.ms);
const waitText = (rule: { ms: number; text?: string; param?: string }) => rule.param === undefined ? waitLiteral(rule) : `$${rule.param}`;

function timingLine_(target: string, rule: TimingRule): string {
  switch (rule.kind) {
    case 'cut':
      return `set ${target}.pace = 0s`;
    case 'cap':
      return `set ${target}.pace = least(${target}.dt, ${waitText(rule)})`;
    case 'fixed':
      return `set ${target}.pace = ${waitText(rule)}`;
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
  if ((rule.kind === 'cap' || rule.kind === 'fixed') && rule.param !== undefined) {
    const refused = paramNameProblem(query, rule.param);
    if (refused) return { refused };
    // before the pattern, so before every other change
    changes = [paramLineChange(query, `param ${rule.param} = ${waitLiteral(rule)}`), ...changes];
  }
  const ref = scope === 'this' ? tag : `after(${tag})`;
  return { changes: [...changes, appendLine(query, timingLine(ref, rule))], tag };
}

export function renameTag(query: string, from: string, to: string): SolEdit | Refusal {
  if (!IDENT.test(to)) return { refused: `"${to}" is not a valid name` };
  if (forbiddenName(to)) return { refused: `"${to}" is reserved` };
  if (!patternTags(query).includes(from)) return { refused: `There is no tag ${from}` };
  if (from === to) return { changes: [], tag: to };
  if (allNames(query).has(to)) return { refused: `"${to}" is already used in the query` };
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
  event: string | string[],
): SolEdit | Refusal {
  const name = [event].flat().map(patternEvent).join(' >> ');
  if (where.kind === 'gap') {
    if (!where.el) return STALE;
    const found = findElement(query, where.el);
    if (isRefusal(found)) return found;
    if (found.pe.text !== '*') return { refused: 'Only an unnamed gap can take an event' };
    return { changes: [{ from: found.pe.start, to: found.pe.end, insert: `* >> ${name} >> *` }] };
  }
  const patterns = patternsOf(query).filter((p) => p.length > 0);
  if (where.kind === 'prefix') {
    if (!patterns.some((p) => p[0].start === where.firstStart)) return STALE;
    return { changes: [{ from: where.firstStart!, to: where.firstStart!, insert: `${name} >> * >> ` }] };
  }
  if (!patterns.some((p) => p[p.length - 1].end === where.lastEnd)) return STALE;
  return { changes: [{ from: where.lastEnd!, to: where.lastEnd!, insert: ` >> * >> ${name}` }] };
}

export function onlySessionsWith(query: string, event: string): SolEdit {
  return { changes: [appendLine(query, `filter ${solString(event)} in SEQ.name`)] };
}

export function excludeEntity(query: string, entityId: string): SolEdit {
  return { changes: [appendLine(query, `filter SEQ.entity_id != ${solString(entityId)}`)] };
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

/** How many `match …` + `filter [not] MATCHED` pairs come before the query's main match: they only choose entities. */
export function leadingFilters(query: string): number {
  const sts = statements(query, scanSol(query)).filter((st) => st.keyword !== 'param');
  let n = 0;
  while (sts[2 * n]?.keyword === 'match' && sts[2 * n].toks[1]?.text !== 'split'
    && /^filter (not )?MATCHED$/.test(sts[2 * n + 1]?.toks.map((t) => t.text).join(' ') ?? '')
    && sts.slice(2 * n + 2).some((st) => st.keyword === 'match')) n++;
  return n;
}

/** Why the paths on show aren't those of the recorded messages before the match. */
export function reshapedReason(query: string): string | null {
  const sts = statements(query, scanSol(query));
  const reshaped = sts.some((st) => {
    const [, target, open] = st.toks.map((t) => t.text);
    return st.keyword === 'replace'
      && (target === 'PREFIX' || target === 'SUFFIX' || ((target === 'before' || target === 'after') && open === '('));
  });
  if (reshaped) return 'Not available while the query reshapes the prefix or suffix';
  // the path is what is left after `collapse`: as a pattern it would miss the events it removed
  return sts.some((st) => st.keyword === 'collapse') ? 'Not available while the query collapses repeats' : null;
}

/**
 * Narrows the single `match` to one sunburst path: `start >> <prefix events> >>` before the first pattern element
 * and ` >> <suffix events>` after the last. A path ending inside the prefix gets `start >> e1 >> … >> * >> `.
 */
export function keepOnlyPath(
  query: string,
  path: PathStep[],
  pattern: { firstStart: number; lastEnd: number; elements: number[] },
): SolEdit | Refusal {
  // the entities "Drop this path" and the like removed are gone before the match on show
  const patterns = patternsOf(query).slice(leadingFilters(query));
  if (patterns.length !== 1) return { refused: 'Only for queries with one match' };
  const reshaped = reshapedReason(query);
  if (reshaped !== null) return { refused: reshaped };
  const prefix: string[] = [];
  const suffix: string[] = [];
  const elements: number[] = [];
  for (const step of path) {
    if (step.kind === 'event') {
      (elements.length === 0 ? prefix : suffix).push(patternEvent(step.name));
    } else if (step.element !== null) {
      elements.push(step.element);
    }
  }
  const orderRefusal = { refused: "This path's order differs from the pattern" };
  // An element that matched no events is absent from the path: the elements only need to ascend in pattern order.
  const order = elements.map((e) => pattern.elements.indexOf(e));
  if (order.some((o, i) => o < 0 || (i > 0 && o <= order[i - 1]))) return orderRefusal;
  if (path.length === 0) return { changes: [] };

  const hasStart = patterns[0].some((e) => e.text === 'start' && e.next?.start === pattern.firstStart);
  const lead = (hasStart ? '' : 'start >> ') + prefix.map((e) => `${e} >> `).join('') + (elements.length === 0 ? '* >> ' : '');
  const changes: TextChange[] = [];
  if (lead !== '') changes.push({ from: pattern.firstStart, to: pattern.firstStart, insert: lead });
  if (suffix.length > 0) changes.push({ from: pattern.lastEnd, to: pattern.lastEnd, insert: suffix.map((e) => ` >> ${e}`).join('') });
  return { changes };
}

// --- param lines -------------------------------------------------------------------------

/** The `param` declarations a query starts with and the tokens of each default, read as the server's parser does. */
function paramLiterals(query: string): { param: SolParam; toks: Tok[] }[] {
  const toks = scanSol(query).filter((t) => t.kind !== 'comment');
  const out: { param: SolParam; toks: Tok[] }[] = [];
  let i = 0;
  while (toks[i]?.text === 'param' && toks[i + 1]?.kind === 'ident' && toks[i + 2]?.text === '=') {
    const start = i + 3;
    const negative = toks[start]?.text === '-';
    let end = negative ? start + 1 : start;
    const t = toks[end++];
    const sign = negative ? '-' : '';
    let value: Pick<SolParam, 'type' | 'default'> | null = null;
    if (t?.kind === 'number') {
      const next = toks[end]?.text ?? '';
      if (solDurationMs(t.text) !== null) {
        value = { type: 'duration', default: sign + t.text };
      } else if (/^[\d.]+$/.test(t.text)) {
        // the unit may be a word of its own
        if (solDurationMs(t.text + next) !== null) {
          value = { type: 'duration', default: sign + t.text + next };
          end++;
        } else {
          value = { type: t.text.includes('.') ? 'number' : 'integer', default: Number(sign + t.text) + 0 };
        }
      }
    } else if (t && !negative && t.kind === 'string' && !t.unclosed) {
      value = { type: 'string', default: unquoted(t) };
    } else if (t && !negative && /^(true|false)$/i.test(t.text)) {
      value = { type: 'boolean', default: t.text.toLowerCase() === 'true' };
    }
    if (value === null) break;
    out.push({ param: { name: toks[i + 1].text, ...value }, toks: toks.slice(start, end) });
    i = end;
  }
  return out;
}

/** The parameters a query text declares, with their defaults as written; stops at the first one it can't read. */
export function declaredParams(query: string): SolParam[] {
  return paramLiterals(query).map((p) => p.param);
}

/** The names a query declares, also those of `param` lines whose default can't be read. */
function paramNames(query: string): Set<string> {
  const toks = scanSol(query).filter((t) => t.kind !== 'comment');
  return new Set(toks.filter((t, i) => toks[i - 1]?.text === 'param' && t.kind === 'ident' && toks[i + 1]?.text === '=').map((t) => t.text));
}

/** `base`, with a number when the query already declares it. */
export function freeParamName(query: string, base: 'cap' | 'wait'): string {
  return freshName(base, paramNames(query));
}

/** Why `name` can't be a new parameter of the query. */
function paramNameProblem(query: string, name: string): string | null {
  if (name === '') return 'Enter a name for the parameter';
  if (!IDENT.test(name)) return `"${name}" is not a valid name`;
  if (KEYWORDS.has(name.toLowerCase())) return `"${name}" is reserved`;
  return paramNames(query).has(name) ? `There is already a parameter ${name}` : null;
}

/** Inserts a `param` line below the last one (and the comment on its line), or as the first line. */
function paramLineChange(query: string, line: string): TextChange {
  const last = paramLiterals(query).at(-1)?.toks.at(-1);
  if (!last) return { from: 0, to: 0, insert: `${line}\n` };
  const next = scanSol(query).find((t) => t.start >= last.end);
  const lineEnd = query.indexOf('\n', last.end) < 0 ? query.length : query.indexOf('\n', last.end);
  // the next statement is on the same line: it moves below
  if (next && next.kind !== 'comment' && next.start < lineEnd) return { from: last.end, to: next.start, insert: `\n${line}\n` };
  const at = query.slice(0, lineEnd).trimEnd().length;
  return { from: at, to: at, insert: `\n${line}` };
}

/** A finite number in SOL's only form, digits with a decimal point: without the point it would be an integer. */
export function decimalText(n: number): string {
  const text = String(n);
  const small = /^(-?)(\d)(?:\.(\d+))?e-(\d+)$/.exec(text);
  if (small) return `${small[1]}0.${'0'.repeat(Number(small[4]) - 1)}${small[2]}${small[3] ?? ''}`;
  const plain = text.includes('e') ? BigInt(n).toString() : text;
  return plain.includes('.') ? plain : `${plain}.0`;
}

/** A typed number as SOL reads it (no `+`, exponent or bare point; no integer it would round), or why it isn't one. */
export function numberLiteral(text: string): { sol: string } | { problem: string } {
  const read = parseParam({ name: '', type: 'number', default: 0 }, text);
  if ('problem' in read) return read;
  const n = read.value as number;
  if (!Number.isInteger(n)) return { sol: decimalText(n) };
  return Number.isSafeInteger(n) ? { sol: String(n) } : { problem: `Use a number up to ${Number.MAX_SAFE_INTEGER}` };
}

/** `value` as a literal of the declared type; null when it has another type. */
function paramLiteral(type: SolParam['type'], value: ParamValue): string | null {
  switch (type) {
    case 'duration': return typeof value === 'string' && solDurationMs(value) !== null ? value.replace(/\s/g, '') : null;
    case 'integer': return Number.isSafeInteger(value) ? String(value) : null;
    case 'number': return typeof value === 'number' && Number.isFinite(value) ? decimalText(value) : null;
    case 'string': return typeof value === 'string' ? solString(value) : null;
    case 'boolean': return typeof value === 'boolean' ? String(value) : null;
  }
}

/** Writes `values` into their `param` lines: only those literals change, not the comments or spacing around them. */
export function setDefaultsEdit(query: string, values: Record<string, ParamValue>): SolEdit | Refusal {
  const literals = paramLiterals(query);
  const changes: TextChange[] = [];
  for (const [name, value] of Object.entries(values)) {
    const found = literals.filter((l) => l.param.name === name);
    const insert = found.length === 1 ? paramLiteral(found[0].param.type, value) : null;
    if (insert === null) return STALE;
    const [first, ...rest] = found[0].toks;
    const change = { from: first.start, to: first.end, insert };
    changes.push(change);
    for (const t of rest) {
      // a comment inside the literal stays: the tokens after it go one by one
      if (query.slice(change.to, t.start).trim() === '') change.to = t.end;
      else changes.push({ from: t.start, to: t.end, insert: '' });
    }
  }
  return { changes: changes.sort((a, b) => a.from - b.from) };
}
