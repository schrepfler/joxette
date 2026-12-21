import { describe, expect, it } from 'vitest';
import {
  addToPattern,
  appendLine,
  excludeEntity,
  formatSolDuration,
  isRefusal,
  keepOnlyPath,
  type PathStep,
  nameElement,
  onlySessionsWith,
  patternTags,
  removeElementEvents,
  removeFromPattern,
  renameTag,
  solString,
  timingEdit,
  timingLine,
  dropPrefix,
  type ElementRef,
  type SolEdit,
  type TimingRule,
} from './solEdits';

function apply(query: string, edit: SolEdit | { refused: string }): string {
  if (isRefusal(edit)) throw new Error(`refused: ${edit.refused}`);
  let out = query;
  for (const c of [...edit.changes].sort((a, b) => b.from - a.from)) {
    out = out.slice(0, c.from) + c.insert + out.slice(c.to);
  }
  return out;
}

/** Ref to the nth (0-based) occurrence of `text` in the query. */
function ref(query: string, text: string, kind: 'tag' | 'gap' = 'tag', nth = 0): ElementRef {
  let at = -1;
  for (let i = 0; i <= nth; i++) at = query.indexOf(text, at + 1);
  if (at < 0) throw new Error(`no ${text}`);
  return { kind, label: null, sourceStart: at, sourceEnd: at + text.length };
}

const Q = 'match home >> * >> checkout';
const NAMED = 'match home >> Gap1()* >> checkout';
const STALE = 'The query changed — run the preview again';

describe('formatSolDuration', () => {
  it.each([
    [0, '0s'],
    [1500, '1.5s'],
    [2000, '2s'],
    [120000, '2min'],
    [7200000, '2h'],
    [86400000, '1d'],
    [90000, '90s'],
    [500, '0.5s'],
  ])('%d ms -> %s', (ms, expected) => {
    expect(formatSolDuration(ms)).toBe(expected);
  });
});

describe('solString', () => {
  it('quotes a plain value', () => expect(solString('checkout')).toBe("'checkout'"));
  it.each(["o'neil", 'a\\b', 'urn:order'])('refuses %s', (v) => {
    expect(isRefusal(solString(v))).toBe(true);
  });
});

describe('patternTags', () => {
  it.each([
    [Q, []],
    ['match A(x) >> *\nset A.pace = 0s', ['A']],
    ["match Browse(home|click) >> Wander()* >> pay\nreplace Browse with X(y)", ['Browse', 'Wander']],
    ["// match Hidden(x)\nmatch A(x) // B(y)", ['A']],
  ])('%j', (q, tags) => {
    expect(patternTags(q)).toEqual(tags);
  });
});

describe('nameElement', () => {
  it.each([
    [Q, ref(Q, '*', 'gap'), 'match home >> Gap1()* >> checkout', 'Gap1'],
    [
      'match home >> Gap1()* >> * >> checkout',
      ref('match home >> Gap1()* >> * >> checkout', '*', 'gap', 1),
      'match home >> Gap1()* >> Gap2()* >> checkout',
      'Gap2',
    ],
    ['match search_page >> *', ref('match search_page >> *', 'search_page'), 'match Search_page(search_page) >> *', 'Search_page'],
    ['match search_page+ >> *', ref('match search_page+ >> *', 'search_page+'), 'match Search_page(search_page)+ >> *', 'Search_page'],
    ['match Wander()* >> x', ref('match Wander()* >> x', 'Wander()*', 'gap'), 'match Wander()* >> x', 'Wander'],
    ['match Browse(home|click) >> x', ref('match Browse(home|click) >> x', 'Browse(home|click)'), 'match Browse(home|click) >> x', 'Browse'],
    ['match Home >> *', ref('match Home >> *', 'Home'), 'match Home2(Home) >> *', 'Home2'],
  ])('%j', (q, el, expected, tag) => {
    const edit = nameElement(q, el as ElementRef);
    expect(isRefusal(edit)).toBe(false);
    expect(apply(q, edit)).toBe(expected);
    expect((edit as SolEdit).tag).toBe(tag);
  });

  it.each(['start', 'end'])('refuses the %s anchor', (a) => {
    const q = `match ${a} >> *`;
    expect(isRefusal(nameElement(q, ref(q, a)))).toBe(true);
  });

  it('refuses a stale ref', () => {
    expect(nameElement(Q, { kind: 'gap', label: null, sourceStart: 3, sourceEnd: 5 })).toEqual({ refused: STALE });
  });
});

describe('timingEdit', () => {
  const gap = ref(Q, '*', 'gap');
  it.each<[string, 'this' | 'from-here', TimingRule, string]>([
    ['cut', 'this', { kind: 'cut' }, `${NAMED}\nset Gap1.pace = 0s`],
    ['cap', 'this', { kind: 'cap', ms: 2000 }, `${NAMED}\nset Gap1.pace = least(Gap1.dt, 2s)`],
    ['fixed', 'this', { kind: 'fixed', ms: 500 }, `${NAMED}\nset Gap1.pace = 0.5s`],
    ['scale', 'this', { kind: 'scale', factor: 10 }, `${NAMED}\nset Gap1.pace = Gap1.dt / 10`],
    ['cap from here', 'from-here', { kind: 'cap', ms: 2000 }, `${NAMED}\nset after(Gap1).pace = least(after(Gap1).dt, 2s)`],
    ['cut from here', 'from-here', { kind: 'cut' }, `${NAMED}\nset after(Gap1).pace = 0s`],
  ])('%s', (_n, scope, rule, expected) => {
    expect(apply(Q, timingEdit(Q, gap, scope, rule))).toBe(expected);
  });

  it('reuses an existing tag without renaming', () => {
    const ng = ref(NAMED, 'Gap1()*', 'gap');
    expect(apply(NAMED, timingEdit(NAMED, ng, 'this', { kind: 'cut' }))).toBe(`${NAMED}\nset Gap1.pace = 0s`);
  });

  it('SUFFIX target', () => {
    expect(apply(Q, timingEdit(Q, 'SUFFIX', 'this', { kind: 'cap', ms: 2000 }))).toBe(
      `${Q}\nset SUFFIX.pace = least(SUFFIX.dt, 2s)`,
    );
  });

  it.each([0, -1, Number.NaN])('refuses scale factor %s', (factor) => {
    expect(isRefusal(timingEdit(Q, gap, 'this', { kind: 'scale', factor }))).toBe(true);
  });

  it('refuses a stale ref', () => {
    expect(timingEdit(Q, { kind: 'gap', label: null, sourceStart: 0, sourceEnd: 5 }, 'this', { kind: 'cut' })).toEqual({
      refused: STALE,
    });
  });
});

describe('timingLine', () => {
  it.each<[string, TimingRule, string]>([
    ['after(A)', { kind: 'cap', ms: 120000 }, 'set after(A).pace = least(after(A).dt, 2min)'],
    ['PREFIX', { kind: 'cut' }, 'set PREFIX.pace = 0s'],
  ])('%s', (target, rule, expected) => {
    expect(timingLine(target, rule)).toBe(expected);
  });
});

describe('appendLine', () => {
  it('appends after trimmed text', () => {
    const q = 'match a  \n\n';
    const c = appendLine(q, 'filter MATCHED');
    expect(c.from).toBe('match a'.length);
    expect(apply(q, { changes: [c] })).toBe('match a\nfilter MATCHED');
  });
});

describe('renameTag', () => {
  it('renames every use, not literals or event names', () => {
    const q = "match A(x) >> *\nset A.pace = 0s\nset after(A).pace = 1s\nfilter 'A' in SEQ.name";
    expect(apply(q, renameTag(q, 'A', 'Step'))).toBe(
      "match Step(x) >> *\nset Step.pace = 0s\nset after(Step).pace = 1s\nfilter 'A' in SEQ.name",
    );
  });

  it('leaves an event of the same spelling and comments alone', () => {
    const q = 'match A(A) >> * // A here\nset A.pace = 0s';
    expect(apply(q, renameTag(q, 'A', 'B'))).toBe('match B(A) >> * // A here\nset B.pace = 0s');
  });

  it.each([
    ['existing tag', 'match A(x) >> B(y)', 'A', 'B'],
    ['event in pattern', 'match A(x) >> home', 'A', 'home'],
    ['keyword', 'match A(x)', 'A', 'filter'],
    ['implicit tag', 'match A(x)', 'A', 'PREFIX'],
    ['not an identifier', 'match A(x)', 'A', '2x'],
    ['unknown tag', 'match A(x)', 'Z', 'Q'],
  ])('refuses %s', (_n, q, from, to) => {
    expect(isRefusal(renameTag(q, from, to))).toBe(true);
  });
});

describe('removeFromPattern', () => {
  it('replaces the element with a gap', () => {
    const q = 'match A(x) >> checkout';
    expect(apply(q, removeFromPattern(q, ref(q, 'A(x)')))).toBe('match * >> checkout');
  });

  it('collapses next to a gap', () => {
    const q = 'match home >> A(x) >> *';
    expect(apply(q, removeFromPattern(q, ref(q, 'A(x)')))).toBe('match home >> *');
    const q2 = 'match * >> A(x)+ >> home';
    expect(apply(q2, removeFromPattern(q2, ref(q2, 'A(x)+')))).toBe('match * >> home');
  });

  it('refuses while other lines use the tag', () => {
    const q = 'match A(x) >> *\nset A.pace = 0s';
    expect(removeFromPattern(q, ref(q, 'A(x)'))).toEqual({ refused: 'Remove the lines using A first' });
  });

  it('refuses a stale ref', () => {
    expect(removeFromPattern(Q, { kind: 'tag', label: null, sourceStart: 1, sourceEnd: 4 })).toEqual({ refused: STALE });
  });
});

describe('addToPattern', () => {
  it('into a gap', () => {
    expect(apply(Q, addToPattern(Q, { kind: 'gap', el: ref(Q, '*', 'gap') }, 'pay'))).toBe(
      'match home >> * >> pay >> * >> checkout',
    );
  });
  it('as a prefix', () => {
    expect(apply(Q, addToPattern(Q, { kind: 'prefix', firstStart: 6 }, 'pay'))).toBe('match pay >> * >> home >> * >> checkout');
  });
  it('as a suffix', () => {
    expect(apply(Q, addToPattern(Q, { kind: 'suffix', lastEnd: Q.length }, 'pay'))).toBe(
      'match home >> * >> checkout >> * >> pay',
    );
  });
  it('refuses a named gap', () => {
    expect(isRefusal(addToPattern(NAMED, { kind: 'gap', el: ref(NAMED, 'Gap1()*', 'gap') }, 'pay'))).toBe(true);
  });
  it('refuses an event SOL cannot write', () => {
    expect(isRefusal(addToPattern(Q, { kind: 'gap', el: ref(Q, '*', 'gap') }, "o'1"))).toBe(true);
    expect(isRefusal(addToPattern(Q, { kind: 'gap', el: ref(Q, '*', 'gap') }, 'a:b'))).toBe(true);
  });
  it('refuses a stale prefix position', () => {
    expect(isRefusal(addToPattern(Q, { kind: 'prefix', firstStart: 9 }, 'pay'))).toBe(true);
  });
});

describe('filters and drops', () => {
  it('onlySessionsWith', () => {
    expect(apply(Q, onlySessionsWith(Q, 'checkout'))).toBe(`${Q}\nfilter 'checkout' in SEQ.name`);
    expect(isRefusal(onlySessionsWith(Q, "o'neil"))).toBe(true);
  });
  it('excludeEntity', () => {
    expect(apply(Q, excludeEntity(Q, 'e1'))).toBe(`${Q}\nfilter SEQ.entity_id != 'e1'`);
    expect(isRefusal(excludeEntity(Q, "o'1"))).toBe(true);
  });
  it('dropPrefix', () => {
    expect(apply(Q, dropPrefix(Q))).toBe(`${Q}\nreplace PREFIX with null`);
  });
  it('removeElementEvents names then replaces with null', () => {
    const q = 'match search_page >> *';
    expect(apply(q, removeElementEvents(q, ref(q, 'search_page')))).toBe(
      'match Search_page(search_page) >> *\nreplace Search_page with null',
    );
  });
});

describe('keepOnlyPath', () => {
  const Q1 = 'match search_page >> Wander()* >> checkout';
  const span = (q: string) => ({ firstStart: q.indexOf('search_page'), lastEnd: q.indexOf('checkout') + 'checkout'.length });
  const ev = (name: string): PathStep => ({ name, kind: 'event', element: null });
  const tag = (name: string, element: number): PathStep => ({ name, kind: 'tag', element });
  const gap = (element: number): PathStep => ({ name: '⋯ Wander', kind: 'gap', element });

  it.each([
    ['prefix events then two elements',
      [ev('home'), ev('product_view'), tag('search_page', 0), gap(1)], [0, 1, 2],
      'match start >> home >> product_view >> search_page >> Wander()* >> checkout'],
    ['a path ending inside the prefix', [ev('home')], [0, 1, 2],
      'match start >> home >> * >> search_page >> Wander()* >> checkout'],
    ['a skipped empty gap', [tag('search_page', 0), tag('checkout', 2)], [0, 1, 2],
      'match start >> search_page >> Wander()* >> checkout'],
    ['a suffix after a skipped element', [tag('search_page', 0), tag('checkout', 2), ev('payment')], [0, 1, 2],
      'match start >> search_page >> Wander()* >> checkout >> payment'],
    ['suffix events after every element',
      [tag('search_page', 0), gap(1), tag('checkout', 2), ev('payment')], [0, 1, 2],
      'match start >> search_page >> Wander()* >> checkout >> payment'],
  ])('%s', (_n, path, elements, expected) => {
    expect(apply(Q1, keepOnlyPath(Q1, path, { ...span(Q1), elements }))).toBe(expected);
  });

  it('refuses a path whose elements are out of pattern order', () => {
    expect(keepOnlyPath(Q1, [gap(1), tag('search_page', 0)], { ...span(Q1), elements: [0, 1, 2] }))
      .toEqual({ refused: "This path's order differs from the pattern" });
  });

  it.each([
    'replace PREFIX with null', 'replace  SUFFIX  with null',
  ])('refuses while the query reshapes the prefix or suffix: %s', (line) => {
    const q = `${Q1}\n${line}`;
    expect(keepOnlyPath(q, [ev('home')], { ...span(q), elements: [0, 1, 2] }))
      .toEqual({ refused: 'Not available while the query reshapes the prefix or suffix' });
  });

  it('refuses a query with two matches', () => {
    const q = `${Q1}\nmatch a >> b`;
    expect(keepOnlyPath(q, [ev('home')], { ...span(q), elements: [0, 1, 2] })).toEqual({ refused: 'Only for queries with one match' });
  });

  it('refuses an event SOL cannot write', () => {
    expect(keepOnlyPath(Q1, [ev('urn:order')], { ...span(Q1), elements: [0, 1, 2] }))
      .toEqual({ refused: '"urn:order" can\'t be written as a pattern event' });
  });

  it('writes nothing when the query already is the path', () => {
    const q = 'match start >> search_page >> checkout';
    const out = keepOnlyPath(q, [tag('search_page', 0), tag('checkout', 1)], { firstStart: q.indexOf('search_page'), lastEnd: q.length, elements: [0, 1] });
    expect(out).toEqual({ changes: [] });
  });

  it('writes the prefix before element 0 when the path skips it (a leading * that matched nothing)', () => {
    const q = 'match * >> search >> checkout';
    const out = keepOnlyPath(q, [ev('home'), tag('search', 1), tag('checkout', 2)], { firstStart: q.indexOf('*'), lastEnd: q.length, elements: [0, 1, 2] });
    expect(apply(q, out)).toBe('match start >> home >> * >> search >> checkout');
  });

  it('keeps comments in the query', () => {
    const q = '// orders that paid\nmatch search_page >> Wander()* >> checkout // the funnel\nfilter MATCHED';
    expect(apply(q, keepOnlyPath(q, [ev('home'), tag('search_page', 0), gap(1), tag('checkout', 2), ev('payment')], { ...span(q), elements: [0, 1, 2] })))
      .toBe('// orders that paid\nmatch start >> home >> search_page >> Wander()* >> checkout >> payment // the funnel\nfilter MATCHED');
  });

  it('narrows a match written over several lines', () => {
    const q = 'match search_page\n  >> Wander()*\n  >> checkout\nfilter MATCHED';
    expect(apply(q, keepOnlyPath(q, [ev('home'), tag('search_page', 0), gap(1), tag('checkout', 2), ev('payment')], { ...span(q), elements: [0, 1, 2] })))
      .toBe('match start >> home >> search_page\n  >> Wander()*\n  >> checkout >> payment\nfilter MATCHED');
  });

  it('writes no suffix after a query ending with end', () => {
    const q = 'match search_page >> Wander()* >> checkout >> end';
    expect(apply(q, keepOnlyPath(q, [tag('search_page', 0), gap(1), tag('checkout', 2)], { ...span(q), elements: [0, 1, 2] })))
      .toBe('match start >> search_page >> Wander()* >> checkout >> end');
  });

  it('writes every suffix event of a path longer than the pattern', () => {
    const path = [tag('search_page', 0), gap(1), tag('checkout', 2), ev('payment'), ev('receipt'), ev('review')];
    expect(apply(Q1, keepOnlyPath(Q1, path, { ...span(Q1), elements: [0, 1, 2] })))
      .toBe('match start >> search_page >> Wander()* >> checkout >> payment >> receipt >> review');
  });

  it('adds prefix events after a start that is already there', () => {
    const q = 'match start >> search_page >> checkout';
    expect(apply(q, keepOnlyPath(q, [ev('home'), tag('search_page', 0), tag('checkout', 1)], { firstStart: q.indexOf('search_page'), lastEnd: q.length, elements: [0, 1] })))
      .toBe('match start >> home >> search_page >> checkout');
  });

  it('writes start only once', () => {
    const q = 'match start >> search_page >> checkout';
    const out = apply(q, keepOnlyPath(q, [tag('search_page', 0)], { firstStart: q.indexOf('search_page'), lastEnd: q.length, elements: [0, 1] }));
    expect(out.match(/start/g)).toHaveLength(1);
  });
});
