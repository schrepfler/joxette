import { describe, expect, it } from 'vitest';
import {
  addToPattern,
  appendLine,
  declaredParams,
  excludeEntity,
  formatSolDuration,
  isRefusal,
  keepOnlyPath,
  type PathStep,
  nameElement,
  onlySessionsWith,
  patternEvent,
  patternEventTokens,
  patternLabels,
  patternTags,
  removeElementEvents,
  removeFromPattern,
  renameTag,
  freeParamName,
  scanSol,
  statements,
  tagUses,
  setDefaultsEdit,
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
  it.each([
    ['checkout', "'checkout'"],
    ["O'Brien", "'O''Brien'"],
    ["'", "''''"],
    ['', "''"],
    ['a\\b', "'a\\b'"],
    ['urn:order', "'urn:order'"],
  ])('%j -> %s', (v, expected) => expect(solString(v)).toBe(expected));
});

describe('patternEvent', () => {
  it.each(['home', 'search_page', '_x', 'Home', 'Started', 'dims'])('writes %s bare', (name) => {
    expect(patternEvent(name)).toBe(name);
  });
  it.each([
    ['orders.events', "'orders.events'"],
    ['1.5', "'1.5'"],
    ['@x', "'@x'"],
    ['true', "'true'"],
    ["it's", "'it''s'"],
    ['a b', "'a b'"],
    ['a-b', "'a-b'"],
    ['2fa', "'2fa'"],
    ['\u0437\u0430\u043a\u0430\u0437', "'\u0437\u0430\u043a\u0430\u0437'"],
    ['*', "'*'"],
    ['', "''"],
    ['start', "'start'"],
    ['end', "'end'"],
    ['split', "'split'"],
    ['if', "'if'"],
    ['match', "'match'"],
    // the parser reads these keywords in any case
    ['Match', "'Match'"],
    ['FILTER', "'FILTER'"],
    ['If', "'If'"],
  ])('quotes %j', (name, expected) => expect(patternEvent(name)).toBe(expected));
});

/** Text that ends an element, a statement or the query when a scanner doesn't treat it as one token. */
const TRICKY = ['a)b', 'a;b', 'a >> b', 'a -- b', 'a // b', "it's", "''", 'a(b', 'a{b', 'a\nfilter MATCHED', 'a\\', 'if'];

describe('quoted event names', () => {
  it.each([
    ['orders.events', 'Orders_events'],
    ['urn:order/created', 'Urn_order_created'],
    ["it's", 'It_s'],
    ['2fa.login', 'Event_2fa_login'],
    ['caf\u00e9.open', 'Cafe_open'],
    ['\u0437\u0430\u043a\u0430\u0437', 'Event'],
    ['***', 'Event'],
    ['', 'Event'],
    ['123', 'Event_123'],
    // these tags would end the pattern or read as a literal
    ['match', 'Match2'],
    ['if', 'If2'],
    ['true', 'True2'],
    ['null', 'Null2'],
    ['FILTER', 'FILTER2'],
    ['@x', 'X'],
    ['1.5', 'Event_1_5'],
    ['a\nfilter MATCHED', 'A_filter_MATCHED'],
  ])('names %j %s', (event, tag) => {
    const lit = solString(event);
    const q = `match ${lit}+ >> *`;
    const edit = nameElement(q, ref(q, `${lit}+`));
    expect(apply(q, edit)).toBe(`match ${tag}(${lit})+ >> *`);
    expect((edit as SolEdit).tag).toBe(tag);
  });

  it.each([
    ["match Orders_events(x) >> 'orders.events'", "match Orders_events(x) >> Orders_events2('orders.events')"],
    // a quoted single event is its own tag too
    ["match 'Orders' >> 'orders'", "match 'Orders' >> Orders2('orders')"],
    ["match '\u0437' >> Event(x) >> '\u0438'", "match '\u0437' >> Event(x) >> Event2('\u0438')"],
  ])('gives a tag no other name in %s has', (q, expected) => {
    const lit = q.slice(q.lastIndexOf('>>') + 3);
    expect(apply(q, nameElement(q, ref(q, lit)))).toBe(expected);
  });

  it.each(TRICKY)('treats %j as one token', (event) => {
    const lit = solString(event);
    const q = `match A(${lit}) >> * >> ${lit}\nset A.pace = 0s\nfilter ${lit} in SEQ.name`;
    expect(patternTags(q)).toEqual(['A']);
    expect(patternLabels(q)).toEqual(['A', event]);
    expect(patternEventTokens(q).map((t) => t.text)).toEqual([lit, lit]);
    expect(apply(q, renameTag(q, 'A', 'Step'))).toBe(q.replace('A(', 'Step(').replace('A.pace', 'Step.pace'));
    expect(apply(q, nameElement(q, ref(q, '*', 'gap', event.includes('*') ? 1 : 0)))).toBe(q.replace(' * ', ' Gap1()* '));
    const at = q.indexOf(`>> ${lit}`) + 3;
    const el: ElementRef = { kind: 'tag', label: event, sourceStart: at, sourceEnd: at + lit.length };
    expect(apply(q, removeFromPattern(q, el))).toBe(`match A(${lit}) >> *\nset A.pace = 0s\nfilter ${lit} in SEQ.name`);
    expect(apply(q, addToPattern(q, { kind: 'suffix', lastEnd: el.sourceEnd }, event)))
      .toBe(`match A(${lit}) >> * >> ${lit} >> * >> ${patternEvent(event)}\nset A.pace = 0s\nfilter ${lit} in SEQ.name`);
  });

  it('renames a tag in lists and nested fields, not inside names or below a field', () => {
    const q = "match A('A' | 'x.A') >> B(b)\nfilter A[0].A.city in ('A', A[-1].items[0].A)";
    expect(apply(q, renameTag(q, 'A', 'Z'))).toBe(
      "match Z('A' | 'x.A') >> B(b)\nfilter Z[0].A.city in ('A', Z[-1].items[0].A)");
  });

  it('refuses a new tag name that a quoted event has', () => {
    const q = "match A(x) >> 'Home'";
    expect(isRefusal(renameTag(q, 'A', 'Home'))).toBe(true);
  });

  it.each(['Match', 'If', 'True', 'NULL'])('refuses the tag name %s, which the parser reads as a keyword', (to) => {
    expect(isRefusal(renameTag('match A(x)', 'A', to))).toBe(true);
  });

  it('names a bare event the lexer reads as one word', () => {
    const q = 'match 2fa >> \u0437\u0430\u043a\u0430\u0437';
    expect(apply(q, nameElement(q, ref(q, '2fa')))).toBe('match Event_2fa(2fa) >> \u0437\u0430\u043a\u0430\u0437');
    expect(apply(q, nameElement(q, ref(q, '\u0437\u0430\u043a\u0430\u0437')))).toBe('match 2fa >> Event(\u0437\u0430\u043a\u0430\u0437)');
  });

  it("reads a quoted 'start' as an event, not the anchor", () => {
    const q = "match 'start' >> *";
    expect(apply(q, nameElement(q, ref(q, "'start'")))).toBe("match Start('start') >> *");
  });
});

describe('patternLabels', () => {
  it.each([
    ["match start >> 'orders.events'+ >> * >> (a | b) >> Pay('x' | y) >> pay >> end", ['orders.events', 'Pay', 'pay']],
    ['match A(', ['A']],
    ["// match x\nmatch 'a", []],
    ['filter MATCHED', []],
  ])('%s', (q, labels) => expect(patternLabels(q)).toEqual(labels));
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

describe('naming a bare step leaves SOL\'s own words in other lines', () => {
  // the event is named like a word SOL reads as something else, and another line says that word
  const CASES: [string, string, string][] = [
    ['null', 'replace b with null', 'Null2'],
    ['true', 'filter coalesce(b[0].x, true)', 'True2'],
    ['false', 'filter coalesce(b[0].x, false)', 'False2'],
    ['not', 'filter (not b[0].x)', 'Not'],
    ['with', 'replace b with null', 'With'],
  ];

  it.each(CASES)('%s, with Timing', (word, line, tag) => {
    const q = `match '${word}' >> * >> b\n${line}`;
    expect(apply(q, timingEdit(q, ref(q, `'${word}'`), 'this', { kind: 'cut' })))
      .toBe(`match ${tag}('${word}') >> * >> b\n${line}\nset ${tag}.pace = 0s`);
  });

  it.each(CASES)('%s, with "Remove events"', (word, line, tag) => {
    const q = `match '${word}' >> * >> b\n${line}`;
    expect(apply(q, removeElementEvents(q, ref(q, `'${word}'`))))
      .toBe(`match ${tag}('${word}') >> * >> b\n${line}\nreplace ${tag} with null`);
  });
});

describe('naming a bare step called like a word of SOL renames it where the parser reads the tag', () => {
  // the word, and the tag naming it gives
  const WORDS: [string, string][] = [
    ['null', 'Null2'], ['true', 'True2'], ['false', 'False2'], ['not', 'Not'], ['with', 'With'], ['start', 'Start'],
    ['end', 'End'], ['by', 'By'], ['as', 'As'], ['where', 'Where'], ['then', 'Then'], ['else', 'Else'], ['split', 'Split'],
    ['and', 'And'], ['or', 'Or'], ['in', 'In'], ['between', 'Between'], ['if', 'If2'],
  ];
  // lines naming the tag `T`; EditorTemplatesTest runs them
  const FORMS = [
    'set T.pace = 1s',
    'set T[0].pace = 1s',
    'set after(T).pace = 1s',
    'replace T with null',
    'replace after(T) with null',
    'replace b with T',
    'replace b with b >> T',
    'replace b with X(@T)',
    'replace b with T(@T)',
    'replace b with b dims b.k = 1, T.k = 2',
    'set b.pace = T[0].dt',
  ];
  const parserOwn = (word: string, form: string) =>
    (word === 'null' && form.startsWith('replace b with T')) // a removal; the parser refuses `(` after it
    || (['null', 'true', 'false', 'not'].includes(word) && form === 'set b.pace = T[0].dt'); // refused

  it.each(WORDS.flatMap(([word, tag]) => FORMS.filter((f) => !parserOwn(word, f)).map((f) => [word, f, tag])))(
    '%s in %j', (word, form, tag) => {
      const q = `match '${word}' >> * >> b\n${form.replaceAll('T', word)}`;
      expect(apply(q, nameElement(q, ref(q, `'${word}'`))))
        // a constructor's own name is no use of the tag: it stays, as it does for any name
        .toBe(`match ${tag}('${word}') >> * >> b\n${form.replace('T(@T)', `${word}(@T)`).replaceAll('T', tag)}`);
    });

  it.each([
    ['null', 'replace b with null'],
    ['true', 'filter coalesce(b[0].x, true)'],
    ['false', 'set b.pace = if(false, 1s, 2s)'],
    ['not', 'filter (not b[0].x)'],
    ['not', 'filter b[0].x = 1 and not (b[0].y = 1)'],
    ['and', 'filter (b[0].x and b[0].y)'],
    ['in', "filter b[0].x in ('a', 'b')"],
    ['with', 'replace b with (with)'],
    ['end', 'replace b with X(end)'],
    ['end', 'replace b with end(b)'],
  ])('%s is left in %j', (word, line) => {
    const q = `match '${word}' >> * >> b\n${line}`;
    expect(tagUses(line, word)).toEqual([]);
    expect(apply(q, nameElement(q, ref(q, `'${word}'`)))).toMatch(new RegExp(`\n${line.replace(/[()[\]]/g, '\\$&')}$`));
  });
});

describe('an unnamed constructor names an event, not a tag', () => {
  it.each([
    'replace a with (@b)',
    'replace a with a >> (@b)',
    'replace a with (b)',
  ])('naming the step b leaves %j alone', (line) => {
    const q = `match a >> b\n${line}`;
    expect(apply(q, nameElement(q, ref(q, 'b')))).toBe(`match a >> B(b)\n${line}`);
  });

  it('renaming a tag leaves it alone, and renames a named constructor\'s copy', () => {
    const q = 'match a >> b(c)\nreplace a with (@b) >> X(@b)';
    expect(apply(q, renameTag(q, 'b', 'd'))).toBe('match a >> d(c)\nreplace a with (@b) >> X(@d)');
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

  const CAP: TimingRule = { kind: 'cap', ms: 2000, param: 'cap' };
  const SET = 'set Gap1.pace = least(Gap1.dt, $cap)';
  it.each<[string, string, string]>([
    ['the first line', 'match a >> * >> b', `param cap = 2s\nmatch a >> Gap1()* >> b\n${SET}`],
    ['above comments and blank lines', '\n// *\n\nmatch a >> * >> b\n', `param cap = 2s\n\n// *\n\nmatch a >> Gap1()* >> b\n${SET}`],
    ['after the last param', "param n = 1\nparam s = '*' // the * text\n\nmatch a >> * >> b",
      `param n = 1\nparam s = '*' // the * text\nparam cap = 2s\n\nmatch a >> Gap1()* >> b\n${SET}`],
    ['after a literal over two lines', 'param d = 5 // five\n min  \nmatch a >> * >> b',
      `param d = 5 // five\n min\nparam cap = 2s  \nmatch a >> Gap1()* >> b\n${SET}`],
    ['after params under a comment', '// * top\nparam n = 1\n// * mid\nmatch a >> * >> b',
      `// * top\nparam n = 1\nparam cap = 2s\n// * mid\nmatch a >> Gap1()* >> b\n${SET}`],
  ])('writes a parameter: %s', (_n, query, expected) => {
    const at = query.lastIndexOf('*');
    const el: ElementRef = { kind: 'gap', label: null, sourceStart: at, sourceEnd: at + 1 };
    const edit = timingEdit(query, el, 'this', CAP);
    expect(apply(query, edit)).toBe(expected);
    // CodeMirror gets them as they are: in order, against the original text
    const { changes } = edit as SolEdit;
    changes.slice(1).forEach((c, i) => expect(c.from).toBeGreaterThanOrEqual(changes[i].to));
  });

  it.each<[string, string, string]>([
    ['on the line of the first operation', 'param n = 1 match a >> b', 'param n = 1\nparam cap = 2s\nmatch a >> b\nset PREFIX.pace = least(PREFIX.dt, $cap)'],
    ['with spaces after the last line', 'param n = 1\nmatch a  \n', 'param n = 1\nparam cap = 2s\nmatch a\nset PREFIX.pace = least(PREFIX.dt, $cap)'],
  ])('writes a parameter for the prefix, %s', (_n, query, expected) => {
    expect(apply(query, timingEdit(query, 'PREFIX', 'this', CAP))).toBe(expected);
  });

  it('a fixed wait from here on', () => {
    expect(apply(Q, timingEdit(Q, gap, 'from-here', { kind: 'fixed', ms: 90000, param: 'wait' })))
      .toBe(`param wait = 90s\n${NAMED}\nset after(Gap1).pace = $wait`);
  });

  it.each([
    ['', 'Enter a name for the parameter'],
    ['1x', '"1x" is not a valid name'],
    ['a b', '"a b" is not a valid name'],
    ['$cap', '"$cap" is not a valid name'],
    ['\u0446\u0435\u043d\u0430', '"\u0446\u0435\u043d\u0430" is not a valid name'],
    ['match', '"match" is reserved'],
    ['True', '"True" is reserved'],
    ['n', 'There is already a parameter n'],
  ])('refuses the parameter name %j', (param, refused) => {
    const q = 'param n = 1\nmatch a';
    expect(timingEdit(q, 'PREFIX', 'this', { kind: 'cap', ms: 1, param })).toEqual({ refused });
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

describe('statements', () => {
  const keywords = (q: string) => statements(q, scanSol(q)).map((s) => s.keyword);

  it.each([
    'match a\ncollapse x',
    "match a\n  collapse 'x.y'",
    'match a\ncollapse filter_2',
    'match a // then >>\ncollapse x',
    "match a\ncollapse'x'",
    'match a >> split\ncollapse x',
  ])('reads collapse at a line start in %j', (q) => expect(keywords(q)).toEqual(['match', 'collapse']));

  it.each([
    ['match a >>\ncollapse >> b', ['match']],
    ['match A(a |\ncollapse b)', ['match']],
    ['match A(a,\ncollapse b)', ['match']],
    ['match A(\ncollapse b)', ['match']],
    ['match\ncollapse if x', ['match']],
    ['match split\ncollapse if x', ['match']],
    ['match\ncollapse\nfilter MATCHED', ['match', 'filter']],
    ['match split a\ncombine\ncollapse = 1', ['match', 'combine']],
    ['match a collapse x', ['match']],
  ])('reads no collapse statement in %j', (q, expected) => expect(keywords(q)).toEqual(expected));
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

  it('leaves the event a collapse names alone', () => {
    const q = 'match X(a)\ncollapse X';
    expect(apply(q, renameTag(q, 'X', 'Y'))).toBe('match Y(a)\ncollapse X');
  });

  it.each(['after', 'before'])('renames inside %s(X)', (fn) => {
    const q = `match X(a)\nset ${fn}(X).pace = 0s\nfilter length(${fn}(X)) > 0\nreplace ${fn}(X) with null`;
    expect(apply(q, renameTag(q, 'X', 'Y'))).toBe(q.replace('X(a)', 'Y(a)').replaceAll('(X)', '(Y)'));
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
  it('quotes an event that is no plain name', () => {
    expect(apply(Q, addToPattern(Q, { kind: 'gap', el: ref(Q, '*', 'gap') }, "o'1"))).toBe(
      "match home >> * >> 'o''1' >> * >> checkout",
    );
    expect(apply(Q, addToPattern(Q, { kind: 'prefix', firstStart: 6 }, 'orders.events'))).toBe(
      "match 'orders.events' >> * >> home >> * >> checkout",
    );
  });
  it('refuses a stale prefix position', () => {
    expect(isRefusal(addToPattern(Q, { kind: 'prefix', firstStart: 9 }, 'pay'))).toBe(true);
  });
});

describe('filters and drops', () => {
  it('onlySessionsWith', () => {
    expect(apply(Q, onlySessionsWith(Q, 'checkout'))).toBe(`${Q}\nfilter 'checkout' in SEQ.name`);
    expect(apply(Q, onlySessionsWith(Q, "o'neil"))).toBe(`${Q}\nfilter 'o''neil' in SEQ.name`);
  });
  it('excludeEntity', () => {
    expect(apply(Q, excludeEntity(Q, 'e1'))).toBe(`${Q}\nfilter SEQ.entity_id != 'e1'`);
    expect(apply(Q, excludeEntity(Q, "o'1"))).toBe(`${Q}\nfilter SEQ.entity_id != 'o''1'`);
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

  const RESHAPED = 'Not available while the query reshapes the prefix or suffix';
  it.each([
    ['replace PREFIX with null', RESHAPED],
    ['replace  SUFFIX  with null', RESHAPED],
    ['replace before(search_page) with null', RESHAPED],
    ['replace after(checkout) with null', RESHAPED],
    ['collapse search_page', 'Not available while the query collapses repeats'],
  ])('refuses while the query reshapes what it showed: %s', (line, refused) => {
    const q = `${Q1}\n${line}`;
    expect(keepOnlyPath(q, [ev('home')], { ...span(q), elements: [0, 1, 2] })).toEqual({ refused });
  });

  it('takes a replaced tag named before for a tag', () => {
    const q = 'match before >> checkout\nreplace before with null';
    expect(isRefusal(keepOnlyPath(q, [tag('before', 0)], { firstStart: 6, lastEnd: 'match before >> checkout'.length, elements: [0, 1] })))
      .toBe(false);
  });

  it('refuses a query with two matches', () => {
    const q = `${Q1}\nmatch a >> b`;
    expect(keepOnlyPath(q, [ev('home')], { ...span(q), elements: [0, 1, 2] })).toEqual({ refused: 'Only for queries with one match' });
  });

  it('quotes the events that are no plain names', () => {
    const path = [ev('urn:order'), tag('search_page', 0), tag('checkout', 2), ev("it's")];
    expect(apply(Q1, keepOnlyPath(Q1, path, { ...span(Q1), elements: [0, 1, 2] })))
      .toBe("match start >> 'urn:order' >> search_page >> Wander()* >> checkout >> 'it''s'");
  });

  it("takes a quoted 'start' before the pattern for an event, not the anchor", () => {
    const q = "match 'start' >> x";
    expect(apply(q, keepOnlyPath(q, [ev('home'), tag('start', 0), tag('x', 1)], { firstStart: 6, lastEnd: q.length, elements: [0, 1] })))
      .toBe("match start >> home >> 'start' >> x");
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

describe('declaredParams', () => {
  it.each<[string, string, unknown[]]>([
    ['every type', "param a = 5min\nparam b = -3\nparam c = 2.50\nparam d = 'it''s'\nparam e = TRUE\nmatch x", [
      ['a', 'duration', '5min'], ['b', 'integer', -3], ['c', 'number', 2.5], ['d', 'string', "it's"], ['e', 'boolean', true]]],
    ['odd spacing, comments and one line', "// first\nparam a // name\n = - 5 // five\n min param b=1 match x", [['a', 'duration', '-5min'], ['b', 'integer', 1]]],
    ['stops at the first operation', 'match x\nparam a = 1', []],
    ['stops at what it cannot read', 'param a = 1\nparam b = \nparam c = 2', [['a', 'integer', 1]]],
    ['a commented or quoted param is none', "// param a = 1\nparam b = 'param c = 2'", [['b', 'string', 'param c = 2']]],
    ['an unclosed text', "param a = 'x", []],
    ['a unit the parser lacks', 'param a = 1y', []],
    ['no text', '', []],
  ])('%s', (_, query, expected) => {
    expect(declaredParams(query).map((p) => [p.name, p.type, p.default])).toEqual(expected)
  })
})

describe('setDefaultsEdit', () => {
  const M = '\nmatch a >> b if a.dt < $cap'
  it.each<[string, string, Record<string, string | number | boolean>, string]>([
    ['one duration', `param cap = 5min${M}`, { cap: '2min' }, `param cap = 2min${M}`],
    ['only the changed one, comments kept', `param cap = 5min // the 5min cap\nparam plan = 'pro'${M}`, { plan: "it's" },
      `param cap = 5min // the 5min cap\nparam plan = 'it''s'${M}`],
    ['several on one line, given in another order', "param a=1 param  b =  'x'  param c = true match a", { c: false, a: -2 },
      "param a=-2 param  b =  'x'  param c = false match a"],
    ['a literal of several tokens', `param cap = - 5 min // c${M}`, { cap: '90s' }, `param cap = 90s // c${M}`],
    ['a comment inside the literal', `param cap = 5 // five\n min${M}`, { cap: '90s' }, `param cap = 90s // five\n ${M}`],
    ['a comment between the name and the literal', `param cap // 5min\n = 5min${M}`, { cap: '-2s' }, `param cap // 5min\n = -2s${M}`],
    ['a number stays a number', 'param r = 1.5 match a', { r: 2 }, 'param r = 2.0 match a'],
    ['a huge number', 'param r = 1.5 match a', { r: -1e21 }, 'param r = -1000000000000000000000.0 match a'],
    ['a tiny number', 'param r = 1.5 match a', { r: 1.25e-7 }, 'param r = 0.000000125 match a'],
    ['an empty text', "param s = 'a' match a", { s: '' }, "param s = '' match a"],
    ['a text that looks like a declaration', "param s = 'param cap = 5min'\nparam cap = 5min", { cap: '1h' }, "param s = 'param cap = 5min'\nparam cap = 1h"],
    ['a text over two lines', "param s = 'a\nb'\nparam n = 1", { s: 'c', n: 2 }, "param s = 'c'\nparam n = 2"],
    ['nothing', `param cap = 5min${M}`, {}, `param cap = 5min${M}`],
  ])('%s', (_, query, values, expected) => {
    expect(apply(query, setDefaultsEdit(query, values))).toBe(expected)
  })

  it.each<[string, string, Record<string, string | number | boolean>]>([
    ['a name not declared', 'param limit = 5min', { cap: '2min' }],
    ['another type now', "param cap = '5min'", { cap: 3 }],
    ['a text for a duration', 'param cap = 5min', { cap: 'x' }],
    ['a fraction for an integer', 'param n = 1', { n: 1.5 }],
    ['a name declared twice', 'param n = 1 param n = 2', { n: 3 }],
  ])('refuses %s', (_, query, values) => {
    expect(setDefaultsEdit(query, values)).toEqual({ refused: 'The query changed — run the preview again' })
  })
})

describe('freeParamName', () => {
  it.each<[string, 'cap' | 'wait', string]>([
    ['match cap >> b', 'cap', 'cap'],
    ['param cap = 1s\nmatch a', 'cap', 'cap2'],
    ['param cap = 1s param cap2=2 match a', 'cap', 'cap3'],
    ['param cap = 1s\nmatch a', 'wait', 'wait'],
    ["// param cap = 1s\nparam s = 'param cap = 1'\nmatch a", 'cap', 'cap'],
    // the default can't be read: the name is still taken
    ['param x = (1)\nparam cap = (1s)\nmatch a', 'cap', 'cap2'],
  ])('%j, %s: %s', (query, base, name) => {
    expect(freeParamName(query, base)).toBe(name)
  })
})
