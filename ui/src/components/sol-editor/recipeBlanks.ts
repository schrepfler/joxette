// What the recipe form reads from a query and a recipe's template to fill and check a blank.
import type { SolRecipe } from '../../api/client'
import { eventsOfTag } from '../sol-hints'
import { applyChanges } from './menuShared'
import { isRefusal, nameElement, type ElementRef } from './solEdits'
import { PLACEHOLDER } from './solRecipes'

export const FIELD_HINT = 'Use a field name such as address.city'

/** A field SOL can write after `A[0].`: names joined by dots, each with positions of a list if need be. */
const SEGMENT = String.raw`[^\s()\[\]{},.^*+?/=<>\-|:'!$][^\s()\[\]{},.^*+?/=<>\-|:'!]*`
const FIELD = new RegExp(String.raw`^${SEGMENT}(\.${SEGMENT}|\[-?\d+\])*$`)
// the lexer reads `1.5` as one number, not as two names
export const isField = (text: string): boolean => FIELD.test(text) && !/(^|\.)\d+\.\d/.test(text)

/** The events of the step `el`; null when that can't be told. */
export function eventsOfStep(query: string, el: ElementRef): string[] | null {
  const named = nameElement(query, el)
  return isRefusal(named) ? null : eventsOfTag(applyChanges(query, named.changes).text, named.tag!)
}

/** A `.field` and its operator at the end of the text before a value, and the tag it is read from. */
const COMPARED = /(\{\{[^}]*\}\}|\w+)\s*(?:\[-?\d+\]\s*)?\.\s*(\{\{[^}]*\}\}|[^\s=<>!{}]+)\s*(?:\{\{[^}]*\}\}|[=<>!]+)\s*$/

/** The blank a template part is, or null. */
export const blankName = (part: string): string | null => new RegExp(PLACEHOLDER.source).exec(part)?.[1] ?? null

/**
 * What a `field` or `value` blank is about, as the template writes it: the tag blank of the step it reads, and for a
 * value the field (a name, or the `field` blank as written). Null where the template doesn't show it.
 */
export function comparedWith(template: string, p: SolRecipe['placeholders'][number]): { tag: string | null; field: string | null } {
  const at = [...template.matchAll(PLACEHOLDER)].find((m) => m[1] === p.name)?.index ?? 0
  const before = template.slice(0, at)
  if (p.type === 'field') {
    const tag = /(\{\{[^}]*\}\})\s*(?:\[-?\d+\]\s*)?\.\s*$/.exec(before)
    return { tag: tag && blankName(tag[1]), field: null }
  }
  const m = COMPARED.exec(before)
  return m ? { tag: blankName(m[1]), field: m[2] } : { tag: null, field: null }
}
