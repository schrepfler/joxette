import { describe, expect, it } from 'vitest'
import { comparedWith } from './recipeBlanks'
import { builtInRecipes, savedRecipe } from './testFixtures'

const keepWhere = builtInRecipes()[0].template

describe('comparedWith', () => {
  it.each([
    [keepWhere, 'field', 'target', null],
    [keepWhere, 'value', 'target', '{{field:field}}'],
    ['filter {{from:tag}}[0].amount > {{v:value}}', 'v', 'from', 'amount'],
    ['filter {{ t : tag }}[0].plan {{is:operator}} {{v:value}}', 'v', 't', 'plan'],
    ['filter A[-1].address.city = {{v:value}}', 'v', null, 'address.city'],
    ['filter A[0].items[0].sku != {{v:value}}', 'v', null, 'items[0].sku'],
    ['filter A[0].{{f:field}} = {{v:value}}', 'f', null, null],
    ['filter {{v:value}} in SEQ.name', 'v', null, null],
    ['filter B[0].plan = {{a:value}} or {{t:tag}}[0].colour = {{v:value}}', 'v', 't', 'colour'],
  ])('%s, blank %s: tag %s, field %s', (template, name, tag, field) => {
    const blank = savedRecipe('r', 'R', template).placeholders.find((p) => p.name === name)!
    expect(comparedWith(template, blank)).toEqual({ tag, field })
  })
})
