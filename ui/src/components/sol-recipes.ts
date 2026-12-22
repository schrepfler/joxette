/**
 * SOL recipe library — common query patterns offered by the "Add recipe"
 * dropdown in the SOL editors. Shared between the single-sequence query panel
 * and the multi-sequence explorer.
 */

import recipes from './sol-recipes.json'

export interface SolRecipe {
  label: string
  description: string
  sol: string
}

export const SOL_RECIPES: SolRecipe[] = recipes
