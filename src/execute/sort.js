import { derivedAlias } from '../expression/alias.js'
import { compileEvaluator } from '../expression/batch.js'
import { evaluateExpr } from '../expression/evaluate.js'
import { batchResult } from './batchResults.js'
import { executePlan } from './execute.js'
import { referencesRowScope } from './rowScope.js'
import { sortBatches } from './sortBatches.js'
import { compareForTerm } from './utils.js'
import { yieldToEventLoop } from './yield.js'

/**
 * @import { CompiledBatchExpression } from '../internalTypes.js'
 * @import { AsyncRow, ExecuteContext, ExprNode, OrderByItem, QueryResults, SqlPrimitive } from '../types.js'
 * @import { SortNode } from '../plan/types.js'
 */

const MAX_CHUNK = 256

// Yield to the event loop every 4000 evaluated keys so that aborts can actually fire
const YIELD_INTERVAL = 4000

/**
 * When exprs is set, exprs[i] is evaluated for ORDER BY term i instead of the
 * term's own expression, so callers can pre-substitute per-entry values (for
 * example, finalized aggregates) while keeping tie-aware term evaluation.
 *
 * @typedef {{
 *   row: AsyncRow,
 *   rows?: AsyncRow[],
 *   exprs?: ExprNode[],
 * }} SortEntry
 */

/**
 * Sorts rows by ORDER BY terms while evaluating async sort keys in concurrent
 * chunks and delaying later terms until earlier terms tie.
 *
 * @template {SortEntry} T
 * @param {{
 *   entries: T[],
 *   orderBy: OrderByItem[],
 *   context: ExecuteContext,
 *   cacheValues?: boolean,
 * }} options
 * @returns {Promise<T[]>}
 */
export async function sortEntriesByTerms({ entries, orderBy, context, cacheValues = false }) {
  if (entries.length === 0) return []

  /** @type {(SqlPrimitive | undefined)[][]} */
  const evaluatedValues = entries.map(() => Array(orderBy.length))

  /** @type {number[][]} */
  let groups = [entries.map((_, i) => i)]
  // Counted across groups, so many small tie groups yield too
  let sinceYield = 0

  for (let orderByIdx = 0; orderByIdx < orderBy.length; orderByIdx++) {
    const term = orderBy[orderByIdx]
    /** @type {number[][]} */
    const nextGroups = []

    for (const group of groups) {
      if (group.length <= 1) {
        nextGroups.push(group)
        continue
      }

      const alias = derivedAlias(term.expr)
      /** @type {number[]} */
      const missing = []
      for (const idx of group) {
        if (evaluatedValues[idx][orderByIdx] === undefined) missing.push(idx)
      }
      let chunkSize = 1
      let start = 0
      while (start < missing.length) {
        context.signal?.throwIfAborted()
        const chunk = missing.slice(start, start + chunkSize)
        const values = await Promise.all(chunk.map(idx =>
          evaluateExpr({
            node: entries[idx].exprs?.[orderByIdx] ?? term.expr,
            row: entries[idx].row,
            rows: entries[idx].rows,
            context,
          })
        ))
        for (let i = 0; i < chunk.length; i++) {
          const idx = chunk[i]
          const value = values[i]
          evaluatedValues[idx][orderByIdx] = value
          if (cacheValues && !(alias in entries[idx].row.cells)) {
            entries[idx].row.cells[alias] = () => Promise.resolve(value)
          }
        }
        start += chunk.length
        sinceYield += chunk.length
        if (sinceYield >= YIELD_INTERVAL) {
          sinceYield = 0
          await yieldToEventLoop()
          context.signal?.throwIfAborted()
        }
        chunkSize = Math.min(chunkSize * 2, MAX_CHUNK)
      }

      group.sort((aIdx, bIdx) => {
        const av = evaluatedValues[aIdx][orderByIdx]
        const bv = evaluatedValues[bIdx][orderByIdx]
        return compareForTerm(av, bv, term)
      })

      if (orderByIdx < orderBy.length - 1) {
        /** @type {number[]} */
        let currentSubGroup = [group[0]]
        for (let i = 1; i < group.length; i++) {
          const prevIdx = group[i - 1]
          const currIdx = group[i]
          const prevVal = evaluatedValues[prevIdx][orderByIdx]
          const currVal = evaluatedValues[currIdx][orderByIdx]

          if (compareForTerm(prevVal, currVal, term) === 0) {
            currentSubGroup.push(currIdx)
          } else {
            nextGroups.push(currentSubGroup)
            currentSubGroup = [currIdx]
          }
        }
        nextGroups.push(currentSubGroup)
      } else {
        nextGroups.push(group)
      }
    }

    groups = nextGroups
  }

  return groups.flat().map(idx => entries[idx])
}

/**
 * Executes a sort operation (ORDER BY)
 *
 * @param {SortNode} plan
 * @param {ExecuteContext} context
 * @returns {QueryResults}
 */
export function executeSort(plan, context) {
  const { topK } = plan
  let childPlan = plan.child
  // Only a directly adjacent scan can prune candidates for this sort. Never
  // cross filters, joins, aggregates or windows, or change an existing scan
  // slice. Copy the node: CTE plans can be shared by other consumers.
  if (Number.isSafeInteger(topK) && topK > 0 && childPlan.type === 'Scan' &&
      childPlan.hints.limit === undefined && !childPlan.hints.offset) {
    childPlan = { ...childPlan, topK: { orderBy: plan.orderBy, limit: topK } }
  }
  const child = executePlan({ plan: childPlan, context })
  const keys = child.batches ? compileSortKeys(plan.orderBy, child.columns, context) : undefined
  if (keys && child.batches) {
    const readChildBatches = child.batches
    return batchResult({
      columns: child.columns,
      numRows: topK === undefined || child.numRows === undefined
        ? child.numRows
        : Math.min(child.numRows, topK),
      maxRows: topK === undefined
        ? child.maxRows
        : Math.min(child.maxRows ?? Infinity, topK),
      batches() {
        return sortBatches({
          batches: readChildBatches({ materialize: true }),
          keys,
          orderBy: plan.orderBy,
          columnCount: child.columns.length,
          topK,
          signal: context.signal,
        })
      },
      signal: context.signal,
    })
  }
  // With a LIMIT bound pushed into the sort, keep at most this many buffered
  // rows: periodically sort and discard everything past topK, so memory is
  // bounded by the limit instead of the input size.
  const bufferLimit = topK === undefined ? Infinity : Math.max(topK * 2, 1024)
  return {
    columns: child.columns,
    numRows: topK === undefined || child.numRows === undefined
      ? child.numRows
      : Math.min(child.numRows, topK),
    maxRows: topK === undefined
      ? child.maxRows
      : Math.min(child.maxRows ?? Infinity, topK),
    async *rows() {
      /** @type {SortEntry[]} */
      let entries = []
      for await (const row of child.rows()) {
        context.signal?.throwIfAborted()
        entries.push({ row })
        if (entries.length >= bufferLimit) {
          // Sort keys are cached on the rows, so survivors of one truncation
          // are not re-evaluated by the next
          const sorted = await sortEntriesByTerms({
            entries,
            orderBy: plan.orderBy,
            context,
            cacheValues: true,
          })
          entries = sorted.slice(0, topK).map(({ row }) => ({ row }))
        }
      }

      let sortedRows = await sortEntriesByTerms({
        entries,
        orderBy: plan.orderBy,
        context,
        cacheValues: true,
      })
      if (topK !== undefined && sortedRows.length > topK) {
        sortedRows = sortedRows.slice(0, topK)
      }

      // Yield sorted rows
      for (const { row } of sortedRows) {
        yield row
      }
    },
  }
}

/**
 * Compiles every ORDER BY term for batch evaluation, or returns undefined so
 * the sort keeps its row path.
 *
 * @param {OrderByItem[]} orderBy
 * @param {string[]} columns
 * @param {ExecuteContext} context
 * @returns {CompiledBatchExpression[] | undefined}
 */
function compileSortKeys(orderBy, columns, context) {
  /** @type {CompiledBatchExpression[]} */
  const keys = []
  for (const term of orderBy) {
    if (referencesRowScope(term.expr, columns, context)) return undefined
    const key = compileEvaluator(term.expr, columns)
    if (!key) return undefined
    keys.push(key)
  }
  return keys
}
