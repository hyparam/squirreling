import { isPromiseLike, readBatchColumn, resolveColumnResults, selectBatch, selectedRowCount, selectionOrdinals, valueAt } from '../backend/batch.js'
import { keyify } from './utils.js'
import { yieldToEventLoop } from './yield.js'

/**
 * @import { BatchProjection, CompiledBatchExpression } from '../internalTypes.js'
 * @import { AsyncBatch, BatchColumn, ColumnVector, ReadColumn, RowSelection, SqlPrimitive } from '../types.js'
 */

const FILTER_CONCURRENCY = 4
const INITIAL_FILTER_WINDOW_ROWS = 256
const MAX_FILTER_WINDOW_ROWS = 16_384

/**
 * Applies LIMIT/OFFSET by composing batch selections and stops consuming the
 * source as soon as the requested range is complete.
 *
 * @param {AsyncIterable<AsyncBatch>} batches
 * @param {number} [limit]
 * @param {number} [offset]
 * @param {AbortSignal} [signal]
 * @yields {AsyncBatch}
 */
export async function* limitBatches(batches, limit = Infinity, offset = 0, signal) {
  if (limit <= 0) return
  let skipped = 0
  let yielded = 0
  for await (const batch of batches) {
    signal?.throwIfAborted()
    const rowCount = selectedRowCount(batch.selection)
    if (skipped + rowCount <= offset) {
      skipped += rowCount
      continue
    }

    const start = Math.max(0, offset - skipped)
    const remaining = limit - yielded
    const end = Math.min(rowCount, start + remaining)
    if (end > start) {
      if (start === 0 && end === rowCount) {
        yield batch
      } else {
        yield selectBatch(batch, {
          type: 'range',
          start,
          end,
          length: rowCount,
        })
      }
      yielded += end - start
    }
    skipped += rowCount
    if (yielded >= limit) return
  }
  signal?.throwIfAborted()
}

/**
 * Evaluates a predicate in adaptive windows when a downstream limit can stop
 * early, then composes selections without reading or copying payload columns.
 *
 * @param {AsyncIterable<AsyncBatch>} batches
 * @param {CompiledBatchExpression} expression
 * @param {AbortSignal} [signal]
 * @param {number} [targetRows] - Matches needed by a downstream limit.
 * @yields {AsyncBatch}
 */
export async function* filterBatches(batches, expression, signal, targetRows) {
  let rowOffset = 0
  let matchedRows = 0
  let windowRows = targetRows === undefined
    ? Infinity
    : Math.min(MAX_FILTER_WINDOW_ROWS, Math.max(INITIAL_FILTER_WINDOW_ROWS, targetRows))
  for await (const batch of batches) {
    signal?.throwIfAborted()
    const rowCount = selectedRowCount(batch.selection)
    let start = 0
    while (start < rowCount) {
      const remainingRows = rowCount - start
      const requestedRows = targetRows !== undefined && matchedRows < targetRows
        ? windowRows
        : remainingRows
      const end = Math.min(rowCount, start + requestedRows)
      const windowBatch = start === 0 && end === rowCount
        ? batch
        : selectBatch(batch, {
          type: 'range',
          start,
          end,
          length: rowCount,
        })
      const windowRowCount = end - start
      const result = expression.evaluate({
        batch: windowBatch,
        selection: windowBatch.selection,
        signal,
        rowOffset: rowOffset + start,
      })
      const predicate = isPromiseLike(result) ? await result : result
      signal?.throwIfAborted()
      const { selection, selectedCount } = predicateSelection(predicate, windowRowCount)
      start = end
      matchedRows += selectedCount

      if (targetRows !== undefined && matchedRows < targetRows) {
        if (selectedCount === 0) {
          windowRows = Math.min(MAX_FILTER_WINDOW_ROWS, windowRows * 2)
        } else {
          const remainingMatches = targetRows - matchedRows
          const estimatedRows = Math.ceil(remainingMatches * windowRowCount / selectedCount * 1.25)
          windowRows = Math.min(MAX_FILTER_WINDOW_ROWS, Math.max(INITIAL_FILTER_WINDOW_ROWS, estimatedRows))
        }
      }

      if (selectedCount === 0) continue
      if (selectedCount === windowRowCount) {
        yield windowBatch
      } else {
        yield selectBatch(windowBatch, selection)
      }
    }
    rowOffset += rowCount
  }
  signal?.throwIfAborted()
}

/**
 * Only materializing consumers can cancel the scan without invalidating
 * deferred cells. Stay serial until a column read actually takes time.
 *
 * @param {(signal: AbortSignal) => AsyncIterable<AsyncBatch>} source
 * @param {CompiledBatchExpression} expression
 * @param {AbortSignal} [signal]
 * @yields {AsyncBatch}
 */
export async function* filterBatchesAhead(source, expression, signal) {
  const stop = new AbortController()
  const scanSignal = signal ? AbortSignal.any([signal, stop.signal]) : stop.signal
  const iterator = source(scanSignal)[Symbol.asyncIterator]()
  let rowOffset = 0
  let done = false
  let parallel = false
  let pulling = false
  let failed = false
  /** @type {Promise<ReturnType<typeof start>>[]} */
  const pending = []

  /**
   * @param {IteratorResult<AsyncBatch>} next
   * @returns {{ batch: AsyncBatch, rowCount: number, result: ColumnVector | Promise<ColumnVector> } | undefined}
   */
  function start(next) {
    scanSignal.throwIfAborted()
    if (next.done) {
      done = true
      return
    }
    const batch = next.value
    const rowCount = selectedRowCount(batch.selection)
    if (!rowCount) return
    const result = expression.evaluate({
      batch, selection: batch.selection, rowOffset,
      signal: parallel ? scanSignal : signal,
      onSlowRead: parallel ? undefined : () => { parallel = true },
    })
    rowOffset += rowCount
    return { batch, rowCount, result }
  }

  /** @returns {Promise<ReturnType<typeof start>>} */
  async function readAhead() {
    if (done || scanSignal.aborted) return
    pulling = true
    try {
      return start(await iterator.next())
    } finally {
      pulling = false
    }
  }

  try {
    while (!done || pending.length) {
      signal?.throwIfAborted()
      const current = pending.length ? await pending.shift() : start(await iterator.next())
      if (!current) continue
      const { batch, rowCount, result } = current
      // Serialize pulls, but overlap the reads and observe errors in order.
      while (parallel && !done && pending.length < FILTER_CONCURRENCY - 1) {
        const task = Promise.resolve(pending.at(-1)).then(readAhead)
        task.then(item => item?.result).catch(() => {})
        pending.push(task)
      }
      const predicate = isPromiseLike(result) ? await result : result
      signal?.throwIfAborted()
      const { selection, selectedCount } = predicateSelection(predicate, rowCount)
      if (selectedCount) yield selectedCount === rowCount ? batch : selectBatch(batch, selection)
    }
    signal?.throwIfAborted()
  } catch (error) {
    failed = true
    throw error
  } finally {
    if (pending.length || failed) {
      stop.abort()
      try {
        // Async generators queue return behind next, which may ignore abort.
        if (pulling) void iterator.return?.().catch(() => {})
        else if (!done) await iterator.return?.()
      } catch {
        // Cancellation must not replace the original error.
      }
    } else if (!done) {
      await iterator.return?.()
    }
  }
}

/**
 * Removes duplicate rows while retaining zero-copy selections over the input
 * batches. DISTINCT requires every output column as both a key and payload, so
 * resolving all batch columns here does not introduce eager payload work.
 *
 * @param {AsyncIterable<AsyncBatch>} batches
 * @param {AbortSignal} [signal]
 * @yields {AsyncBatch}
 */
export async function* distinctBatches(batches, signal) {
  const seen = new Set()
  for await (const batch of batches) {
    signal?.throwIfAborted()
    const resolved = resolveColumnResults(batch.columns, function readColumn(_column, columnIndex) {
      return readBatchColumn({ batch, columnIndex, signal })
    })
    const vectors = isPromiseLike(resolved) ? await resolved : resolved
    const rowCount = selectedRowCount(batch.selection)
    const indices = new Uint32Array(rowCount)
    /** @type {SqlPrimitive[]} */
    const row = new Array(vectors.length)
    const singleColumn = vectors.length === 1
    /** @type {string | undefined} */
    let previousString
    let selectedCount = 0

    for (let rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      if (signal && rowIndex > 0 && rowIndex % 4000 === 0) {
        await yieldToEventLoop()
        signal.throwIfAborted()
      }
      let key
      if (singleColumn) {
        const value = valueAt(vectors[0], rowIndex)
        if (typeof value === 'string') {
          if (value === previousString) continue
          previousString = value
        }
        key = keyify(value)
      } else {
        for (let columnIndex = 0; columnIndex < vectors.length; columnIndex++) {
          row[columnIndex] = valueAt(vectors[columnIndex], rowIndex)
        }
        key = keyify(...row)
      }
      if (seen.has(key)) continue
      seen.add(key)
      indices[selectedCount++] = rowIndex
    }

    if (selectedCount === 0) continue
    if (selectedCount === rowCount) {
      yield batch
    } else {
      yield selectBatch(batch, {
        type: 'indices',
        indices: indices.subarray(0, selectedCount),
        length: rowCount,
      })
    }
  }
  signal?.throwIfAborted()
}

/**
 * Projects batches into direct, constant, or lazily computed columns. A
 * computed column retains the input batch that owns its dependency indices,
 * so output columns remain aligned without hidden dependency columns.
 *
 * @param {AsyncIterable<AsyncBatch>} batches
 * @param {readonly BatchProjection[]} projections
 * @yields {AsyncBatch}
 */
export async function* projectExpressionBatches(batches, projections) {
  let rowOffset = 0
  for await (const batch of batches) {
    const currentRowOffset = rowOffset
    rowOffset += selectedRowCount(batch.selection)
    /** @type {ColumnVector | undefined} */
    let rowOrdinals
    yield {
      selection: batch.selection,
      columns: projections.map(function projectColumn(projection) {
        /** @type {BatchColumn} */
        let column
        if (projection.type === 'column') {
          column = projectedBatchColumn(batch, projection.columnIndex)
        } else if (projection.type === 'constant') {
          column = {
            type: 'constant',
            value: projection.value,
            length: batch.selection.length,
          }
        } else {
          rowOrdinals ??= selectionOrdinals(batch.selection)
          column = {
            read: projection.expression.evaluate,
            input: batch,
            rowOffset: currentRowOffset,
            rowOrdinals,
          }
        }
        return column
      }),
    }
  }
}

/**
 * Preserves the source batch's deferred-read cache through projection.
 *
 * @param {AsyncBatch} batch
 * @param {number} columnIndex
 * @returns {BatchColumn}
 */
function projectedBatchColumn(batch, columnIndex) {
  const column = batch.columns[columnIndex]
  if (!('read' in column)) return column
  /** @type {ReadColumn} */
  function readProjectedColumn({ selection, signal }) {
    return readBatchColumn({ batch, columnIndex, selection, signal })
  }
  return { read: readProjectedColumn }
}

/**
 * @param {ColumnVector} predicate
 * @param {number} rowCount
 * @returns {{ selection: RowSelection, selectedCount: number }}
 */
function predicateSelection(predicate, rowCount) {
  if (predicate.length !== rowCount) {
    throw new Error(`Predicate returned ${predicate.length} rows, expected ${rowCount}`)
  }
  if (predicate.type === 'constant') {
    const selectedCount = predicate.value ? rowCount : 0
    return { selection: { type: 'range', start: 0, end: selectedCount, length: rowCount }, selectedCount }
  }
  const indices = new Uint32Array(rowCount)
  let selectedCount = 0
  for (let rowIndex = 0; rowIndex < rowCount; rowIndex++) {
    if (!valueAt(predicate, rowIndex)) continue
    indices[selectedCount++] = rowIndex
  }
  return {
    selection: { type: 'indices', indices: indices.subarray(0, selectedCount), length: rowCount },
    selectedCount,
  }
}
