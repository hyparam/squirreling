import { describe, expect, it, vi } from 'vitest'
import { readBatchColumn, selectedRowCount } from '../../src/backend/batch.js'
import { distinctBatches, filterBatches, filterBatchesAhead, limitBatches } from '../../src/execute/batches.js'
import { compileEvaluator } from '../../src/expression/batch.js'
import { parseSql } from '../../src/parse/parse.js'

/**
 * @import { CompiledBatchExpression } from '../../src/internalTypes.js'
 * @import { AsyncBatch, ExprNode, ReadColumn, SqlPrimitive } from '../../src/types.js'
 */

const schema = ['keep', 'payload']

describe('batch operators', () => {
  it('filters on predicate columns without reading deferred payloads', async () => {
    /** @type {ReadColumn} */
    function readPayload({ selection }) {
      return { type: 'constant', value: 'large text', length: selectedRowCount(selection) }
    }
    const read = vi.fn(readPayload)
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'all', length: 4 },
      columns: [
        { type: 'values', values: [true, false, true, false], length: 4 },
        { read },
      ],
    }
    const expression = compileEvaluator(parseExpression('keep'), schema)
    if (!expression) throw new Error('expected expression to compile')

    const filtered = []
    for await (const result of filterBatches(asyncValues([batch]), expression)) filtered.push(result)

    expect(read).not.toHaveBeenCalled()
    expect(filtered).toHaveLength(1)
    expect(filtered[0].selection).toEqual({
      type: 'indices',
      indices: new Uint32Array([0, 2]),
      length: 4,
    })
    expect(readBatchColumn({ batch: filtered[0], columnIndex: 1 })).toEqual({
      type: 'constant',
      value: 'large text',
      length: 2,
    })
    expect(read).toHaveBeenCalledTimes(1)
  })

  it('overlaps at most four predicates and yields matches in source order', async () => {
    const batches = Array.from({ length: 6 }, (_, i) => deferredBatch([i, i]))
    const first = Promise.withResolvers()
    const started = Promise.withResolvers()
    /** @type {number[]} */
    const offsets = []
    /** @type {CompiledBatchExpression} */
    const expression = {
      async evaluate({ rowOffset, onSlowRead }) {
        onSlowRead?.()
        offsets.push(rowOffset)
        if (rowOffset === 2) await first.promise
        if (rowOffset === 8) started.resolve(undefined)
        return { type: 'constant', value: rowOffset !== 4, length: 2 }
      },
    }
    const filtered = filterBatchesAhead(() => asyncValues(batches), expression)
    expect((await filtered.next()).value).toBe(batches[0])
    const head = filtered.next()
    await started.promise
    expect(offsets).toEqual([0, 2, 4, 6, 8])
    first.resolve(undefined)
    expect((await head).value).toBe(batches[1])
    expect(offsets).toEqual([0, 2, 4, 6, 8])
    expect(await Array.fromAsync(filtered)).toEqual(batches.slice(3))
  })

  it('reports a later predicate failure only after earlier matches', async () => {
    /** @type {CompiledBatchExpression} */
    const expression = {
      evaluate({ rowOffset, onSlowRead }) {
        onSlowRead?.()
        if (rowOffset === 2) return Promise.reject(new Error('third batch failed'))
        return Promise.resolve({ type: 'constant', value: true, length: 1 })
      },
    }
    const batch = deferredBatch([1])
    const filtered = filterBatchesAhead(() => asyncValues([batch, batch, batch]), expression)
    expect((await filtered.next()).value).toBe(batch)
    expect((await filtered.next()).value).toBe(batch)
    await expect(filtered.next()).rejects.toThrow('third batch failed')
  })

  it('cancels pending predicate reads when the consumer stops', async () => {
    const started = Promise.withResolvers()
    const cancelled = vi.fn()
    /** @type {CompiledBatchExpression} */
    const expression = {
      async evaluate({ rowOffset, signal, onSlowRead }) {
        onSlowRead?.()
        if (rowOffset === 1) await started.promise
        if (rowOffset === 2) {
          started.resolve(undefined)
          await new Promise((_, reject) => signal.addEventListener('abort', () => {
            cancelled()
            reject(signal.reason)
          }, { once: true }))
        }
        return { type: 'constant', value: true, length: 1 }
      },
    }
    const batch = deferredBatch([1])
    const filtered = filterBatchesAhead(() => asyncValues([batch, batch, batch]), expression)
    expect((await filtered.next()).value).toBe(batch)
    expect((await filtered.next()).value).toBe(batch)
    await filtered.return(undefined)
    expect(cancelled).toHaveBeenCalledTimes(1)
  })

  it('reports a predicate failure before a blocked speculative pull finishes', async () => {
    const batch = valueBatch([1])
    const pulling = Promise.withResolvers()
    const release = Promise.withResolvers()
    const closed = Promise.withResolvers()
    /** @yields {AsyncBatch} */
    async function* source() {
      try {
        yield batch
        yield batch
        pulling.resolve(undefined)
        await release.promise
        yield batch
      } finally {
        closed.resolve(undefined)
      }
    }
    /** @type {CompiledBatchExpression} */
    const expression = {
      async evaluate({ onSlowRead, rowOffset }) {
        onSlowRead?.()
        if (rowOffset) {
          await pulling.promise
          throw new Error('predicate failed')
        }
        return { type: 'constant', value: true, length: 1 }
      },
    }
    const filtered = filterBatchesAhead(source, expression)
    await filtered.next()
    try {
      const timeout = new Promise(resolve => setImmediate(resolve))
      await expect(Promise.race([filtered.next(), timeout])).rejects.toThrow('predicate failed')
    } finally {
      release.resolve(undefined)
      await closed.promise
    }
  })

  it('preserves a first predicate failure when serial cleanup also fails', async () => {
    /** @yields {AsyncBatch} */
    async function* source() {
      try {
        yield valueBatch([1])
      } finally {
        await Promise.reject(new Error('cleanup failed'))
      }
    }
    /** @type {CompiledBatchExpression} */
    const expression = {
      evaluate() { throw new Error('predicate failed') },
    }
    await expect(filterBatchesAhead(source, expression).next()).rejects.toThrow('predicate failed')
  })

  it('awaits speculative cleanup and preserves the original failure', async () => {
    const batch = valueBatch([1])
    const closed = vi.fn()
    /** @yields {AsyncBatch} */
    async function* source() {
      try {
        while (true) yield batch
      } finally {
        await new Promise(resolve => setImmediate(resolve))
        closed()
        await Promise.reject(new Error('cleanup failed'))
      }
    }
    /** @type {CompiledBatchExpression} */
    const expression = {
      evaluate({ onSlowRead }) {
        onSlowRead?.()
        return { type: 'constant', value: true, length: 1 }
      },
    }
    const stopped = filterBatchesAhead(source, expression)
    await stopped.next()
    await stopped.return(undefined)
    expect(closed).toHaveBeenCalledTimes(1)

    const failed = filterBatchesAhead(source, expression)
    await failed.next()
    await expect(failed.throw(new Error('execution failed'))).rejects.toThrow('execution failed')
  })

  it('passes no signal to synchronous predicates when the caller gave none', async () => {
    /** @type {(AbortSignal | undefined)[]} */
    const signals = []
    /** @type {CompiledBatchExpression} */
    const expression = {
      evaluate({ signal }) {
        signals.push(signal)
        return { type: 'constant', value: true, length: 1 }
      },
    }
    const batch = valueBatch([1])
    expect(await Array.fromAsync(filterBatchesAhead(() => asyncValues([batch, batch]), expression))).toEqual([batch, batch])
    expect(signals).toEqual([undefined, undefined])
  })

  it('keeps a materialized predicate lazy across event loop yields with a deferred payload', async () => {
    const length = 4_001
    const pulled = vi.fn()
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'all', length },
      columns: [
        { type: 'constant', value: true, length },
        { read() { throw new Error('unexpected payload read') } },
      ],
    }
    /** @yields {AsyncBatch} */
    async function* batches() {
      yield batch
      pulled()
      yield batch
    }
    const expression = compileEvaluator(parseExpression('keep'), schema)
    if (!expression) throw new Error('expected expression to compile')
    const filtered = filterBatchesAhead(batches, expression, new AbortController().signal)
    expect((await filtered.next()).value).toBe(batch)
    await filtered.return(undefined)
    expect(pulled).not.toHaveBeenCalled()
  })

  it('observes rejected column reads when a sibling throws during speculation', async () => {
    const expression = compileEvaluator(parseExpression('keep = payload'), schema)
    if (!expression) throw new Error('expected expression to compile')
    const batch = valueBatch([1])
    /** @type {AsyncBatch} */
    const failing = {
      selection: batch.selection,
      columns: [
        { read() { return Promise.reject(new Error('earlier read rejected')) } },
        { read() { throw new Error('later read threw') } },
      ],
    }
    /** @type {CompiledBatchExpression} */
    const predicate = {
      evaluate(context) {
        if (context.batch === failing) return expression.evaluate(context)
        context.onSlowRead?.()
        return { type: 'constant', value: true, length: 1 }
      },
    }
    const filtered = filterBatchesAhead(() => asyncValues([batch, batch, failing]), predicate)
    expect((await filtered.next()).value).toBe(batch)
    expect((await filtered.next()).value).toBe(batch)
    await expect(filtered.next()).rejects.toThrow('later read threw')
  })

  it('bounds predicate work when a downstream limit needs few matches', async () => {
    /** @type {{ length: number, rowOffset: number }[]} */
    const evaluations = []
    /** @type {CompiledBatchExpression} */
    const expression = {
      evaluate({ selection, rowOffset = 0 }) {
        const length = selectedRowCount(selection)
        evaluations.push({ length, rowOffset })
        return Promise.resolve({ type: 'constant', value: true, length })
      },
    }
    const batch = valueBatch(new Array(1_000).fill(true))
    const batches = filterBatches(asyncValues([batch, batch]), expression, undefined, 1)
    const limited = []

    for await (const result of limitBatches(batches, 1)) limited.push(result)

    expect(evaluations).toEqual([{ length: 256, rowOffset: 0 }])
    expect(limited).toHaveLength(1)
    expect(limited[0].selection).toEqual({
      type: 'range',
      start: 0,
      end: 1,
      length: 1_000,
    })
  })

  it('grows predicate windows while preserving row offsets for late matches', async () => {
    /** @type {{ length: number, rowOffset: number }[]} */
    const evaluations = []
    /** @type {CompiledBatchExpression} */
    const expression = {
      evaluate({ selection, rowOffset = 0 }) {
        const length = selectedRowCount(selection)
        evaluations.push({ length, rowOffset })
        const values = new Array(length).fill(false)
        if (rowOffset <= 700 && rowOffset + length > 700) values[700 - rowOffset] = true
        return { type: 'values', values, length }
      },
    }
    const batches = filterBatches(asyncValues([
      valueBatch(new Array(100).fill(true)),
      valueBatch(new Array(1_000).fill(true)),
    ]), expression, undefined, 1)
    const limited = []

    for await (const result of limitBatches(batches, 1)) limited.push(result)

    expect(evaluations).toEqual([
      { length: 100, rowOffset: 0 },
      { length: 512, rowOffset: 100 },
      { length: 488, rowOffset: 612 },
    ])
    expect(limited).toHaveLength(1)
    expect(limited[0].selection).toEqual({
      type: 'indices',
      indices: new Uint32Array([600]),
      length: 1_000,
    })
  })

  it('deduplicates across batches with zero-copy selections', async () => {
    const first = valueBatch(['a', 'a', 'b', 'a'])
    const second = valueBatch(['b', 'c'])

    const distinct = []
    for await (const result of distinctBatches(asyncValues([first, second]))) distinct.push(result)

    expect(distinct).toHaveLength(2)
    expect(distinct[0].columns[0]).toBe(first.columns[0])
    expect(distinct[0].selection).toEqual({
      type: 'indices',
      indices: new Uint32Array([0, 2]),
      length: 4,
    })
    expect(distinct[1].columns[0]).toBe(second.columns[0])
    expect(distinct[1].selection).toEqual({
      type: 'indices',
      indices: new Uint32Array([1]),
      length: 2,
    })
  })

  it('yields while deduplicating a large loaded batch so timer aborts can fire', async () => {
    const controller = new AbortController()
    const batch = valueBatch(Array.from({ length: 20_000 }, function value(_item, index) {
      return index
    }))
    const timer = setTimeout(function abortDistinct() {
      controller.abort(new Error('distinct timed out'))
    }, 0)

    async function consumeDistinct() {
      for await (const result of distinctBatches(asyncValues([batch]), controller.signal)) {
        selectedRowCount(result.selection)
      }
    }

    try {
      await expect(consumeDistinct()).rejects.toThrow('distinct timed out')
    } finally {
      clearTimeout(timer)
    }
  })
})

/**
 * @param {string} sql
 * @returns {ExprNode}
 */
function parseExpression(sql) {
  const statement = parseSql({ query: `SELECT ${sql}` })
  if (statement.type !== 'select') throw new Error('expected select statement')
  const [column] = statement.columns
  if (column.type !== 'derived') throw new Error('expected derived column')
  return column.expr
}

/**
 * @template T
 * @param {T[]} values
 * @yields {T}
 */
async function* asyncValues(values) {
  yield* values
}

/**
 * @param {SqlPrimitive[]} values
 * @returns {AsyncBatch}
 */
function deferredBatch(values) {
  /** @type {ReadColumn} */
  function read() {
    return Promise.resolve({ type: 'values', values, length: values.length })
  }
  return { selection: { type: 'all', length: values.length }, columns: [{ read }] }
}

/**
 * @param {SqlPrimitive[]} values
 * @returns {AsyncBatch}
 */
function valueBatch(values) {
  return {
    selection: { type: 'all', length: values.length },
    columns: [{
      type: 'values',
      values,
      length: values.length,
    }],
  }
}
