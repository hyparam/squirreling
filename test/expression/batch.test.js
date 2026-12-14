import { describe, expect, it, vi } from 'vitest'
import { compileBatchExpression } from '../../src/expression/batch.js'
import { parseSql } from '../../src/parse/parse.js'

/**
 * @import { AsyncBatch, ExprNode, ReadColumn, RowSelection } from '../../src/types.js'
 */

const schema = ['n', 'text']

describe('batch expressions', () => {
  it('preserves constants across selected rows and leaves empty inputs unevaluated', async () => {
    const compiled = compile('n > 2')
    if (!compiled) throw new Error('expected expression to compile')
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'all', length: 100 },
      columns: [{ type: 'constant', value: 3, length: 100 }],
    }
    expect(await compiled.evaluate({
      batch, selection: { type: 'indices', indices: new Uint32Array([7, 2]), length: 100 },
    })).toEqual({ type: 'constant', value: true, length: 2 })
    const invalid = compile('CAST(n AS INTEGER)')
    if (!invalid) throw new Error('expected expression to compile')
    batch.columns = [{ type: 'constant', value: 'invalid', length: 100 }]
    expect(await invalid.evaluate({
      batch, selection: { type: 'range', start: 0, end: 0, length: 100 },
    })).toEqual({ type: 'values', values: [], length: 0 })
  })

  it.each([
    ['n IN (1, \'2\', 2)', [true, true, false, null]],
    ['n NOT IN (1, \'2\')', [false, false, true, null]],
    ['n IN (1, NULL)', [true, null, null, null]],
    ['n NOT IN (1, NULL)', [false, null, null, null]],
    ['n IN (NULL, 2)', [null, true, null, null]],
    ['n IN (NULL)', [null, null, null, null]],
    ['n IN (1 + 0, 2)', [true, true, false, null]],
  ])('preserves SQL equality and nulls for %s', (sql, expected) => {
    const compiled = compile(sql)
    if (!compiled) throw new Error('expected expression to compile')
    const batch = loadedBatch([1, 2n, 3, null], [])
    expect(compiled.evaluate({ batch, selection: batch.selection })).toEqual({
      type: 'values', values: expected, length: 4,
    })
  })

  it('uses SQL date equality and boolean coercion', () => {
    for (const [sql, input] of [
      ['n IN (CAST(\'2026-09-07T00:00:00Z\' AS TIMESTAMP))', new Date('2026-09-07T00:00:00Z')],
      ['n IN (1)', true],
    ]) {
      const compiled = compile(String(sql))
      if (!compiled) throw new Error('expected expression to compile')
      const batch = loadedBatch([input], [])
      expect(compiled.evaluate({ batch, selection: batch.selection })).toEqual({
        type: 'values', values: [true], length: 1,
      })
    }
  })

  it('reads an IN input once and honors the existing selection', async () => {
    /** @type {ReadColumn} */
    function readColumn({ selection }) {
      expect(selection).toEqual({ type: 'indices', indices: new Uint32Array([3, 1]), length: 4 })
      return Promise.resolve({ type: 'values', values: [3, 1], length: 2 })
    }
    const read = vi.fn(readColumn)
    const compiled = compile('n IN (1, 2, 1, NULL)')
    if (!compiled) throw new Error('expected expression to compile')
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'indices', indices: new Uint32Array([3, 1]), length: 4 },
      columns: [{ read }],
    }
    expect(await compiled.evaluate({ batch, selection: batch.selection })).toEqual({
      type: 'values', values: [null, true], length: 2,
    })
    expect(read).toHaveBeenCalledTimes(1)
  })

  it('preserves short circuiting around and within IN', async () => {
    const compiled = compile('n = 1 OR text IN (\'yes\')')
    if (!compiled) throw new Error('expected expression to compile')
    /** @type {ReadColumn} */
    function readText({ selection }) {
      expect(selection).toEqual({ type: 'indices', indices: new Uint32Array([1]), length: 2 })
      return { type: 'values', values: ['yes'], length: 1 }
    }
    const loaded = loadedBatch([1, 2], [])
    const batch = { ...loaded, columns: [loaded.columns[0], { read: readText }] }
    expect(await compiled.evaluate({ batch, selection: batch.selection })).toEqual({
      type: 'values', values: [true, true], length: 2,
    })
    const lazy = compile('n IN (1, CAST(\'invalid\' AS INT))')
    if (!lazy) throw new Error('expected expression to compile')
    const one = loadedBatch([1], [])
    expect(lazy.evaluate({ batch: one, selection: one.selection })).toEqual({
      type: 'values', values: [true], length: 1,
    })
    expect(compile('n IN (1, text)')).toBeUndefined()
    expect(compile('n IN (SELECT n FROM data)')).toBeUndefined()
  })

  it('resolves each dependency once for a synchronous vector kernel', () => {
    const compiled = compile('LENGTH(text) + n')
    if (!compiled) throw new Error('expected expression to compile')
    const batch = loadedBatch([2, null, 4], ['abc', 'x', null])

    const result = compiled.evaluate({ batch, selection: batch.selection })

    expect(result).toEqual({
      type: 'values',
      values: [5, null, null],
      length: 3,
    })
    expect(result).not.toBeInstanceOf(Promise)
  })

  it('evaluates only selected rows', () => {
    const compiled = compile('UPPER(text)')
    if (!compiled) throw new Error('expected expression to compile')
    const batch = loadedBatch([1, 2, 3], ['a', 'b', 'c'])
    /** @type {RowSelection} */
    const selection = {
      type: 'indices',
      indices: new Uint32Array([2, 0]),
      length: 3,
    }

    expect(compiled.evaluate({ batch, selection })).toEqual({
      type: 'values',
      values: ['C', 'A'],
      length: 2,
    })
  })

  it('awaits an asynchronous column once per evaluation', async () => {
    /** @type {ReadColumn} */
    function readColumn() {
      return Promise.resolve({ type: 'values', values: ['a', 'bb'], length: 2 })
    }
    const read = vi.fn(readColumn)
    const compiled = compile('LENGTH(text)')
    if (!compiled) throw new Error('expected expression to compile')
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'all', length: 2 },
      columns: [
        { type: 'values', values: [1, 2], length: 2 },
        { read },
      ],
    }

    await expect(compiled.evaluate({ batch, selection: batch.selection })).resolves.toEqual({
      type: 'values',
      values: [1, 2],
      length: 2,
    })
    expect(read).toHaveBeenCalledTimes(1)
  })

  it('reads logical right-side columns only for undecided rows', async () => {
    /** @type {ReadColumn} */
    function readText({ selection }) {
      expect(selection).toEqual({
        type: 'indices',
        indices: new Uint32Array([0, 2]),
        length: 3,
      })
      return { type: 'values', values: ['a', ''], length: 2 }
    }
    const read = vi.fn(readText)
    const compiled = compile('n < 0 AND LENGTH(text) > 0')
    if (!compiled) throw new Error('expected expression to compile')
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'all', length: 3 },
      columns: [
        { type: 'values', values: [-1, 1, -2], length: 3 },
        { read },
      ],
    }

    await expect(compiled.evaluate({ batch, selection: batch.selection })).resolves.toEqual({
      type: 'values',
      values: [true, false, false],
      length: 3,
    })
    expect(read).toHaveBeenCalledTimes(1)
  })

  it('reads later COALESCE arguments only for null rows', async () => {
    /** @type {ReadColumn} */
    function readText({ selection }) {
      expect(selection).toEqual({
        type: 'indices',
        indices: new Uint32Array([1, 2]),
        length: 3,
      })
      return { type: 'values', values: ['fallback', null], length: 2 }
    }
    const read = vi.fn(readText)
    const compiled = compile('COALESCE(n, text)')
    if (!compiled) throw new Error('expected expression to compile')
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'all', length: 3 },
      columns: [
        { type: 'values', values: [1, null, null], length: 3 },
        { read },
      ],
    }

    await expect(compiled.evaluate({ batch, selection: batch.selection })).resolves.toEqual({
      type: 'values',
      values: [1, 'fallback', null],
      length: 3,
    })
    expect(read).toHaveBeenCalledTimes(1)
  })

  it('evaluates searched CASE branches over matching row selections', async () => {
    /** @type {ReadColumn} */
    function readText({ selection }) {
      expect(selection).toEqual({
        type: 'indices',
        indices: new Uint32Array([0]),
        length: 3,
      })
      return { type: 'values', values: ['yes'], length: 1 }
    }
    const read = vi.fn(readText)
    const compiled = compile(`CASE
      WHEN n > 0 THEN UPPER(text)
      WHEN n = 0 THEN 'zero'
      ELSE NULL
    END`)
    if (!compiled) throw new Error('expected expression to compile')
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'all', length: 3 },
      columns: [
        { type: 'values', values: [1, 0, -1], length: 3 },
        { read },
      ],
    }

    await expect(compiled.evaluate({ batch, selection: batch.selection })).resolves.toEqual({
      type: 'values',
      values: ['YES', 'zero', null],
      length: 3,
    })
    expect(read).toHaveBeenCalledTimes(1)
  })

  it('composes CASE branch selections and preserves stream row numbers', async () => {
    /** @type {ReadColumn} */
    function readText({ selection }) {
      expect(selection).toEqual({
        type: 'indices',
        indices: new Uint32Array([3]),
        length: 4,
      })
      return { type: 'values', values: [3], length: 1 }
    }
    const read = vi.fn(readText)
    const compiled = compile('CASE WHEN n > 0 THEN LENGTH(text) ELSE 0 END')
    if (!compiled) throw new Error('expected expression to compile')
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'indices', indices: new Uint32Array([1, 3]), length: 4 },
      columns: [
        { type: 'values', values: [0, -1, 0, 1], length: 4 },
        { read },
      ],
    }

    await expect(compiled.evaluate({
      batch,
      selection: batch.selection,
      rowOffset: 10,
    })).rejects.toThrow(
      'LENGTH(string): expected string or array, got number. Use CAST to convert to a string first. (row 12)'
    )
    expect(read).toHaveBeenCalledTimes(1)
  })

  it('compiles simple CASE and NULLIF combinations', async () => {
    const compiled = compile(`CASE n
      WHEN 1 THEN COALESCE(NULLIF(text, ''), 'empty')
      WHEN 2 THEN NULLIF(text, 'same')
      ELSE 'other'
    END`)
    if (!compiled) throw new Error('expected expression to compile')
    const batch = loadedBatch([1, 2, 3], ['', 'same', 'value'])

    await expect(compiled.evaluate({ batch, selection: batch.selection })).resolves.toEqual({
      type: 'values',
      values: ['empty', null, 'other'],
      length: 3,
    })
  })

  it('compiles production JSON token expressions', () => {
    const compiled = compile('COALESCE(CAST(JSON_EXTRACT(text, \'$.usage.input_tokens\') AS BIGINT), 0)')
    if (!compiled) throw new Error('expected expression to compile')
    const batch = loadedBatch([1, 2, 3], [
      { usage: { input_tokens: 42 } },
      { usage: {} },
      null,
    ])

    expect(compiled.evaluate({ batch, selection: batch.selection })).toEqual({
      type: 'values',
      values: [42n, 0, 0],
      length: 3,
    })
  })

  it('reuses a literal ILIKE regex across batches only within its evaluator', () => {
    const node = expression('text ILIKE \'%a.b_%\'')
    const first = compileBatchExpression(node, schema)
    const second = compileBatchExpression(node, schema)
    if (!first || !second) throw new Error('expected expressions to compile')
    const batch = loadedBatch([1, 2, 3], ['xA.B\n', 'axb!', null])
    const context = { batch, selection: batch.selection }
    const regex = vi.spyOn(globalThis, 'RegExp')
    try {
      const a = first.evaluate(context)
      const b = first.evaluate(context)
      const c = second.evaluate(context)
      const calls = regex.mock.calls.length
      expect(calls).toEqual(2)
      const expected = { type: 'values', values: [true, false, null], length: 3 }
      expect([a, b, c]).toEqual([expected, expected, expected])
    } finally {
      regex.mockRestore()
    }
  })

  it('keeps dynamic LIKE patterns row-specific and matches JSON text for literals', () => {
    const dynamic = compile('text LIKE n')
    const literal = compile('text LIKE \'%key%\'')
    if (!literal || !dynamic) throw new Error('expected expressions to compile')
    const batch = loadedBatch(['%key%', 'a%', null], [{ key: 1 }, 'abc', 'key'])
    const context = { batch, selection: batch.selection }
    expect(dynamic.evaluate(context)).toEqual({ type: 'values', values: [true, true, null], length: 3 })
    expect(literal.evaluate(context)).toEqual({ type: 'values', values: [true, false, true], length: 3 })
  })

  it('compiles REGEXP_LIKE with literal and dynamic patterns', () => {
    const literal = compile('REGEXP_LIKE(text, \'^[a-z]+$\')')
    const dynamic = compile('REGEXP_LIKE(text, n)')
    if (!literal || !dynamic) throw new Error('expected expressions to compile')
    const batch = loadedBatch(['^a', 'z$', null], ['abc', 'xyz', 'anything'])

    expect(literal.evaluate({ batch, selection: batch.selection })).toEqual({
      type: 'values',
      values: [true, true, true],
      length: 3,
    })
    expect(dynamic.evaluate({ batch, selection: batch.selection })).toEqual({
      type: 'values',
      values: [true, true, null],
      length: 3,
    })
  })

  it('validates a literal REGEXP_LIKE pattern lazily with the selected row number', () => {
    const compiled = compile('REGEXP_LIKE(text, \'[\')')
    if (!compiled) throw new Error('expected expression to compile')
    const batch = loadedBatch([1, 2], [null, 'value'])

    expect(() => compiled.evaluate({
      batch,
      selection: batch.selection,
      rowOffset: 10,
    })).toThrow(
      'REGEXP_LIKE(string, pattern): invalid regex pattern: Invalid regular expression: /[/: Unterminated character class (row 12)'
    )
  })

  it('resolves qualified identifiers against a bare scan schema', () => {
    const compiled = compile('data.n + 1')
    if (!compiled) throw new Error('expected expression to compile')
    const batch = loadedBatch([1, 2], ['a', 'b'])

    expect(compiled.evaluate({ batch, selection: batch.selection })).toEqual({
      type: 'values',
      values: [2, 3],
      length: 2,
    })
  })

  it('resolves struct fields before bare columns', () => {
    const structSchema = ['obj', 'x']
    const compiled = compileBatchExpression(expression('obj.x'), structSchema)
    if (!compiled) throw new Error('expected expression to compile')
    /** @type {AsyncBatch} */
    const batch = {
      selection: { type: 'all', length: 2 },
      columns: [
        { type: 'values', values: [{ x: 2 }, 7], length: 2 },
        { type: 'constant', value: 99, length: 2 },
      ],
    }

    expect(compiled.evaluate({ batch, selection: batch.selection })).toEqual({
      type: 'values',
      values: [2, 99],
      length: 2,
    })
  })

  it('uses a stream row offset in execution errors', () => {
    const compiled = compile('LENGTH(n)')
    if (!compiled) throw new Error('expected expression to compile')
    const batch = loadedBatch([1], ['unused'])

    expect(() => compiled.evaluate({
      batch,
      selection: batch.selection,
      rowOffset: 2,
    })).toThrow('LENGTH(string): expected string or array, got number. Use CAST to convert to a string first. (row 3)')
  })

  it('yields during large cancellable kernel evaluation', async () => {
    const compiled = compile('n + 1')
    if (!compiled) throw new Error('expected expression to compile')
    const values = Array.from({ length: 50_000 }, function value(_item, index) { return index })
    const batch = loadedBatch(values, values)
    const controller = new AbortController()
    const reason = new Error('timeout')
    const timer = setTimeout(function abort() { controller.abort(reason) }, 0)

    try {
      await expect(compiled.evaluate({
        batch,
        selection: batch.selection,
        signal: controller.signal,
      })).rejects.toBe(reason)
    } finally {
      clearTimeout(timer)
    }
  })

  it('declines unsupported expressions and missing identifiers', () => {
    expect(compileBatchExpression(expression('CASE WHEN n > 0 THEN ABS(n) END'), schema)).toBeUndefined()
    expect(compileBatchExpression(expression('missing + 1'), schema)).toBeUndefined()
  })
})

/**
 * @param {string} sql
 * @returns {ReturnType<typeof compileBatchExpression>}
 */
function compile(sql) {
  return compileBatchExpression(expression(sql), schema)
}

/**
 * @param {string} sql
 * @returns {ExprNode}
 */
function expression(sql) {
  const statement = parseSql({ query: `SELECT ${sql}` })
  if (statement.type !== 'select') throw new Error('expected select statement')
  const [column] = statement.columns
  if (column.type !== 'derived') throw new Error('expected derived column')
  return column.expr
}

/**
 * @param {import('../../src/types.js').SqlPrimitive[]} numbers
 * @param {import('../../src/types.js').SqlPrimitive[]} texts
 * @returns {AsyncBatch}
 */
function loadedBatch(numbers, texts) {
  return {
    selection: { type: 'all', length: numbers.length },
    columns: [
      { type: 'values', values: numbers, length: numbers.length },
      { type: 'values', values: texts, length: texts.length },
    ],
  }
}
