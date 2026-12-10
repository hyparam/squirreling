import { describe, expect, it } from 'vitest'
import { collect, executeSql } from '../../src/index.js'

describe('CAST calls', () => {
  const users = [
    { id: 1, name: 'Alice', age: '30', city: 'NYC', active: true },
    { id: 2, name: 'Bob', age: '25', city: 'LA', active: true },
    { id: 3, name: 'Charlie', age: '35', city: 'NYC', active: false },
    { id: 4, name: 'Diana', age: '28', city: 'LA', active: true },
    { id: 5, name: 'Eve', age: '5', city: 'NYC', active: true },
  ]

  it('should handle CAST to INTEGER in SELECT', async () => {
    const result = await collect(executeSql({
      tables: { users },
      query: 'SELECT id, cast(age AS INTEGER) as age_int FROM users',
    }))
    expect(result).toHaveLength(5)
    expect(result[0].age_int).toBe(30)
    expect(result[1].age_int).toBe(25)
    expect(result[2].age_int).toBe(35)
  })

  it('should handle CAST in WHERE clause', async () => {
    const result = await collect(executeSql({
      tables: { users },
      query: 'SELECT * FROM users WHERE CAST(age AS INTEGER) > \'28\'',
    }))
    expect(result).toHaveLength(2)
    // Without CAST, Eve (age '5') would be included
    expect(result.map(r => r.id).sort()).toEqual([1, 3])
  })

  it('should handle CAST in HAVING clause', async () => {
    const result = await collect(executeSql({
      tables: { users },
      query: 'SELECT city, COUNT(*) as total FROM users GROUP BY city HAVING total > CAST(\'1\' AS INTEGER)',
    }))
    expect(result).toHaveLength(2)
    expect(result.map(r => r.city).sort()).toEqual(['LA', 'NYC'])
  })

  it('should handle CAST to BIGINT', async () => {
    const data = [
      { v: 30 },
      { v: 885728114.2809999 },
      { v: '42' },
      { v: -3.7 },
      { v: 100n },
      { v: null },
      { v: 'not a number' },
      { v: '1e999' },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT CAST(v AS BIGINT) as b FROM data',
    }))
    expect(result.map(r => r.b)).toEqual([30n, 885728114n, 42n, -3n, 100n, null, null, null])
  })

  it('should keep full precision when casting integer strings to BIGINT', async () => {
    const data = [
      { v: '9007199254740993' },
      { v: ' -9007199254740993 ' },
      { v: '+9223372036854775807' },
      { v: '1.5' },
      { v: '1e3' },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT CAST(v AS BIGINT) as b FROM data',
    }))
    expect(result.map(r => r.b)).toEqual([
      9007199254740993n, -9007199254740993n, 9223372036854775807n, 1n, 1000n,
    ])
  })

  it('should handle CAST Date to numeric types', async () => {
    const data = [
      { ts: new Date('2024-01-01T00:00:00Z') },
      { ts: new Date(0) },
      { ts: null },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT CAST(ts AS DOUBLE) AS d, CAST(ts AS BIGINT) AS b, CAST(ts AS INTEGER) AS i FROM data',
    }))
    expect(result).toEqual([
      { d: 1704067200000, b: 1704067200000n, i: 1704067200000 },
      { d: 0, b: 0n, i: 0 },
      { d: null, b: null, i: null },
    ])
  })

  it('should handle CAST to TIMESTAMP', async () => {
    const data = [
      { v: '2024-01-01T00:00:00Z' },
      { v: '2024-06-15' },
      { v: 1704067200000 },
      { v: 1704067200000n },
      { v: new Date('2024-01-01T00:00:00Z') },
      { v: null },
      { v: 'not a date' },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT CAST(v AS TIMESTAMP) as ts FROM data',
    }))
    expect(result.map(r => r.ts)).toEqual([
      new Date('2024-01-01T00:00:00Z'),
      new Date('2024-06-15T00:00:00Z'),
      new Date('2024-01-01T00:00:00Z'),
      new Date('2024-01-01T00:00:00Z'),
      new Date('2024-01-01T00:00:00Z'),
      null,
      null,
    ])
  })

  it('should handle CAST to DATE', async () => {
    const data = [
      { v: '2024-06-15T13:45:00Z' },
      { v: '2024-06-15' },
      { v: 1718459100000 },
      { v: new Date('2024-06-15T13:45:00Z') },
      { v: null },
      { v: 'not a date' },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT CAST(v AS DATE) as d FROM data',
    }))
    expect(result.map(r => r.d)).toEqual([
      new Date('2024-06-15T00:00:00Z'),
      new Date('2024-06-15T00:00:00Z'),
      new Date('2024-06-15T00:00:00Z'),
      new Date('2024-06-15T00:00:00Z'),
      null,
      null,
    ])
  })

  it('should compare against a DATE literal', async () => {
    const data = [
      { ts: new Date('2024-06-14T23:00:00Z') },
      { ts: new Date('2024-06-15T00:00:00Z') },
      { ts: new Date('2024-06-16T08:00:00Z') },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT ts FROM data WHERE CAST(ts AS DATE) = DATE \'2024-06-15\' OR ts > CAST(\'2024-06-16\' AS DATE)',
    }))
    expect(result.map(r => r.ts)).toEqual([
      new Date('2024-06-15T00:00:00Z'),
      new Date('2024-06-16T08:00:00Z'),
    ])
  })

  it('should round-trip CAST TIMESTAMP through BIGINT', async () => {
    const data = [{ ts: new Date('2024-01-01T00:00:00Z') }]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT CAST(CAST(ts AS BIGINT) AS TIMESTAMP) as ts2 FROM data',
    }))
    expect(result[0].ts2).toEqual(new Date('2024-01-01T00:00:00Z'))
  })

  it('should handle TRY_CAST like CAST for valid values', async () => {
    const result = await collect(executeSql({
      tables: { users },
      query: 'SELECT id, TRY_CAST(age AS INTEGER) as age_int FROM users',
    }))
    expect(result.map(r => r.age_int)).toEqual([30, 25, 35, 28, 5])
  })

  it('should return null from TRY_CAST of object to non-string type', async () => {
    const data = [
      { v: { a: 1 } },
      { v: [1, 2] },
      { v: '42' },
      { v: null },
      { v: 'not a number' },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT TRY_CAST(v AS INTEGER) as i, TRY_CAST(v AS BIGINT) as b, TRY_CAST(v AS TIMESTAMP) as t FROM data',
    }))
    expect(result).toEqual([
      { i: null, b: null, t: null },
      { i: null, b: null, t: null },
      { i: 42, b: 42n, t: null },
      { i: null, b: null, t: null },
      { i: null, b: null, t: null },
    ])
  })

  it('should cast blank strings to null, not zero', async () => {
    const data = [{ v: '' }, { v: '  ' }, { v: ' 5 ' }]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT CAST(v AS INTEGER) as i, TRY_CAST(v AS BIGINT) as b, TRY_CAST(v AS DOUBLE) as d FROM data',
    }))
    expect(result).toEqual([
      { i: null, b: null, d: null },
      { i: null, b: null, d: null },
      { i: 5, b: 5n, d: 5 },
    ])
  })

  it('should handle TRY_CAST object to STRING as JSON', async () => {
    const data = [{ info: { name: 'Alice' } }]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT TRY_CAST(info AS STRING) as info_str FROM data',
    }))
    expect(result).toEqual([{ info_str: '{"name":"Alice"}' }])
  })

  it('should derive an alias for TRY_CAST', async () => {
    const data = [{ v: '42' }]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT TRY_CAST(v AS INTEGER) FROM data',
    }))
    expect(result).toEqual([{ v_as_INTEGER: 42 }])
  })

  it('should handle CAST object to STRING as JSON', async () => {
    // bigint serialization test
    const data = [
      { id: 1, info: { id: 1n, name: 'Alice', age: 30 } },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT CAST(info AS STRING) as info_str FROM data',
    }))
    expect(result).toHaveLength(1)
    expect(result[0].info_str).toBe('{"id":1,"name":"Alice","age":30}')
  })
})
