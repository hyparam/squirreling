import { describe, expect, it, vi } from 'vitest'
import { collect, executeSql } from '../../src/index.js'
import { memorySource } from '../../src/backend/dataSource.js'

/**
 * @import { AsyncDataSource } from '../../src/types.js'
 */

describe('executeSql', () => {
  const users = [
    { id: 1, name: 'Alice', age: 30, city: 'NYC', active: true },
    { id: 2, name: 'Bob', age: 25, city: 'LA', active: true },
    { id: 3, name: 'Charlie', age: 35, city: 'NYC', active: false },
    { id: 4, name: 'Diana', age: 28, city: 'LA', active: true },
    { id: 5, name: 'Eve', age: 30, city: 'NYC', active: true },
  ]
  const empty = memorySource({ data: [], columns: ['id', 'name', 'age', 'value'] })

  describe('aggregate functions', () => {
    it('should count all rows with COUNT(*)', async () => {
      const result = await collect(executeSql({ tables: { users }, query: 'SELECT COUNT(*) FROM users' }))
      expect(result).toEqual([{ count_all: 5 }])
    })

    it('should count column with COUNT(column)', async () => {
      const users = [
        { id: 1, name: 'Alice' },
        { id: 2, name: null },
        { id: 3, name: 'Charlie' },
      ]
      const result = await collect(executeSql({ tables: { users }, query: 'SELECT COUNT(name) FROM users' }))
      expect(result).toEqual([{ count_name: 2 }])
    })

    it('should count distinct values with COUNT(DISTINCT column)', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT COUNT(DISTINCT city) AS unique_cities FROM users',
      }))
      expect(result).toEqual([{ unique_cities: 2 }])
    })

    it('should apply DISTINCT to SUM and AVG', async () => {
      const data = [7, -7, 0, 3, -3, 7, null, 7].map((v, i) => ({ g: i % 2, v }))
      await expect(collect(executeSql({ tables: { data },
        query: 'SELECT SUM(DISTINCT v) AS s, AVG(DISTINCT v) AS a, SUM(v) AS t FROM data',
      }))).resolves.toEqual([{ s: 0, a: 0, t: 14 }])
      await expect(collect(executeSql({ tables: { data },
        query: 'SELECT g, SUM(DISTINCT v) AS s, AVG(DISTINCT v) AS a FROM data GROUP BY g ORDER BY g',
      }))).resolves.toEqual([{ g: 0, s: 4, a: 4 / 3 }, { g: 1, s: 3, a: 1 }])
    })

    it('should apply DISTINCT to buffered aggregates', async () => {
      const data = [7, -7, 0, 3, -3, 7, null, 7].map(v => ({ v }))
      await expect(collect(executeSql({ tables: { data },
        query: 'SELECT SUM(DISTINCT v) AS s, MEDIAN(DISTINCT v) AS m, STDDEV_POP(DISTINCT v) AS sd FROM data',
      }))).resolves.toEqual([{ s: 0, m: 0, sd: Math.sqrt(116 / 5) }])
    })

    it('should apply DISTINCT to SUM and AVG in the scanColumn fast path', async () => {
      /** @type {AsyncDataSource} */
      const data = {
        columns: ['v'],
        scan() { throw new Error('row scan should not be called') },
        scanColumn() {
          return {
            appliedWhere: false,
            appliedLimitOffset: true,
            async *chunks() {
              yield [7, -7, 0]
              yield [3, -3, 7, null, 7]
            },
          }
        },
      }
      await expect(collect(executeSql({ tables: { data },
        query: 'SELECT SUM(DISTINCT v) AS s, AVG(DISTINCT v) AS a, COUNT(DISTINCT v) AS c FROM data',
      }))).resolves.toEqual([{ s: 0, a: 0, c: 5 }])
    })

    it('should name DISTINCT aggregates separately from plain ones', async () => {
      const data = [7, 7, 1, null].map(v => ({ v }))
      const tables = { data }
      await expect(collect(executeSql({ tables, query: 'SELECT SUM(v), SUM(DISTINCT v) FROM data' })))
        .resolves.toEqual([{ sum_v: 15, sum_distinct_v: 8 }])
      await expect(collect(executeSql({ tables, query: 'SELECT MEDIAN(v), MEDIAN(DISTINCT v) FROM data' })))
        .resolves.toEqual([{ median_v: 7, median_distinct_v: 4 }])
    })

    it('should preserve both sums when generated aggregate names collide', async () => {
      const tables = { data: [{ v: 2, distinct_v: 5 }, { v: 2, distinct_v: 7 }] }
      const query = 'SELECT SUM(DISTINCT v), SUM(distinct_v) FROM data'
      await expect(collect(executeSql({ tables, query })))
        .resolves.toEqual([{ sum_distinct_v: 2, sum_distinct_v_2: 12 }])
    })

    it('should reserve later aliases when naming aggregates inside a subquery', async () => {
      const tables = { data: [{ v: 2, distinct_v: 5 }] }
      const query = `SELECT sum_distinct_v_3 FROM (
        SELECT SUM(DISTINCT v), SUM(distinct_v), COUNT(*) AS sum_distinct_v_2 FROM data
      ) AS sums`
      await expect(collect(executeSql({ tables, query }))).resolves.toEqual([{ sum_distinct_v_3: 5 }])
    })

    it('should keep large bigints distinct in DISTINCT numeric aggregates', async () => {
      const data = [2n ** 53n, 2n ** 53n + 1n].map(v => ({ v }))
      await expect(collect(executeSql({ tables: { data }, query: 'SELECT SUM(DISTINCT v) AS s FROM data' })))
        .resolves.toEqual([{ s: 2 ** 54 }])
    })

    it('should apply DISTINCT to COUNTIF', async () => {
      const data = [7, 7, 1, null].map(v => ({ v }))
      const tables = { data }
      await expect(collect(executeSql({ tables, query: 'SELECT COUNTIF(DISTINCT v > 0) AS c, COUNTIF(DISTINCT v) AS d FROM data' })))
        .resolves.toEqual([{ c: 1, d: 2 }])
      await expect(collect(executeSql({ tables, query: 'SELECT COUNTIF(DISTINCT v > 0) AS c, MEDIAN(v) AS m FROM data' })))
        .resolves.toEqual([{ c: 1, m: 7 }])
    })

    it('should calculate SUM', async () => {
      const result = await collect(executeSql({ tables: { users }, query: 'SELECT SUM(age) FROM users' }))
      expect(result).toEqual([{ sum_age: 148 }])
    })

    it('should count rows matching a condition with COUNTIF', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT COUNTIF(active) AS active_count FROM users',
      }))
      expect(result).toEqual([{ active_count: 4 }])
    })

    it('should count comparison results with COUNTIF', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT COUNTIF(age > 28) AS over_28 FROM users',
      }))
      expect(result).toEqual([{ over_28: 3 }])
    })

    it('should ignore null condition values in COUNTIF', async () => {
      const data = [
        { id: 1, flag: true },
        { id: 2, flag: false },
        { id: 3, flag: null },
        { id: 4, flag: true },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT COUNTIF(flag) AS yes FROM data',
      }))
      expect(result).toEqual([{ yes: 2 }])
    })

    it('should return 0 for COUNTIF when no rows match', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT COUNTIF(age > 100) AS none FROM users',
      }))
      expect(result).toEqual([{ none: 0 }])
    })

    it('should support COUNTIF with GROUP BY', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT city, COUNTIF(active) AS active_count FROM users GROUP BY city ORDER BY city',
      }))
      expect(result).toEqual([
        { city: 'LA', active_count: 2 },
        { city: 'NYC', active_count: 2 },
      ])
    })

    it('should throw for COUNTIF with wrong argument count', () => {
      expect(() => executeSql({
        tables: { users },
        query: 'SELECT COUNTIF(active, age) FROM users',
      })).toThrow('COUNTIF(condition) function requires 1 argument, got 2')
    })

    it('should calculate AVG', async () => {
      const result = await collect(executeSql({ tables: { users }, query: 'SELECT AVG(age) FROM users' }))
      expect(result).toEqual([{ avg_age: 29.6 }])
    })

    it('should calculate MIN and MAX', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT min(age) AS min_age, max(age) AS max_age FROM users',
      }))
      expect(result).toEqual([{ min_age: 25, max_age: 35 }])
    })

    it('should calculate MIN and MAX on strings', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT MIN(name) AS min_name, MAX(name) AS max_name FROM users',
      }))
      expect(result).toEqual([{ min_name: 'Alice', max_name: 'Eve' }])
    })

    it('should handle aggregate with alias', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT COUNT(*) AS total FROM users',
      }))
      expect(result).toEqual([{ total: 5 }])
    })

    it('should return null for AVG of empty set', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT AVG(age) FROM empty',
      }))
      expect(result).toEqual([{ avg_age: null }])
    })

    it('should return null for SUM of empty set', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT SUM(age) FROM empty',
      }))
      // SQL standard: SUM of empty set should be NULL, not 0
      expect(result).toEqual([{ sum_age: null }])
    })

    it('should skip non-numeric values in SUM/AVG/MIN/MAX', async () => {
      const data = [
        { id: 1, value: 10 },
        { id: 2, value: null },
        { id: 3, value: 'abc' },
        { id: 4, value: 20 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT SUM(value) AS total, AVG(value) AS avg FROM data',
      }))
      expect(result).toEqual([{ total: 30, avg: 15 }])
    })

    it('should handle aggregate without GROUP BY (single group)', async () => {
      const result = await collect(executeSql({ tables: { users }, query: 'SELECT COUNT(*) FROM users' }))
      expect(result).toEqual([{ count_all: 5 }])
    })

    it('should handle mixing columns with aggregates without GROUP BY (takes first row)', async () => {
      const result = await collect(executeSql({ tables: { users }, query: 'SELECT name, COUNT(*) FROM users' }))
      expect(result).toHaveLength(1)
      expect(result[0].name).toBe('Alice') // First row
      expect(result[0].count_all).toBe(5)
    })

    it('should handle nested cast in aggregate', async () => {
      const data = [
        { size: 10 },
        { size: 20 },
        { size: 30 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT SUM(CAST(size AS BIGINT)) AS total_size FROM data',
      }))
      expect(result).toEqual([{ total_size: 60 }])
    })

    it('should handle string functions in aggregate', async () => {
      const data = [
        { problem: 'short' },
        { problem: 'a bit longer' },
        { problem: 'the longest problem string' },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT MAX(LENGTH(problem)) AS max_problem_len FROM data',
      }))
      expect(result).toEqual([{ max_problem_len: 26 }])
    })

    it('should collect values into array with JSON_ARRAYAGG', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT JSON_ARRAYAGG(name) AS names FROM users',
      }))
      expect(result).toEqual([{ names: ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve'] }])
    })

    it('should handle JSON_ARRAYAGG with GROUP BY', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT city, JSON_ARRAYAGG(name) AS names FROM users GROUP BY city ORDER BY city',
      }))
      expect(result).toEqual([
        { city: 'LA', names: ['Bob', 'Diana'] },
        { city: 'NYC', names: ['Alice', 'Charlie', 'Eve'] },
      ])
    })

    it('should handle JSON_ARRAYAGG DISTINCT', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT JSON_ARRAYAGG(DISTINCT city) AS cities FROM users',
      }))
      expect(result[0].cities).toHaveLength(2)
      expect(result[0].cities).toContain('NYC')
      expect(result[0].cities).toContain('LA')
    })

    it('should include nulls in JSON_ARRAYAGG', async () => {
      const data = [
        { id: 1, name: 'Alice' },
        { id: 2, name: null },
        { id: 3, name: 'Charlie' },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT JSON_ARRAYAGG(name) AS names FROM data',
      }))
      expect(result).toEqual([{ names: ['Alice', null, 'Charlie'] }])
    })

    it('should handle JSON_ARRAYAGG with numeric values', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT JSON_ARRAYAGG(age) AS ages FROM users',
      }))
      expect(result).toEqual([{ ages: [30, 25, 35, 28, 30] }])
    })

    it('should handle JSON_ARRAYAGG with boolean values', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT JSON_ARRAYAGG(active) AS active_status FROM users',
      }))
      expect(result).toEqual([{ active_status: [true, true, false, true, true] }])
    })

    it('should handle empty dataset for JSON_ARRAYAGG', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT JSON_ARRAYAGG(name) AS names FROM empty',
      }))
      expect(result).toEqual([{ names: [] }])
    })

    it('should collect values into array with ARRAY_AGG', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT ARRAY_AGG(name) AS names FROM users',
      }))
      expect(result).toEqual([{ names: ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve'] }])
    })

    it('should handle ARRAY_AGG with GROUP BY', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT city, ARRAY_AGG(name) AS names FROM users GROUP BY city ORDER BY city',
      }))
      expect(result).toEqual([
        { city: 'LA', names: ['Bob', 'Diana'] },
        { city: 'NYC', names: ['Alice', 'Charlie', 'Eve'] },
      ])
    })

    it('should handle ARRAY_AGG DISTINCT', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT ARRAY_AGG(DISTINCT city) AS cities FROM users',
      }))
      expect(result[0].cities).toHaveLength(2)
      expect(result[0].cities).toContain('NYC')
      expect(result[0].cities).toContain('LA')
    })

    it('should include nulls in ARRAY_AGG', async () => {
      const data = [
        { id: 1, name: 'Alice' },
        { id: 2, name: null },
        { id: 3, name: 'Charlie' },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT ARRAY_AGG(name) AS names FROM data',
      }))
      expect(result).toEqual([{ names: ['Alice', null, 'Charlie'] }])
    })

    it('should handle empty dataset for ARRAY_AGG', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT ARRAY_AGG(name) AS names FROM empty',
      }))
      expect(result).toEqual([{ names: [] }])
    })

    it('should throw for ARRAY_AGG with wrong argument count', () => {
      expect(() => executeSql({
        tables: { users },
        query: 'SELECT ARRAY_AGG(name, age) FROM users',
      })).toThrow('ARRAY_AGG(expression) function requires 1 argument, got 2')
    })

    it('should collect values into array with LIST (alias for ARRAY_AGG)', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT LIST(name) AS names FROM users',
      }))
      expect(result).toEqual([{ names: ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve'] }])
    })

    it('should handle LIST DISTINCT', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT LIST(DISTINCT city) AS cities FROM users',
      }))
      expect(result[0].cities).toHaveLength(2)
      expect(result[0].cities).toContain('NYC')
      expect(result[0].cities).toContain('LA')
    })

    it('should calculate STDDEV_POP', async () => {
      // Values: 2, 4, 4, 4, 5, 5, 7, 9 => mean=5, sum of squared diffs=32, stddev_pop=sqrt(32/8)=2
      const data = [
        { value: 2 }, { value: 4 }, { value: 4 }, { value: 4 },
        { value: 5 }, { value: 5 }, { value: 7 }, { value: 9 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT STDDEV_POP(value) AS stddev FROM data',
      }))
      expect(result[0].stddev).toBe(2)
    })

    it('should calculate STDDEV_SAMP', async () => {
      // Values: 2, 4, 4, 4, 5, 5, 7, 9 => mean=5, sum of squared diffs=32, stddev_samp=sqrt(32/7)
      const data = [
        { value: 2 }, { value: 4 }, { value: 4 }, { value: 4 },
        { value: 5 }, { value: 5 }, { value: 7 }, { value: 9 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT STDDEV_SAMP(value) AS stddev FROM data',
      }))
      expect(result[0].stddev).toBeCloseTo(Math.sqrt(32 / 7), 10)
    })

    it('should return null for STDDEV of empty set', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT STDDEV_POP(value) AS pop, STDDEV_SAMP(value) AS samp FROM empty',
      }))
      expect(result).toEqual([{ pop: null, samp: null }])
    })

    it('should return 0 for STDDEV_POP of single value', async () => {
      const data = [{ value: 42 }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT STDDEV_POP(value) AS stddev FROM data',
      }))
      expect(result[0].stddev).toBe(0)
    })

    it('should return null for STDDEV_SAMP of single value', async () => {
      const data = [{ value: 42 }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT STDDEV_SAMP(value) AS stddev FROM data',
      }))
      expect(result[0].stddev).toBe(null)
    })

    it('should skip nulls in STDDEV calculations', async () => {
      const data = [
        { value: 2 }, { value: null }, { value: 4 }, { value: 4 }, { value: 4 },
        { value: 5 }, { value: 5 }, { value: 7 }, { value: 9 }, { value: null },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT STDDEV_POP(value) AS stddev FROM data',
      }))
      expect(result[0].stddev).toBe(2)
    })

    it('should handle STDDEV with GROUP BY', async () => {
      const data = [
        { category: 'A', value: 10 },
        { category: 'A', value: 20 },
        { category: 'A', value: 30 },
        { category: 'B', value: 5 },
        { category: 'B', value: 5 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT category, STDDEV_POP(value) AS stddev FROM data GROUP BY category ORDER BY category',
      }))
      // A: mean=20, squared diffs=100+0+100=200, stddev_pop=sqrt(200/3)
      // B: all values same, stddev_pop=0
      expect(result[0].category).toBe('A')
      expect(result[0].stddev).toBeCloseTo(Math.sqrt(200 / 3), 10)
      expect(result[1].category).toBe('B')
      expect(result[1].stddev).toBe(0)
    })

    it('should calculate MEDIAN', async () => {
      // Odd count: 1, 2, 3, 4, 5 => median = 3
      const data = [{ v: 3 }, { v: 1 }, { v: 5 }, { v: 2 }, { v: 4 }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT MEDIAN(v) AS med FROM data',
      }))
      expect(result).toEqual([{ med: 3 }])
    })

    it('should calculate MEDIAN with even count (interpolated)', async () => {
      // Even count: 1, 2, 3, 4 => median = 2.5
      const data = [{ v: 4 }, { v: 1 }, { v: 3 }, { v: 2 }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT MEDIAN(v) AS med FROM data',
      }))
      expect(result).toEqual([{ med: 2.5 }])
    })

    it('should return null for MEDIAN of empty set', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT MEDIAN(value) AS med FROM empty',
      }))
      expect(result).toEqual([{ med: null }])
    })

    it('should skip nulls in MEDIAN', async () => {
      const data = [{ v: null }, { v: 1 }, { v: null }, { v: 3 }, { v: 5 }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT MEDIAN(v) AS med FROM data',
      }))
      expect(result).toEqual([{ med: 3 }])
    })

    it('should calculate PERCENTILE_CONT', async () => {
      // 1, 2, 3, 4, 5 at 0.25 => position 1.0 => value 2
      const data = [{ v: 1 }, { v: 2 }, { v: 3 }, { v: 4 }, { v: 5 }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT PERCENTILE_CONT(0.25, v) AS p25 FROM data',
      }))
      expect(result).toEqual([{ p25: 2 }])
    })

    it('should interpolate PERCENTILE_CONT', async () => {
      // 1, 2, 3, 4 at 0.5 => position 1.5 => 2 + 0.5*(3-2) = 2.5
      const data = [{ v: 1 }, { v: 2 }, { v: 3 }, { v: 4 }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT PERCENTILE_CONT(0.5, v) AS p50 FROM data',
      }))
      expect(result).toEqual([{ p50: 2.5 }])
    })

    it('should return null for PERCENTILE_CONT of empty set', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT PERCENTILE_CONT(0.5, value) AS p50 FROM empty',
      }))
      expect(result).toEqual([{ p50: null }])
    })

    it('should calculate PERCENTILE_CONT with WITHIN GROUP syntax', async () => {
      const data = [{ v: 1 }, { v: 2 }, { v: 3 }, { v: 4 }, { v: 5 }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY v) AS p25 FROM data',
      }))
      expect(result).toEqual([{ p25: 2 }])
    })

    it('should support PERCENTILE_CONT WITHIN GROUP with GROUP BY', async () => {
      const data = [
        { category: 'A', v: 10 },
        { category: 'A', v: 20 },
        { category: 'A', v: 30 },
        { category: 'B', v: 1 },
        { category: 'B', v: 2 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT category, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY v) AS med FROM data GROUP BY category ORDER BY category',
      }))
      expect(result).toEqual([
        { category: 'A', med: 20 },
        { category: 'B', med: 1.5 },
      ])
    })

    it('should reject mixing PERCENTILE_CONT positional form with WITHIN GROUP', () => {
      expect(() => executeSql({
        tables: { data: [{ v: 1 }] },
        query: 'SELECT PERCENTILE_CONT(0.5, v) WITHIN GROUP (ORDER BY v) FROM data',
      })).toThrow('PERCENTILE_CONT: cannot combine WITHIN GROUP with a value argument')
    })

    it('should reject WITHIN GROUP on non-ordered-set aggregate', () => {
      expect(() => executeSql({
        tables: { data: [{ v: 1 }] },
        query: 'SELECT SUM(v) WITHIN GROUP (ORDER BY v) FROM data',
      })).toThrow('WITHIN GROUP is only supported for PERCENTILE_CONT, not "SUM"')
    })

    it('should calculate APPROX_QUANTILE', async () => {
      // Same semantics as PERCENTILE_CONT but args reversed: (expression, fraction)
      const data = [{ v: 1 }, { v: 2 }, { v: 3 }, { v: 4 }, { v: 5 }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT APPROX_QUANTILE(v, 0.75) AS p75 FROM data',
      }))
      expect(result).toEqual([{ p75: 4 }])
    })

    it('should handle MEDIAN with GROUP BY', async () => {
      const data = [
        { category: 'A', v: 10 },
        { category: 'A', v: 20 },
        { category: 'A', v: 30 },
        { category: 'B', v: 1 },
        { category: 'B', v: 2 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT category, MEDIAN(v) AS med FROM data GROUP BY category ORDER BY category',
      }))
      expect(result).toEqual([
        { category: 'A', med: 20 },
        { category: 'B', med: 1.5 },
      ])
    })

  })

  describe('STRING_AGG', () => {
    it('should aggregate strings with STRING_AGG', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT STRING_AGG(name, \', \') AS names FROM users',
      }))
      expect(result).toEqual([{ names: 'Alice, Bob, Charlie, Diana, Eve' }])
    })

    it('should handle STRING_AGG with GROUP BY', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT city, STRING_AGG(name, \'|\') AS names FROM users GROUP BY city ORDER BY city',
      }))
      expect(result).toEqual([
        { city: 'LA', names: 'Bob|Diana' },
        { city: 'NYC', names: 'Alice|Charlie|Eve' },
      ])
    })

    it('should handle STRING_AGG DISTINCT', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT STRING_AGG(DISTINCT city, \', \') AS cities FROM users',
      }))
      expect(result[0].cities).toBeTypeOf('string')
      const cities = String(result[0].cities).split(', ')
      expect(cities).toHaveLength(2)
      expect(cities).toContain('NYC')
      expect(cities).toContain('LA')
    })

    it('should skip nulls in STRING_AGG', async () => {
      const data = [
        { id: 1, name: 'Alice' },
        { id: 2, name: null },
        { id: 3, name: 'Charlie' },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT STRING_AGG(name, \', \') AS names FROM data',
      }))
      expect(result).toEqual([{ names: 'Alice, Charlie' }])
    })

    it('should return null for STRING_AGG of empty set', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT STRING_AGG(name, \', \') AS names FROM empty',
      }))
      expect(result).toEqual([{ names: null }])
    })

    it('should handle STRING_AGG with FILTER clause', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT STRING_AGG(name, \', \') FILTER (WHERE city = \'NYC\') AS nyc_names FROM users',
      }))
      expect(result).toEqual([{ nyc_names: 'Alice, Charlie, Eve' }])
    })

    it('should throw for wrong argument count', async () => {
      await expect(async () => {
        await collect(executeSql({
          tables: { users },
          query: 'SELECT STRING_AGG(name) FROM users',
        }))
      }).rejects.toThrow()
    })
  })

  describe('ANY_VALUE', () => {
    it('should return a value with ANY_VALUE', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT ANY_VALUE(name) AS name FROM users',
      }))
      expect(result).toEqual([{ name: 'Alice' }])
    })

    it('should handle ANY_VALUE with GROUP BY', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT city, ANY_VALUE(name) AS name FROM users GROUP BY city ORDER BY city',
      }))
      expect(result).toEqual([
        { city: 'LA', name: 'Bob' },
        { city: 'NYC', name: 'Alice' },
      ])
    })

    it('should skip nulls in ANY_VALUE', async () => {
      const data = [
        { id: 1, name: null },
        { id: 2, name: 'Bob' },
        { id: 3, name: 'Charlie' },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT ANY_VALUE(name) AS name FROM data',
      }))
      expect(result).toEqual([{ name: 'Bob' }])
    })

    it('should return null for ANY_VALUE of all nulls', async () => {
      /** @type {Record<string, number | string | null>[]} */
      const data = [
        { id: 1, name: null },
        { id: 2, name: null },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT ANY_VALUE(name) AS name FROM data',
      }))
      expect(result).toEqual([{ name: null }])
    })

    it('should return null for ANY_VALUE of empty set', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT ANY_VALUE(name) AS name FROM empty',
      }))
      expect(result).toEqual([{ name: null }])
    })

    it('should handle ANY_VALUE with FILTER clause', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT ANY_VALUE(name) FILTER (WHERE city = \'LA\') AS name FROM users',
      }))
      expect(result).toEqual([{ name: 'Bob' }])
    })

    it('should throw for wrong argument count', async () => {
      await expect(async () => {
        await collect(executeSql({
          tables: { users },
          query: 'SELECT ANY_VALUE(name, age) FROM users',
        }))
      }).rejects.toThrow('ANY_VALUE(expression) function requires 1 argument, got 2')
    })
  })

  describe('MIN_BY and MAX_BY', () => {
    it('should return the value at the minimum key', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT MIN_BY(name, age) AS youngest FROM users',
      }))
      expect(result).toEqual([{ youngest: 'Bob' }])
    })

    it('should return the value at the maximum key', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT MAX_BY(name, age) AS oldest FROM users',
      }))
      expect(result).toEqual([{ oldest: 'Charlie' }])
    })

    it('should support ARG_MIN and ARG_MAX aliases', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT ARG_MIN(name, age) AS youngest, ARG_MAX(name, age) AS oldest FROM users',
      }))
      expect(result).toEqual([{ youngest: 'Bob', oldest: 'Charlie' }])
    })

    it('should generate a default alias', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT MIN_BY(name, age) FROM users',
      }))
      expect(result).toEqual([{ min_by_name_age: 'Bob' }])
    })

    it('should handle MIN_BY with GROUP BY', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT city, MIN_BY(name, age) AS youngest, MAX_BY(name, age) AS oldest FROM users GROUP BY city ORDER BY city',
      }))
      expect(result).toEqual([
        { city: 'LA', youngest: 'Bob', oldest: 'Diana' },
        { city: 'NYC', youngest: 'Alice', oldest: 'Charlie' },
      ])
    })

    it('should keep the first row on ties', async () => {
      const data = [
        { name: 'Alice', score: 1 },
        { name: 'Bob', score: 1 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT MIN_BY(name, score) AS a, MAX_BY(name, score) AS b FROM data',
      }))
      expect(result).toEqual([{ a: 'Alice', b: 'Alice' }])
    })

    it('should ignore rows with a null key', async () => {
      /** @type {Record<string, number | string | null>[]} */
      const data = [
        { name: 'Alice', score: null },
        { name: 'Bob', score: 5 },
        { name: 'Charlie', score: 9 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT MIN_BY(name, score) AS a, MAX_BY(name, score) AS b FROM data',
      }))
      expect(result).toEqual([{ a: 'Bob', b: 'Charlie' }])
    })

    it('should ignore rows with a null value', async () => {
      /** @type {Record<string, number | string | null>[]} */
      const data = [
        { name: null, score: 1 },
        { name: 'Bob', score: 5 },
        { name: 'Charlie', score: 9 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT MIN_BY(name, score) AS a, MAX_BY(name, score) AS b FROM data',
      }))
      expect(result).toEqual([{ a: 'Bob', b: 'Charlie' }])
    })

    it('should return null for MIN_BY of empty set', async () => {
      const result = await collect(executeSql({
        tables: { empty },
        query: 'SELECT MIN_BY(name, age) AS a, MAX_BY(name, age) AS b FROM empty',
      }))
      expect(result).toEqual([{ a: null, b: null }])
    })

    it('should handle MIN_BY with FILTER clause', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT MIN_BY(name, age) FILTER (WHERE city = \'NYC\') AS youngest FROM users',
      }))
      expect(result).toEqual([{ youngest: 'Alice' }])
    })

    it('should throw for wrong argument count', async () => {
      await expect(async () => {
        await collect(executeSql({
          tables: { users },
          query: 'SELECT MIN_BY(name) FROM users',
        }))
      }).rejects.toThrow('MIN_BY(value, key) function requires 2 arguments, got 1')
    })
  })

  describe('null handling in aggregates', () => {
    it('should handle null in aggregate functions correctly', async () => {
      const data = [
        { id: 1, value: 10 },
        { id: 2, value: null },
        { id: 3, value: null },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT COUNT(*) AS total, COUNT(value) AS non_null FROM data',
      }))
      expect(result[0]).toEqual({ total: 3, non_null: 1 })
    })

    it('should handle null in GROUP BY', async () => {
      const data = [
        { id: 1, category: 'A', value: 10 },
        { id: 2, category: null, value: 20 },
        { id: 3, category: null, value: 30 },
        { id: 4, category: 'A', value: 40 },
      ]
      const result = await collect(executeSql({ tables: { data }, query: `
        SELECT category, SUM(value) AS total
        FROM data
        GROUP BY category
      ` }))
      expect(result).toHaveLength(2)
      const nullGroup = result.find(r => r.category === null)
      expect(nullGroup?.total).toBe(50)
    })
  })

  describe('aggregate expressions', () => {
    it('should handle arithmetic on aggregate result: SUM(x) * 2', async () => {
      const data = [
        { id: 1, value: 10 },
        { id: 2, value: 20 },
        { id: 3, value: 30 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT SUM(value) * 2 AS doubled FROM data',
      }))
      expect(result).toEqual([{ doubled: 120 }])
    })

    it('should handle expression inside aggregate: SUM(price * quantity)', async () => {
      const orders = [
        { id: 1, price: 10, quantity: 2 },
        { id: 2, price: 5, quantity: 4 },
        { id: 3, price: 8, quantity: 3 },
      ]
      const result = await collect(executeSql({
        tables: { orders },
        query: 'SELECT SUM(price * quantity) AS total_revenue FROM orders',
      }))
      expect(result).toEqual([{ total_revenue: 64 }]) // 20 + 20 + 24 = 64
    })

    it('should handle division of aggregates: SUM(price) / COUNT(*)', async () => {
      const items = [
        { id: 1, price: 10 },
        { id: 2, price: 20 },
        { id: 3, price: 30 },
        { id: 4, price: 40 },
      ]
      const result = await collect(executeSql({
        tables: { items },
        query: 'SELECT SUM(price) / COUNT(*) AS avg_price FROM items',
      }))
      expect(result).toEqual([{ avg_price: 25 }]) // 100 / 4 = 25
    })
  })

  describe('FILTER clause', () => {
    const orders = [
      { id: 1, status: 'complete', amount: 100 },
      { id: 2, status: 'pending', amount: 50 },
      { id: 3, status: 'complete', amount: 200 },
      { id: 4, status: 'cancelled', amount: 75 },
      { id: 5, status: 'complete', amount: 150 },
    ]

    it('should count with FILTER clause', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: 'SELECT COUNT(*) FILTER (WHERE status = \'complete\') AS complete_count FROM orders',
      }))
      expect(result).toEqual([{ complete_count: 3 }])
    })

    it('should sum with FILTER clause', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: 'SELECT SUM(amount) FILTER (WHERE status = \'complete\') AS complete_total FROM orders',
      }))
      expect(result).toEqual([{ complete_total: 450 }])
    })

    it('should handle AVG with FILTER clause', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: 'SELECT AVG(amount) FILTER (WHERE status = \'complete\') AS avg_complete FROM orders',
      }))
      expect(result).toEqual([{ avg_complete: 150 }])
    })

    it('should handle MIN/MAX with FILTER clause', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: `SELECT
          MIN(amount) FILTER (WHERE status = 'complete') AS min_complete,
          MAX(amount) FILTER (WHERE status = 'complete') AS max_complete
        FROM orders`,
      }))
      expect(result).toEqual([{ min_complete: 100, max_complete: 200 }])
    })

    it('should handle multiple aggregates with different filters', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: `SELECT
          COUNT(*) FILTER (WHERE status = 'complete') AS complete_count,
          COUNT(*) FILTER (WHERE status = 'pending') AS pending_count,
          SUM(amount) AS total
        FROM orders`,
      }))
      expect(result).toEqual([{
        complete_count: 3,
        pending_count: 1,
        total: 575,
      }])
    })

    it('should handle FILTER with GROUP BY', async () => {
      const sales = [
        { region: 'North', type: 'online', amount: 100 },
        { region: 'North', type: 'store', amount: 150 },
        { region: 'North', type: 'online', amount: 50 },
        { region: 'South', type: 'online', amount: 200 },
        { region: 'South', type: 'store', amount: 100 },
      ]
      const result = await collect(executeSql({
        tables: { sales },
        query: `SELECT
          region,
          SUM(amount) AS total,
          SUM(amount) FILTER (WHERE type = 'online') AS online_total
        FROM sales
        GROUP BY region
        ORDER BY region`,
      }))
      expect(result).toEqual([
        { region: 'North', total: 300, online_total: 150 },
        { region: 'South', total: 300, online_total: 200 },
      ])
    })

    it('should return null for SUM when filter excludes all rows', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: 'SELECT SUM(amount) FILTER (WHERE status = \'nonexistent\') AS total FROM orders',
      }))
      expect(result).toEqual([{ total: null }])
    })

    it('should return 0 for COUNT when filter excludes all rows', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: 'SELECT COUNT(*) FILTER (WHERE status = \'nonexistent\') AS count FROM orders',
      }))
      expect(result).toEqual([{ count: 0 }])
    })

    it('should handle FILTER with COUNT(DISTINCT)', async () => {
      const data = [
        { category: 'A', value: 1 },
        { category: 'A', value: 1 },
        { category: 'B', value: 2 },
        { category: 'B', value: 3 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT COUNT(DISTINCT value) FILTER (WHERE category = \'B\') AS distinct_b FROM data',
      }))
      expect(result).toEqual([{ distinct_b: 2 }])
    })

    it('should handle FILTER with JSON_ARRAYAGG', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: 'SELECT JSON_ARRAYAGG(amount) FILTER (WHERE status = \'complete\') AS amounts FROM orders',
      }))
      expect(result).toEqual([{ amounts: [100, 200, 150] }])
    })

    it('should handle FILTER with STDDEV functions', async () => {
      const data = [
        { grp: 'A', value: 10 },
        { grp: 'A', value: 20 },
        { grp: 'B', value: 100 },
        { grp: 'B', value: 200 },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT STDDEV_POP(value) FILTER (WHERE grp = \'A\') AS stddev FROM data',
      }))
      expect(result[0].stddev).toBe(5) // sqrt((25 + 25) / 2) = sqrt(25) = 5
    })

    it('should throw error for FILTER on non-aggregate function', async () => {
      await expect(async () => {
        await collect(executeSql({
          tables: { orders },
          query: 'SELECT UPPER(status) FILTER (WHERE amount > 100) FROM orders',
        }))
      }).rejects.toThrow('FILTER cannot be applied to non-aggregate function "UPPER"')
    })

    it('should handle FILTER in HAVING clause', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: `SELECT status, COUNT(*) AS count
          FROM orders
          GROUP BY status
          HAVING COUNT(*) FILTER (WHERE amount > 100) > 0
          ORDER BY status`,
      }))
      expect(result).toEqual([{ status: 'complete', count: 3 }])
    })

    it('should handle complex filter expressions', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: `SELECT
          SUM(amount) FILTER (WHERE status = 'complete' AND amount >= 150) AS large_complete
        FROM orders`,
      }))
      expect(result).toEqual([{ large_complete: 350 }]) // 200 + 150
    })

    it('should allow FILTER aggregate nested inside an arithmetic expression', async () => {
      const result = await collect(executeSql({
        tables: { orders },
        query: `SELECT ROUND(
          100.0 * COUNT(*) FILTER (WHERE status = 'complete') / COUNT(*),
          2
        ) AS pct FROM orders`,
      }))
      expect(result).toEqual([{ pct: 60 }]) // 3 / 5 = 60%
    })
  })

  describe('COUNT(*) optimization with numRows', () => {
    /** @type {AsyncDataSource} */
    const errorSource = {
      numRows: 42,
      columns: ['id', 'name'],
      scan() {
        throw new Error('scan should not be called')
      },
    }

    it('should use numRows and skip scan', async () => {
      const result = await collect(executeSql({
        tables: { t: errorSource },
        query: 'SELECT count(*) FROM t', // case-insensitive
      }))
      expect(result).toEqual([{ count_all: 42 }])
    })

    it('should use numRows with multiple aliased COUNT(*) columns', async () => {
      const result = await collect(executeSql({
        tables: { t: errorSource },
        query: 'SELECT COUNT(*) AS a, COUNT(*) AS b FROM t',
      }))
      expect(result).toEqual([{ a: 42, b: 42 }])
    })

    it('should fall back to scan when numRows is not available', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT COUNT(*) FROM users',
      }))
      expect(result).toEqual([{ count_all: 5 }])
    })

    it('counts legacy rows without requesting payload columns', async () => {
      for (const length of [0, 3]) {
        const { signal } = new AbortController()
        const legacy = memorySource({
          columns: ['payload'],
          data: Array.from({ length }, () => ({ payload: 'unused' })),
        })
        const scan = vi.fn(legacy.scan)
        await expect(collect(executeSql({
          tables: { t: { columns: ['payload'], scan } },
          query: 'SELECT COUNT(*) AS a, COUNT(*) AS b FROM t',
          signal,
        }))).resolves.toEqual([{ a: length, b: length }])
        expect(scan).toHaveBeenCalledExactlyOnceWith({ columns: [], signal })
      }
    })

    it('should ignore prepareScan without a schema', async () => {
      const legacy = memorySource({ data: [{ id: 1 }, { id: 2 }] })
      if (!legacy.columns || !legacy.scan) throw new Error('expected legacy source')
      const scan = vi.fn(legacy.scan)
      const prepareScan = vi.fn(function prepareScan() {
        throw new Error('prepareScan should not be called without a schema')
      })

      await expect(collect(executeSql({
        tables: { data: { columns: legacy.columns, scan, prepareScan } },
        query: 'SELECT COUNT(*) FROM data',
      }))).resolves.toEqual([{ count_all: 2 }])
      expect(scan).toHaveBeenCalledTimes(1)
      expect(prepareScan).not.toHaveBeenCalled()
    })

    it('should not optimize COUNT(column) with numRows', async () => {
      const data = [
        { id: 1, name: 'Alice' },
        { id: 2, name: null },
        { id: 3, name: 'Charlie' },
      ]
      const result = await collect(executeSql({
        tables: { t: data },
        query: 'SELECT COUNT(name) FROM t',
      }))
      expect(result).toEqual([{ count_name: 2 }])
    })

    it('should not optimize COUNT(*) with WHERE clause', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT COUNT(*) FROM users WHERE city = \'NYC\'',
      }))
      expect(result).toEqual([{ count_all: 3 }])
    })

    it('should not optimize COUNT(*) with HAVING clause', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT COUNT(*) AS cnt FROM users HAVING COUNT(*) > 1',
      }))
      expect(result).toEqual([{ cnt: 5 }])
    })

    it('should return no rows when HAVING filters out a scalar aggregate row', async () => {
      const results = executeSql({
        tables: { users },
        query: 'SELECT COUNT(*) AS cnt FROM users HAVING COUNT(*) > 10',
      })

      expect(await collect(results)).toEqual([])
    })

    it('should optimize qualified identifiers by scanning the unqualified column name', async () => {
      /** @type {AsyncDataSource} */
      const source = {
        columns: ['id'],
        scan() {
          throw new Error('scan should not be called')
        },
        scanColumn({ column }) {
          if (column !== 'id') {
            throw new Error(`unexpected column: ${column}`)
          }
          return (async function* () {
            yield [1, 2, 3]
          })()
        },
      }
      const result = await collect(executeSql({
        tables: { users: source },
        query: 'SELECT SUM(users.id) AS total FROM users',
      }))
      expect(result).toEqual([{ total: 6 }])
    })

    it('should preserve COUNT(DISTINCT column) value semantics in the scanColumn fast path', async () => {
      /** @type {AsyncDataSource} */
      const source = {
        columns: ['value'],
        scan() {
          throw new Error('scan should not be called')
        },
        scanColumn({ column }) {
          if (column !== 'value') {
            throw new Error(`unexpected column: ${column}`)
          }
          return (async function* () {
            yield [
              new Date('2024-01-01T00:00:00.000Z'),
              new Date('2024-01-01T00:00:00.000Z'),
              { a: 1 },
              { a: 1 },
              [1, 2],
              [1, 2],
              null,
            ]
          })()
        },
      }
      const result = await collect(executeSql({
        tables: { t: source },
        query: 'SELECT COUNT(DISTINCT value) AS count_value FROM t',
      }))
      expect(result).toEqual([{ count_value: 3 }])
    })

    it('should pushdown offset into scanColumn', async () => {
      /** @type {AsyncDataSource} */
      const source = {
        columns: ['id'],
        scan() {
          throw new Error('scan should not be called')
        },
        scanColumn({ column, offset, limit }) {
          if (column !== 'id') throw new Error(`unexpected column: ${column}`)
          expect(offset).toBe(10)
          expect(limit).toBe(10)
          return (async function* () {
            yield [11, 12, 13, 14, 15, 16, 17, 18, 19, 20]
          })()
        },
      }
      const result = await collect(executeSql({
        tables: { t: source },
        query: 'SELECT SUM(id) AS total FROM (SELECT * FROM t LIMIT 10 OFFSET 10)',
      }))
      expect(result).toEqual([{ total: 155 }])
    })

    it('should use filtered scanColumn for COUNT(*) when the source accepts the predicate', async () => {
      /** @type {AsyncDataSource} */
      const source = {
        columns: ['status'],
        scan() {
          throw new Error('scan should not be called')
        },
        scanColumn({ column, where }) {
          expect(column).toBe('status')
          expect(where).toBeDefined()
          return {
            appliedWhere: true,
            appliedLimitOffset: true,
            async *chunks() {
              // COUNT(*) must count the row whose carrier column is null too.
              yield ['complete', null]
              yield ['complete']
            },
          }
        },
      }
      const result = await collect(executeSql({
        tables: { orders: source },
        query: 'SELECT COUNT(*) AS cnt FROM orders WHERE status = \'complete\'',
      }))
      expect(result).toEqual([{ cnt: 3 }])
    })

    it('should apply WHERE over unfiltered scanColumn chunks when the source declines it', async () => {
      const data = [{ status: 'complete' }, { status: 'pending' }]
      const source = memorySource({ data })
      let scanCalls = 0
      const { scan } = source
      source.scan = function (options) {
        scanCalls++
        return scan.call(this, options)
      }
      let scanColumnCalls = 0
      let columnScanIterated = false
      source.scanColumn = function () {
        scanColumnCalls++
        return {
          appliedWhere: false,
          appliedLimitOffset: false,
          async *chunks() {
            columnScanIterated = true
            yield ['complete', 'pending']
          },
        }
      }
      const result = await collect(executeSql({
        tables: { orders: source },
        query: 'SELECT COUNT(*) AS cnt FROM orders WHERE status = \'complete\'',
      }))
      expect(result).toEqual([{ cnt: 1 }])
      expect(scanColumnCalls).toBe(1)
      expect(scanCalls).toBe(0)
      expect(columnScanIterated).toBe(true)
    })

    it('should not probe scanColumn when fallback would need additional columns', async () => {
      const source = memorySource({
        data: [
          { status: 'complete', amount: 10 },
          { status: 'pending', amount: 20 },
        ],
      })
      let scanColumnCalls = 0
      source.scanColumn = function () {
        scanColumnCalls++
        throw new Error('scanColumn should not be called')
      }

      const result = await collect(executeSql({
        tables: { orders: source },
        query: 'SELECT SUM(amount) AS total FROM orders WHERE status = \'complete\'',
      }))
      expect(result).toEqual([{ total: 10 }])
      expect(scanColumnCalls).toBe(0)
    })

    it('should not optimize COUNT(*) FILTER', async () => {
      const orders = [
        { status: 'complete', amount: 100 },
        { status: 'pending', amount: 200 },
        { status: 'complete', amount: 300 },
      ]
      const result = await collect(executeSql({
        tables: { orders },
        query: 'SELECT COUNT(*) FILTER (WHERE status = \'complete\') AS cnt FROM orders',
      }))
      expect(result).toEqual([{ cnt: 2 }])
    })
  })
})
