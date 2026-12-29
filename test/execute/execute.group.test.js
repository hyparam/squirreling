import { describe, expect, it } from 'vitest'
import { collect, executeSql } from '../../src/index.js'

describe('executeSql - GROUP BY', () => {
  const users = [
    { id: 1, name: 'Alice', age: 30, city: 'NYC', active: true },
    { id: 2, name: 'Bob', age: 25, city: 'LA', active: true },
    { id: 3, name: 'Charlie', age: 35, city: 'NYC', active: false },
    { id: 4, name: 'Diana', age: 28, city: 'LA', active: true },
    { id: 5, name: 'Eve', age: 30, city: 'NYC', active: true },
  ]

  it('should group by single column', async () => {
    const result = await collect(executeSql({ tables: { users }, query: 'SELECT city, COUNT(*) AS count FROM users GROUP BY city' }))
    expect(result).toHaveLength(2)
    const nycGroup = result.find(r => r.city === 'NYC')
    const laGroup = result.find(r => r.city === 'LA')
    expect(nycGroup?.count).toBe(3)
    expect(laGroup?.count).toBe(2)
  })

  it('should group by multiple columns', async () => {
    const result = await collect(executeSql({ tables: { users }, query: 'SELECT city, age, COUNT(*) AS count FROM users GROUP BY city, age' }))
    expect(result).toHaveLength(4)
    const nycAge30 = result.find(r => r.city === 'NYC' && r.age === 30)
    expect(nycAge30?.count).toBe(2)
  })

  it('should handle aggregates with GROUP BY', async () => {
    const result = await collect(executeSql({ tables: { users }, query: 'SELECT city, AVG(age) AS avg_age FROM users GROUP BY city' }))
    expect(result).toHaveLength(2)
    const nycGroup = result.find(r => r.city === 'NYC')
    expect(nycGroup?.avg_age).toBeCloseTo(31.67, 1)
  })

  it('should select non-grouped column (takes first value)', async () => {
    const result = await collect(executeSql({ tables: { users }, query: 'SELECT city, name, COUNT(*) AS count FROM users GROUP BY city' }))
    expect(result).toHaveLength(2)
    expect(result.every(r => r.name)).toBe(true)
  })

  it('should handle empty groups with SELECT *', async () => {
    const data = [
      { id: 1, city: 'NYC', age: 30 },
      { id: 2, city: 'LA', age: 25 },
    ]
    // Filter creates empty result, then GROUP BY
    const result = await collect(executeSql({ tables: { data }, query: 'SELECT * FROM data WHERE age > 100 GROUP BY city' }))
    expect(result).toEqual([])
  })

  it('should group by multiple columns with ORDER BY', async () => {
    const result = await collect(executeSql({ tables: { users }, query: `
      SELECT city, active, COUNT(*) AS count
      FROM users
      GROUP BY city, active
      ORDER BY city, active DESC
    ` }))
    expect(result).toHaveLength(3)
    expect(result.every(r => r.count)).toBe(true)
  })

  it('should aggregate with multiple group columns', async () => {
    const sales = [
      { region: 'North', product: 'A', amount: 100 },
      { region: 'North', product: 'B', amount: 150 },
      { region: 'South', product: 'A', amount: 200 },
      { region: 'South', product: 'B', amount: 120 },
      { region: 'North', product: 'A', amount: 80 },
    ]
    const result = await collect(executeSql({ tables: { sales }, query: `
      SELECT region, product, SUM(amount) AS total, COUNT(*) AS sales_count
      FROM sales
      GROUP BY region, product
      ORDER BY region, product
    ` }))
    const northA = result.find(r => r.region === 'North' && r.product === 'A')
    expect(northA?.total).toBe(180)
    expect(northA?.sales_count).toBe(2)
  })

  it('should group by SELECT alias', async () => {
    const data = [
      { value: 1 },
      { value: 2 },
      { value: 3 },
      { value: 4 },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT value % 2 AS parity, COUNT(*) AS count FROM data GROUP BY parity ORDER BY parity',
    }))
    expect(result).toEqual([{ parity: 0, count: 2 }, { parity: 1, count: 2 }])
  })

  it('should support positional reference in GROUP BY', async () => {
    const result = await collect(executeSql({
      tables: { users },
      query: 'SELECT city, COUNT(*) AS count FROM users GROUP BY 1 ORDER BY 1',
    }))
    expect(result).toEqual([
      { city: 'LA', count: 2 },
      { city: 'NYC', count: 3 },
    ])
  })

  it('should support positional reference to derived expression in GROUP BY', async () => {
    const data = [{ x: 1 }, { x: 2 }, { x: 3 }, { x: 4 }]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT x % 2 AS parity, COUNT(*) AS count FROM data GROUP BY 1 ORDER BY 1',
    }))
    expect(result).toEqual([
      { parity: 0, count: 2 },
      { parity: 1, count: 2 },
    ])
  })

  it.each([
    'SELECT city, COUNT(*) FROM users GROUP BY city ORDER BY 2 DESC',
    'SELECT city, COUNT(*) FROM users GROUP BY 1 HAVING COUNT(*) > 1 ORDER BY 2 DESC LIMIT 2',
    'SELECT u.city, COUNT(*) FROM users u JOIN users v ON u.id = v.id GROUP BY u.city ORDER BY 2 DESC',
    'SELECT city, count_all FROM (SELECT city, COUNT(*) FROM users GROUP BY city ORDER BY 2 DESC) t',
  ])('should order by the position of an unaliased aggregate: %s', async query => {
    const result = await collect(executeSql({ tables: { users }, query }))
    expect(result).toEqual([
      { city: 'NYC', count_all: 3 },
      { city: 'LA', count_all: 2 },
    ])
  })

  it('should throw for out-of-range GROUP BY position', () => {
    expect(() => executeSql({
      tables: { users },
      query: 'SELECT city FROM users GROUP BY 2',
    })).toThrow(/position 2 is out of range/)
  })

  it('should group by a chained SELECT alias', async () => {
    const data = [
      { x: 1 },
      { x: 1 },
      { x: 2 },
      { x: 2 },
    ]
    const result = await collect(executeSql({
      tables: { data },
      query: 'SELECT x AS a, a + 1 AS b, COUNT(*) AS count FROM data GROUP BY b ORDER BY b',
    }))
    expect(result).toEqual([
      { a: 1, b: 2, count: 2 },
      { a: 2, b: 3, count: 2 },
    ])
  })

  describe('GROUP BY ALL', () => {
    it('should group by every non-aggregate column', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT city, active, COUNT(*) AS count FROM users GROUP BY ALL ORDER BY city, active',
      }))
      expect(result).toEqual([
        { city: 'LA', active: true, count: 2 },
        { city: 'NYC', active: false, count: 1 },
        { city: 'NYC', active: true, count: 2 },
      ])
    })

    it('should group by aliased expressions', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT LOWER(city) AS c, age >= 30 AS senior, SUM(age) AS total FROM users GROUP BY ALL ORDER BY c, senior',
      }))
      expect(result).toEqual([
        { c: 'la', senior: false, total: 53 },
        { c: 'nyc', senior: true, total: 95 },
      ])
    })

    it('should produce a single row when every column is an aggregate', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT COUNT(*) AS count, MAX(age) AS oldest FROM users GROUP BY ALL',
      }))
      expect(result).toEqual([{ count: 5, oldest: 35 }])
    })

    it('should deduplicate rows when there are no aggregates', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT city FROM users GROUP BY ALL ORDER BY city',
      }))
      expect(result).toEqual([{ city: 'LA' }, { city: 'NYC' }])
    })

    it('should work with HAVING', async () => {
      const result = await collect(executeSql({
        tables: { users },
        query: 'SELECT city, COUNT(*) AS count FROM users GROUP BY ALL HAVING COUNT(*) > 2',
      }))
      expect(result).toEqual([{ city: 'NYC', count: 3 }])
    })
  })
})
