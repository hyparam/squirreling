import { describe, expect, it } from 'vitest'
import { collect, executeSql, parseSql } from '../../src/index.js'
import { asyncRow, memorySource } from '../../src/backend/dataSource.js'

/**
 * @import { AsyncDataSource, ScanOptions } from '../../src/types.js'
 */

describe('JOIN queries', () => {
  it.each(['INNER', 'LEFT', 'RIGHT'])('should execute %s JOIN when all ON predicates are pushed down', async joinType => {
    const condition = joinType === 'RIGHT' ? 'a.flag = true AND a.id > 0' : 'b.flag = true AND b.id > 0'
    const result = await collect(executeSql({
      tables: {
        a: [{ id: 1, flag: true }, { id: 2, flag: false }],
        b: [{ id: 3, flag: true }, { id: 4, flag: false }],
      },
      query: `SELECT a.id AS aid, b.id AS bid FROM a ${joinType} JOIN b ON ${condition} ORDER BY aid, bid`,
    }))
    expect(result).toEqual(joinType === 'RIGHT'
      ? [{ aid: 1, bid: 3 }, { aid: 1, bid: 4 }]
      : [{ aid: 1, bid: 3 }, { aid: 2, bid: 3 }])
  })

  it.each(['INNER', 'LEFT', 'RIGHT'])('should execute %s JOIN when pushed ON predicates remove every input row', async joinType => {
    const condition = joinType === 'RIGHT' ? 'a.flag = true' : 'b.flag = true'
    const result = await collect(executeSql({
      tables: { a: [{ id: 1, flag: false }], b: [{ id: 2, flag: false }] },
      query: `SELECT a.id AS aid, b.id AS bid FROM a ${joinType} JOIN b ON ${condition}`,
    }))
    expect(result).toEqual(joinType === 'INNER' ? [] : joinType === 'LEFT'
      ? [{ aid: 1, bid: null }]
      : [{ aid: null, bid: 2 }])
  })

  const users = [
    { id: 1, name: 'Alice', age: 30, city: 'NYC', active: true },
    { id: 2, name: 'Bob', age: 25, city: 'LA', active: true },
    { id: 3, name: 'Charlie', age: 35, city: 'NYC', active: false },
    { id: 4, name: 'Diana', age: 28, city: 'LA', active: true },
    { id: 5, name: 'Eve', age: 30, city: 'NYC', active: true },
  ]
  const orders = [
    { id: 1, user_id: 1, product: 'Laptop', amount: 1000 },
    { id: 2, user_id: 1, product: 'Mouse', amount: 50 },
    { id: 3, user_id: 2, product: 'Keyboard', amount: 100 },
    { id: 4, user_id: 4, product: 'Monitor', amount: 500 },
  ]
  const emptyUsers = memorySource({ data: [], columns: ['id', 'name', 'age', 'city', 'active'] })
  const emptyOrders = memorySource({ data: [], columns: ['id', 'user_id', 'product', 'amount'] })

  // Tables with null values for testing JOIN NULL padding behavior
  /** @type {typeof users} */
  const nullUser = [{ id: null, name: null, age: null, city: null, active: null }]
  /** @type {typeof orders} */
  const nullOrder = [{ id: null, user_id: null, product: null, amount: null }]

  it('should perform INNER JOIN', async () => {
    const result = await collect(executeSql({
      tables: { users, orders },
      query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
    }))
    expect(result).toHaveLength(4)
    expect(result.map(r => r.name)).toContain('Alice')
    expect(result.map(r => r.name)).toContain('Bob')
    expect(result.map(r => r.name)).toContain('Diana')
  })

  it('should perform LEFT JOIN', async () => {
    const result = await collect(executeSql({
      tables: { users, orders },
      query: 'SELECT users.name, orders.product FROM users LEFT JOIN orders ON users.id = orders.user_id',
    }))
    // 4 user orders + 2 users without orders = 6
    expect(result.length).toBe(6)
    // Charlie and Eve have no orders, so their product should be null
    const charlie = result.find(r => r.name === 'Charlie')
    expect(charlie).toBeTruthy()
    expect(charlie?.product).toBeNull()
  })

  it('should perform RIGHT JOIN', async () => {
    const result = await collect(executeSql({
      tables: { users, orders },
      query: 'SELECT users.name, orders.product FROM users RIGHT JOIN orders ON users.id = orders.user_id',
    }))
    expect(result).toHaveLength(4) // all 4 orders
    expect(result.map(r => r.product).sort()).toEqual(['Keyboard', 'Laptop', 'Monitor', 'Mouse'])
  })

  it('should perform FULL JOIN', async () => {
    const result = await collect(executeSql({
      tables: { users, orders },
      query: 'SELECT users.name, orders.product FROM users FULL JOIN orders ON users.id = orders.user_id',
    }))
    // 4 user orders + 2 users without orders = 6
    expect(result.length).toBe(6)
  })

  it('should handle JOIN with WHERE clause', async () => {
    const result = await collect(executeSql({
      tables: { users, orders },
      query: 'SELECT users.name, orders.product, orders.amount FROM users JOIN orders ON users.id = orders.user_id WHERE orders.amount > 100',
    }))
    expect(result).toHaveLength(2)
    expect(result.map(r => r.product).sort()).toEqual(['Laptop', 'Monitor'])
  })

  it('should handle multiple JOINs', async () => {
    const products = [
      { name: 'Laptop', category: 'Electronics' },
      { name: 'Mouse', category: 'Electronics' },
      { name: 'Keyboard', category: 'Electronics' },
      { name: 'Monitor', category: 'Electronics' },
    ]
    const result = await collect(executeSql({
      tables: { users, orders, products },
      query: `
        SELECT users.name, orders.product, products.category
        FROM users
        JOIN orders ON users.id = orders.user_id
        JOIN products ON orders.product = products.name
      `,
    }))
    expect(result).toHaveLength(4)
    expect(result.every(r => r.category === 'Electronics')).toBe(true)
  })

  it('should handle JOIN with aggregates', async () => {
    const result = await collect(executeSql({
      tables: { users, orders },
      query: `
        SELECT users.name, SUM(orders.amount) AS total_spent
        FROM users
        JOIN orders ON users.id = orders.user_id
        GROUP BY users.name
        ORDER BY total_spent DESC
      `,
    }))
    expect(result).toHaveLength(3)
    expect(result[0].name).toBe('Alice')
    expect(result[0].total_spent).toBe(1050)
  })

  it('should deduplicate full rows in a joined SELECT DISTINCT * subquery', async () => {
    const result = await collect(executeSql({
      tables: {
        a: [{ x: 1, y: 1 }, { x: 1, y: 2 }, { x: 1, y: 2 }],
        b: [{ id: 1 }],
      },
      query: 'SELECT x FROM (SELECT DISTINCT * FROM a) t JOIN b ON TRUE',
    }))
    expect(result).toEqual([{ x: 1 }, { x: 1 }])
  })

  it('should handle unqualified column names in SELECT after JOIN', async () => {
    const result = await collect(executeSql({
      tables: { users, orders },
      query: 'SELECT name, product FROM users JOIN orders ON users.id = orders.user_id LIMIT 1',
    }))
    expect(result).toHaveLength(1)
    expect(result[0]).toHaveProperty('name')
    expect(result[0]).toHaveProperty('product')
  })

  it('should error when joining non-existent table', () => {
    expect(() => executeSql({
      tables: { users },
      query: 'SELECT * FROM users JOIN nonexistent ON users.id = nonexistent.user_id',
    })).toThrow('Table "nonexistent" not found')
  })

  // Edge case tests

  describe('empty table edge cases', () => {
    it('should return empty result when INNER JOIN with empty left table', async () => {
      const result = await collect(executeSql({
        tables: { users: emptyUsers, orders },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(0)
    })

    it('should return empty result when INNER JOIN with empty right table', async () => {
      const result = await collect(executeSql({
        tables: { users, orders: emptyOrders },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(0)
    })

    it('should return empty result when INNER JOIN with both tables empty', async () => {
      const result = await collect(executeSql({
        tables: { users: emptyUsers, orders: emptyOrders },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(0)
    })

    it('should return 0 rows for LEFT JOIN when left table is empty', async () => {
      const result = await collect(executeSql({
        tables: { users: emptyUsers, orders },
        query: 'SELECT users.name, orders.product FROM users LEFT JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(0)
    })

    it('should return all left rows with nulls for LEFT JOIN with null right data', async () => {
      const result = await collect(executeSql({
        tables: { users, orders: nullOrder },
        query: 'SELECT users.name, orders.product FROM users LEFT JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(5)
      expect(result.every(r => r.product === null)).toBe(true)
    })

    it('should return all right rows with nulls for RIGHT JOIN with null left data', async () => {
      const result = await collect(executeSql({
        tables: { users: nullUser, orders },
        query: 'SELECT users.name, orders.product FROM users RIGHT JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(4)
      expect(result.every(r => r.name === null)).toBe(true)
    })

    it('should return 0 rows for RIGHT JOIN when right table is empty', async () => {
      const result = await collect(executeSql({
        tables: { users, orders: emptyOrders },
        query: 'SELECT * FROM users RIGHT JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(0)
    })

    it('should return all rows from both tables for FULL JOIN with null left data', async () => {
      const result = await collect(executeSql({
        tables: { users: nullUser, orders },
        query: 'SELECT users.name, orders.product FROM users FULL JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(5) // 4 orders + 1 null user
      expect(result.filter(r => r.name === null)).toHaveLength(5)
    })

    it('should return all rows from both tables for FULL JOIN with null right data', async () => {
      const result = await collect(executeSql({
        tables: { users, orders: nullOrder },
        query: 'SELECT users.name, orders.product FROM users FULL JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(6) // 5 users + 1 null order
      expect(result.filter(r => r.product === null)).toHaveLength(6)
    })

    it('should throw error for non-existent column in LEFT JOIN', () => {
      expect(() => executeSql({
        tables: { users, orders },
        query: 'SELECT users.nonexistent FROM users LEFT JOIN orders ON users.id = orders.user_id',
      })).toThrow('Column "nonexistent" not found. Available columns: id, name, age, city, active')
    })

    it('should throw error for non-existent column in RIGHT JOIN', () => {
      expect(() => executeSql({
        tables: { users, orders },
        query: 'SELECT orders.nonexistent FROM users RIGHT JOIN orders ON users.id = orders.user_id',
      })).toThrow('Column "nonexistent" not found. Available columns: id, user_id, product, amount')
    })

    it('should throw error for non-existent column in FULL JOIN', () => {
      expect(() => executeSql({
        tables: { users, orders },
        query: 'SELECT users.nonexistent FROM users FULL JOIN orders ON users.id = orders.user_id',
      })).toThrow('Column "nonexistent" not found. Available columns: id, name, age, city, active')
    })
  })

  describe('no matching rows edge cases', () => {
    const ordersNoMatch = [
      { id: 1, user_id: 100, product: 'Laptop', amount: 1000 },
      { id: 2, user_id: 101, product: 'Mouse', amount: 50 },
    ]

    it('should return empty result for INNER JOIN with no matches', async () => {
      const result = await collect(executeSql({
        tables: { users, orders: ordersNoMatch },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(0)
    })

    it('should return left rows with nulls for LEFT JOIN with no matches', async () => {
      const result = await collect(executeSql({
        tables: { users, orders: ordersNoMatch },
        query: 'SELECT users.name, orders.product FROM users LEFT JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(5)
      expect(result.every(r => r.product === null)).toBe(true)
    })

    it('should return right rows with nulls for RIGHT JOIN with no matches', async () => {
      const result = await collect(executeSql({
        tables: { users, orders: ordersNoMatch },
        query: 'SELECT users.name, orders.product FROM users RIGHT JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(2)
      expect(result.every(r => r.name === null)).toBe(true)
    })

    it('should return all rows from both sides for FULL JOIN with no matches', async () => {
      const result = await collect(executeSql({
        tables: { users, orders: ordersNoMatch },
        query: 'SELECT users.name, orders.product FROM users FULL JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(7) // 5 users + 2 orders
      const usersRows = result.filter(r => r.name !== null)
      const ordersRows = result.filter(r => r.product !== null)
      expect(usersRows).toHaveLength(5)
      expect(ordersRows).toHaveLength(2)
    })
  })

  describe('null values in join columns', () => {
    const usersWithNull = [
      { id: 1, name: 'Alice' },
      { id: null, name: 'Bob' },
      { id: 3, name: 'Charlie' },
    ]

    const ordersWithNull = [
      { id: 1, user_id: 1, product: 'Laptop' },
      { id: 2, user_id: null, product: 'Mouse' },
      { id: 3, user_id: 3, product: 'Keyboard' },
    ]

    it('should not match null values in INNER JOIN (SQL semantics)', async () => {
      const result = await collect(executeSql({
        tables: { users: usersWithNull, orders: ordersWithNull },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      // SQL semantics: NULL != NULL, so only Alice and Charlie match
      expect(result).toHaveLength(2)
      expect(result.map(r => r.name).sort()).toEqual(['Alice', 'Charlie'])
    })

    it('should preserve rows with null join columns in LEFT JOIN', async () => {
      const result = await collect(executeSql({
        tables: { users: usersWithNull, orders: ordersWithNull },
        query: 'SELECT users.name, orders.product FROM users LEFT JOIN orders ON users.id = orders.user_id',
      }))
      // All 3 users should appear; Bob won't match any order (null != null)
      expect(result).toHaveLength(3)
      const bob = result.find(r => r.name === 'Bob')
      expect(bob?.product == null).toBe(true)
    })

    it('should preserve rows with null join columns in RIGHT JOIN', async () => {
      const result = await collect(executeSql({
        tables: { users: usersWithNull, orders: ordersWithNull },
        query: 'SELECT users.name, orders.product FROM users RIGHT JOIN orders ON users.id = orders.user_id',
      }))
      // All 3 orders should appear; Mouse won't match any user (null != null)
      expect(result).toHaveLength(3)
      const mouse = result.find(r => r.product === 'Mouse')
      expect(mouse?.name == null).toBe(true)
    })
  })

  describe('one-to-many relationships', () => {
    it('should produce multiple rows when left row matches multiple right rows', async () => {
      // Alice has 2 orders in the original data
      const result = await collect(executeSql({
        tables: { users, orders },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id WHERE users.name = \'Alice\'',
      }))
      expect(result).toHaveLength(2)
      expect(result.every(r => r.name === 'Alice')).toBe(true)
      expect(result.map(r => r.product).sort()).toEqual(['Laptop', 'Mouse'])
    })

    it('should produce multiple rows when right row matches multiple left rows', async () => {
      const teams = [
        { id: 1, name: 'Team A', city: 'NYC' },
        { id: 2, name: 'Team B', city: 'NYC' },
        { id: 3, name: 'Team C', city: 'LA' },
      ]
      const cities = [
        { name: 'NYC', country: 'USA' },
        { name: 'LA', country: 'USA' },
      ]
      const result = await collect(executeSql({
        tables: { teams, cities },
        query: 'SELECT teams.name AS team, cities.name AS city FROM teams JOIN cities ON teams.city = cities.name',
      }))
      expect(result).toHaveLength(3)
      const nycTeams = result.filter(r => r.city === 'NYC')
      expect(nycTeams).toHaveLength(2)
    })
  })

  describe('self-join', () => {
    it('should handle self-join with table aliases', async () => {
      const employees = [
        { id: 1, name: 'Alice', manager_id: null },
        { id: 2, name: 'Bob', manager_id: 1 },
        { id: 3, name: 'Charlie', manager_id: 1 },
        { id: 4, name: 'Diana', manager_id: 2 },
      ]
      const result = await collect(executeSql({
        tables: { employees, managers: employees },
        query: `
          SELECT employees.name AS employee, managers.name AS manager
          FROM employees
          JOIN managers ON employees.manager_id = managers.id
        `,
      }))
      expect(result).toHaveLength(3)
      expect(result.find(r => r.employee === 'Bob')?.manager).toBe('Alice')
      expect(result.find(r => r.employee === 'Charlie')?.manager).toBe('Alice')
      expect(result.find(r => r.employee === 'Diana')?.manager).toBe('Bob')
    })

    it('should handle self-join using table aliases', async () => {
      const employees = [
        { id: 1, name: 'Alice', manager_id: null },
        { id: 2, name: 'Bob', manager_id: 1 },
        { id: 3, name: 'Charlie', manager_id: 1 },
        { id: 4, name: 'Diana', manager_id: 2 },
      ]

      const result = await collect(executeSql({
        tables: { employees },
        query: `
          SELECT e.name AS employee, m.name AS manager
          FROM employees e
          LEFT JOIN employees m ON e.manager_id = m.id
          ORDER BY e.id
        `,
      }))

      expect(result).toHaveLength(4)

      expect(result[0]).toEqual({ employee: 'Alice', manager: null })
      expect(result[1]).toEqual({ employee: 'Bob', manager: 'Alice' })
      expect(result[2]).toEqual({ employee: 'Charlie', manager: 'Alice' })
      expect(result[3]).toEqual({ employee: 'Diana', manager: 'Bob' })
    })
  })

  describe('complex ON conditions', () => {
    it('should handle multiple conditions with AND in ON clause', async () => {
      const products = [
        { id: 1, name: 'Laptop', category: 'Electronics', price: 1000 },
        { id: 2, name: 'Mouse', category: 'Electronics', price: 50 },
        { id: 3, name: 'Desk', category: 'Furniture', price: 500 },
      ]
      const discounts = [
        { category: 'Electronics', min_price: 100, discount: 0.1 },
        { category: 'Furniture', min_price: 200, discount: 0.15 },
      ]
      const result = await collect(executeSql({
        tables: { products, discounts },
        query: `
          SELECT products.name, discounts.discount
          FROM products
          JOIN discounts ON products.category = discounts.category AND products.price >= discounts.min_price
        `,
      }))
      expect(result).toHaveLength(2)
      expect(result.map(r => r.name).sort()).toEqual(['Desk', 'Laptop'])
    })

    it('should handle non-equality join conditions', async () => {
      const ranges = [
        { id: 1, min: 0, max: 25, label: 'young' },
        { id: 2, min: 26, max: 35, label: 'adult' },
        { id: 3, min: 36, max: 100, label: 'senior' },
      ]
      const result = await collect(executeSql({
        tables: { users, ranges },
        query: `
          SELECT users.name, ranges.label
          FROM users
          JOIN ranges ON users.age >= ranges.min AND users.age <= ranges.max
        `,
      }))
      expect(result).toHaveLength(5)
      const bob = result.find(r => r.name === 'Bob')
      expect(bob?.label).toBe('young')
      const charlie = result.find(r => r.name === 'Charlie')
      expect(charlie?.label).toBe('adult')
    })
  })

  describe('JOIN with DISTINCT', () => {
    it('should return distinct rows after JOIN', async () => {
      const tags = [
        { user_id: 1, tag: 'developer' },
        { user_id: 1, tag: 'manager' },
        { user_id: 2, tag: 'developer' },
      ]
      const result = await collect(executeSql({
        tables: { users, tags },
        query: 'SELECT DISTINCT users.city FROM users JOIN tags ON users.id = tags.user_id',
      }))
      expect(result).toHaveLength(2)
      expect(result.map(r => r.city).sort()).toEqual(['LA', 'NYC'])
    })
  })

  describe('mixed JOIN types', () => {
    it('should handle LEFT JOIN followed by INNER JOIN', async () => {
      const categories = [
        { name: 'Electronics', department: 'Tech' },
        { name: 'Furniture', department: 'Home' },
      ]
      const products = [
        { id: 1, name: 'Laptop', category: 'Electronics' },
        { id: 2, name: 'Mouse', category: 'Electronics' },
      ]
      const result = await collect(executeSql({
        tables: { users, orders, products, categories },
        query: `
          SELECT users.name, orders.product, categories.department
          FROM users
          LEFT JOIN orders ON users.id = orders.user_id
          JOIN products ON orders.product = products.name
          JOIN categories ON products.category = categories.name
        `,
      }))
      // Only users with orders that have matching products and categories
      expect(result.every(r => r.department === 'Tech')).toBe(true)
    })

    it('should handle INNER JOIN followed by LEFT JOIN', async () => {
      const profiles = [
        { user_id: 1, bio: 'Hello' },
        { user_id: 2, bio: 'World' },
      ]
      const result = await collect(executeSql({
        tables: { users, orders, profiles },
        query: `
          SELECT users.name, orders.product, profiles.bio
          FROM users
          JOIN orders ON users.id = orders.user_id
          LEFT JOIN profiles ON users.id = profiles.user_id
        `,
      }))
      // All joined user-order pairs, with profile info where available
      expect(result).toHaveLength(4)
      const diana = result.find(r => r.name === 'Diana')
      expect(diana?.bio).toBeNull()
    })
  })

  describe('JOIN with ORDER BY', () => {
    it('should order results by column from left table', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: `
          SELECT users.name, orders.product
          FROM users
          JOIN orders ON users.id = orders.user_id
          ORDER BY users.name ASC
        `,
      }))
      expect(result[0].name).toBe('Alice')
      expect(result[result.length - 1].name).toBe('Diana')
    })

    it('should order results by column from right table', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: `
          SELECT users.name, orders.product
          FROM users
          JOIN orders ON users.id = orders.user_id
          ORDER BY orders.product ASC
        `,
      }))
      expect(result[0].product).toBe('Keyboard')
      expect(result[result.length - 1].product).toBe('Mouse')
    })

    it('should order by multiple columns from different tables', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: `
          SELECT users.name, orders.product
          FROM users
          JOIN orders ON users.id = orders.user_id
          ORDER BY users.name ASC, orders.amount DESC
        `,
      }))
      // Alice's orders should be Laptop (1000) then Mouse (50)
      const aliceOrders = result.filter(r => r.name === 'Alice')
      expect(aliceOrders[0].product).toBe('Laptop')
      expect(aliceOrders[1].product).toBe('Mouse')
    })
  })

  describe('JOIN with LIMIT and OFFSET', () => {
    it('should apply LIMIT after JOIN', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: `
          SELECT users.name, orders.product
          FROM users
          JOIN orders ON users.id = orders.user_id
          ORDER BY orders.id
          LIMIT 2
        `,
      }))
      expect(result).toHaveLength(2)
    })

    it('should apply OFFSET after JOIN', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: `
          SELECT users.name, orders.product
          FROM users
          JOIN orders ON users.id = orders.user_id
          ORDER BY orders.id
          LIMIT 2 OFFSET 1
        `,
      }))
      expect(result).toHaveLength(2)
      // Should skip first row
      expect(result[0].product).toBe('Mouse')
    })
  })

  describe('JOIN on different data types', () => {
    it('should join on string columns', async () => {
      const cities = [
        { name: 'NYC', population: 8000000 },
        { name: 'LA', population: 4000000 },
      ]
      const result = await collect(executeSql({
        tables: { users, cities },
        query: 'SELECT users.name, cities.population FROM users JOIN cities ON users.city = cities.name',
      }))
      expect(result).toHaveLength(5)
      const alice = result.find(r => r.name === 'Alice')
      expect(alice?.population).toBe(8000000)
    })

    it('should join on boolean columns', async () => {
      const statusInfo = [
        { active: true, label: 'Active User' },
        { active: false, label: 'Inactive User' },
      ]
      const result = await collect(executeSql({
        tables: { users, statusInfo },
        query: 'SELECT users.name, statusInfo.label FROM users JOIN statusInfo ON users.active = statusInfo.active',
      }))
      expect(result).toHaveLength(5)
      const charlie = result.find(r => r.name === 'Charlie')
      expect(charlie?.label).toBe('Inactive User')
    })
  })

  describe('column name conflicts', () => {
    it('should handle both tables having same column name', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: 'SELECT users.id AS user_id, orders.id AS order_id, users.name FROM users JOIN orders ON users.id = orders.user_id ORDER BY orders.id',
      }))
      expect(result[0]).toHaveProperty('user_id')
      expect(result[0]).toHaveProperty('order_id')
      // Find a row where user_id differs from order_id (e.g., order.id=2 for user.id=1)
      const secondRow = result[1] // Order id=2, user_id=1 (Alice's second order)
      expect(secondRow.user_id).toBe(1)
      expect(secondRow.order_id).toBe(2)
    })

    it('should select all columns with * preserving both id columns', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: 'SELECT * FROM users JOIN orders ON users.id = orders.user_id LIMIT 1',
      }))
      // Both tables have 'id' column - implementation may prefix or keep last
      expect(result[0]).toHaveProperty('id')
      expect(result[0]).toHaveProperty('user_id')
    })
  })

  describe('JOIN with GROUP BY and HAVING', () => {
    it('should group after JOIN', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: `
          SELECT users.name, COUNT(*) AS order_count
          FROM users
          JOIN orders ON users.id = orders.user_id
          GROUP BY users.name
        `,
      }))
      expect(result).toHaveLength(3)
      const alice = result.find(r => r.name === 'Alice')
      expect(alice?.order_count).toBe(2)
    })

    it('should apply HAVING after JOIN and GROUP BY', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: `
          SELECT users.name, COUNT(*) AS order_count
          FROM users
          JOIN orders ON users.id = orders.user_id
          GROUP BY users.name
          HAVING COUNT(*) > 1
        `,
      }))
      expect(result).toHaveLength(1)
      expect(result[0].name).toBe('Alice')
    })
  })

  describe('chained three-way JOINs', () => {
    it('should handle three table JOINs with all matching', async () => {
      const products = [
        { name: 'Laptop', category_id: 1 },
        { name: 'Mouse', category_id: 1 },
        { name: 'Keyboard', category_id: 1 },
        { name: 'Monitor', category_id: 1 },
      ]
      const categories = [
        { id: 1, name: 'Electronics' },
        { id: 2, name: 'Furniture' },
      ]
      const result = await collect(executeSql({
        tables: { users, orders, products, categories },
        query: `
          SELECT users.name, orders.product, categories.name AS category
          FROM users
          JOIN orders ON users.id = orders.user_id
          JOIN products ON orders.product = products.name
          JOIN categories ON products.category_id = categories.id
        `,
      }))
      expect(result).toHaveLength(4)
      expect(result.every(r => r.category === 'Electronics')).toBe(true)
    })

    it('should handle partial matches across three tables', async () => {
      const products = [
        { name: 'Laptop', category_id: 1 },
        { name: 'Mouse', category_id: 1 },
        // Keyboard and Monitor are missing - no category lookup will fail
      ]
      const categories = [
        { id: 1, name: 'Electronics' },
      ]
      const result = await collect(executeSql({
        tables: { users, orders, products, categories },
        query: `
          SELECT users.name, orders.product, categories.name AS category
          FROM users
          JOIN orders ON users.id = orders.user_id
          JOIN products ON orders.product = products.name
          JOIN categories ON products.category_id = categories.id
        `,
      }))
      // Only Alice's Laptop and Mouse orders have matching products
      expect(result).toHaveLength(2)
      expect(result.every(r => r.name === 'Alice')).toBe(true)
    })
  })

  describe('single row tables', () => {
    it('should handle single row in left table', async () => {
      const singleUser = [{ id: 1, name: 'Alice' }]
      const result = await collect(executeSql({
        tables: { users: singleUser, orders },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(2) // Alice has 2 orders
      expect(result.every(r => r.name === 'Alice')).toBe(true)
    })

    it('should handle single row in right table', async () => {
      const singleOrder = [{ id: 1, user_id: 1, product: 'Laptop' }]
      const result = await collect(executeSql({
        tables: { users, orders: singleOrder },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(1)
      expect(result[0].name).toBe('Alice')
      expect(result[0].product).toBe('Laptop')
    })

    it('should handle single row in both tables with match', async () => {
      const singleUser = [{ id: 1, name: 'Alice' }]
      const singleOrder = [{ id: 1, user_id: 1, product: 'Laptop' }]
      const result = await collect(executeSql({
        tables: { users: singleUser, orders: singleOrder },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(1)
    })

    it('should handle single row in both tables without match', async () => {
      const singleUser = [{ id: 1, name: 'Alice' }]
      const singleOrder = [{ id: 1, user_id: 999, product: 'Laptop' }]
      const result = await collect(executeSql({
        tables: { users: singleUser, orders: singleOrder },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(0)
    })
  })

  describe('duplicate rows in tables', () => {
    it('should handle duplicate rows in left table', async () => {
      const dupeUsers = [
        { id: 1, name: 'Alice' },
        { id: 1, name: 'Alice' }, // duplicate
        { id: 2, name: 'Bob' },
      ]
      const simpleOrders = [{ id: 1, user_id: 1, product: 'Laptop' }]
      const result = await collect(executeSql({
        tables: { users: dupeUsers, orders: simpleOrders },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(2) // Both Alice rows match
    })

    it('should handle duplicate rows in right table', async () => {
      const singleUser = [{ id: 1, name: 'Alice' }]
      const dupeOrders = [
        { id: 1, user_id: 1, product: 'Laptop' },
        { id: 2, user_id: 1, product: 'Laptop' }, // duplicate product
      ]
      const result = await collect(executeSql({
        tables: { users: singleUser, orders: dupeOrders },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(2)
    })
  })

  describe('complex ON conditions with outer joins (nested loop fallback)', () => {
    const products = [
      { id: 1, name: 'Laptop', category: 'Electronics', price: 1000 },
      { id: 2, name: 'Mouse', category: 'Electronics', price: 50 },
      { id: 3, name: 'Desk', category: 'Furniture', price: 500 },
      { id: 4, name: 'Chair', category: 'Furniture', price: 150 },
    ]

    const discounts = [
      { category: 'Electronics', min_price: 100, discount: 0.1 },
      { category: 'Furniture', min_price: 300, discount: 0.15 },
    ]

    it('should handle LEFT JOIN with complex ON where some left rows do not match', async () => {
      // Mouse (50) and Chair (150) don't meet min_price requirements
      const result = await collect(executeSql({
        tables: { products, discounts },
        query: `
          SELECT products.name, discounts.discount
          FROM products
          LEFT JOIN discounts ON products.category = discounts.category AND products.price >= discounts.min_price
        `,
      }))
      expect(result).toHaveLength(4)
      const laptop = result.find(r => r.name === 'Laptop')
      expect(laptop?.discount).toBe(0.1)
      const mouse = result.find(r => r.name === 'Mouse')
      expect(mouse?.discount == null).toBe(true)
      const desk = result.find(r => r.name === 'Desk')
      expect(desk?.discount).toBe(0.15)
      const chair = result.find(r => r.name === 'Chair')
      expect(chair?.discount == null).toBe(true)
    })

    it('should handle RIGHT JOIN with complex ON where some right rows do not match', async () => {
      const smallProducts = [
        { id: 1, name: 'Laptop', category: 'Electronics', price: 1000 },
      ]
      // Furniture discount has no matching product
      const result = await collect(executeSql({
        tables: { products: smallProducts, discounts },
        query: `
          SELECT products.name, discounts.category AS discount_category, discounts.discount
          FROM products
          RIGHT JOIN discounts ON products.category = discounts.category AND products.price >= discounts.min_price
        `,
      }))
      expect(result).toHaveLength(2)
      const electronics = result.find(r => r.discount_category === 'Electronics')
      expect(electronics?.name).toBe('Laptop')
      const furniture = result.find(r => r.discount_category === 'Furniture')
      expect(furniture?.name == null).toBe(true)
    })

    it('should handle FULL JOIN with complex ON where rows on both sides do not match', async () => {
      const someProducts = [
        { id: 1, name: 'Laptop', category: 'Electronics', price: 1000 },
        { id: 2, name: 'Mouse', category: 'Electronics', price: 50 }, // too cheap
      ]
      const someDiscounts = [
        { category: 'Electronics', min_price: 100, discount: 0.1 },
        { category: 'Clothing', min_price: 50, discount: 0.2 }, // no matching product category
      ]
      const result = await collect(executeSql({
        tables: { products: someProducts, discounts: someDiscounts },
        query: `
          SELECT products.name, discounts.category AS discount_category, discounts.discount
          FROM products
          FULL JOIN discounts ON products.category = discounts.category AND products.price >= discounts.min_price
        `,
      }))
      // Laptop matches Electronics, Mouse doesn't match (too cheap), Clothing has no product
      expect(result).toHaveLength(3)
      const laptop = result.find(r => r.name === 'Laptop')
      expect(laptop?.discount).toBe(0.1)
      const mouse = result.find(r => r.name === 'Mouse')
      expect(mouse?.discount == null).toBe(true)
      const clothing = result.find(r => r.discount_category === 'Clothing')
      expect(clothing?.name == null).toBe(true)
      expect(clothing?.discount).toBe(0.2)
    })
  })

  describe('JOIN key position in ON clause', () => {
    // Bug: extractJoinKeys assumes ON condition is written as `left_table.col = right_table.col`
    // but SQL allows either order. The code takes onCondition.left as leftKey and
    // onCondition.right as rightKey, then evaluates leftKey on leftRows and rightKey on rightRows.
    // This breaks when the ON clause is written as `right_table.col = left_table.col`.

    const users = [
      { id: 1, name: 'Alice' },
      { id: 2, name: 'Bob' },
    ]

    const orders = [
      { id: 1, user_id: 1, product: 'Laptop' },
      { id: 2, user_id: 2, product: 'Mouse' },
    ]

    it('should work with ON left_table.col = right_table.col (standard order)', async () => {
      const result = await collect(executeSql({
        tables: { users, orders },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON users.id = orders.user_id',
      }))
      expect(result).toHaveLength(2)
      expect(result.map(r => r.name).sort()).toEqual(['Alice', 'Bob'])
    })

    it('should work with ON right_table.col = left_table.col (swapped order)', async () => {
      // This test demonstrates the bug: swapping the operand order in the ON clause
      // causes the join to fail because extractJoinKeys doesn't detect which
      // expression belongs to which table
      const result = await collect(executeSql({
        tables: { users, orders },
        query: 'SELECT users.name, orders.product FROM users JOIN orders ON orders.user_id = users.id',
      }))
      expect(result).toHaveLength(2)
      expect(result.map(r => r.name).sort()).toEqual(['Alice', 'Bob'])
    })
  })

  describe('hash-join equi/residual decomposition', () => {
    it('should run a pure equi-join via the hash path', async () => {
      const traces = []
      const N = 200, sessions = 50
      for (let i = 0; i < N; i++) traces.push({ id: i, session_id: 's' + i % sessions, ts: i })
      const result = await collect(executeSql({
        tables: { traces },
        query: 'SELECT COUNT(*) AS n FROM traces a JOIN traces b ON a.session_id = b.session_id',
      }))
      // Each session has N/sessions = 4 rows, all pair with each other (incl. self): sessions * (N/sessions)^2.
      expect(result).toEqual([{ n: sessions * (N / sessions) * (N / sessions) }])
    })

    it('should apply a range residual after an equi key', async () => {
      const traces = [
        { id: 1, session_id: 's1', ts: 1 },
        { id: 2, session_id: 's1', ts: 2 },
        { id: 3, session_id: 's1', ts: 3 },
        { id: 4, session_id: 's2', ts: 1 },
        { id: 5, session_id: 's2', ts: 4 },
      ]
      const result = await collect(executeSql({
        tables: { traces },
        query: 'SELECT a.id AS l, b.id AS r FROM traces a JOIN traces b ON a.session_id = b.session_id AND b.ts > a.ts ORDER BY l, r',
      }))
      expect(result).toEqual([
        { l: 1, r: 2 },
        { l: 1, r: 3 },
        { l: 2, r: 3 },
        { l: 4, r: 5 },
      ])
    })

    it('should hash on multiple equi conjuncts', async () => {
      const lhs = [
        { x: 1, y: 'a', tag: 'L1' },
        { x: 1, y: 'b', tag: 'L2' },
        { x: 2, y: 'a', tag: 'L3' },
      ]
      const rhs = [
        { x: 1, y: 'a', tag: 'R1' },
        { x: 1, y: 'b', tag: 'R2' },
        { x: 1, y: 'c', tag: 'R3' },
        { x: 2, y: 'a', tag: 'R4' },
      ]
      const result = await collect(executeSql({
        tables: { lhs, rhs },
        query: 'SELECT lhs.tag AS l, rhs.tag AS r FROM lhs JOIN rhs ON lhs.x = rhs.x AND lhs.y = rhs.y ORDER BY l, r',
      }))
      expect(result).toEqual([
        { l: 'L1', r: 'R1' },
        { l: 'L2', r: 'R2' },
        { l: 'L3', r: 'R4' },
      ])
    })

    it('should support LEFT JOIN with an equi key', async () => {
      const lhs = [
        { id: 1, name: 'Alice' },
        { id: 2, name: 'Bob' },
        { id: 3, name: 'Charlie' },
      ]
      const rhs = [
        { user_id: 1, role: 'admin' },
        { user_id: 1, role: 'editor' },
        { user_id: 3, role: 'viewer' },
      ]
      const result = await collect(executeSql({
        tables: { lhs, rhs },
        query: 'SELECT lhs.name, rhs.role FROM lhs LEFT JOIN rhs ON lhs.id = rhs.user_id ORDER BY lhs.name, rhs.role',
      }))
      expect(result).toEqual([
        { name: 'Alice', role: 'admin' },
        { name: 'Alice', role: 'editor' },
        { name: 'Bob', role: null },
        { name: 'Charlie', role: 'viewer' },
      ])
    })

    it('should not match rows where the join key is NULL', async () => {
      const lhs = [
        { id: 1, k: 'x' },
        { id: 2, k: null },
        { id: 3, k: 'y' },
      ]
      const rhs = [
        { id: 10, k: 'x' },
        { id: 11, k: null },
        { id: 12, k: 'y' },
      ]
      const inner = await collect(executeSql({
        tables: { lhs, rhs },
        query: 'SELECT lhs.id AS l, rhs.id AS r FROM lhs JOIN rhs ON lhs.k = rhs.k ORDER BY l, r',
      }))
      expect(inner).toEqual([
        { l: 1, r: 10 },
        { l: 3, r: 12 },
      ])
      // LEFT JOIN: the row with NULL key must still appear with a NULL right side.
      const outer = await collect(executeSql({
        tables: { lhs, rhs },
        query: 'SELECT lhs.id AS l, rhs.id AS r FROM lhs LEFT JOIN rhs ON lhs.k = rhs.k ORDER BY l',
      }))
      expect(outer).toEqual([
        { l: 1, r: 10 },
        { l: 2, r: null },
        { l: 3, r: 12 },
      ])
    })

    it('should still execute non-equi-only joins via the nested-loop path', async () => {
      const lhs = [
        { id: 1, lo: 0, hi: 10 },
        { id: 2, lo: 5, hi: 8 },
      ]
      const rhs = [
        { v: 3 },
        { v: 6 },
        { v: 12 },
      ]
      const result = await collect(executeSql({
        tables: { lhs, rhs },
        query: 'SELECT lhs.id AS id, rhs.v AS v FROM lhs JOIN rhs ON rhs.v BETWEEN lhs.lo AND lhs.hi ORDER BY id, v',
      }))
      expect(result).toEqual([
        { id: 1, v: 3 },
        { id: 1, v: 6 },
        { id: 2, v: 6 },
      ])
    })
  })

  describe('qualified star', () => {
    it('should select only columns from the qualified table', async () => {
      const a = memorySource({ data: [{ id: 1, x: 10 }] })
      const b = memorySource({ data: [{ id: 1, y: 20 }] })
      const result = await collect(executeSql({
        tables: { a, b },
        query: 'SELECT a.* FROM a JOIN b ON a.id = b.id',
      }))
      expect(result).toEqual([{ id: 1, x: 10 }])
    })

    it('should select only columns from the second table', async () => {
      const a = memorySource({ data: [{ id: 1, x: 10 }] })
      const b = memorySource({ data: [{ id: 1, y: 20 }] })
      const result = await collect(executeSql({
        tables: { a, b },
        query: 'SELECT b.* FROM a JOIN b ON a.id = b.id',
      }))
      expect(result).toEqual([{ id: 1, y: 20 }])
    })
  })

  describe('JOIN ... USING', () => {
    const lhs = [
      { k: 1, x: 10 },
      { k: 2, x: 20 },
      { k: 3, x: 30 },
    ]
    const rhs = [
      { k: 1, y: 100 },
      { k: 2, y: 200 },
    ]

    it('should join on a single USING column', async () => {
      const result = await collect(executeSql({
        tables: { lhs, rhs },
        query: 'SELECT lhs.x, rhs.y FROM lhs JOIN rhs USING (k)',
      }))
      expect(result).toEqual([
        { x: 10, y: 100 },
        { x: 20, y: 200 },
      ])
    })

    it('should resolve the USING column unqualified', async () => {
      const result = await collect(executeSql({
        tables: { lhs, rhs },
        query: 'SELECT k, x, y FROM lhs JOIN rhs USING (k) ORDER BY k',
      }))
      expect(result).toEqual([
        { k: 1, x: 10, y: 100 },
        { k: 2, x: 20, y: 200 },
      ])
    })

    it('should join on multiple USING columns', async () => {
      const l = [
        { k1: 1, k2: 'a', v: 'L1' },
        { k1: 1, k2: 'b', v: 'L2' },
      ]
      const r = [
        { k1: 1, k2: 'a', w: 'R1' },
        { k1: 2, k2: 'a', w: 'R2' },
      ]
      const result = await collect(executeSql({
        tables: { l, r },
        query: 'SELECT v, w FROM l JOIN r USING (k1, k2)',
      }))
      expect(result).toEqual([{ v: 'L1', w: 'R1' }])
    })

    it('should support LEFT JOIN ... USING with null padding', async () => {
      const result = await collect(executeSql({
        tables: { lhs, rhs },
        query: 'SELECT lhs.k, rhs.y FROM lhs LEFT JOIN rhs USING (k) ORDER BY lhs.k',
      }))
      expect(result).toEqual([
        { k: 1, y: 100 },
        { k: 2, y: 200 },
        { k: 3, y: null },
      ])
    })
  })
})

describe('pushed INNER JOIN filters', () => {
  it('enforces filters before joining even when the source ignores scan hints', async () => {
    const data = [{ id: 1, flag: true }, { id: 1, flag: true }, { id: 1, flag: false }, { id: null, flag: true }]
    /** @type {ScanOptions[]} */
    const requests = []
    /** @type {AsyncDataSource} */
    const source = {
      columns: ['id', 'flag'], numRows: data.length,
      scan(options) {
        requests.push(options)
        return { appliedWhere: false, appliedLimitOffset: false, async *rows() {
          for (const row of data) yield asyncRow(row, options.columns ?? ['id', 'flag'])
        } }
      },
    }
    const query = 'SELECT a.id FROM items a JOIN items b ON a.id = b.id AND a.flag = true WHERE b.flag = true'
    const rows = await collect(executeSql({ tables: { items: source }, query }))
    expect(rows).toEqual([{ id: 1 }, { id: 1 }, { id: 1 }, { id: 1 }])
    expect(requests).toHaveLength(2)
    expect(requests.every(request => request.where !== undefined)).toBe(true)
  })

  it('preserves NULL comparisons and residual cross-table predicates on prepared scans', async () => {
    const data = [{ id: 1, value: 2 }, { id: 1, value: 3 }, { id: 1, value: null }, { id: null, value: 4 }]
    const tables = { items: data }
    const rows = await collect(executeSql({ tables, query: 'SELECT a.value AS lo, b.value AS hi FROM items a JOIN items b ON a.id = b.id WHERE a.value > 0 AND a.value < b.value' }))
    expect(rows).toEqual([{ lo: 2, hi: 3 }])
    expect(await collect(executeSql({ tables, query: 'SELECT a.id FROM items a JOIN items b ON a.id = b.id WHERE a.value = NULL' }))).toEqual([])
  })

  it('does not mutate a reusable parsed query', async () => {
    const query = parseSql({ query: 'SELECT a.id FROM items a JOIN items b ON a.id = b.id AND a.flag = true WHERE b.flag = true' })
    const original = structuredClone(query)
    for (const flag of [true, false]) {
      const rows = await collect(executeSql({ query, tables: { items: [{ id: 1, flag }] } }))
      expect(rows).toEqual(flag ? [{ id: 1 }] : [])
      expect(query).toEqual(original)
    }
  })
})

describe('pushed INNER JOIN ON filters', () => {
  it('preserves duplicates, NULL keys, NULL comparisons and cross-table residuals', async () => {
    const items = [{ id: 1, value: 2 }, { id: 1, value: 2 }, { id: 1, value: 3 }, { id: 1, value: null }, { id: null, value: 3 }]
    const tables = { items }
    expect(await collect(executeSql({ tables, query: 'SELECT a.value AS lo, b.value AS hi FROM items a JOIN items b ON a.id = b.id AND b.value > 0 AND a.value < b.value WHERE a.value = 2' }))).toEqual([{ lo: 2, hi: 3 }, { lo: 2, hi: 3 }])
    expect(await collect(executeSql({ tables, query: 'SELECT a.id FROM items a JOIN items b ON a.id = b.id AND b.value = NULL' }))).toEqual([])
  })

  it('keeps rows excluded by ON as unmatched rows of a LEFT JOIN', async () => {
    const tables = { items: [{ id: 1, flag: false }] }
    expect(await collect(executeSql({ tables, query: 'SELECT a.id AS a_id, b.id AS b_id FROM items a LEFT JOIN items b ON a.id = b.id AND a.flag = true' }))).toEqual([{ a_id: 1, b_id: null }])
  })
})
