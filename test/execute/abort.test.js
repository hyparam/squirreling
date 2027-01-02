import { describe, expect, it } from 'vitest'
import { collect, executePlan, executeSql, planSql } from '../../src/index.js'
import { memorySource } from '../../src/backend/dataSource.js'
import { trackingSource } from './trackingSource.js'

/**
 * @import { AsyncDataSource, SqlPrimitive } from '../../src/types.js'
 */

const users = [
  { id: 1, name: 'Alice' },
  { id: 2, name: 'Bob' },
  { id: 3, name: 'Charlie' },
  { id: 4, name: 'Diana' },
  { id: 5, name: 'Eve' },
]

const orders = [
  { id: 1, user_id: 1, amount: 100 },
  { id: 2, user_id: 1, amount: 200 },
  { id: 3, user_id: 2, amount: 150 },
  { id: 4, user_id: 3, amount: 300 },
  { id: 5, user_id: 4, amount: 250 },
]

describe('abort signal', () => {
  describe('executeSql with signal', () => {
    it('should reject when signal is aborted before query starts', async () => {
      const { source, getScanCount, getRowCount } = trackingSource(users)
      const controller = new AbortController()
      controller.abort()

      await expect(collect(executeSql({
        tables: { users: source },
        query: 'SELECT * FROM users',
        signal: controller.signal,
      }))).rejects.toThrow('This operation was aborted')
      expect(getScanCount()).toBe(1)
      expect(getRowCount()).toBe(0)
    })

    it('should reject when signal is aborted during query', async () => {
      const { source, getScanCount, getRowCount } = trackingSource(users)
      const controller = new AbortController()

      /** @type {SqlPrimitive[]} */
      const rows = []
      async function run() {
        for await (const row of executeSql({
          tables: { users: source },
          query: 'SELECT * FROM users',
          signal: controller.signal,
        }).rows()) {
          rows.push(await row.cells['name']())
          if (rows.length === 2) {
            controller.abort()
          }
        }
      }
      await expect(run()).rejects.toThrow('This operation was aborted')
      expect(rows).toEqual(['Alice', 'Bob'])
      expect(getScanCount()).toBe(1) // scan is started but should stop early
      expect(getRowCount()).toBe(2)
    })

    it('should complete query when signal is not aborted', async () => {
      const { source, getScanCount, getRowCount } = trackingSource(users)
      const controller = new AbortController()

      const result = await collect(executeSql({
        tables: { users: source },
        query: 'SELECT * FROM users',
        signal: controller.signal,
      }))

      expect(result).toHaveLength(5)
      expect(getScanCount()).toBe(1)
      expect(getRowCount()).toBe(5)
    })
  })

  describe('data source scan', () => {
    it('should stop scan when signal is aborted before iteration', async () => {
      const { source, getScanCount, getRowCount } = trackingSource(users)
      const controller = new AbortController()
      controller.abort()

      const rows = []
      for await (const row of source.scan({ signal: controller.signal }).rows()) {
        rows.push(row)
      }
      expect(rows).toHaveLength(0)
      expect(getScanCount()).toBe(1)
      expect(getRowCount()).toBe(0)
    })

    it('should stop scan when signal is aborted during iteration', async () => {
      const { source, getScanCount, getRowCount } = trackingSource(users)
      const controller = new AbortController()

      const rows = []
      for await (const row of source.scan({ signal: controller.signal }).rows()) {
        rows.push(await row.cells['name']())
        if (rows.length === 2) {
          controller.abort()
        }
      }
      expect(rows).toEqual(['Alice', 'Bob'])
      expect(getScanCount()).toBe(1)
      expect(getRowCount()).toBe(2)
    })

    it('should scan all rows when signal is not aborted', async () => {
      const { source, getScanCount, getRowCount } = trackingSource(users)
      const controller = new AbortController()

      const rows = []
      for await (const row of source.scan({ signal: controller.signal }).rows()) {
        rows.push(await row.cells['name']())
      }
      expect(rows).toHaveLength(5)
      expect(getScanCount()).toBe(1)
      expect(getRowCount()).toBe(5)
    })

    it('should scan all rows when no signal provided', async () => {
      const { source, getScanCount, getRowCount } = trackingSource(users)

      const rows = []
      for await (const row of source.scan({}).rows()) {
        rows.push(await row.cells['name']())
      }
      expect(rows).toHaveLength(5)
      expect(getScanCount()).toBe(1)
      expect(getRowCount()).toBe(5)
    })
  })

  describe('setTimeout abort during long join', () => {
    it('setTimeout abort fires while a self-join runs', async () => {
      // 20k rows * 20k right rows / 100 buckets = ~4M inner-loop iterations
      const data = []
      for (let i = 0; i < 20000; i++) data.push({ id: i, bucket: i % 100 })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        await collect(executeSql({
          tables: { s: memorySource({ data }) },
          query: 'SELECT COUNT(*) AS n FROM s a JOIN s b ON a.bucket = b.bucket AND b.id > a.id',
          signal: controller.signal,
        }))
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      // The timer should have fired during the long join
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      // And the query should have stopped soon after, not run to completion
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('setTimeout abort during long GROUP BY', () => {
    it('setTimeout abort fires while a hash aggregate runs', async () => {
      // 2M rows grouped into 100 buckets: the per-row group-key build loop in
      // executeHashAggregate is microtask-only when expressions are synchronous
      const data = []
      for (let i = 0; i < 2_000_000; i++) data.push({ id: i, bucket: i % 100 })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        await collect(executeSql({
          tables: { s: memorySource({ data }) },
          query: 'SELECT bucket, COUNT(*) AS n FROM s GROUP BY bucket',
          signal: controller.signal,
        }))
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('setTimeout abort during long WHERE filter', () => {
    it('setTimeout abort fires while filterRows runs', async () => {
      // 2M rows with a WHERE that memorySource does not push down, so every
      // row flows through filterRows
      const data = []
      for (let i = 0; i < 2_000_000; i++) data.push({ id: i, bucket: i % 100 })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        await collect(executeSql({
          tables: { s: memorySource({ data }) },
          query: 'SELECT id FROM s WHERE bucket > 50',
          signal: controller.signal,
        }))
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('setTimeout abort during long DISTINCT', () => {
    it('setTimeout abort fires while distinct runs', async () => {
      // 2M rows feeding executeDistinct: the per-row stableRowKey loop is
      // microtask-only when cells are synchronous
      const data = []
      for (let i = 0; i < 2_000_000; i++) data.push({ id: i, bucket: i % 100 })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        await collect(executeSql({
          tables: { s: memorySource({ data }) },
          query: 'SELECT DISTINCT id FROM s',
          signal: controller.signal,
        }))
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('setTimeout abort during long UNION', () => {
    it('setTimeout abort fires while a UNION dedup runs', async () => {
      // 2M rows on each side feeding executeSetOperation: the per-row
      // stableRowKey loop in the UNION branch is microtask-only when cells
      // are synchronous
      const data = []
      for (let i = 0; i < 2_000_000; i++) data.push({ id: i, bucket: i % 100 })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        await collect(executeSql({
          tables: { s: memorySource({ data }) },
          query: 'SELECT id FROM s UNION SELECT id FROM s',
          signal: controller.signal,
        }))
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('setTimeout abort during long window function', () => {
    it('setTimeout abort fires while a window LAG runs', async () => {
      // 1M rows in 100 partitions feeding executeWindow: the per-partition
      // and per-row loops in computeWindow/applyWindowFunction are
      // microtask-only when expressions are synchronous
      const data = []
      for (let i = 0; i < 1_000_000; i++) data.push({ id: i, bucket: i % 100 })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        await collect(executeSql({
          tables: { s: memorySource({ data }) },
          query: 'SELECT id, LAG(id) OVER (PARTITION BY bucket ORDER BY id) AS prev FROM s',
          signal: controller.signal,
        }))
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('abort while evaluating ORDER BY keys', () => {
    // The abort is a macrotask scheduled by the first key, so it only fires if
    // the remaining keys are evaluated with a yield to the event loop.
    it.for([
      ['a sort of joined rows', 'SELECT a.id FROM t AS a JOIN t AS b ON a.id = b.id ORDER BY PROBE(a.id)'],
      ['many small tie groups', 'SELECT a.id FROM t AS a JOIN t AS b ON a.id = b.id ORDER BY a.pair, PROBE(a.id)'],
      ['many small window partitions', 'SELECT ROW_NUMBER() OVER (PARTITION BY pair ORDER BY PROBE(id)) AS n FROM t'],
    ])('fires during %s', async ([, query]) => {
      const data = Array.from({ length: 20000 }, (_, id) => ({ id, pair: id >> 1 }))
      const controller = new AbortController()
      let calls = 0
      await expect(collect(executeSql({
        tables: { t: data },
        query,
        functions: {
          PROBE: {
            apply(id) {
              if (calls++ === 0) setImmediate(() => controller.abort())
              return id
            },
            arguments: { min: 1, max: 1 },
          },
        },
        signal: controller.signal,
      }))).rejects.toThrow('This operation was aborted')
      expect(calls).toBeLessThan(data.length / 2)
    })
  })

  describe('setTimeout abort during long SUM evaluation', () => {
    it('setTimeout abort fires while SUM Promise.all runs', async () => {
      // The scalar-aggregate collect loop yields every 4000 rows, so for huge
      // N the abort fires during collection. To exercise the SUM evaluation
      // path itself, drain the generator separately (collection done) and
      // then await the cell — the cell evaluation does
      //   await Promise.all(filteredRows.map(row => evaluateExpr(...)))
      //   for (const raw of rawValues) { ... }
      // .map creates N promises synchronously and the reduce is also sync,
      // neither yields to macrotask. With N small enough that collection
      // finishes before the abort timer wall time, the timer fires at 100ms
      // but is blocked behind the SUM eval's microtask chain until the query
      // returns and finally clears the timer.
      // 50k rows so the scalar-aggregate collect loop finishes (~30ms) before
      // the abort timer fires at 100ms. Then awaiting the result cell runs
      // SUM's .map+Promise.all+sync-reduce over 50k rows with a multi-term
      // expression, which takes hundreds of ms entirely in microtasks. The
      // 100ms abort timer is stuck behind those microtasks until the query
      // returns and finally clears the timer — signal.aborted stays false.
      const N = 50_000
      const data = []
      for (let i = 0; i < N; i++) data.push({ id: i })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        const result = executeSql({
          tables: { s: memorySource({ data }) },
          query: 'SELECT SUM(id * id + id * 2 + id * 3 + 7) AS n FROM s',
          signal: controller.signal,
        })
        /** @type {import('../../src/types.js').AsyncRow[]} */
        const rows = []
        for await (const row of result.rows()) rows.push(row)
        // Collection done; SUM evaluation happens here when cells resolve
        for (const row of rows) await row.cells['n']()
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('setTimeout abort during long IN-subquery scan', () => {
    it('setTimeout abort fires while IN scans a non-matching subquery', async () => {
      // The IN-with-subquery branch in evaluate.js iterates the subquery via
      //   for await (const resRow of subResult.rows()) { ... }
      // with no signal check. Use a `SELECT *` subquery (planner skips the
      // Project node, so no per-row YIELD_INTERVAL fires) and an outer value
      // that never matches, so the IN loop scans every row of the subquery.
      const data = []
      for (let i = 0; i < 2_000_000; i++) data.push({ id: i })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        await collect(executeSql({
          tables: {
            big: memorySource({ data }),
            small: memorySource({ data: [{ x: -1 }] }),
          },
          query: 'SELECT x FROM small WHERE x IN (SELECT * FROM big)',
          signal: controller.signal,
        }))
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('setTimeout abort during long projection', () => {
    it('setTimeout abort fires while executeProject runs', async () => {
      // 2M rows feeding executeProject via a derived expression (id + 1) so the
      // resolveable identifier fast path is bypassed and every row flows
      // through the per-row cells-building loop, which is microtask-only when
      // the source yields synchronously
      const data = []
      for (let i = 0; i < 2_000_000; i++) data.push({ id: i, bucket: i % 100 })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        // Stream-consume to avoid buffering all rows when abort doesn't fire
        // eslint-disable-next-line no-unused-vars
        for await (const _row of executeSql({
          tables: { s: memorySource({ data }) },
          query: 'SELECT id + 1 AS x FROM s',
          signal: controller.signal,
        }).rows()) {
          // no-op
        }
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('setTimeout abort during long LIMIT/OFFSET', () => {
    it('setTimeout abort fires while limitRows skips rows', async () => {
      // 2M rows feeding limitRows via a large OFFSET. We use a source that
      // declares appliedLimitOffset:false so the executor's limitRows wrapper
      // takes over the skip, and no WHERE so filterRows (which already yields)
      // is not in the pipeline. The skip loop is microtask-only.
      /** @type {{ id: number }[]} */
      const data = []
      for (let i = 0; i < 2_000_000; i++) data.push({ id: i })
      /** @type {AsyncDataSource} */
      const source = {
        numRows: data.length,
        columns: ['id'],
        scan({ signal }) {
          return {
            async *rows() {
              for (const row of data) {
                if (signal?.aborted) break
                yield {
                  columns: ['id'],
                  cells: { id: () => Promise.resolve(row.id) },
                }
              }
            },
            appliedWhere: false,
            appliedLimitOffset: false,
          }
        },
      }
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        await collect(executeSql({
          tables: { s: source },
          query: 'SELECT id FROM s LIMIT 1 OFFSET 1999999',
          signal: controller.signal,
        }))
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('setTimeout abort during long scalar aggregate', () => {
    it('setTimeout abort fires while a scalar aggregate runs', async () => {
      // 600k rows feeding executeScalarAggregate via a non-fast-path
      // expression (SUM(id + 1) bypasses the scanColumn fast path). The row
      // collection loop is microtask-only when cells are synchronous
      const data = []
      for (let i = 0; i < 600_000; i++) data.push({ id: i, bucket: i % 100 })
      const controller = new AbortController()
      const timeoutMs = 100
      const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs)
      const start = performance.now()

      /** @type {unknown} */
      let error
      try {
        await collect(executeSql({
          tables: { s: memorySource({ data }) },
          query: 'SELECT SUM(id + 1) AS n FROM s',
          signal: controller.signal,
        }))
      } catch (e) {
        error = e
      } finally {
        clearTimeout(timer)
      }

      const ms = performance.now() - start
      expect(controller.signal.aborted).toBe(true)
      // The abort must surface as a rejection, not a silently truncated result
      expect(error).toBe(controller.signal.reason)
      expect(ms).toBeLessThan(timeoutMs * 4)
    }, 60_000)
  })

  describe('scanColumn scalar aggregate abort', () => {
    it('should reject instead of finalizing partial scalar aggregate results', async () => {
      const controller = new AbortController()
      /** @type {AsyncDataSource} */
      const source = {
        columns: ['x'],
        scan() {
          throw new Error('scan should not be called')
        },
        scanColumn({ column, signal }) {
          if (column !== 'x') throw new Error(`unexpected column: ${column}`)
          return (async function* () {
            yield [1, 2, 3]
            controller.abort(new Error('aggregate aborted'))
            if (signal?.aborted) return
            yield [4, 5, 6]
          })()
        },
      }

      await expect(collect(executeSql({
        tables: { t: source },
        query: 'SELECT SUM(x) AS total, COUNT(x) AS n FROM t',
        signal: controller.signal,
      }))).rejects.toThrow('aggregate aborted')
    })
  })

  describe('scalar aggregate abort after cooperative source stop', () => {
    it('should reject instead of finalizing partial scalar aggregate results', async () => {
      const controller = new AbortController()
      /** @type {AsyncDataSource} */
      const source = {
        columns: ['x'],
        scan({ signal }) {
          return {
            async *rows() {
              yield {
                columns: ['x'],
                cells: { x: () => Promise.resolve(1) },
              }
              controller.abort(new Error('scalar aggregate aborted'))
              if (signal?.aborted) return
              yield {
                columns: ['x'],
                cells: { x: () => Promise.resolve(2) },
              }
            },
            appliedWhere: false,
            appliedLimitOffset: false,
          }
        },
      }

      await expect(collect(executeSql({
        tables: { t: source },
        query: 'SELECT COUNT(*) AS n FROM t',
        signal: controller.signal,
      }))).rejects.toThrow('scalar aggregate aborted')
    })
  })

  describe('right join abort after cooperative source stop', () => {
    it('should reject hash joins before emitting unmatched right rows after abort', async () => {
      const controller = new AbortController()
      /** @type {AsyncDataSource} */
      const usersSource = {
        columns: ['id', 'name'],
        scan({ signal }) {
          return {
            async *rows() {
              yield {
                columns: ['id', 'name'],
                cells: {
                  id: () => Promise.resolve(1),
                  name: () => Promise.resolve('Alice'),
                },
              }
              controller.abort(new Error('hash join aborted'))
              if (signal?.aborted) return
              yield {
                columns: ['id', 'name'],
                cells: {
                  id: () => Promise.resolve(2),
                  name: () => Promise.resolve('Bob'),
                },
              }
            },
            appliedWhere: false,
            appliedLimitOffset: false,
          }
        },
      }

      const tables = {
        users: usersSource,
        orders: memorySource({
          data: [
            { user_id: 1, product: 'Laptop' },
            { user_id: 2, product: 'Keyboard' },
          ],
        }),
      }
      const plan = planSql({
        tables,
        query: 'SELECT users.name, orders.product FROM users RIGHT JOIN orders ON users.id = orders.user_id',
      })
      if (plan.type !== 'Project' || plan.child.type !== 'HashJoin') throw new Error('expected Project over HashJoin')
      const joinPlan = plan.child

      /** @type {{ name: SqlPrimitive, product: SqlPrimitive }[]} */
      const collected = []
      async function run() {
        for await (const row of executePlan({
          plan: joinPlan,
          context: { tables, signal: controller.signal },
        }).rows()) {
          collected.push({
            name: await row.cells['users.name'](),
            product: await row.cells['orders.product'](),
          })
        }
      }
      await expect(run()).rejects.toThrow('hash join aborted')
      expect(collected).toEqual([{ name: 'Alice', product: 'Laptop' }])
    })

    it('should reject nested loop joins before emitting unmatched right rows after abort', async () => {
      const controller = new AbortController()
      /** @type {AsyncDataSource} */
      const usersSource = {
        columns: ['id', 'name'],
        scan({ signal }) {
          return {
            async *rows() {
              yield {
                columns: ['id', 'name'],
                cells: {
                  id: () => Promise.resolve(1),
                  name: () => Promise.resolve('Alice'),
                },
              }
              controller.abort(new Error('nested join aborted'))
              if (signal?.aborted) return
              yield {
                columns: ['id', 'name'],
                cells: {
                  id: () => Promise.resolve(3),
                  name: () => Promise.resolve('Bob'),
                },
              }
            },
            appliedWhere: false,
            appliedLimitOffset: false,
          }
        },
      }

      const tables = {
        users: usersSource,
        orders: memorySource({
          data: [
            { user_id: 2, product: 'Keyboard' },
            { user_id: 0, product: 'Mouse' },
          ],
        }),
      }
      const plan = planSql({
        tables,
        query: 'SELECT users.name, orders.product FROM users RIGHT JOIN orders ON users.id < orders.user_id',
      })
      if (plan.type !== 'Project' || plan.child.type !== 'NestedLoopJoin') throw new Error('expected Project over NestedLoopJoin')
      const joinPlan = plan.child

      /** @type {{ name: SqlPrimitive, product: SqlPrimitive }[]} */
      const collected = []
      async function run() {
        for await (const row of executePlan({
          plan: joinPlan,
          context: { tables, signal: controller.signal },
        }).rows()) {
          collected.push({
            name: await row.cells['users.name'](),
            product: await row.cells['orders.product'](),
          })
        }
      }
      await expect(run()).rejects.toThrow('nested join aborted')
      expect(collected).toEqual([{ name: 'Alice', product: 'Keyboard' }])
    })
  })

  describe('join queries', () => {
    it('should scan all rows in a join query', async () => {
      const { source: usersSource, getScanCount: getUsersScanCount, getRowCount: getUsersRowCount } = trackingSource(users)
      const { source: ordersSource, getScanCount: getOrdersScanCount, getRowCount: getOrdersRowCount } = trackingSource(orders)

      const result = await collect(executeSql({
        tables: { users: usersSource, orders: ordersSource },
        query: 'SELECT users.name, orders.amount FROM users JOIN orders ON users.id = orders.user_id',
      }))

      expect(result).toHaveLength(5)
      expect(getUsersScanCount()).toBe(1)
      expect(getOrdersScanCount()).toBe(1)
      expect(getUsersRowCount()).toBe(5)
      expect(getOrdersRowCount()).toBe(5)
    })

    it('should stop scanning when consumer breaks early from join', async () => {
      const { source: usersSource, getScanCount: getUsersScanCount, getRowCount: getUsersRowCount } = trackingSource(users)
      const { source: ordersSource, getScanCount: getOrdersScanCount, getRowCount: getOrdersRowCount } = trackingSource(orders)

      const rows = []
      for await (const row of executeSql({
        tables: { users: usersSource, orders: ordersSource },
        query: 'SELECT users.name, orders.amount FROM users JOIN orders ON users.id = orders.user_id',
      }).rows()) {
        rows.push({
          name: await row.cells['name'](),
          amount: await row.cells['amount'](),
        })
        if (rows.length === 2) break
      }

      expect(rows).toHaveLength(2)
      // Orders are buffered for hash join, but users stream
      expect(getOrdersScanCount()).toBe(1)
      expect(getUsersScanCount()).toBe(1)
      expect(getOrdersRowCount()).toBe(5) // right side is always buffered
      expect(getUsersRowCount()).toBe(1) // left side should stop early
    })
  })
})
