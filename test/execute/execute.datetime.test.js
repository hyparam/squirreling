import { describe, expect, it } from 'vitest'
import { collect, executeSql } from '../../src/index.js'

/** @type {null} */
const NULL = null

describe('date/time functions', () => {
  const dummy = [{ id: 1 }]

  describe('CURRENT_DATE', () => {
    it('should return date in YYYY-MM-DD format', async () => {
      const result = await collect(executeSql({
        tables: { dummy },
        query: 'SELECT CURRENT_DATE AS d FROM dummy',
      }))
      expect(result[0].d).toMatch(/^\d{4}-\d{2}-\d{2}$/)
    })

    it('should work with parentheses', async () => {
      const result = await collect(executeSql({
        tables: { dummy },
        query: 'SELECT CURRENT_DATE() AS d FROM dummy',
      }))
      expect(result[0].d).toMatch(/^\d{4}-\d{2}-\d{2}$/)
    })
  })

  describe('comparing dates with strings', () => {
    const events = [
      { id: 1, ts: new Date('2024-06-14T12:00:00Z'), day: '2024-06-15' },
      { id: 2, ts: new Date('2024-06-15T00:00:00Z'), day: '2024-06-15' },
      { id: 3, ts: new Date('2024-06-16T08:00:00Z'), day: 'not a date' },
    ]

    it('should compare a timestamp column with a string column', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT id FROM events WHERE ts >= day',
      }))
      expect(result).toEqual([{ id: 2 }])
    })

    it('should treat an unparseable string as unknown', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT id, ts < day AS lt FROM events',
      }))
      expect(result).toEqual([
        { id: 1, lt: true },
        { id: 2, lt: false },
        { id: 3, lt: null },
      ])
    })

    it('should compare a timestamp column with CURRENT_DATE', async () => {
      const data = [
        { id: 1, ts: new Date('2000-01-01T00:00:00Z') },
        { id: 2, ts: new Date('3000-01-01T00:00:00Z') },
      ]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT id FROM data WHERE ts >= CURRENT_DATE',
      }))
      expect(result).toEqual([{ id: 2 }])
    })

    it('should match a timestamp against string values in IN and CASE', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: `SELECT id,
          ts IN (day, '2000-01-01') AS hit,
          CASE ts WHEN day THEN 'same' ELSE 'diff' END AS c
          FROM events`,
      }))
      expect(result).toEqual([
        { id: 1, hit: false, c: 'diff' },
        { id: 2, hit: true, c: 'same' },
        { id: 3, hit: false, c: 'diff' },
      ])
    })
  })

  describe('CURRENT_TIME', () => {
    it('should return time in HH:MM:SS.sss format', async () => {
      const result = await collect(executeSql({
        tables: { dummy },
        query: 'SELECT CURRENT_TIME AS t FROM dummy',
      }))
      expect(result[0].t).toMatch(/^\d{2}:\d{2}:\d{2}\.\d{3}$/)
    })

    it('should work with parentheses', async () => {
      const result = await collect(executeSql({
        tables: { dummy },
        query: 'SELECT CURRENT_TIME() AS t FROM dummy',
      }))
      expect(result[0].t).toMatch(/^\d{2}:\d{2}:\d{2}\.\d{3}$/)
    })
  })

  describe('CURRENT_TIMESTAMP', () => {
    it('should return ISO 8601 timestamp', async () => {
      const result = await collect(executeSql({
        tables: { dummy },
        query: 'SELECT CURRENT_TIMESTAMP AS ts FROM dummy',
      }))
      expect(result[0].ts).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/)
    })

    it('should work with parentheses', async () => {
      const result = await collect(executeSql({
        tables: { dummy },
        query: 'SELECT CURRENT_TIMESTAMP() AS ts FROM dummy',
      }))
      expect(result[0].ts).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/)
    })
  })

  describe('EXTRACT', () => {
    const events = [
      { ts: '2024-07-15T14:30:45.123Z' },
    ]

    it('should extract year', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EXTRACT(YEAR FROM ts) AS y FROM events',
      }))
      expect(result[0].y).toBe(2024)
    })

    it('should extract month', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EXTRACT(MONTH FROM ts) AS m FROM events',
      }))
      expect(result[0].m).toBe(7)
    })

    it('should extract day', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EXTRACT(DAY FROM ts) AS d FROM events',
      }))
      expect(result[0].d).toBe(15)
    })

    it('should extract hour', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EXTRACT(HOUR FROM ts) AS h FROM events',
      }))
      expect(result[0].h).toBe(14)
    })

    it('should extract minute', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EXTRACT(MINUTE FROM ts) AS m FROM events',
      }))
      expect(result[0].m).toBe(30)
    })

    it('should extract second', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EXTRACT(SECOND FROM ts) AS s FROM events',
      }))
      expect(result[0].s).toBe(45)
    })

    it('should extract dow (day of week)', async () => {
      // 2024-07-15 is a Monday = 1
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EXTRACT(DOW FROM ts) AS dow FROM events',
      }))
      expect(result[0].dow).toBe(1)
    })

    it('should extract epoch', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EXTRACT(EPOCH FROM ts) AS e FROM events',
      }))
      expect(result[0].e).toBe(new Date('2024-07-15T14:30:45.123Z').getTime() / 1000)
    })

    it('should work with date-only input', async () => {
      const dates = [{ d: '2024-07-15' }]
      const result = await collect(executeSql({
        tables: { dates },
        query: 'SELECT EXTRACT(MONTH FROM d) AS m FROM dates',
      }))
      expect(result[0].m).toBe(7)
    })

    it('should return null for null input', async () => {
      const data = [{ ts: NULL }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT EXTRACT(YEAR FROM ts) AS y FROM data',
      }))
      expect(result[0].y).toBe(null)
    })

    it('should work in expressions', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EXTRACT(YEAR FROM ts) * 100 + EXTRACT(MONTH FROM ts) AS ym FROM events',
      }))
      expect(result[0].ym).toBe(202407)
    })

    it('should work in WHERE clause', async () => {
      const logs = [
        { ts: '2024-01-15T00:00:00.000Z', val: 1 },
        { ts: '2024-07-15T00:00:00.000Z', val: 2 },
        { ts: '2024-12-15T00:00:00.000Z', val: 3 },
      ]
      const result = await collect(executeSql({
        tables: { logs },
        query: 'SELECT val FROM logs WHERE EXTRACT(MONTH FROM ts) = 7',
      }))
      expect(result).toEqual([{ val: 2 }])
    })

    it('should accept lowercase field names', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT extract(dow FROM ts) AS m FROM events',
      }))
      expect(result[0].m).toBe(1)
    })
  })

  describe('DATE_PART', () => {
    const events = [
      { ts: '2024-07-15T14:30:45.123Z' },
    ]

    it('should extract year', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_PART(\'year\', ts) AS y FROM events',
      }))
      expect(result[0].y).toBe(2024)
    })

    it('should extract month', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_PART(\'month\', ts) AS m FROM events',
      }))
      expect(result[0].m).toBe(7)
    })

    it('should extract dow', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_PART(\'dow\', ts) AS dow FROM events',
      }))
      expect(result[0].dow).toBe(1)
    })

    it('should return null for null input', async () => {
      const data = [{ ts: NULL }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_PART(\'year\', ts) AS y FROM data',
      }))
      expect(result[0].y).toBe(null)
    })

    it('should throw for wrong argument count', () => {
      expect(() => executeSql({
        tables: { events },
        query: 'SELECT DATE_PART(\'year\') AS y FROM events',
      })).toThrow()
    })
  })

  describe('EPOCH', () => {
    const events = [
      { ts: '2024-07-15T14:30:45.123Z' },
    ]

    it('should return seconds since unix epoch from a string timestamp', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT EPOCH(ts) AS e FROM events',
      }))
      expect(result[0].e).toBe(new Date('2024-07-15T14:30:45.123Z').getTime() / 1000)
    })

    it('should work with Date objects', async () => {
      const data = [{ ts: new Date('2024-01-01T00:00:00Z') }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT EPOCH(ts) AS e FROM data',
      }))
      expect(result[0].e).toBe(1704067200)
    })

    it('should return null for null input', async () => {
      const data = [{ ts: NULL }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT EPOCH(ts) AS e FROM data',
      }))
      expect(result[0].e).toBe(null)
    })

    it('should throw for wrong argument count', () => {
      expect(() => executeSql({
        tables: { events },
        query: 'SELECT EPOCH() AS e FROM events',
      })).toThrow('EPOCH(date) function requires 1 argument, got 0')
    })
  })

  describe('DATE_TRUNC', () => {
    const events = [
      { ts: '2024-07-15T14:30:45.123Z' },
    ]

    it('should truncate to year', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_TRUNC(\'year\', ts) AS t FROM events',
      }))
      expect(result[0].t).toBe('2024-01-01T00:00:00.000Z')
    })

    it('should truncate to month', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_TRUNC(\'month\', ts) AS t FROM events',
      }))
      expect(result[0].t).toBe('2024-07-01T00:00:00.000Z')
    })

    it('should truncate to day', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_TRUNC(\'day\', ts) AS t FROM events',
      }))
      expect(result[0].t).toBe('2024-07-15T00:00:00.000Z')
    })

    it('should truncate to hour', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_TRUNC(\'hour\', ts) AS t FROM events',
      }))
      expect(result[0].t).toBe('2024-07-15T14:00:00.000Z')
    })

    it('should truncate to minute', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_TRUNC(\'minute\', ts) AS t FROM events',
      }))
      expect(result[0].t).toBe('2024-07-15T14:30:00.000Z')
    })

    it('should truncate to second', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_TRUNC(\'second\', ts) AS t FROM events',
      }))
      expect(result[0].t).toBe('2024-07-15T14:30:45.000Z')
    })

    it('should return date string for date-only input', async () => {
      const dates = [{ d: '2024-07-15' }]
      const result = await collect(executeSql({
        tables: { dates },
        query: 'SELECT DATE_TRUNC(\'month\', d) AS t FROM dates',
      }))
      expect(result[0].t).toBe('2024-07-01')
    })

    it('should return null for null input', async () => {
      const data = [{ ts: NULL }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_TRUNC(\'month\', ts) AS t FROM data',
      }))
      expect(result[0].t).toBe(null)
    })

    it('should be case-insensitive for precision', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_TRUNC(\'MONTH\', ts) AS t FROM events',
      }))
      expect(result[0].t).toBe('2024-07-01T00:00:00.000Z')
    })

    it('should throw for wrong argument count', () => {
      expect(() => executeSql({
        tables: { events },
        query: 'SELECT DATE_TRUNC(\'month\') AS t FROM events',
      })).toThrow()
    })

    it('should work with GROUP BY', async () => {
      const logs = [
        { ts: '2024-01-10T08:00:00.000Z', val: 1 },
        { ts: '2024-01-20T12:00:00.000Z', val: 2 },
        { ts: '2024-02-05T09:00:00.000Z', val: 3 },
        { ts: '2024-02-15T15:00:00.000Z', val: 4 },
        { ts: '2024-03-01T10:00:00.000Z', val: 5 },
      ]
      const result = await collect(executeSql({
        tables: { logs },
        query: 'SELECT DATE_TRUNC(\'month\', ts) AS month, SUM(val) AS total FROM logs GROUP BY DATE_TRUNC(\'month\', ts) ORDER BY month',
      }))
      expect(result).toEqual([
        { month: '2024-01-01T00:00:00.000Z', total: 3 },
        { month: '2024-02-01T00:00:00.000Z', total: 7 },
        { month: '2024-03-01T00:00:00.000Z', total: 5 },
      ])
    })
  })

  describe('DATE_DIFF', () => {
    const events = [
      { a: '2024-01-15T00:00:00.000Z', b: '2024-07-20T00:00:00.000Z' },
    ]

    it('should compute year difference', async () => {
      const data = [{ a: '2020-01-15', b: '2024-07-20' }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_DIFF(\'year\', a, b) AS d FROM data',
      }))
      expect(result[0].d).toBe(4)
    })

    it('should compute month difference', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_DIFF(\'month\', a, b) AS d FROM events',
      }))
      expect(result[0].d).toBe(6)
    })

    it('should compute day difference', async () => {
      const data = [{ a: '2024-01-01', b: '2024-01-15' }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_DIFF(\'day\', a, b) AS d FROM data',
      }))
      expect(result[0].d).toBe(14)
    })

    it('should compute hour difference', async () => {
      const data = [{ a: '2024-01-01T00:00:00Z', b: '2024-01-01T05:30:00Z' }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_DIFF(\'hour\', a, b) AS d FROM data',
      }))
      expect(result[0].d).toBe(5)
    })

    it('should compute minute difference', async () => {
      const data = [{ a: '2024-01-01T00:00:00Z', b: '2024-01-01T00:45:00Z' }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_DIFF(\'minute\', a, b) AS d FROM data',
      }))
      expect(result[0].d).toBe(45)
    })

    it('should compute second difference', async () => {
      const data = [{ a: '2024-01-01T00:00:00Z', b: '2024-01-01T00:00:30Z' }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_DIFF(\'second\', a, b) AS d FROM data',
      }))
      expect(result[0].d).toBe(30)
    })

    it('should return negative for end before start', async () => {
      const data = [{ a: '2024-07-20', b: '2024-01-15' }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_DIFF(\'day\', a, b) AS d FROM data',
      }))
      expect(result[0].d).toBe(-187)
    })

    it('should be case-insensitive for unit', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATE_DIFF(\'MONTH\', a, b) AS d FROM events',
      }))
      expect(result[0].d).toBe(6)
    })

    it('should return null for null start', async () => {
      const data = [{ a: NULL, b: '2024-01-15' }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_DIFF(\'day\', a, b) AS d FROM data',
      }))
      expect(result[0].d).toBe(null)
    })

    it('should return null for null end', async () => {
      const data = [{ a: '2024-01-15', b: NULL }]
      const result = await collect(executeSql({
        tables: { data },
        query: 'SELECT DATE_DIFF(\'day\', a, b) AS d FROM data',
      }))
      expect(result[0].d).toBe(null)
    })

    it('should throw for wrong argument count', () => {
      expect(() => executeSql({
        tables: { events },
        query: 'SELECT DATE_DIFF(\'day\', a) AS d FROM events',
      })).toThrow('DATE_DIFF(unit, start, end) function requires 3 arguments, got 2')
    })

    it('should count unit boundaries crossed for every unit', async () => {
      const data = [{ a: '2021-01-03T23:59:59Z', b: '2021-01-04T00:00:00Z' }]
      const result = await collect(executeSql({
        tables: { data },
        query: `SELECT DATE_DIFF('second', a, b) AS s, DATE_DIFF('minute', a, b) AS mi,
          DATE_DIFF('hour', a, b) AS h, DATE_DIFF('day', a, b) AS d, DATE_DIFF('week', a, b) AS w,
          DATE_DIFF('day', b, a) AS neg FROM data`,
      }))
      expect(result).toEqual([{ s: 1, mi: 1, h: 1, d: 1, w: 1, neg: -1 }])
    })

    it('DATEDIFF should be an alias for DATE_DIFF', async () => {
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT DATEDIFF(\'month\', a, b) AS d FROM events',
      }))
      expect(result[0].d).toBe(6)
    })
  })

  describe('TIMESTAMP literals', () => {
    const dummy = [{ id: 1 }]

    it('should parse a TIMESTAMP literal with date and time', async () => {
      const result = await collect(executeSql({
        tables: { dummy },
        query: 'SELECT TIMESTAMP \'2027-01-01T00:00:00Z\' AS ts FROM dummy',
      }))
      expect(result[0].ts).toEqual(new Date('2027-01-01T00:00:00Z'))
    })

    it('should parse a TIMESTAMP literal with a date only', async () => {
      const result = await collect(executeSql({
        tables: { dummy },
        query: 'SELECT TIMESTAMP \'2024-06-15\' AS ts FROM dummy',
      }))
      expect(result[0].ts).toEqual(new Date('2024-06-15T00:00:00Z'))
    })

    it('should compare against a TIMESTAMP literal in WHERE', async () => {
      const events = [
        { name: 'a', ts: new Date('2026-01-01T00:00:00Z') },
        { name: 'b', ts: new Date('2028-01-01T00:00:00Z') },
      ]
      const result = await collect(executeSql({
        tables: { events },
        query: 'SELECT name FROM events WHERE ts >= TIMESTAMP \'2027-01-01T00:00:00Z\'',
      }))
      expect(result).toEqual([{ name: 'b' }])
    })

    it('should return null for an invalid TIMESTAMP literal', async () => {
      const result = await collect(executeSql({
        tables: { dummy },
        query: 'SELECT TIMESTAMP \'not a date\' AS ts FROM dummy',
      }))
      expect(result[0].ts).toBe(null)
    })
  })
})

it('uses UTC calendar boundaries for weeks and quarters', async () => {
  const tables = { t: [{ ts: new Date('2021-01-01T23:15:00Z') }] }
  const query = `SELECT DATE_TRUNC('week', ts) AS monday, DATE_TRUNC('quarter', ts) AS qstart,
    EXTRACT(week FROM ts) AS w, EXTRACT(isoyear FROM ts) AS y, DATE_PART('quarter', ts) AS q,
    DATE_DIFF('week', '2021-01-03', '2021-01-04') AS weeks,
    DATEDIFF('quarter', ts, '2020-12-31') AS quarters,
    '2020-12-30' + INTERVAL 1 WEEK AS later, '2021-01-01' - INTERVAL 1 QUARTER AS earlier FROM t`
  expect(await collect(executeSql({ tables, query }))).toEqual([{
    monday: new Date('2020-12-28'), qstart: new Date('2021-01-01'), w: 53, y: 2020, q: 1,
    weeks: 1, quarters: -1, later: '2021-01-06', earlier: '2020-10-01',
  }])
})

for (const func of ['DATE_TRUNC', 'DATE_PART', 'DATE_DIFF', 'DATEDIFF']) {
  it(`rejects unsupported units in ${func}`, async () => {
    const tables = { t: [{ unit: 'bogus' }] }
    const dates = func.endsWith('DIFF') ? '\'2026-01-01\', \'2026-01-02\'' : '\'2026-01-01\''
    const message = `Unsupported date unit 'bogus' for ${func}`
    expect(() => executeSql({ tables, query: `SELECT ${func}('bogus', ${dates}) FROM t WHERE FALSE` })).toThrow(message)
    await expect(collect(executeSql({ tables, query: `SELECT ${func}(unit, ${dates}) FROM t` }))).rejects.toThrow(message)
    const query = `SELECT ${func}(unit, ${dates}) FROM t`
    await expect(collect(executeSql({ tables: { t: [{ unit: ['week'] }] }, query }))).rejects.toThrow(`Date unit for ${func} must be a string, got array`)
  })
}

it('reads timestamps without a zone as UTC', async () => {
  const tables = { t: [{ a: '2021-01-03T23:59:59', b: '2021-01-04 00:00:00' }] }
  const query = `SELECT DATE_DIFF('week', a, b) AS w, DATE_DIFF('day', a, b) AS d,
    EXTRACT(hour FROM a) AS h, CAST(b AS TIMESTAMP) AS ts FROM t`
  expect(await collect(executeSql({ tables, query }))).toEqual([
    { w: 1, d: 1, h: 23, ts: new Date('2021-01-04T00:00:00Z') },
  ])
})

it('treats sub-second DATE_TRUNC units as the identity', async () => {
  const tables = { t: [{ ts: new Date('2021-01-01T23:15:01.234Z') }] }
  const query = 'SELECT DATE_TRUNC(\'millisecond\', ts) AS ms, DATE_TRUNC(\'microsecond\', ts) AS us FROM t'
  expect(await collect(executeSql({ tables, query }))).toEqual([
    { ms: new Date('2021-01-01T23:15:01.234Z'), us: new Date('2021-01-01T23:15:01.234Z') },
  ])
})

it('returns null when DATE_TRUNC falls below the Date range', async () => {
  const tables = { t: [{ d: new Date(-8640000000000000) }] }
  const query = 'SELECT DATE_TRUNC(\'week\', d) AS monday FROM t'
  expect(await collect(executeSql({ tables, query }))).toEqual([{ monday: null }])
})

it('extracts ISO weeks at both limits of the Date range', async () => {
  const tables = { t: [{ d: new Date(-8640000000000000) }, { d: new Date(8640000000000000) }] }
  const query = 'SELECT EXTRACT(week FROM d) AS week, EXTRACT(isoyear FROM d) AS year FROM t'
  expect(await collect(executeSql({ tables, query }))).toEqual([
    { week: 16, year: -271821 }, { week: 37, year: 275760 },
  ])
})
