export const KEYWORDS = new Set([
  'WITH', 'SELECT', 'FROM', 'WHERE', 'AND', 'OR', 'NOT', 'IS', 'GROUP', 'BY',
  'HAVING', 'ORDER', 'ASC', 'DESC', 'NULLS', 'LIMIT', 'OFFSET', 'AS', 'ALL',
  'DISTINCT', 'TRUE', 'FALSE', 'NULL', 'LIKE', 'ILIKE', 'IN', 'EXISTS', 'BETWEEN',
  'CASE', 'WHEN', 'THEN', 'ELSE', 'END', 'JOIN', 'INNER', 'LEFT', 'RIGHT',
  'FULL', 'OUTER', 'CROSS', 'POSITIONAL', 'LATERAL', 'VIEW', 'ON', 'USING', 'INTERVAL', 'DAY', 'MONTH', 'YEAR',
  'HOUR', 'MINUTE', 'SECOND', 'FILTER', 'WITHIN',
  'UNION', 'INTERSECT', 'EXCEPT',
])

// Reserved keywords that cannot be used as identifiers in expressions.
// Non-reserved keywords (e.g. DAY, MONTH, FILTER, ASC) can be used as column alias references.
export const RESERVED_KEYWORDS = new Set([
  'SELECT', 'FROM', 'WHERE', 'WITH',
  'AND', 'OR', 'NOT', 'IS', 'LIKE', 'ILIKE', 'IN', 'BETWEEN',
  'TRUE', 'FALSE', 'NULL',
  'EXISTS', 'CASE', 'WHEN', 'THEN', 'ELSE', 'END', 'INTERVAL',
  'GROUP', 'BY', 'HAVING', 'ORDER', 'LIMIT', 'OFFSET',
  'AS', 'ALL', 'DISTINCT',
  'JOIN', 'INNER', 'LEFT', 'RIGHT', 'FULL', 'OUTER', 'ON', 'USING',
  'UNION', 'INTERSECT', 'EXCEPT',
])

// Keywords that cannot be used as implicit aliases after a column
export const RESERVED_AFTER_COLUMN = new Set([
  'FROM', 'WHERE', 'GROUP', 'HAVING', 'ORDER', 'LIMIT', 'OFFSET',
  'UNION', 'INTERSECT', 'EXCEPT',
  'QUALIFY', 'WINDOW', 'FETCH', 'SIMILAR', 'REGEXP', 'RLIKE',
])

// Keywords that cannot be used as table aliases
export const RESERVED_AFTER_TABLE = new Set([
  'WHERE', 'GROUP', 'HAVING', 'ORDER', 'LIMIT', 'OFFSET', 'JOIN', 'INNER',
  'LEFT', 'RIGHT', 'FULL', 'CROSS', 'ON', 'USING', 'POSITIONAL', 'LATERAL',
  'UNION', 'INTERSECT', 'EXCEPT',
  'QUALIFY', 'WINDOW', 'FETCH', 'NATURAL',
])

// SQL from other dialects that the parser does not support, keyed by the word
// that starts it. Reported by name instead of as a generic unexpected token.
export const UNSUPPORTED_SYNTAX = new Map([
  ['QUALIFY', { name: 'QUALIFY', hint: 'Filter the window result in an outer query' }],
  ['WINDOW', { name: 'Named WINDOW', hint: 'Write the window inline in OVER (...)' }],
  ['FETCH', { name: 'FETCH FIRST', hint: 'Use LIMIT' }],
  ['NATURAL', { name: 'NATURAL JOIN', hint: 'Use JOIN ... USING (...)' }],
  ['SIMILAR', { name: 'SIMILAR TO', hint: 'Use REGEXP_LIKE(string, pattern)' }],
  ['REGEXP', { name: 'REGEXP operator', hint: 'Use REGEXP_LIKE(string, pattern)' }],
  ['RLIKE', { name: 'RLIKE operator', hint: 'Use REGEXP_LIKE(string, pattern)' }],
  ['ROLLUP', { name: 'GROUP BY ROLLUP', hint: 'Use UNION ALL of separate GROUP BY queries' }],
  ['CUBE', { name: 'GROUP BY CUBE', hint: 'Use UNION ALL of separate GROUP BY queries' }],
  ['ANY', { name: 'ANY (...)', hint: 'Use IN (...)' }],
  ['SOME', { name: 'SOME (...)', hint: 'Use IN (...)' }],
])

// Statements other than SELECT, reported when they start the query.
export const UNSUPPORTED_STATEMENTS = new Set([
  'DESCRIBE', 'DESC', 'EXPLAIN', 'INSERT', 'UPDATE', 'DELETE', 'CREATE',
  'DROP', 'ALTER', 'PRAGMA', 'SET', 'COPY', 'ATTACH',
])
