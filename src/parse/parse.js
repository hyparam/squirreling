import { derivedAlias } from '../expression/alias.js'
import { expectNoAggregate, findAggregate } from '../validation/aggregates.js'
import { isKnownFunction, isTableFunction, validateFunctionArgs } from '../validation/functions.js'
import { RESERVED_AFTER_COLUMN, RESERVED_AFTER_TABLE, UNSUPPORTED_SYNTAX } from '../validation/keywords.js'
import { ParseError, UnsupportedSyntaxError } from '../validation/parseErrors.js'
import { parseExpression } from './expression.js'
import { parseJoins } from './joins.js'
import { consume, current, expect, match, parseError, peekToken, unsupportedSyntaxError, wordOf } from './state.js'
import { tokenizeSql } from './tokenize.js'

/**
 * @import { CTEDefinition, ExprNode, FromFunction, FromSubquery, FromTable, OrderByItem, ParseSqlOptions, ParserState, SelectColumn, SelectStatement, SetOperationStatement, SetOperator, Statement } from '../types.js'
 * @typedef {{ query: Statement, parenthesized: true } | { query: SelectStatement | SetOperationStatement, parenthesized: false }} SetOperand
 */

// Keywords that may legitimately follow the SELECT column list in place of FROM.
// Anything else is a hint that the user forgot the FROM keyword.
const CONTINUATION_KEYWORDS = new Set([
  'WHERE', 'GROUP', 'HAVING', 'ORDER', 'LIMIT', 'OFFSET',
  'UNION', 'INTERSECT', 'EXCEPT',
])

/**
 * @param {ParseSqlOptions} options
 * @returns {Statement}
 */
export function parseSql({ query, functions }) {
  const tokens = tokenizeSql(query)
  /** @type {ParserState} */
  const state = { tokens, pos: 0, lastPos: 0, functions }

  // Parse optional WITH clause
  const stmt = parseStatement(state)

  const tok = current(state)
  if (tok.type !== 'eof') {
    if (tok.type !== 'semicolon' && state.tokens[state.pos - 1]?.type === 'semicolon') {
      throw new ParseError({
        message: `Only one statement is supported per query, found another at position ${tok.positionStart}`,
        ...tok,
      })
    }
    throw parseError(state, 'end of query')
  }

  return stmt
}

/**
 * Parses a WITH clause containing one or more CTEs, or a SELECT with optional set operations.
 *
 * @param {ParserState} state
 * @returns {Statement}
 */
export function parseStatement(state) {
  const positionStart = state.lastPos
  const showTok = current(state)
  if (showTok.type === 'identifier' && showTok.value.toUpperCase() === 'SHOW') {
    consume(state)
    const tok = current(state)
    if (tok.type !== 'identifier' || tok.value.toUpperCase() !== 'TABLES') {
      throw parseError(state, 'TABLES')
    }
    consume(state)
    match(state, 'semicolon')
    return { type: 'show tables', positionStart: showTok.positionStart, positionEnd: state.lastPos }
  }
  if (match(state, 'keyword', 'WITH')) {
    const recursiveTok = current(state)
    if (recursiveTok.type === 'identifier' && recursiveTok.value.toUpperCase() === 'RECURSIVE') {
      throw new ParseError({
        message: `WITH RECURSIVE is not supported at position ${recursiveTok.positionStart}`,
        ...recursiveTok,
      })
    }

    /** @type {CTEDefinition[]} */
    const ctes = []
    /** @type {Set<string>} */
    const seenNames = new Set()

    while (true) {
      // Parse CTE name
      const nameTok = expect(state, 'identifier')
      const name = nameTok.value
      const nameLower = name.toLowerCase()

      // Check for duplicate CTE names
      if (seenNames.has(nameLower)) {
        throw new ParseError({
          message: `CTE "${name}" is defined more than once at position ${positionStart}`,
          ...nameTok,
        })
      }
      seenNames.add(nameLower)

      // Expect AS statement
      expect(state, 'keyword', 'AS')
      expect(state, 'paren', '(')

      // Parse the CTE's SELECT statement
      const query = parseStatement(state)

      expect(state, 'paren', ')')

      ctes.push({ name, query, positionStart: nameTok.positionStart, positionEnd: state.lastPos })

      // Check for comma (more CTEs) or end of WITH clause
      if (!match(state, 'comma')) break
    }

    const query = parseSetOperations(state)

    return { type: 'with', ctes, query, positionStart, positionEnd: state.lastPos }
  } else {
    return parseSetOperations(state)
  }
}

/**
 * Checks for and parses UNION/INTERSECT/EXCEPT set operations after a SELECT.
 * Handles chaining (e.g., SELECT ... UNION SELECT ... EXCEPT SELECT ...).
 * ORDER BY and LIMIT/OFFSET on the last segment apply to the entire compound result.
 *
 * @param {ParserState} state
 * @returns {Statement}
 */
function parseSetOperations(state) {
  let { query: left, parenthesized } = parseIntersectOperations(state)

  while (true) {
    /** @type {SetOperator | undefined} */
    let operator
    if (match(state, 'keyword', 'UNION')) {
      operator = 'UNION'
    } else if (match(state, 'keyword', 'EXCEPT')) {
      operator = 'EXCEPT'
    }
    if (!operator) break

    const all = !!match(state, 'keyword', 'ALL')
    left = setOperation(state, operator, all, left, parseIntersectOperations(state))
    parenthesized = false
  }

  const columns = leftmostColumns(left)
  const hasAggregate = left.type !== 'select' || left.groupBy.length > 0 || left.columns.some(col =>
    col.type === 'derived' && findAggregate(col.expr)
  )
  const orderBy = parseOrderBy(state, columns, parenthesized || hasAggregate, left.positionStart)
  const { limit, offset } = parseLimitOffset(state)
  const unsupported = unsupportedSyntaxError(state, true)
  if (unsupported) throw unsupported
  match(state, 'semicolon')
  if (parenthesized) {
    if (!orderBy.length && limit === undefined && offset === undefined) return left
    const names = columns.map(col => col.type === 'derived' ? col.alias ?? derivedAlias(col.expr) : undefined)
    const positional = !columns.some(col => col.type === 'star') && new Set(names).size < names.length
    // Outer clauses must not replace ordering or limits inside the parentheses.
    return {
      type: 'select', distinct: false,
      ...positional ? { positional: true } : {},
      // A star already describes the subquery's complete output. Repeating
      // inner stars here would expand the same output multiple times.
      columns: columns.some(col => col.type === 'star')
        ? [{ type: 'star', positionStart: left.positionStart, positionEnd: left.positionEnd }]
        : columns.map(col => col.type === 'star' ? col : {
          ...col,
          expr: { type: 'identifier', name: col.alias ?? derivedAlias(col.expr), positionStart: col.positionStart, positionEnd: col.positionEnd },
        }),
      from: { type: 'subquery', query: left, positionStart: left.positionStart, positionEnd: left.positionEnd },
      joins: [], groupBy: [], orderBy, limit, offset,
      positionStart: left.positionStart, positionEnd: state.lastPos,
    }
  }
  if (left.type === 'select' || left.type === 'compound') {
    left.orderBy = orderBy
    left.limit = limit
    left.offset = offset
    left.positionEnd = state.lastPos
  }
  return left
}

/**
 * Parses a left-associative INTERSECT chain, which binds tighter than UNION/EXCEPT.
 *
 * @param {ParserState} state
 * @returns {SetOperand}
 */
function parseIntersectOperations(state) {
  let operand = parseSetOperand(state)

  while (match(state, 'keyword', 'INTERSECT')) {
    const all = !!match(state, 'keyword', 'ALL')
    operand = { query: setOperation(state, 'INTERSECT', all, operand.query, parseSetOperand(state)), parenthesized: false }
  }

  return operand
}

/**
 * Parses one set operation operand: a SELECT, or a parenthesized statement
 * that keeps its own ORDER BY and LIMIT.
 *
 * @param {ParserState} state
 * @returns {SetOperand}
 */
function parseSetOperand(state) {
  const tok = current(state)
  if (tok.type === 'paren' && tok.value === '(') {
    consume(state)
    const query = parseStatement(state)
    expect(state, 'paren', ')')
    return { query, parenthesized: true }
  }
  return { query: parseSelect(state), parenthesized: false }
}

/**
 * Builds a compound statement before parsing its trailing clauses.
 *
 * @param {ParserState} state
 * @param {SetOperator} operator
 * @param {boolean} all
 * @param {Statement} left
 * @param {SetOperand} operand
 * @returns {SetOperationStatement}
 */
function setOperation(state, operator, all, left, operand) {
  return {
    type: 'compound', operator, all, left, right: operand.query,
    orderBy: [],
    positionStart: left.positionStart,
    positionEnd: state.lastPos,
  }
}

/**
 * Columns of the first SELECT in a statement, which name a compound's output.
 *
 * @param {Statement} stmt
 * @returns {SelectColumn[]}
 */
function leftmostColumns(stmt) {
  if (stmt.type === 'compound') return leftmostColumns(stmt.left)
  if (stmt.type === 'with') return leftmostColumns(stmt.query)
  if (stmt.type === 'select') return stmt.columns
  return []
}

/**
 * Parses an optional ORDER BY list. Positional references resolve against
 * `columns`, to output names when `postAgg` is set.
 *
 * @param {ParserState} state
 * @param {SelectColumn[]} columns
 * @param {boolean} postAgg
 * @param {number} positionStart
 * @returns {OrderByItem[]}
 */
function parseOrderBy(state, columns, postAgg, positionStart) {
  /** @type {OrderByItem[]} */
  const orderBy = []
  if (match(state, 'keyword', 'ORDER')) {
    expect(state, 'keyword', 'BY')
    while (true) {
      const reference = parseExpression(state)
      const expr = resolvePositionalRef(reference, columns, 'ORDER BY', postAgg)
      if (!postAgg) {
        expectNoAggregate(expr, 'ORDER BY')
      }
      /** @type {'ASC' | 'DESC'} */
      let direction = 'ASC'
      if (match(state, 'keyword', 'ASC')) {
        direction = 'ASC'
      } else if (match(state, 'keyword', 'DESC')) {
        direction = 'DESC'
      }
      /** @type {'FIRST' | 'LAST' | undefined} */
      let nulls
      if (match(state, 'keyword', 'NULLS')) {
        const tok = consume(state)
        const upper = tok.value.toUpperCase()
        if (tok.type === 'identifier' && upper === 'FIRST') {
          nulls = 'FIRST'
        } else if (tok.type === 'identifier' && upper === 'LAST') {
          nulls = 'LAST'
        } else {
          throw parseError(state, 'FIRST or LAST after NULLS')
        }
      }
      orderBy.push({
        ...postAgg && reference.type === 'literal' && expr !== reference ? { columnIndex: Number(reference.value) - 1 } : {},
        expr,
        direction,
        nulls,
        positionStart,
        positionEnd: state.lastPos,

      })
      if (!match(state, 'comma')) break
    }
  }
  return orderBy
}

/**
 * Parses optional LIMIT and OFFSET clauses.
 *
 * @param {ParserState} state
 * @returns {{ limit?: number, offset?: number }}
 */
function parseLimitOffset(state) {
  /** @type {number | undefined} */
  let limit
  /** @type {number | undefined} */
  let offset
  if (match(state, 'keyword', 'LIMIT')) {
    const tok = consume(state)
    if (tok.type !== 'number' || typeof tok.numericValue !== 'number') {
      throw parseError(state, 'positive integer LIMIT')
    }
    if (!Number.isInteger(tok.numericValue) || tok.numericValue < 0) {
      throw parseError(state, 'positive integer LIMIT value')
    }
    limit = tok.numericValue
  }

  if (match(state, 'keyword', 'OFFSET')) {
    const tok = consume(state)
    if (tok.type !== 'number' || typeof tok.numericValue !== 'number') {
      throw parseError(state, 'positive integer OFFSET value')
    }
    if (!Number.isInteger(tok.numericValue) || tok.numericValue < 0) {
      throw parseError(state, 'positive integer OFFSET value')
    }
    offset = tok.numericValue
  }
  return { limit, offset }
}

/**
 * @param {ParserState} state
 * @returns {SelectStatement}
 */
function parseSelect(state) {
  const { positionStart } = current(state)
  /** @type {SelectColumn[]} */
  let columns
  let distinct = false

  // Support duckdb-style shorthand "FROM table"
  let hasFrom = true
  if (match(state, 'keyword', 'FROM')) {
    columns = [{ type: 'star', positionStart, positionEnd: positionStart }]
  } else {
    expect(state, 'keyword', 'SELECT')
    distinct = match(state, 'keyword', 'DISTINCT')
    columns = parseSelectList(state)
    hasFrom = !!match(state, 'keyword', 'FROM')
    // After the column list, if FROM is missing and the next token isn't a
    // valid continuation (clause keyword, set operator, terminator), the user
    // likely forgot a FROM keyword. Report that rather than letting parsing
    // throw a less-specific end-of-query error.
    if (!hasFrom) {
      const tok = current(state)
      const isContinuation = tok.type === 'eof' ||
        tok.type === 'semicolon' ||
        tok.type === 'paren' && tok.value === ')' ||
        tok.type === 'keyword' && CONTINUATION_KEYWORDS.has(tok.value)
      if (!isContinuation) {
        throw parseError(state, 'FROM', true)
      }
    }
  }

  // Check if it's a subquery, table function, or table name
  /** @type {FromTable | FromSubquery | FromFunction | undefined} */
  let from
  const fromTok = current(state)
  if (!hasFrom) {
    // No FROM clause: constant SELECT like "SELECT 1"
    from = undefined
  } else if (fromTok.type === 'paren' && fromTok.value === '(') {
    // Subquery: SELECT * FROM (SELECT ...) AS alias
    expect(state, 'paren', '(')
    const query = parseStatement(state)
    expect(state, 'paren', ')')
    const alias = parseTableAlias(state)
    from = {
      type: 'subquery',
      query,
      alias,
      positionStart: fromTok.positionStart,
      positionEnd: state.lastPos,
    }
  } else if (isTableFunctionStart(state)) {
    // Table function: SELECT * FROM UNNEST(expr) [AS alias[(col_alias)]]
    from = parseFromFunction(state)
  } else {
    // Simple table name: SELECT * FROM users
    expect(state, 'identifier')
    const alias = parseTableAlias(state)
    from = {
      type: 'table',
      table: fromTok.value,
      alias,
      positionStart: fromTok.positionStart,
      positionEnd: state.lastPos,
    }
  }

  // Parse JOIN clauses
  const joins = parseJoins(state)

  /** @type {ExprNode | undefined} */
  let where
  /** @type {ExprNode[]} */
  const groupBy = []
  /** @type {ExprNode | undefined} */
  let having
  if (match(state, 'keyword', 'WHERE')) {
    where = parseExpression(state)
    expectNoAggregate(where, 'WHERE')
  }

  if (match(state, 'keyword', 'GROUP')) {
    expect(state, 'keyword', 'BY')
    if (current(state).type === 'keyword' && current(state).value === 'ALL') {
      const tok = consume(state)
      groupBy.push(...expandGroupByAll(columns, tok.positionStart, tok.positionEnd))
    } else {
      while (true) {
        const tok = current(state)
        const word = wordOf(tok)
        if (word === 'GROUPING' && wordOf(peekToken(state, 1)) === 'SETS' && peekToken(state, 2).type === 'paren' && peekToken(state, 2).value === '(') {
          throw new UnsupportedSyntaxError({
            name: 'GROUPING SETS',
            hint: 'Use UNION ALL of separate GROUP BY queries',
            positionStart: tok.positionStart,
            positionEnd: peekToken(state, 1).positionEnd,
          })
        }
        if ((word === 'ROLLUP' || word === 'CUBE') && peekToken(state, 1).type === 'paren' && peekToken(state, 1).value === '(' && !isKnownFunction(word, state.functions)) {
          const syntax = UNSUPPORTED_SYNTAX.get(word)
          if (syntax) throw new UnsupportedSyntaxError({ ...syntax, ...tok })
        }
        const expr = resolvePositionalRef(parseExpression(state), columns, 'GROUP BY')
        expectNoAggregate(expr, 'GROUP BY')
        groupBy.push(expr)
        if (!match(state, 'comma')) break
      }
    }
  }

  if (match(state, 'keyword', 'HAVING')) {
    having = parseExpression(state)
  }

  return {
    type: 'select',
    distinct,
    columns,
    from,
    joins,
    where,
    groupBy,
    having,
    orderBy: [],
    positionStart,
    positionEnd: state.lastPos,
  }
}

/**
 * Expand GROUP BY ALL into every SELECT expression that contains no aggregate.
 *
 * @param {SelectColumn[]} columns
 * @param {number} positionStart
 * @param {number} positionEnd
 * @returns {ExprNode[]}
 */
function expandGroupByAll(columns, positionStart, positionEnd) {
  /** @type {ExprNode[]} */
  const groupBy = []
  for (const col of columns) {
    if (col.type === 'star') {
      throw new ParseError({
        message: `GROUP BY ALL does not support * at position ${positionStart}`,
        positionStart,
        positionEnd,
      })
    }
    if (!findAggregate(col.expr)) groupBy.push(col.expr)
  }
  return groupBy
}

/**
 * Resolves a positive integer literal in GROUP BY or ORDER BY as a positional
 * reference to the Nth SELECT column. Non-integer and non-literal expressions
 * pass through unchanged.
 *
 * In post-aggregation contexts (ORDER BY when the query aggregates), the
 * reference resolves to an identifier on the output column name, so it
 * matches columns produced by the aggregate projection. In pre-projection
 * contexts (GROUP BY, non-aggregated ORDER BY), the target column's full
 * expression is substituted, since the output name won't exist yet.
 *
 * @param {ExprNode} expr
 * @param {SelectColumn[]} columns
 * @param {string} clauseName
 * @param {boolean} [postAgg]
 * @returns {ExprNode}
 */
function resolvePositionalRef(expr, columns, clauseName, postAgg) {
  if (expr.type !== 'literal') return expr
  const n = expr.value
  if (typeof n !== 'number' || !Number.isInteger(n) || n <= 0) return expr
  if (n > columns.length) {
    throw new ParseError({
      message: `${clauseName} position ${n} is out of range (expected 1..${columns.length}) at position ${expr.positionStart}`,
      positionStart: expr.positionStart,
      positionEnd: expr.positionEnd,
    })
  }
  const col = columns[n - 1]
  if (col.type === 'star') {
    throw new ParseError({
      message: `${clauseName} position ${n} refers to * which is not supported at position ${expr.positionStart}`,
      positionStart: expr.positionStart,
      positionEnd: expr.positionEnd,
    })
  }
  if (postAgg) {
    return {
      type: 'identifier',
      name: col.alias ?? derivedAlias(col.expr),
      positionStart: expr.positionStart,
      positionEnd: expr.positionEnd,
    }
  }
  return col.expr
}

/**
 * @param {ParserState} state
 * @returns {SelectColumn[]}
 */
function parseSelectList(state) {
  /** @type {SelectColumn[]} */
  const cols = []

  while (true) {
    const { positionStart, type } = current(state)

    // Check for qualified asterisk (table.*)
    if (type === 'identifier') {
      const next = peekToken(state, 1)
      const nextNext = peekToken(state, 2)
      if (next.type === 'dot' && nextNext.type === 'operator' && nextNext.value === '*') {
        const table = consume(state).value
        consume(state) // consume dot
        consume(state) // consume asterisk
        cols.push({ type: 'star', table, positionStart, positionEnd: state.lastPos })
        if (!match(state, 'comma')) break
        continue
      }
    }

    // Check for unqualified asterisk (*)
    if (match(state, 'operator', '*')) {
      cols.push({ type: 'star', positionStart, positionEnd: state.lastPos })
      if (!match(state, 'comma')) break
      continue
    }

    // Parse derived column with optional alias
    const expr = parseExpression(state)
    const alias = parseAs(state)
    cols.push({ type: 'derived', expr, alias, positionStart, positionEnd: state.lastPos })

    if (!match(state, 'comma')) break
  }

  if (cols.length > 1) assignAggregateAliases(cols)
  return cols
}

/**
 * Assign unique output names to unaliased aggregates within one SELECT list.
 *
 * @param {SelectColumn[]} columns
 * @returns {void}
 */
function assignAggregateAliases(columns) {
  const reserved = new Set()
  const used = new Set()
  const aggregates = []
  for (const col of columns) {
    if (col.type === 'star') continue
    const name = col.alias ?? derivedAlias(col.expr)
    reserved.add(name)
    if (col.alias === undefined && findAggregate(col.expr)) aggregates.push({ col, name })
    else used.add(name)
  }
  for (const { col, name } of aggregates) {
    if (!used.has(name)) {
      used.add(name)
      continue
    }
    let suffix = 2
    while (reserved.has(name + '_' + suffix)) suffix++
    col.alias = name + '_' + suffix
    reserved.add(col.alias)
  }
}

/**
 * Peeks whether the current token starts a table-valued function call
 * like `UNNEST(...)`.
 *
 * @param {ParserState} state
 * @returns {boolean}
 */
export function isTableFunctionStart(state) {
  const tok = current(state)
  if (tok.type !== 'identifier') return false
  if (!isTableFunction(tok.value.toUpperCase())) return false
  const next = peekToken(state, 1)
  return next.type === 'paren' && next.value === '('
}

/**
 * Parses a table function source: UNNEST(args...) [AS alias[(col_alias)]]
 *
 * @param {ParserState} state
 * @returns {FromFunction}
 */
export function parseFromFunction(state) {
  const funcTok = consume(state)
  const funcName = funcTok.value.toUpperCase()
  const { positionStart } = funcTok

  expect(state, 'paren', '(')
  /** @type {ExprNode[]} */
  const args = []
  if (!match(state, 'paren', ')')) {
    while (true) {
      args.push(parseExpression(state))
      if (!match(state, 'comma')) break
    }
    expect(state, 'paren', ')')
  }

  validateFunctionArgs(funcName, args.length, positionStart, state.lastPos, state.functions)

  const alias = parseTableAlias(state)
  /** @type {string[]} */
  const columnAliases = []
  if (alias && match(state, 'paren', '(')) {
    const colStart = state.lastPos
    while (true) {
      const colTok = expect(state, 'identifier')
      columnAliases.push(colTok.value)
      if (!match(state, 'comma')) break
    }
    const maxCols = tableFunctionColumnCount(funcName)
    if (columnAliases.length > maxCols) {
      const colLabels = tableFunctionDefaultColumns(funcName).join(', ')
      throw new ParseError({
        message: maxCols === 1
          ? `${funcName} produces a single column; only one column alias is allowed`
          : `${funcName} produces at most ${maxCols} columns (${colLabels}); too many column aliases`,
        positionStart: colStart,
        positionEnd: state.lastPos,
      })
    }
    expect(state, 'paren', ')')
  }

  return {
    type: 'function',
    funcName,
    args,
    alias,
    columnAliases,
    positionStart,
    positionEnd: state.lastPos,
  }
}

/**
 * Default column names produced by a table-valued function.
 * @param {string} funcName
 * @returns {string[]}
 */
export function tableFunctionDefaultColumns(funcName) {
  if (funcName === 'JSON_EACH') return ['key', 'value']
  return [funcName.toLowerCase()]
}

/**
 * Maximum number of output columns a table-valued function can produce.
 * @param {string} funcName
 * @returns {number}
 */
export function tableFunctionColumnCount(funcName) {
  return tableFunctionDefaultColumns(funcName).length
}

/**
 * Parses an optional table alias (e.g., "FROM users u" or "FROM users AS u")
 * @param {ParserState} state
 * @returns {string | undefined}
 */
export function parseTableAlias(state) {
  // Check for explicit AS keyword
  if (match(state, 'keyword', 'AS')) {
    const aliasTok = expect(state, 'identifier')
    return aliasTok.value
  }
  // Check for implicit alias (identifier not in reserved list)
  const maybeAlias = current(state)
  if (maybeAlias.type === 'identifier' && !RESERVED_AFTER_TABLE.has(maybeAlias.value.toUpperCase())) {
    consume(state)
    return maybeAlias.value
  }
}

/**
 * @param {ParserState} state
 * @returns {string | undefined}
 */
function parseAs(state) {
  if (match(state, 'keyword', 'AS')) {
    // After AS, allow keywords as aliases (except reserved ones)
    const aliasTok = current(state)
    if (aliasTok.type === 'identifier') {
      consume(state)
      return aliasTok.value
    } else if (aliasTok.type === 'keyword' && !RESERVED_AFTER_COLUMN.has(aliasTok.value)) {
      consume(state)
      // Use original case for keywords used as aliases
      return aliasTok.originalValue ?? aliasTok.value
    } else {
      throw parseError(state, 'alias')
    }
  } else {
    // Implicit alias SELECT UPPER(name) name_upper
    const maybeAlias = current(state)
    if (maybeAlias.type === 'identifier' && !RESERVED_AFTER_COLUMN.has(maybeAlias.value.toUpperCase())) {
      consume(state)
      return maybeAlias.value
    }
  }
}
