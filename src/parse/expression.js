import { isBinaryOp } from '../validation/functions.js'
import { RESERVED_KEYWORDS } from '../validation/keywords.js'
import { SyntaxError } from '../validation/parseErrors.js'
import { parsePrimary } from './primary.js'
import { parseStatement } from './parse.js'
import { consume, current, expect, match, peekToken, wordOf } from './state.js'

/**
 * @import { ExprNode, FunctionNode, ParserState, Token, UnaryNode } from '../types.js'
 */

// Precedence (lowest to highest):
// OR, AND, NOT, Comparison, Concat, Additive, Multiplicative, Primary

/**
 * @param {ParserState} state
 * @returns {ExprNode}
 */
export function parseExpression(state) {
  let left = parseAnd(state)
  while (match(state, 'keyword', 'OR')) {
    const right = parseAnd(state)
    left = {
      type: 'binary',
      op: 'OR',
      left,
      right,
      positionStart: left.positionStart,
      positionEnd: right.positionEnd,
    }
  }
  return left
}

/**
 * @param {ParserState} state
 * @returns {ExprNode}
 */
function parseAnd(state) {
  let left = parseNot(state)
  while (match(state, 'keyword', 'AND')) {
    const right = parseNot(state)
    left = {
      type: 'binary',
      op: 'AND',
      left,
      right,
      positionStart: left.positionStart,
      positionEnd: right.positionEnd,
    }
  }
  return left
}

/**
 * @param {ParserState} state
 * @returns {ExprNode}
 */
function parseNot(state) {
  const tok = current(state)
  if (match(state, 'keyword', 'NOT')) {
    const { positionStart } = tok
    // Check for NOT EXISTS
    if (match(state, 'keyword', 'EXISTS')) {
      expect(state, 'paren', '(')
      const subquery = parseStatement(state)
      expect(state, 'paren', ')')
      return {
        type: 'not exists',
        subquery,
        positionStart,
        positionEnd: state.lastPos,
      }
    }
    const argument = parseNot(state)
    return {
      type: 'unary',
      op: 'NOT',
      argument,
      positionStart,
      positionEnd: argument.positionEnd,
    }
  }
  return parseComparison(state)
}

/**
 * @param {ParserState} state
 * @returns {ExprNode}
 */
function parseComparison(state) {
  const left = parseConcat(state)
  const { positionStart } = left

  // IS [NOT] NULL/TRUE/FALSE
  if (match(state, 'keyword', 'IS')) {
    const not = match(state, 'keyword', 'NOT')
    const target = current(state)
    if (target.type !== 'keyword' || !['NULL', 'TRUE', 'FALSE'].includes(target.value)) {
      throw new SyntaxError({ expected: 'NULL, TRUE, or FALSE', after: not ? 'NOT' : 'IS', ...target })
    }
    consume(state)
    /** @type {UnaryNode['op']} */
    const op = target.value === 'TRUE' ? not ? 'IS NOT TRUE' : 'IS TRUE'
      : target.value === 'FALSE' ? not ? 'IS NOT FALSE' : 'IS FALSE'
        : not ? 'IS NOT NULL' : 'IS NULL'
    return {
      type: 'unary',
      op,
      argument: left,
      positionStart,
      positionEnd: state.lastPos,
    }
  }

  // Binary operators
  if (match(state, 'keyword', 'NOT')) {
    // NOT LIKE / NOT ILIKE
    const notLike = matchLike(state)
    if (notLike) {
      const right = parseConcat(state)
      return {
        type: 'unary',
        op: 'NOT',
        argument: {
          type: 'binary',
          op: notLike,
          left,
          right,
          positionStart,
          positionEnd: right.positionEnd,
        },
        positionStart,
        positionEnd: right.positionEnd,
      }
    }

    // NOT REGEXP / NOT RLIKE
    if (matchRegexp(state)) {
      const node = parseRegexp(state, left)
      return {
        type: 'unary',
        op: 'NOT',
        argument: node,
        positionStart,
        positionEnd: node.positionEnd,
      }
    }

    // NOT BETWEEN - convert to range comparison
    if (match(state, 'keyword', 'BETWEEN')) {
      const lower = parseConcat(state)
      expect(state, 'keyword', 'AND')
      const upper = parseConcat(state)
      // NOT BETWEEN -> expr < lower OR expr > upper
      return {
        type: 'binary',
        op: 'OR',
        left: { type: 'binary', op: '<', left, right: lower, positionStart, positionEnd: lower.positionEnd },
        right: { type: 'binary', op: '>', left, right: upper, positionStart, positionEnd: upper.positionEnd },
        positionStart,
        positionEnd: upper.positionEnd,
      }
    }

    // NOT IN
    if (match(state, 'keyword', 'IN')) {
      const node = parseIn(state, left)
      return {
        type: 'unary',
        op: 'NOT',
        argument: node,
        positionStart,
        positionEnd: node.positionEnd,
      }
    }

    const found = current(state)
    throw new SyntaxError({
      expected: 'LIKE, ILIKE, SIMILAR TO, REGEXP, BETWEEN, or IN',
      after: 'NOT',
      ...found,
    })
  }

  // LIKE / ILIKE
  const like = matchLike(state)
  if (like) {
    const right = parseConcat(state)
    return {
      type: 'binary',
      op: like,
      left,
      right,
      positionStart,
      positionEnd: right.positionEnd,
    }
  }

  // REGEXP / RLIKE
  if (matchRegexp(state)) {
    return parseRegexp(state, left)
  }

  // BETWEEN - convert to range comparison
  if (match(state, 'keyword', 'BETWEEN')) {
    const lower = parseConcat(state)
    expect(state, 'keyword', 'AND')
    const upper = parseConcat(state)
    // BETWEEN -> expr >= lower AND expr <= upper
    return {
      type: 'binary',
      op: 'AND',
      left: { type: 'binary', op: '>=', left, right: lower, positionStart, positionEnd: lower.positionEnd },
      right: { type: 'binary', op: '<=', left, right: upper, positionStart, positionEnd: upper.positionEnd },
      positionStart,
      positionEnd: upper.positionEnd,
    }
  }

  // IN
  if (match(state, 'keyword', 'IN')) {
    return parseIn(state, left)
  }

  const opTok = current(state)
  if (opTok.type === 'operator' && isBinaryOp(opTok.value)) {
    consume(state)
    const right = parseConcat(state)
    return {
      type: 'binary',
      op: opTok.value,
      left,
      right,
      positionStart,
      positionEnd: right.positionEnd,
    }
  }

  return left
}

/**
 * Consumes a REGEXP or RLIKE operator.
 *
 * @param {ParserState} state
 * @returns {boolean}
 */
function matchRegexp(state) {
  const word = wordOf(current(state))
  if (word !== 'REGEXP' && word !== 'RLIKE') return false
  // Without a pattern, REGEXP and RLIKE can be implicit select aliases.
  if (!startsPattern(peekToken(state, 1))) return false
  consume(state)
  return true
}

/**
 * Parses the pattern of `left REGEXP pattern` as REGEXP_LIKE(left, pattern).
 *
 * @param {ParserState} state
 * @param {ExprNode} left
 * @returns {FunctionNode}
 */
function parseRegexp(state, left) {
  const right = parseConcat(state)
  return {
    type: 'function',
    funcName: 'REGEXP_LIKE',
    args: [left, right],
    positionStart: left.positionStart,
    positionEnd: right.positionEnd,
  }
}

/**
 * @param {Token} token
 * @returns {boolean}
 */
function startsPattern({ type, value }) {
  if (type === 'keyword') {
    return !RESERVED_KEYWORDS.has(value) || ['TRUE', 'FALSE', 'NULL', 'CASE', 'EXISTS', 'INTERVAL', 'LEFT', 'RIGHT'].includes(value)
  }
  return type === 'identifier' || type === 'string' || type === 'number' ||
    type === 'paren' && value === '(' || type === 'bracket' && value === '[' || type === 'operator' && value === '-'
}

/**
 * @param {ParserState} state
 * @returns {ExprNode}
 */
export function parseConcat(state) {
  let left = parseAdditive(state)
  while (true) {
    const tok = current(state)
    if (tok.type === 'operator' && tok.value === '||') {
      consume(state)
      const right = parseAdditive(state)
      // Recursive left-associative binary operator
      left = {
        type: 'binary',
        op: '||',
        left,
        right,
        positionStart: left.positionStart,
        positionEnd: right.positionEnd,
      }
    } else {
      break
    }
  }
  return left
}

/**
 * @param {ParserState} state
 * @returns {ExprNode}
 */
function parseAdditive(state) {
  let left = parseMultiplicative(state)
  while (true) {
    const tok = current(state)
    if (tok.type === 'operator' && (tok.value === '+' || tok.value === '-')) {
      consume(state)
      const right = parseMultiplicative(state)
      // Recursive left-associative binary operator
      left = {
        type: 'binary',
        op: tok.value,
        left,
        right,
        positionStart: left.positionStart,
        positionEnd: right.positionEnd,
      }
    } else {
      break
    }
  }
  return left
}

/**
 * @param {ParserState} state
 * @returns {ExprNode}
 */
function parseMultiplicative(state) {
  let left = parseJsonAccess(state)
  while (true) {
    const tok = current(state)
    if (tok.type === 'operator' && (tok.value === '*' || tok.value === '/' || tok.value === '%')) {
      consume(state)
      const right = parseJsonAccess(state)
      // Recursively build left-associative tree for multiplicative operators
      left = {
        type: 'binary',
        op: tok.value,
        left,
        right,
        positionStart: left.positionStart,
        positionEnd: right.positionEnd,
      }
    } else {
      break
    }
  }
  return left
}

/**
 * Parses JSON access operators -> and ->>, which bind tighter than arithmetic.
 *
 * @param {ParserState} state
 * @returns {ExprNode}
 */
function parseJsonAccess(state) {
  let left = parsePrimary(state)
  while (true) {
    const tok = current(state)
    if (tok.type === 'operator' && (tok.value === '->' || tok.value === '->>')) {
      consume(state)
      const right = parsePrimary(state)
      left = {
        type: 'binary',
        op: tok.value,
        left,
        right,
        positionStart: left.positionStart,
        positionEnd: right.positionEnd,
      }
    } else {
      break
    }
  }
  return left
}

/**
 * Parses an IN expression (subquery or value list).
 *
 * @param {ParserState} state
 * @param {ExprNode} left
 * @returns {ExprNode}
 */
function parseIn(state, left) {
  expect(state, 'paren', '(')
  // Subquery
  const next = current(state)
  if (next.type === 'keyword' && next.value === 'SELECT') {
    const subquery = parseStatement(state)
    expect(state, 'paren', ')')
    return {
      type: 'in',
      expr: left,
      subquery,
      positionStart: left.positionStart,
      positionEnd: state.lastPos,
    }
  }
  // Value list
  /** @type {ExprNode[]} */
  const values = []
  while (true) {
    values.push(parseExpression(state))
    if (!match(state, 'comma')) break
  }
  expect(state, 'paren', ')')
  return {
    type: 'in valuelist',
    expr: left,
    values,
    positionStart: left.positionStart,
    positionEnd: state.lastPos,
  }
}

/**
 * Consumes a pattern comparison operator.
 *
 * @param {ParserState} state
 * @returns {'LIKE' | 'ILIKE' | 'SIMILAR TO' | undefined}
 */
function matchLike(state) {
  if (wordOf(current(state)) === 'SIMILAR' && wordOf(peekToken(state, 1)) === 'TO') {
    consume(state)
    consume(state)
    return 'SIMILAR TO'
  }
  if (match(state, 'keyword', 'LIKE')) return 'LIKE'
  if (match(state, 'keyword', 'ILIKE')) return 'ILIKE'
}
