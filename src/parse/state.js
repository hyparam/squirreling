import { UNSUPPORTED_STATEMENTS, UNSUPPORTED_SYNTAX } from '../validation/keywords.js'
import { SyntaxError, UnexpectedDotError, UnsupportedStatementError, UnsupportedSyntaxError } from '../validation/parseErrors.js'

/**
 * @import { ParserState, Token, TokenType } from '../types.js'
 * @import { ParseError } from '../validation/parseErrors.js'
 */

/**
 * @param {ParserState} state
 * @returns {Token}
 */
export function current(state) {
  return state.tokens[state.pos]
}

/**
 * @param {ParserState} state
 * @param {number} offset
 * @returns {Token}
 */
export function peekToken(state, offset) {
  const idx = state.pos + offset
  if (idx >= state.tokens.length) {
    return state.tokens[state.tokens.length - 1]
  }
  return state.tokens[idx]
}

/**
 * @param {ParserState} state
 * @returns {Token}
 */
export function consume(state) {
  const tok = current(state)
  state.lastPos = tok.positionEnd
  if (state.pos < state.tokens.length - 1) {
    state.pos++
  }
  return tok
}

/**
 * @param {ParserState} state
 * @param {TokenType} type
 * @param {string} [expected]
 * @returns {boolean}
 */
export function match(state, type, expected) {
  const tok = current(state)
  if (tok.type !== type) return false
  if (expected && tok.value !== expected) return false
  consume(state)
  return true
}

/**
 * @param {ParserState} state
 * @param {TokenType} type
 * @param {string} [expected]
 * @returns {Token}
 */
export function expect(state, type, expected) {
  const tok = current(state)
  if (tok.type !== type || expected && tok.value !== expected) {
    throw parseError(state, expected ?? type, expected === ')')
  }
  consume(state)
  return tok
}

/**
 * Helper function to create consistent parser error messages.
 * @param {ParserState} state
 * @param {string} expected - Description of what was expected
 * @param {boolean} [clauseBoundary]
 * @returns {ParseError}
 */
export function parseError(state, expected, clauseBoundary = false) {
  const tok = current(state)
  const prevToken = state.tokens[state.pos - 1]
  const after = prevToken?.originalValue ?? prevToken?.value
  if (tok.type === 'dot' && prevToken?.type === 'identifier') {
    const nextToken = state.tokens[state.pos + 1]
    if (nextToken && (nextToken.type === 'identifier' || nextToken.type === 'keyword')) {
      const dottedName = after + '.' + (nextToken.originalValue ?? nextToken.value)
      return new UnexpectedDotError({ dottedName, positionStart: prevToken.positionStart, positionEnd: nextToken.positionEnd })
    }
  }
  const unsupported = unsupportedSyntaxError(state, clauseBoundary)
  if (unsupported) return unsupported
  return new SyntaxError({ expected, after, ...tok })
}

/**
 * Names syntax from other dialects when the parser stops on it, instead of
 * reporting a generic unexpected token.
 * @param {ParserState} state
 * @param {boolean} clauseBoundary
 * @returns {ParseError | undefined}
 */
function unsupportedSyntaxError(state, clauseBoundary) {
  const tok = current(state)
  const word = wordOf(tok)
  if (word && state.pos === 0 && UNSUPPORTED_STATEMENTS.has(word)) {
    return new UnsupportedStatementError({ statement: word, ...tok })
  }
  if (!clauseBoundary) return
  const syntax = word && UNSUPPORTED_SYNTAX.get(word)
  if (syntax) {
    return new UnsupportedSyntaxError({ ...syntax, ...tok })
  }
  const prevToken = state.tokens[state.pos - 1]
  const prevWord = prevToken && wordOf(prevToken)
  const previousSyntax = prevWord && UNSUPPORTED_SYNTAX.get(prevWord)
  if (previousSyntax) return new UnsupportedSyntaxError({ ...previousSyntax, ...prevToken })
  if (word === 'SETS' && prevWord === 'GROUPING') {
    return new UnsupportedSyntaxError({
      name: 'GROUPING SETS',
      hint: 'Use UNION ALL of separate GROUP BY queries',
      positionStart: prevToken.positionStart,
      positionEnd: tok.positionEnd,
    })
  }
  // SELECT TOP n parses TOP as a column, then stops on n
  const selectTok = state.tokens[state.pos - 2]
  if (prevWord === 'TOP' && selectTok?.type === 'keyword' && (selectTok.value === 'SELECT' || selectTok.value === 'DISTINCT')) {
    return new UnsupportedSyntaxError({ name: 'SELECT TOP', hint: 'Use LIMIT', ...prevToken })
  }
}

/**
 * @param {Token} tok
 * @returns {string | undefined}
 */
export function wordOf(tok) {
  // Quotes and escaped quotes make the source span longer than the decoded name.
  if (tok.type === 'identifier' && tok.positionEnd - tok.positionStart !== tok.value.length) return
  if (tok.type === 'identifier' || tok.type === 'keyword') return tok.value.toUpperCase()
}
