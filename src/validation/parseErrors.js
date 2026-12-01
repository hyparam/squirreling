import { FUNCTION_SIGNATURES } from './functions.js'
import { UNSUPPORTED_SYNTAX } from './keywords.js'

/** Well-known window functions that are not supported */
const WINDOW_FUNCTIONS = new Set([
  'DENSE_RANK', 'NTILE',
  'FIRST_VALUE', 'LAST_VALUE', 'NTH_VALUE',
  'CUME_DIST', 'PERCENT_RANK',
])

/**
 * Structured parse error with position range.
 */
export class ParseError extends Error {
  /**
   * @param {Object} options
   * @param {string} options.message - Human-readable error message
   * @param {number} options.positionStart
   * @param {number} options.positionEnd
   */
  constructor({ message, positionStart, positionEnd }) {
    super(message)
    this.name = this.constructor.name
    this.positionStart = positionStart
    this.positionEnd = positionEnd
  }
}

/**
 * General syntax error for unexpected tokens.
 */
export class SyntaxError extends ParseError {
  /**
   * @param {Object} options
   * @param {string} options.expected - Description of what was expected
   * @param {string} options.value - What was actually found
   * @param {number} options.positionStart
   * @param {number} options.positionEnd
   * @param {string} [options.after] - What token came before (for context)
   */
  constructor({ expected, value, positionStart, positionEnd, after }) {
    const afterStr = after ? ` after "${after}"` : ''
    const valueStr = value ? `"${value}"` : 'end of query'
    super({ message: `Expected ${expected}${afterStr} but found ${valueStr} at position ${positionStart}`, positionStart, positionEnd })
  }
}

/**
 * Error when a dot appears after an identifier, suggesting the user meant a dotted name.
 */
export class UnexpectedDotError extends ParseError {
  /**
   * @param {Object} options
   * @param {string} options.dottedName - The combined dotted name (e.g., "dataset.parquet")
   * @param {number} options.positionStart
   * @param {number} options.positionEnd
   */
  constructor({ dottedName, positionStart, positionEnd }) {
    super({ message: `Unexpected "." in "${dottedName}". If this is an identifier, use double quotes: "${dottedName}"`, positionStart, positionEnd })
  }
}

/**
 * Error for invalid literals (numbers, intervals, etc).
 */
export class InvalidLiteralError extends ParseError {
  /**
   * @param {Object} options
   * @param {string} options.expected - Type of invalid literal (e.g., 'number', 'interval value', 'interval unit')
   * @param {string} options.value - The invalid value
   * @param {number} options.positionStart
   * @param {number} options.positionEnd
   * @param {string} [options.validValues] - List of valid values (for enums like interval units)
   * @param {string} [options.after] - What token came before (for context)
   */
  constructor({ expected, value, positionStart, positionEnd, validValues, after }) {
    const suffix = validValues ? `. Valid values: ${validValues}` : ''
    const afterStr = after ? ` after "${after}"` : ''
    super({ message: `Invalid ${expected} ${value}${afterStr} at position ${positionStart}${suffix}`, positionStart, positionEnd })
  }
}

/**
 * Error for unexpected characters during tokenization.
 */
export class UnexpectedCharError extends ParseError {
  /**
   * @param {Object} options
   * @param {string} options.char - The unexpected character
   * @param {number} options.positionStart
   * @param {boolean} options.expectsSelect - Whether SELECT was expected (first token)
   */
  constructor({ char, positionStart, expectsSelect }) {
    const positionEnd = positionStart + 1
    if (expectsSelect) {
      super({ message: `Expected SELECT but found "${char}" at position ${positionStart}`, positionStart, positionEnd })
    } else {
      super({ message: `Unexpected character "${char}" at position ${positionStart}`, positionStart, positionEnd })
    }
  }
}

/**
 * Error for SQL syntax from other dialects that the parser recognizes but does not support.
 */
export class UnsupportedSyntaxError extends ParseError {
  /**
   * @param {Object} options
   * @param {string} options.name - The unsupported construct (e.g., 'QUALIFY')
   * @param {string} options.hint - What to write instead
   * @param {number} options.positionStart
   * @param {number} options.positionEnd
   */
  constructor({ name, hint, positionStart, positionEnd }) {
    super({ message: unsupportedMessage(name, positionStart, hint), positionStart, positionEnd })
  }
}

/**
 * Error for a statement other than SELECT or SHOW TABLES.
 */
export class UnsupportedStatementError extends ParseError {
  /**
   * @param {Object} options
   * @param {string} options.statement - The leading statement word (e.g., 'DESCRIBE')
   * @param {number} options.positionStart
   * @param {number} options.positionEnd
   */
  constructor({ statement, positionStart, positionEnd }) {
    super({
      message: `${statement} statements are not supported at position ${positionStart}. Only SELECT and SHOW TABLES queries can run`,
      positionStart,
      positionEnd,
    })
  }
}

/**
 * @param {string} name
 * @param {number} positionStart
 * @param {string} hint
 * @returns {string}
 */
function unsupportedMessage(name, positionStart, hint) {
  return `${name} is not supported at position ${positionStart}. ${hint}`
}

/**
 * Error for unknown/unsupported functions.
 */
export class UnknownFunctionError extends ParseError {
  /**
   * @param {Object} options
   * @param {string} options.funcName - The unknown function name
   * @param {number} options.positionStart
   * @param {number} options.positionEnd
   */
  constructor({ funcName, positionStart, positionEnd }) {
    const upper = funcName.toUpperCase()
    const syntax = UNSUPPORTED_SYNTAX.get(upper)
    let message
    if (syntax) {
      message = unsupportedMessage(syntax.name, positionStart, syntax.hint)
    } else if (WINDOW_FUNCTIONS.has(upper)) {
      message = `Window function "${funcName}" is not supported at position ${positionStart}`
    } else {
      const suggestions = suggestFunctions(funcName)
      message = `Unknown function "${funcName}" at position ${positionStart}.`
      if (suggestions.length) {
        message += ` Did you mean ${suggestions.join(', ')}?`
      }
    }
    super({ message, positionStart, positionEnd })
  }
}

/**
 * Suggests similar function names for an unknown function.
 * Combines prefix matches and edit distance into a single ranked list.
 *
 * @param {string} name - The unknown function name (uppercase)
 * @returns {string[]} Up to 4 suggested function names
 */
function suggestFunctions(name) {
  const upper = name.toUpperCase()
  const allNames = Object.keys(FUNCTION_SIGNATURES)

  // Find shared prefix (e.g. JSON_, ST_)
  const underscoreIdx = upper.indexOf('_')
  const prefix = underscoreIdx > 0 ? upper.slice(0, underscoreIdx + 1) : ''

  const maxDist = Math.max(3, Math.floor(upper.length / 2))
  const results = allNames
    .map(n => {
      const dist = editDistance(upper, n)
      const hasPrefix = prefix && n.startsWith(prefix)
      return { name: n, dist, hasPrefix }
    })
    .filter(s => s.dist <= maxDist || s.hasPrefix)
    .sort((a, b) => a.dist - b.dist)
  return results.slice(0, 4).map(s => s.name)
}

/**
 * Levenshtein edit distance between two strings.
 *
 * @param {string} a
 * @param {string} b
 * @returns {number}
 */
function editDistance(a, b) {
  const m = a.length
  const n = b.length
  const dp = Array.from({ length: m + 1 }, (_, i) => i)
  for (let j = 1; j <= n; j++) {
    let prev = dp[0]
    dp[0] = j
    for (let i = 1; i <= m; i++) {
      const tmp = dp[i]
      dp[i] = a[i - 1] === b[j - 1]
        ? prev
        : 1 + Math.min(prev, dp[i], dp[i - 1])
      prev = tmp
    }
  }
  return dp[m]
}
