import { stringify } from '../execute/utils.js'
import { ArgValueError, ExecutionError } from '../validation/executionErrors.js'
import { toDate } from './date.js'

/**
 * @import { CastNode, FunctionNode, SqlPrimitive, UnaryNode } from '../types.js'
 */

/**
 * Applies a scalar CAST without requiring a row evaluator.
 *
 * @param {CastNode} node
 * @param {SqlPrimitive} value
 * @param {number} [rowIndex]
 * @returns {SqlPrimitive}
 */
export function applyCast(node, value, rowIndex) {
  if (value == null) return null
  const { toType } = node
  if (toType === 'TEXT' || toType === 'STRING' || toType === 'VARCHAR') {
    return typeof value === 'object' ? stringify(value) : String(value)
  }
  if (typeof value === 'object' && !(value instanceof Date)) {
    if (node.tryCast) return null
    throw new ExecutionError({ message: `Cannot CAST object to ${toType}`, rowIndex, ...node })
  }
  if (toType === 'INTEGER' || toType === 'INT') {
    const number = castNumber(value)
    return isNaN(number) ? null : Math.trunc(number)
  }
  if (toType === 'BIGINT') {
    if (typeof value === 'bigint') return value
    // Integer strings convert directly, Number would lose precision above 2^53
    if (typeof value === 'string' && /^\s*[+-]?\d+\s*$/.test(value)) return BigInt(value)
    const number = castNumber(value)
    return isFinite(number) ? BigInt(Math.trunc(number)) : null
  }
  if (toType === 'FLOAT' || toType === 'REAL' || toType === 'DOUBLE') {
    const number = castNumber(value)
    return isNaN(number) ? null : number
  }
  if (toType === 'BOOLEAN' || toType === 'BOOL') return Boolean(value)
  let date
  if (typeof value === 'number' || typeof value === 'bigint') {
    date = new Date(Number(value))
    if (isNaN(date.getTime())) return null
  } else {
    date = toDate(value)
  }
  // DATE truncates to midnight UTC
  if (date && toType === 'DATE') {
    date = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()))
  }
  return date
}

/**
 * Number() reads a blank string as 0, but a blank string is not a number.
 *
 * @param {SqlPrimitive} value
 * @returns {number}
 */
function castNumber(value) {
  if (typeof value === 'string' && value.trim() === '') return NaN
  return Number(value)
}

/**
 * Applies the JSON extraction functions shared by row and batch evaluation.
 *
 * @param {object} options
 * @param {string} options.funcName
 * @param {FunctionNode} options.node
 * @param {SqlPrimitive[]} options.args
 * @param {number} [options.rowIndex]
 * @returns {SqlPrimitive}
 */
export function evaluateJsonExtract({ funcName, node, args, rowIndex }) {
  let json = args[0]
  const pathArg = args[1]
  if (json == null || pathArg == null) return null

  if (typeof json === 'string') {
    try {
      json = JSON.parse(json)
    } catch {
      throw new ArgValueError({
        ...node,
        message: 'invalid JSON string',
        hint: 'First argument must be valid JSON.',
        rowIndex,
      })
    }
  }
  if (funcName !== 'JSON_EXTRACT_SCALAR' && typeof json !== 'object' || json instanceof Date) {
    throw new ArgValueError({
      ...node,
      message: `first argument must be JSON string or object, got ${typeof json}`,
      rowIndex,
    })
  }

  const path = String(pathArg)
  const normalized = path.startsWith('$') ? path.slice(1) : path
  /** @type {any} */
  let current = json
  const segments = normalized.match(/\.?([^.[]+)|\[(\d+)\]/g) || []
  for (const segment of segments) {
    if (current == null) return null
    if (segment.startsWith('[')) {
      if (!Array.isArray(current)) return null
      current = current[parseInt(segment.slice(1, -1), 10)]
    } else {
      if (typeof current !== 'object' || Array.isArray(current)) return null
      const key = segment.startsWith('.') ? segment.slice(1) : segment
      current = current[key]
    }
  }

  if (current == null) return null
  if (funcName === 'JSON_EXTRACT_SCALAR') {
    return typeof current === 'object' ? null : String(current)
  }
  if (funcName === 'JSON_EXTRACT_STRING') {
    return typeof current === 'object' ? JSON.stringify(current) : String(current)
  }
  return current
}

/**
 * Applies unary predicates identically in row and batch execution.
 * @param {UnaryNode['op']} op
 * @param {SqlPrimitive} value
 * @returns {SqlPrimitive}
 */
export function applyUnaryOp(op, value) {
  if (op === '-') return value == null ? null : -value
  if (op === 'NOT') return value == null ? null : !value
  if (op === 'IS NULL') return value == null
  if (op === 'IS NOT NULL') return value != null
  if (op === 'IS TRUE') return value === true
  if (op === 'IS NOT TRUE') return value !== true
  if (op === 'IS FALSE') return value === false
  return value !== false
}
