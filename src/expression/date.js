/**
 * @import { SqlPrimitive, IntervalUnit } from '../types.js'
 */

// Fixed-length units are applied exactly; calendar units are truncated to whole months.
const intervalMs = { SECOND: 1000, MINUTE: 60000, HOUR: 3600000, DAY: 86400000, WEEK: 604800000 }
const intervalMonths = { MONTH: 1, QUARTER: 3, YEAR: 12 }
const monthStartDays = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334]

/**
 * @param {number} year
 * @returns {boolean}
 */
function isLeapYear(year) {
  return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0)
}

/**
 * Apply an interval to a date
 * @param {SqlPrimitive} dateVal
 * @param {number} value
 * @param {IntervalUnit} unit
 * @param {'+' | '-'} op
 * @returns {Date | string | null}
 */
export function applyIntervalToDate(dateVal, value, unit, op) {
  const date = dateVal instanceof Date ? new Date(dateVal) : toDate(dateVal)
  if (date == null) return null

  const signed = op === '+' ? value : -value
  if (unit === 'MONTH' || unit === 'QUARTER' || unit === 'YEAR') {
    addMonths(date, Math.trunc(signed * intervalMonths[unit]))
  } else {
    date.setTime(date.getTime() + Math.round(signed * intervalMs[unit]))
  }
  return formatLike(date, dateVal)
}

/**
 * Return a computed date in the same format as its input,
 * or null if the result is out of the representable range.
 * @param {Date} date
 * @param {SqlPrimitive} dateVal - the original input value
 * @returns {Date | string | null}
 */
function formatLike(date, dateVal) {
  if (isNaN(date.getTime())) return null
  if (dateVal instanceof Date) return date
  // ISO strings outside four-digit years use a format toDate cannot read back.
  const year = date.getUTCFullYear()
  if (year < 0 || year > 9999) return null
  const iso = date.toISOString()
  return String(dateVal).includes('T') ? iso : iso.split('T')[0]
}

/**
 * Add calendar months in place, clamping to the end of the target month
 * (Jan 31 + 1 month = Feb 28).
 * @param {Date} date
 * @param {number} months
 */
function addMonths(date, months) {
  const targetMonth = date.getUTCMonth() + months
  const year = date.getUTCFullYear() + Math.floor(targetMonth / 12)
  const month = (targetMonth % 12 + 12) % 12
  const daysInMonth = [31, isLeapYear(year) ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
  date.setUTCMonth(targetMonth, Math.min(date.getUTCDate(), daysInMonth[month]))
}

/**
 * Truncate a date to the given precision
 * @param {SqlPrimitive} precision - the unit to truncate to (year, quarter, month, week, day, hour, minute, second, millisecond, microsecond)
 * @param {SqlPrimitive} dateVal - the date value to truncate
 * @returns {Date | string | null}
 */
export function dateTrunc(precision, dateVal) {
  if (precision == null || dateVal == null) return null
  const date = dateVal instanceof Date ? new Date(dateVal) : toDate(dateVal)
  if (date == null) return null

  const unit = String(precision).toUpperCase()
  if (unit === 'YEAR') {
    date.setUTCMonth(0, 1)
    date.setUTCHours(0, 0, 0, 0)
  } else if (unit === 'WEEK') {
    date.setUTCDate(date.getUTCDate() - (date.getUTCDay() + 6) % 7)
    date.setUTCHours(0, 0, 0, 0)
  } else if (unit === 'QUARTER') {
    date.setUTCMonth(3 * Math.floor(date.getUTCMonth() / 3), 1)
    date.setUTCHours(0, 0, 0, 0)
  } else if (unit === 'MONTH') {
    date.setUTCDate(1)
    date.setUTCHours(0, 0, 0, 0)
  } else if (unit === 'DAY') {
    date.setUTCHours(0, 0, 0, 0)
  } else if (unit === 'HOUR') {
    date.setUTCMinutes(0, 0, 0)
  } else if (unit === 'MINUTE') {
    date.setUTCSeconds(0, 0)
  } else if (unit === 'SECOND') {
    date.setUTCMilliseconds(0)
  }
  // MILLISECOND and MICROSECOND are already at Date precision

  return formatLike(date, dateVal)
}

/**
 * Extract a field from a date value
 * @param {SqlPrimitive} field - the field to extract (YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, ISOYEAR, DOW, EPOCH)
 * @param {SqlPrimitive} dateVal - the date value to extract from
 * @returns {number | null}
 */
export function extractField(field, dateVal) {
  if (field == null || dateVal == null) return null
  const date = dateVal instanceof Date ? new Date(dateVal) : toDate(dateVal)
  if (date == null) return null

  const unit = String(field).toUpperCase()
  if (unit === 'YEAR') return date.getUTCFullYear()
  if (unit === 'MONTH') return date.getUTCMonth() + 1
  if (unit === 'DAY') return date.getUTCDate()
  if (unit === 'HOUR') return date.getUTCHours()
  if (unit === 'MINUTE') return date.getUTCMinutes()
  if (unit === 'SECOND') return date.getUTCSeconds()
  if (unit === 'QUARTER') return Math.floor(date.getUTCMonth() / 3) + 1
  if (unit === 'WEEK' || unit === 'ISOYEAR') {
    // The Thursday of an ISO week determines its year.
    date.setUTCDate(date.getUTCDate() + 3 - (date.getUTCDay() + 6) % 7)
    if (unit === 'ISOYEAR') return date.getUTCFullYear()
    const month = date.getUTCMonth()
    const leapDay = month > 1 && isLeapYear(date.getUTCFullYear()) ? 1 : 0
    const dayOfYear = monthStartDays[month] + leapDay + date.getUTCDate()
    return Math.ceil(dayOfYear / 7)
  }
  if (unit === 'DOW') return date.getUTCDay()
  if (unit === 'EPOCH') return date.getTime() / 1000
  return null
}

/**
 * Compute the number of unit boundaries between two dates (end - start).
 * @param {SqlPrimitive} unit
 * @param {SqlPrimitive} startVal
 * @param {SqlPrimitive} endVal
 * @returns {number | null}
 */
export function dateDiff(unit, startVal, endVal) {
  if (unit == null || startVal == null || endVal == null) return null
  const start = toDate(startVal)
  const end = toDate(endVal)
  if (start == null || end == null) return null

  const u = String(unit).toUpperCase()
  if (u === 'YEAR') return end.getUTCFullYear() - start.getUTCFullYear()
  if (u === 'WEEK') {
    // The Unix epoch was a Thursday, three days after Monday.
    return Math.floor((end.getTime() / 86400000 + 3) / 7) - Math.floor((start.getTime() / 86400000 + 3) / 7)
  }
  if (u === 'QUARTER') {
    return (end.getUTCFullYear() - start.getUTCFullYear()) * 4 +
      Math.floor(end.getUTCMonth() / 3) - Math.floor(start.getUTCMonth() / 3)
  }
  if (u === 'MONTH') {
    return (end.getUTCFullYear() - start.getUTCFullYear()) * 12 + (end.getUTCMonth() - start.getUTCMonth())
  }
  const unitMs = u === 'DAY' ? 86400000 : u === 'HOUR' ? 3600000 : u === 'MINUTE' ? 60000 : u === 'SECOND' ? 1000 : 0
  if (!unitMs) return null
  return Math.floor(end.getTime() / unitMs) - Math.floor(start.getTime() / unitMs)
}

const dateOrTime = /^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}:\d{2})?/
const zonelessTime = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?$/

/**
 * @param {SqlPrimitive} val
 * @returns {Date | null}
 */
export function toDate(val) {
  if (val instanceof Date) return val
  if (typeof val !== 'string' || !dateOrTime.test(val)) return null
  // Timestamps without a zone are UTC, like date-only strings, not host local time.
  const date = new Date(zonelessTime.test(val) ? val.replace(' ', 'T') + 'Z' : val)
  return isNaN(date.getTime()) ? null : date
}
