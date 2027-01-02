import { dataSourceColumns } from '../backend/dataSource.js'
import { derivedAlias } from '../expression/alias.js'
import { tableFunctionDefaultColumns } from '../parse/parse.js'

/**
 * @import { AsyncDataSource, ExprNode, FromFunction, FromSubquery, FromTable, IdentifierNode, SelectStatement, Statement } from '../types.js'
 */

/**
 * @typedef {{
 *   cteColumns?: Map<string, string[]>,
 *   tables?: Record<string, AsyncDataSource>,
 *   outerAliases?: Set<string>,
 * }} ColumnCollectionContext
 */

/**
 * @param {FromTable | FromSubquery | FromFunction | undefined} from
 * @returns {string | undefined}
 */
export function fromAlias(from) {
  if (!from) return undefined
  if (from.alias) return from.alias
  if (from.type === 'table') return from.table
  if (from.type === 'function') return from.funcName.toLowerCase()
  // Unaliased subquery: no natural name. Callers that need a stable alias
  // should require one at parse time.
  return 'table'
}

/**
 * Returns the FROM/JOIN aliases visible inside a statement's body — its
 * lexical scope. Used to set context.scope when entering a derived-table
 * subplan, so correlated subqueries inside resolve outer references against
 * the right aliases. Returns undefined for compound statements (UNION etc.)
 * which have no single scope.
 *
 * @param {Statement} stmt
 * @returns {string[] | undefined}
 */
export function statementScope(stmt) {
  if (stmt.type === 'with') return statementScope(stmt.query)
  if (stmt.type === 'compound' || stmt.type === 'show tables') return undefined
  const alias = fromAlias(stmt.from)
  const joins = stmt.joins.map(j => j.alias ?? j.table)
  return alias === undefined ? joins : [alias, ...joins]
}

/**
 * Returns the output column names for a FROM table function, applying any
 * column aliases over the function's default column names.
 *
 * @param {FromFunction} from
 * @returns {string[]}
 */
export function tableFunctionColumnNames(from) {
  const defaults = tableFunctionDefaultColumns(from.funcName)
  const result = []
  for (let i = 0; i < defaults.length; i++) {
    result.push(from.columnAliases[i] ?? defaults[i])
  }
  return result
}

/**
 * Extracts per-table column names needed from a SELECT statement with joins.
 * Returns a Map from table alias to column names, or undefined if all columns needed.
 *
 * @param {object} options
 * @param {SelectStatement} options.select
 * @param {IdentifierNode[]} [options.parentColumns] - columns needed by the parent query
 * @param {Set<string>} [options.scopeColumns] - bare column names available in the current scope
 * @param {Map<string, string | undefined>} [options.joinOwners] - unique source alias per bare name
 * @param {Map<string, string[]>} [options.cteColumns]
 * @param {Record<string, AsyncDataSource>} [options.tables]
 * @param {string[]} [options.outerScope]
 * @returns {Map<string, string[] | undefined>}
 */
export function extractColumns({ select, parentColumns, scopeColumns, joinOwners, cteColumns, tables, outerScope }) {
  /** @type {Map<string, string[] | undefined>} */
  const result = new Map()

  // Build alias list from FROM + JOINs
  /** @type {string[]} */
  const aliases = []
  const sourceAlias = fromAlias(select.from)
  if (sourceAlias !== undefined) aliases.push(sourceAlias)
  for (const join of select.joins) {
    aliases.push(join.alias ?? join.table)
  }
  const collectionContext = {
    cteColumns,
    tables,
    outerAliases: new Set([...aliases, ...outerScope ?? []]),
  }

  // DISTINCT compares every column in * even when the parent reads only a subset.
  if (select.columns.some(col => col.type === 'star' && !col.table)) {
    if (!parentColumns || select.distinct) {
      /** @type {Map<string, string[] | undefined>} */
      const result = new Map()
      for (const alias of aliases) {
        result.set(alias, undefined)
      }
      return result
    }
    // With parentColumns, fall through to collect internal clause columns
    // and seed with what the parent needs
  }

  // Track per-table columns needed; undefined means all columns (table.*)
  /** @type {Map<string, Set<string> | undefined>} */
  const perTable = new Map(aliases.map(alias => [alias, new Set()]))

  // Collect all identifiers from all clauses
  // For SELECT *, parent column names are real table columns, so seed them
  // directly. For non-star queries, parent names may be aliases and are
  // handled below by filtering derived columns and collecting from expressions.
  const hasStar = select.columns.some(col => col.type === 'star' && !col.table)
  // Exclude parent names that match a derived alias in this SELECT — those are
  // produced by projection (e.g. `SELECT *, a+b AS c`), not by the source.
  /** @type {Set<string>} */
  const derivedAliases = new Set()
  for (const col of select.columns) {
    if (col.type === 'derived') {
      derivedAliases.add(col.alias ?? derivedAlias(col.expr))
    }
  }
  /** @type {IdentifierNode[]} */
  const identifiers = hasStar && parentColumns
    ? parentColumns.filter(id => !derivedAliases.has(id.name))
    : []
  // Identifiers collected from lateral table function arguments, grouped with
  // the aliases visible to that argument. Earlier lateral outputs are visible;
  // the current function alias and later joins are not.
  /** @type {{ identifiers: IdentifierNode[], visibleAliases: string[] }[]} */
  const lateralArgGroups = []

  // Collect ORDER BY identifiers, excluding SELECT aliases (their underlying
  // columns are already collected from select.columns expressions above)
  /** @type {Set<string>} */
  const selectAliases = new Set()

  // Earlier aliases a later SELECT expression reads instead of a source
  // column. A source column of the same name takes precedence.
  /** @type {Set<string>} */
  const lateralAliases = new Set()
  const read = readColumns({ select, parentColumns, scopeColumns, context: collectionContext })

  for (let i = 0; i < select.columns.length; i++) {
    const col = select.columns[i]
    if (col.type === 'star' && col.table) {
      // SELECT table.* means all columns needed
      perTable.set(col.table, undefined)
    } else if (col.type === 'derived') {
      // Skip columns that neither the parent nor this SELECT reads
      if (!read || read.has(i)) {
        collectColumnsFromExpr(col.expr, identifiers, lateralAliases, collectionContext)
      }
      if (col.alias) {
        selectAliases.add(col.alias)
        if (!scopeColumns?.has(col.alias)) lateralAliases.add(col.alias)
      }
    }
  }
  collectColumnsFromExpr(select.where, identifiers, undefined, collectionContext)

  for (const item of select.orderBy) {
    // A positional term sorts by a SELECT column, already collected above
    if (item.columnIndex !== undefined && select.columns[item.columnIndex]?.type === 'derived') continue
    collectColumnsFromExpr(item.expr, identifiers, selectAliases, collectionContext)
  }
  for (const expr of select.groupBy) {
    collectColumnsFromExpr(expr, identifiers, selectAliases, collectionContext)
  }
  collectColumnsFromExpr(select.having, identifiers, selectAliases, collectionContext)
  /** @type {string[]} */
  const visibleLateralAliases = []
  if (sourceAlias !== undefined) visibleLateralAliases.push(sourceAlias)
  for (const join of select.joins) {
    collectColumnsFromExpr(join.on, identifiers, undefined, collectionContext)
    // USING columns are equi-join keys on both sides; keep them in every
    // table's needed set so projection pushdown can't prune the join key.
    if (join.using) {
      for (const col of join.using) {
        for (const [, set] of perTable) set?.add(col)
      }
    }
    const joinAlias = join.alias ?? join.table
    if (join.fromFunction) {
      /** @type {IdentifierNode[]} */
      const lateralArgIdentifiers = []
      for (const arg of join.fromFunction.args) {
        collectColumnsFromExpr(arg, lateralArgIdentifiers, undefined, collectionContext)
      }
      lateralArgGroups.push({ identifiers: lateralArgIdentifiers, visibleAliases: [...visibleLateralAliases] })
    }
    visibleLateralAliases.push(joinAlias)
  }

  // Partition identifiers by table prefix
  for (const { prefix, name } of identifiers) {
    if (prefix) {
      if (perTable.has(prefix)) {
        // Table-qualified: add to the matching table only
        perTable.get(prefix)?.add(name)
      } else if (scopeColumns?.has(prefix)) {
        // Struct-field access: the prefix is the source column being read.
        if (aliases.length === 1) {
          perTable.get(aliases[0])?.add(prefix)
        } else {
          // As with an unqualified column in a join, its owner is ambiguous.
          for (const alias of aliases) perTable.set(alias, undefined)
        }
      }
    } else if (aliases.length > 1) {
      const owner = joinOwners?.get(name)
      if (owner === undefined) {
        // Unknown or ambiguous: keep the executor's full row for resolution.
        for (const alias of aliases) perTable.set(alias, undefined)
        break
      }
      perTable.get(owner)?.add(name)
    } else {
      // Unqualified, single table: add to that table
      for (const [, set] of perTable) {
        if (set) set.add(name)
      }
    }
  }

  // Partition identifiers from lateral UNNEST args using only the left-side
  // aliases that are in scope for that specific join.
  for (const { identifiers, visibleAliases } of lateralArgGroups) {
    for (const { prefix, name } of identifiers) {
      if (prefix) {
        const set = perTable.get(prefix)
        if (set) set.add(name)
      } else {
        if (visibleAliases.length > 1) {
          for (const alias of visibleAliases) {
            perTable.set(alias, undefined)
          }
        } else if (visibleAliases.length === 1) {
          const set = perTable.get(visibleAliases[0])
          if (set) set.add(name)
        }
      }
    }
  }

  // Build result map: convert Sets to arrays, undefined for all-columns tables
  for (const alias of aliases) {
    const set = perTable.get(alias)
    result.set(alias, set ? [...set] : undefined)
  }
  return result
}

/**
 * Finds the SELECT columns that are evaluated when a parent reads only some
 * of the output: the columns it names, and aliased columns that those or
 * ORDER BY, GROUP BY and HAVING refer to by name. DISTINCT reads every column.
 *
 * @param {object} options
 * @param {SelectStatement} options.select
 * @param {IdentifierNode[]} [options.parentColumns]
 * @param {Set<string>} [options.scopeColumns]
 * @param {ColumnCollectionContext} [options.context]
 * @returns {Set<number> | undefined} column indexes, or undefined for all
 */
function readColumns({ select, parentColumns, scopeColumns, context }) {
  if (!parentColumns || select.distinct) return
  /** @type {IdentifierNode[]} */
  const references = []
  for (const item of select.orderBy) collectColumnsFromExpr(item.expr, references, undefined, context)
  for (const expr of select.groupBy) collectColumnsFromExpr(expr, references, undefined, context)
  collectColumnsFromExpr(select.having, references, undefined, context)
  const names = new Set(parentColumns.map(id => id.name))
  for (const { prefix, name } of references) if (!prefix) names.add(name)
  /** @type {Set<number>} */
  const read = new Set()
  // Walk backwards so a kept column marks the earlier aliases it reads
  for (let i = select.columns.length - 1; i >= 0; i--) {
    const col = select.columns[i]
    if (col.type !== 'derived' || !names.has(col.alias ?? derivedAlias(col.expr))) continue
    read.add(i)
    /** @type {IdentifierNode[]} */
    const identifiers = []
    collectColumnsFromExpr(col.expr, identifiers, undefined, context)
    for (const { prefix, name } of identifiers) {
      if (!prefix && !scopeColumns?.has(name)) names.add(name)
    }
  }
  return read
}

/**
 * Recursively collects identifier nodes from an expression
 *
 * @param {ExprNode} expr
 * @param {IdentifierNode[]} columns
 * @param {Set<string>} [aliases] - aliases to exclude from columns
 * @param {ColumnCollectionContext} [context]
 */
export function collectColumnsFromExpr(expr, columns, aliases, context) {
  if (!expr) return
  if (expr.type === 'identifier') {
    if (expr.prefix || !aliases?.has(expr.name)) {
      columns.push(expr)
    }
  } else if (expr.type === 'binary') {
    collectColumnsFromExpr(expr.left, columns, aliases, context)
    collectColumnsFromExpr(expr.right, columns, aliases, context)
  } else if (expr.type === 'unary') {
    collectColumnsFromExpr(expr.argument, columns, aliases, context)
  } else if (expr.type === 'function') {
    for (const arg of expr.args) {
      collectColumnsFromExpr(arg, columns, aliases, context)
    }
    collectColumnsFromExpr(expr.filter, columns, aliases, context)
  } else if (expr.type === 'window') {
    for (const arg of expr.args) collectColumnsFromExpr(arg, columns, aliases, context)
    for (const p of expr.partitionBy) collectColumnsFromExpr(p, columns, aliases, context)
    for (const o of expr.orderBy) collectColumnsFromExpr(o.expr, columns, aliases, context)
  } else if (expr.type === 'cast') {
    collectColumnsFromExpr(expr.expr, columns, aliases, context)
  } else if (expr.type === 'in valuelist') {
    collectColumnsFromExpr(expr.expr, columns, aliases, context)
    for (const val of expr.values) {
      collectColumnsFromExpr(val, columns, aliases, context)
    }
  } else if (expr.type === 'in') {
    collectColumnsFromExpr(expr.expr, columns, aliases, context)
  } else if (expr.type === 'subscript') {
    collectColumnsFromExpr(expr.expr, columns, aliases, context)
    collectColumnsFromExpr(expr.index, columns, aliases, context)
  } else if (expr.type === 'case') {
    if (expr.caseExpr) {
      collectColumnsFromExpr(expr.caseExpr, columns, aliases, context)
    }
    for (const when of expr.whenClauses) {
      collectColumnsFromExpr(when.condition, columns, aliases, context)
      collectColumnsFromExpr(when.result, columns, aliases, context)
    }
    if (expr.elseResult) {
      collectColumnsFromExpr(expr.elseResult, columns, aliases, context)
    }
  }
  // Subqueries: collect prefixed identifiers for correlated column detection.
  // Only prefixed identifiers are collected because correlated outer references
  // are always qualified (e.g. users.id, a.session_id). Unprefixed identifiers
  // from the inner query would incorrectly be attributed to the outer table.
  if (expr.type === 'subquery' || expr.type === 'in' || expr.type === 'exists' || expr.type === 'not exists') {
    if (expr.type === 'in') {
      collectColumnsFromExpr(expr.expr, columns, aliases, context)
    }
    const sub = expr.subquery
    if (sub) {
      collectCorrelatedColumnsFromStatement(sub, columns, context)
      // FROM-function args (e.g. UNNEST in the subquery's FROM) are evaluated
      // against the outer scope — the table function is itself the FROM, so
      // any identifier inside its args must be correlated. Push them even if
      // unprefixed so the outer scan reads the columns they reference.
      collectFromFunctionArgs(sub, columns, context)
    }
  }
  // No columns: count(*), literal, interval
}

/**
 * Collects qualified identifiers that escape a subquery statement's scope.
 * Each SELECT filters its own aliases before identifiers propagate outward,
 * preserving ownership through nested and compound subqueries.
 *
 * @param {Statement} stmt
 * @param {IdentifierNode[]} columns
 * @param {ColumnCollectionContext} [context]
 */
function collectCorrelatedColumnsFromStatement(stmt, columns, context) {
  if (stmt.type === 'show tables') return
  if (stmt.type === 'compound') {
    collectCorrelatedColumnsFromStatement(stmt.left, columns, context)
    collectCorrelatedColumnsFromStatement(stmt.right, columns, context)
    return
  }
  if (stmt.type === 'with') {
    collectCorrelatedColumnsFromStatement(stmt.query, columns, context)
    return
  }
  const scope = statementScope(stmt) ?? []
  const nestedContext = context && {
    ...context,
    outerAliases: new Set([...context.outerAliases ?? [], ...scope]),
  }
  /** @type {IdentifierNode[]} */
  const identifiers = []
  for (const col of stmt.columns) {
    if (col.type === 'derived') collectColumnsFromExpr(col.expr, identifiers, undefined, nestedContext)
  }
  collectColumnsFromExpr(stmt.where, identifiers, undefined, nestedContext)
  if (stmt.from && stmt.from.type === 'subquery') {
    collectCorrelatedColumnsFromStatement(stmt.from.query, identifiers, nestedContext)
  }
  for (const join of stmt.joins) {
    collectColumnsFromExpr(join.on, identifiers, undefined, nestedContext)
    if (join.subquery) {
      collectCorrelatedColumnsFromStatement(join.subquery.query, identifiers, nestedContext)
    }
    if (join.fromFunction) {
      for (const arg of join.fromFunction.args) {
        collectColumnsFromExpr(arg, identifiers, undefined, nestedContext)
      }
    }
  }
  for (const expr of stmt.groupBy) collectColumnsFromExpr(expr, identifiers, undefined, nestedContext)
  collectColumnsFromExpr(stmt.having, identifiers, undefined, nestedContext)
  for (const item of stmt.orderBy) collectColumnsFromExpr(item.expr, identifiers, undefined, nestedContext)

  const localColumns = context
    ? collectScopeColumns({ select: stmt, cteColumns: context.cteColumns, tables: context.tables })
    : new Set()
  for (const identifier of identifiers) {
    if (identifier.prefix &&
      !scope.includes(identifier.prefix) &&
      (context?.outerAliases?.has(identifier.prefix) || !localColumns.has(identifier.prefix))) {
      columns.push(identifier)
    }
  }
}

/**
 * Walks a subquery statement and collects identifiers from FROM-function args
 * (e.g. UNNEST(col) in FROM). These identifiers are necessarily correlated
 * outer references because the table function is the only source.
 *
 * @param {Statement} stmt
 * @param {IdentifierNode[]} columns
 * @param {ColumnCollectionContext} [context]
 */
function collectFromFunctionArgs(stmt, columns, context) {
  if (stmt.type === 'show tables') return
  if (stmt.type === 'compound') {
    collectFromFunctionArgs(stmt.left, columns, context)
    collectFromFunctionArgs(stmt.right, columns, context)
    return
  }
  if (stmt.type === 'with') {
    collectFromFunctionArgs(stmt.query, columns, context)
    return
  }
  if (stmt.from?.type === 'function') {
    for (const arg of stmt.from.args) {
      collectColumnsFromExpr(arg, columns, undefined, context)
    }
  } else if (stmt.from?.type === 'subquery') {
    collectFromFunctionArgs(stmt.from.query, columns, context)
  }
}

/**
 * Infers output columns for set-operation validation.
 *
 * @param {object} options
 * @param {Statement} options.stmt
 * @param {Map<string, string[]>} [options.cteColumns]
 * @param {Record<string, AsyncDataSource>} [options.tables]
 * @returns {string[]}
 */
export function inferStatementColumns({ stmt, cteColumns, tables }) {
  if (stmt.type === 'show tables') {
    return ['name']
  }
  if (stmt.type === 'with') {
    cteColumns = new Map(cteColumns)
    for (const cte of stmt.ctes) {
      cteColumns.set(cte.name.toLowerCase(), inferStatementColumns({ stmt: cte.query, cteColumns, tables }))
    }
    return inferStatementColumns({ stmt: stmt.query, cteColumns, tables })
  }
  if (stmt.type === 'compound') {
    return inferStatementColumns({ stmt: stmt.left, cteColumns, tables })
  }

  const sourceColumns = inferSelectSourceColumns({ select: stmt, cteColumns, tables })
  /** @type {string[]} */
  const result = []

  for (const col of stmt.columns) {
    if (col.type === 'star') {
      for (const key of sourceColumns) {
        if (stmt.joins.length) {
          if (col.table && !key.startsWith(`${col.table}.`)) continue
          result.push(key.substring(key.indexOf('.') + 1))
        } else if (!col.table || col.table === fromAlias(stmt.from)) {
          result.push(key)
        }
      }
    } else {
      result.push(col.alias ?? derivedAlias(col.expr))
    }
  }

  return result
}

/**
 * Infers the source columns available before SELECT projection.
 * Mirrors the column ordering used by join row materialization.
 *
 * @param {object} options
 * @param {SelectStatement} options.select
 * @param {Map<string, string[]>} [options.cteColumns]
 * @param {Record<string, AsyncDataSource>} [options.tables]
 * @returns {string[]}
 */
export function inferSelectSourceColumns({ select, cteColumns, tables }) {
  if (!select.from) return []
  const sourceColumns = select.from.type === 'subquery'
    ? inferStatementColumns({ stmt: select.from.query, cteColumns, tables })
    : select.from.type === 'function'
      ? tableFunctionColumnNames(select.from)
      : lookupTableColumns(select.from.table, cteColumns, tables)
  if (!select.joins.length) return sourceColumns

  // Collect all sources, then prefix each table's columns
  const sourceAlias = fromAlias(select.from)
  const result = sourceColumns.map(col => `${sourceAlias}.${col}`)
  for (const join of select.joins) {
    const joinAlias = join.alias ?? join.table
    if (join.fromFunction) {
      for (const col of tableFunctionColumnNames(join.fromFunction)) {
        result.push(`${joinAlias}.${col}`)
      }
    } else if (join.subquery) {
      for (const col of inferStatementColumns({ stmt: join.subquery.query, cteColumns, tables })) {
        result.push(`${joinAlias}.${col}`)
      }
    } else {
      for (const col of lookupTableColumns(join.table, cteColumns, tables)) {
        result.push(`${joinAlias}.${col}`)
      }
    }
  }
  return result
}

/**
 * @param {string} table
 * @param {Map<string, string[]>} [cteColumns]
 * @param {Record<string, AsyncDataSource>} [tables]
 * @returns {string[]}
 */
function lookupTableColumns(table, cteColumns, tables) {
  const source = tables?.[table]
  return cteColumns?.get(table.toLowerCase()) ?? (source ? dataSourceColumns(source) : [])
}

/**
 * Collects bare column names exposed by a SELECT's FROM and joins. Used by
 * validation to recognize struct-field dot access (e.g. `item.name` on a
 * struct-valued column `item`) instead of rejecting the prefix as an unknown
 * table.
 *
 * @param {object} options
 * @param {SelectStatement} options.select
 * @param {Map<string, string[]>} [options.cteColumns]
 * @param {Record<string, AsyncDataSource>} [options.tables]
 * @param {Map<string, string | undefined>} [options.joinOwners] - filled alongside the scope when planning a join
 * @returns {Set<string>}
 */
export function collectScopeColumns({ select, cteColumns, tables, joinOwners }) {
  const result = new Set()
  const sources = joinOwners && new Set()
  let complete = true
  for (const col of inferSelectSourceColumns({ select, cteColumns, tables })) {
    const dot = col.indexOf('.')
    const name = dot >= 0 ? col.slice(dot + 1) : col
    if (joinOwners) {
      const alias = col.slice(0, dot)
      if (name.includes('.')) complete = false
      sources.add(alias)
      joinOwners.set(name, result.has(name) ? undefined : alias)
    }
    result.add(name)
  }
  // Dotted names, missing schemas and repeated aliases make ownership uncertain.
  if (joinOwners && (!complete || sources.size !== select.joins.length + 1)) joinOwners.clear()
  return result
}
