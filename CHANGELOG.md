# Squirreling Changelog

## [0.17.17]
 - Faster filters on slow asynchronous data sources, by overlapping column reads

## [0.17.16]
 - Faster joins with unqualified columns, by reading fewer columns from each table

## [0.17.15]
 - Faster `LIKE` and `ILIKE` filters, and fewer cell reads in `WHERE` clauses with `NULL` conditions

## [0.17.14]
 - Fix `DISTINCT` in aggregates, such as `SUM(DISTINCT x)`
 - Fix `ROUND` of negative halves, and casts of blank strings and large integer strings

## [0.17.13]
 - Add `WEEK` and `QUARTER` date units
 - Throw an error on unsupported date units

## [0.17.12]
 - Faster single-column `DISTINCT` on string columns with repeated values

## [0.17.11]
 - Add `SIMILAR TO` and `NOT SIMILAR TO` comparisons
 - Add `REGEXP` and `RLIKE` operators
 - Clearer errors for unsupported syntax like `QUALIFY` and `NATURAL JOIN`, and for non-`SELECT` statements

## [0.17.10]
 - Add `RANK()` window function
 - Add JSON `->` and `->>` operators for extracting object fields and array elements

## [0.17.9]
 - Add `streamRowBatches` to stream resolved rows in bounded batches (1024 rows by default) without collecting the whole result

## [0.17.8]
 - Lower memory use when collecting query results: each row is materialized as it arrives instead of holding every source row until the scan ends

## [0.17.7]
 - Faster joins with many distinct keys: when the join key list is too large to push down, scans now get a min/max key range filter instead of no filter

## [0.17.6]
 - Match `UNION`, `INTERSECT`, and `EXCEPT` columns by position instead of by name
 - Parse parenthesized set operands, such as `(SELECT ...) UNION (SELECT ...)`
 - Faster correlated scalar aggregate subqueries, including through CTEs and derived tables
 - Faster joins against CTEs and derived tables: join key filters now reach the scans inside them
 - Fix multi-column `GROUP BY`, `DISTINCT`, joins, and window partitions merging keys such as `('a|b', 'c')` and `('a', 'b|c')`
 - Fix "column not found" errors and wrong `DISTINCT` results when a query reads only some columns of a derived table or CTE
 - A select alias no longer shadows a source column of the same name in later select expressions, so `SELECT a AS b, b AS a` swaps the columns

## [0.17.5]
 - Support `CAST(x AS DATE)` and `DATE` literals
 - Compare dates with strings by parsing the string as a timestamp
 - Faster IN, EXISTS, and scalar subqueries, planned as mark joins

## [0.17.4]
 - String functions accept JSON object and array values as JSON text, the same as `CAST(x AS VARCHAR)`, instead of throwing

## [0.17.3]
 - Throw an error for an unparseable timestamp string literal before scan pushdown, instead of matching nothing

## [0.17.2]
 - Faster ORDER BY: sort by key columns first and fetch other columns only for output rows

## [0.17.1]
 - Compare string literals with timestamps as timestamps, in filters and scan pushdown

## [0.17.0]
 - Breaking: `LIKE` is now case-sensitive; add `ILIKE` for case-insensitive matching
 - Faster `LIKE` matching and range pushdown for prefix patterns

## [0.16.16]
 - Run uncorrelated scalar aggregate subqueries once instead of per row

## [0.16.15]
 - Add `IS [NOT] TRUE` and `IS [NOT] FALSE` predicates
 - Add `CHR`, `NOW`, `JSON_EXTRACT_SCALAR`, and `GROUP_CONCAT` functions
 - Keep `MIN_BY` and `MAX_BY` on streaming aggregate paths

## [0.16.14]
 - Add dynamic filter pushdown for hash joins, passing build-side join keys to probe-side scans

## [0.16.13]
 - Decorrelate scalar aggregate subqueries into joins for faster execution
 - Fix join key orientation in chained joins

## [0.16.12]
 - Fix alias-qualified filters pushed down to data source scans; scan `where` now uses bare column names

## [0.16.11]
 - Fix correlated `EXISTS` and outer join query performance by decorrelating `EXISTS` and pushing filters through outer joins
 - Fix `regexp_extract` capture groups
 - Extend outer join null rejection to more predicates

## [0.16.10]
 - Push join filters to each side independently and plan `IN` subqueries as semi-joins

## [0.16.9]
 - Support `SHOW TABLES` statement

## [0.16.8]
 - Faster `COUNT` over constant batches without visiting each row

## [0.16.7]
 - Pass Top-K (`ORDER BY` + `LIMIT`) hints to prepared data source scans

## [0.16.6]
 - Push table-local filter and `ON` predicates into inner join scans

## [0.16.5]
 - Batched evaluation of `IN` value lists in native columnar execution

## [0.16.4]
 - Support `GROUP BY ALL`
 - Export `ScannableDataSource` and `PreparableDataSource` data source types
 - Skip payload column projection for `COUNT(*)` scans

## [0.16.3]
 - `REGEXP_LIKE` stringifies object operands like `LIKE` and `CAST` to `VARCHAR`

## [0.16.2]
 - Batched `REGEXP_LIKE` evaluation
 - `LIKE` stringifies object operands like `CAST` to `VARCHAR`

## [0.16.1]
 - Fix async fallbacks in native columnar batch execution

## [0.16.0]
 - Add native async columnar batch execution
 - Add optional `batches()` to query results
 - Support `prepareScan` and `schema` on data sources for columnar scans

## [0.15.3]
 - Use SQL three-valued logic for `NULL` in comparisons and boolean operators

## [0.15.2]
 - Add `MIN_BY` and `MAX_BY` aggregate functions
 - Add `ANY_VALUE` aggregate function
 - Add `JSON_EXTRACT_STRING` function
 - Add `REGEXP_LIKE` function
 - Add `TRY_CAST`

## [0.15.1]
 - Fix lazy evaluation of SQL function arguments

## [0.15.0]
 - Support filter pushdown for `scanColumn`

## [0.14.0]
 - Add `OCTET_LENGTH`, `SPLIT_PART`, and `STRING_SPLIT` string functions
 - Support ANSI `POSITION(needle IN haystack)` syntax
 - Support `CAST` to `TIMESTAMP` and `TIMESTAMP '...'` typed literals
 - Support `||` string concatenation operator
 - Support numeric array subscripts `col[0]` and `col[0].field`
 - Add clear error for unsupported `WITH RECURSIVE`

## [0.13.0]
 - Reject aborted queries instead of silently truncating results

## [0.12.27]
 - Stream aggregates with bounded memory instead of buffering all rows

## [0.12.26]
 - Bound `ORDER BY` memory with top-k sort when `LIMIT` is present
 - Reduce join memory usage

## [0.12.25]
 - Reject aborted aggregates and joins instead of finalizing partial results
 - Bound cached data source memory
 - Batch scalar aggregates

## [0.12.24]
 - Handle subqueries on the right side of a join
 - `LIKE` matches strings containing newlines

## [0.12.23]
 - Support `JOIN ... USING (col, ...)` syntax
 - `LIST` as an alias for `ARRAY_AGG`
 - `JSON_KEYS` function

## [0.12.22]
 - Internal performance improvements

## [0.12.21]
 - Honor abort signals mid-query across all execution phases (joins, filters, aggregates, distinct, set operations, window functions, offset/limit, evaluate, subquery scan)

## [0.12.20]
 - `LIST_*` array function aliases and `ARRAY_APPEND`/`ARRAY_CONCAT`
 - Sort `Date` values chronologically, not lexicographically
 - Compare `Date` columns by instant

## [0.12.19]
 - Support `SELECT` without a `FROM` clause (e.g. `SELECT 1`)

## [0.12.18]
 - Export `extractTables` helper to collect table names from a SQL query

## [0.12.17]
 - Stream filtering

## [0.12.16]
 - `LAG` and `LEAD` window functions
 - `DATE_DIFF` and `DATEDIFF` functions
 - `EPOCH` function
 - Allow `CAST` of `Date` columns to numeric types

## [0.12.15]
 - `ARRAY_CONTAINS` function
 - `COUNTIF` function
 - `SIZE` as alias for `LENGTH`

## [0.12.14]
 - Support `EXISTS` with a correlated `UNNEST` against the outer row

## [0.12.13]
 - Fix call stack overflow on `ORDER BY` with many grouped rows

## [0.12.12]
 - `LATERAL VIEW EXPLODE` syntax (Hive-style) as alias for `UNNEST`
 - Hash join fast path for self-joins with AND-of-equi conditions
 - Resolve aliased outer table from correlated subquery inside a derived table
 - Fix `CAST` to `BIGINT`

## [0.12.11]
 - `LENGTH` supports arrays and rejects non-string/array-like values
 - Support struct dot-access on `UNNEST` column aliases

## [0.12.10]
 - Bracket subscript notation for object field access (e.g. `col['name']`)
 - Support `ORDER BY` referencing grouped aggregate expressions
 - Support dot access on `UNNEST` results
 - `ARRAY_LENGTH` with optional dimension argument

## [0.12.9]
 - `ROW_NUMBER() OVER (PARTITION BY ...)` window function
 - Streaming fast path for `ROW_NUMBER() OVER ()`

## [0.12.8]
 - `ARRAY_AGG` aggregate function
 - `JSON_VALID` function
 - `JSON_TYPE` function
 - `JSON_EACH` table function
 - `PERCENTILE_CONT` with `WITHIN GROUP` ordered-set aggregate

## [0.12.7]
 - Fix aggregates in function arguments
 - Fix error on selecting `UNNEST` table alias as bare column

## [0.12.6]
 - `UNNEST` support, including `LATERAL` joins against array columns
 - Fix CTE references inside subqueries
 - Parallel cell fetch for `ORDER BY` with result caching

## [0.12.5]
 - Support positional references in `ORDER BY` and `GROUP BY`
 - Fix alias pushdown

## [0.12.4]
 - Push column projection through `UNION ALL` branches

## [0.12.3]
 - Correlated subqueries
 - Fix `count(*)` when `FROM` is a subquery
 - Better error messages for window functions

## [0.12.2]
 - `GREATEST` and `LEAST` functions
 - `REGEXP_MATCHES` function
 - `JSON_ARRAY_LENGTH` function
 - `STRING_AGG` aggregate function
 - Optimize SQL execution pipeline for repeated queries

## [0.12.1]
 - `QueryResults` now includes a `columns` field with the list of output column names

## [0.12.0]
 - `executeSql()` now returns a `QueryResults` object with a `rows()` async generator instead of a bare async iterable
 - `QueryResults` includes `numRows` and `maxRows` fields when known (e.g. for scans with known row counts)
 - `ScanResults.rows` is now a function (matching `QueryResults` API) instead of a plain async iterable
 - `cachedDataSource` gains a `scanColumn()` method for efficient single-column scans

## [0.11.5]
 - `POW` function and `==` operator support
 - Improved error messages

## [0.11.4]
 - Fix column and table resolution for names with dot

## [0.11.3]
 - Support duckdb-style shorthand `FROM table` syntax
 - Fix GROUP BY and ORDER BY expressions with aliases
 - Fast path for single column scans

## [0.11.2]
 - Validate table references in queries
 - Fix handling of table prefixes in joins
 - Fix chained column aliases

## [0.11.1]
 - Limit/offset pushdown to `scanColumn()`

## [0.11.0]
 - `UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT` set operations
 - `MEDIAN`, `PERCENTILE_CONT`, `APPROX_QUANTILE` aggregate functions
 - `JSON_EXTRACT` function and missing function suggestions
 - `REGEXP_EXTRACT`, `POSITION`, `STRPOS` function aliases
 - `WITH` statement support
 - `AsyncDataSource.scanColumn()` for fast column scans
 - Pushdown column projection through subqueries with `LIMIT`

## [0.10.3]
 - Export more geospatial functions

## [0.10.2]
 - Parallelize cell evaluation for much faster execution of async queries

## [0.10.1]
 - Plan-time table validation

## [0.10.0]
 - Breaking: `AsyncDataSource` requires `columns` property
 - Breaking: `memorySource` takes `columns` option otherwise infers from data

## [0.9.5]
 - Date functions: `DATE_PART`, `DATE_TRUNC`, `EXTRACT`
 - More spatial performance improvements

## [0.9.4]
 - Huge performance improvements for spatial functions (#13)

## [0.9.3]
 - Array functions: `CARDINALITY`, `ARRAY_LENGTH`, `ARRAY_POSITION`, `ARRAY_SORT`
 - Spatial functions: `ST_GEOMFROMTEXT`, `ST_MAKEENVELOPE`, `ST_ASTEXT`, `ST_INTERSECTS`, `ST_CONTAINS`, `ST_CONTAINSPROPERLY`, `ST_WITHIN`, `ST_OVERLAPS`, `ST_TOUCHES`, `ST_EQUALS`, `ST_CROSSES`, `ST_COVERS`, `ST_COVEREDBY`, `ST_DWITHIN`

## [0.9.2]
 - Add `AsyncDataSource.numRows` for fast row count when available

## [0.9.1]
 - Export `derivedAlias` to construct column aliases

## [0.9.0]
 - Export `planSql()` and `executePlan()` for separate plan and execute phases
 - Pushdown columns to join tables
 - Fix `ORDER BY COUNT(*)`
 - Parse error when non-count aggregate is applied to star

## [0.8.0]
 - Breaking: Scan **must** return whether filters and offsets were applied (#9)
 - Breaking: Refactor `QueryHints` into `ScanOptions`
 - Parse error on negative offset/limit

## [0.7.10]
 - `NULLIF` function

## [0.7.9]
 - `FILTER` clause for aggregates
 - `STDDEV_SAMP` and `STDDEV_POP` aggregate functions

## [0.7.8]
 - Alias without `AS` keyword
 - `ROUND` and `SIGN` math functions

## [0.7.7]
 - Fix sum of empty set returning null
 - Fix loose equality in `IN` and `CASE`

## [0.7.6]
 - Order by column alias

## [0.7.5]
 - Throw for column not found
 - Fix mixed wildcard and select expressions

## [0.7.4]
 - Don't pass `*` to column hints

## [0.7.3]
 - Common table expressions (CTE)

## [0.7.2]
 - Export `tokenizeSql`
 - `POSITIONAL JOIN`

## [0.7.1]
 - `COALESCE` function
 - `REGEXP` functions
 - More string functions
 - `UserDefinedFunction` object type

## [0.7.0]
 - User defined functions
 - Parse options
 - Validate function args at parse time

## [0.6.1]
 - Aggregate expressions
 - Scan abort signal

## [0.6.0]
 - Column names in `AsyncRow`
 - Rename `getRows()` to `scan()`
 - `executeSql` accepts string or `SelectStatement`
 - Trig functions

## [0.5.0]
 - Row numbers in execution errors
 - Structured parse and execution errors
 - Positions in expression nodes
 - Math functions

## [0.4.8]
 - Tokenize bigints and negative numbers
 - Structured error messages
 - `INTERVAL` support
 - Current date functions

## [0.4.7]
 - Arithmetic operators in expressions
 - `JSON_OBJECT`, `JSON_VALUE`, `JSON_QUERY`, `JSON_ARRAYAGG` functions

## [0.4.6]
 - Soft equality

## [0.4.5]
 - Fix comparison of bigints

## [0.4.4]
 - Pushdown hints to `AsyncDataSource`

## [0.4.3]
 - `COUNT DISTINCT`
 - Nested function in aggregate

## [0.4.2]
 - Fix double sorting on non-grouped
 - `NOT`, `LIKE`, `IN`, `BETWEEN` operators
 - `ORDER BY RANDOM()`
 - Multi-column sort with tie-breaking

## [0.4.1]
 - Joins (#2)
 - From table alias

## [0.4.0]
 - Yield async rows
 - Refactor `AsyncRow`
 - Cached data source

## [0.3.1]
 - Scalar subquery
 - `AsyncDataSource` from generator
 - Optimize order by with limit
 - Stream `DISTINCT`

## [0.3.0]
 - Async everything (#1)
 - Subqueries
 - Named table sources
 - `REPLACE` function

## [0.2.6]
 - `CASE` expression

## [0.2.5]
 - `SUBSTRING` / `SUBSTR` function
 - Qualified stars
 - `NULLS FIRST` / `NULLS LAST`

## [0.2.4]
 - `IN` value-list
 - `CAST` expression

## [0.2.3]
 - `WHERE EXISTS`
 - `WHERE IN` subquery
 - Subqueries

## [0.2.2]
 - Rename `sql` to `query` and split up tests

## [0.2.1]
 - Fix types

## [0.2.0]
 - Pluggable `DataSource` and `RowSource`
 - Change `executeSql` signature to take an object
 - Validation

## [0.1.2]
 - `BETWEEN` operator
 - `HAVING` clause

## [0.1.1]
 - Select-list expressions

## [0.1.0]
 - Initial release
