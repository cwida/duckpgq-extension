# Reach mode in the translation of MATCH

With `duckpgq_path_finding_operator` on, the translation of `GRAPH_TABLE` hands one quantified edge of a
`MATCH` to the path-finding operator instead of translating it to SQL. The operator answers it in one of two ways:

- **Pair mode.** The translated `MATCH` yields the candidate pairs (source, destination), and the operator returns
  the length of the shortest path, or the path itself, for each pair.
- **Reach mode.** The translated `MATCH` yields the sources only, and the operator returns every vertex each source
  reaches, with its distance. The destination table is joined to that result afterwards.

For a pattern such as `(a WHERE a.id IN (...))-[e:Knows]->{1,4}(b)` the pair list is the cross product of the
selected sources with every row of `b`, although the search from a source finds all of its destinations by itself.
Reach mode exists to skip that list. This note describes when the translation takes it and what it generates. The
code is in `src/core/functions/table/match_path_finding_operator.cpp`: `PlanPathFindingOperator` decides whether
the operator takes the edge, `PlanPathFindingReach` chooses the mode, and `FinishPathFindingOperator` builds the
queries.

## 1. When the operator takes the edge

Reach mode is only considered for an edge the operator takes. `PlanPathFindingOperator` takes a quantified edge when

- the `MATCH` has one branch (the branches of a label disjunction or of a `{0,1}` edge keep the SQL translation) and
  no other edge of it went to the operator;
- the edge points right (`->`) or is undirected (`-`), and has no `WHERE` of its own and no sublabel (a sublabel
  of a quantified edge is translated to such a `WHERE`);
- the quantifier's lower bound is 0 or 1 (`*`, `+`, `{0,n}`, `{1,n}`);
- both ends of the edge table are the same vertex table.

A lower bound is met by the shortest walk at least that long (`docs/SQLPGQ_CONFORMANCE.md`, G035). With a lower
bound of 1 that is the shortest path between two different vertices, and for a vertex and itself the shortest cycle
through it, which the operator searches (section 3). From 2 on the walk may pass a vertex twice, for example there
and back over an undirected edge, and is not found by a search that visits every vertex once; such an edge keeps
the SQL translation (`iterativelengthbounded`, `shortestpathbounded`).

It then reads a CSR index on the edge table when there is a usable one (`docs/CSR_INDEX_DESIGN.md`, section 8), and
otherwise builds a CSR for the query from an endpoint subquery. The two routes number vertices differently: over an
index a vertex is its key, in a CSR built for the query it is its row id in the vertex table. A vertex row that
the open transaction inserted has a row id outside the range of the table until it is committed, so the build route
raises a `NotImplementedException` while the vertex table has such rows (the SQL translation numbers vertices by
row id as well); the index route answers the query.

## 2. The rule

`PlanPathFindingReach` runs after the whole pattern is processed, when all conditions and the destination's use are
known. It chooses reach mode when none of the following holds; each of them keeps the pair mode.

1. **A condition references the destination.** Any predicate on the destination variable counts, a key lookup
   (`b.id = 5`) as much as any other (`b.city = 'B'`), and so does the join of a further edge that continues from
   the destination. With few selected destinations each search stops early in pair mode, while a reach runs to
   exhaustion and is filtered afterwards.
2. **A condition contains a subquery.** The translation does not look into a subquery, so it cannot know whether
   it refers to the destination.
3. **A column uses the destination together with another element**, for example `a.id + b.id`, or a **window
   function** (which `MATCHNUM()` is by then) together with another element than the destination, or it **has a
   reference that the translation cannot resolve**: one inside a subquery or an unqualified name that belongs to
   more than one element or to none (`PGQHasUnresolvedReference`). A path function uses no element, so
   `path_length(p) * 2`, `path_length(p) + a.id` and `path_length(p) + b.id` are all served by reach mode. A
   reference to the alias of another column counts for nothing here: that column is judged itself.
4. **The path is used**: `element_id(p)`, `vertices(p)` or `edges(p)` occurs in a column, also inside a larger
   expression (`DeferPathFunctions` records it). A path is reconstructed per pair; the reach result has distances
   only. `path_length(p)` alone is served by reach mode.
5. **The `MATCH` has an optional segment.** The conditions of an optional segment are kept apart from the ones this
   rule examines.
6. **The source and the destination are the same variable** (a self pattern).

The mode can be switched off for tests with `SET duckpgq_path_finding_debug = 'reach=false'`; it is an internal
parameter, on by default, not a setting.

## 3. The generated queries

Pair mode, for `(a)-[e]->{l,u}(b)`:

```
outer:      SELECT <COLUMNS, over the inputs and the result>
            FROM pairs WHERE <length> BETWEEN l AND u
operator:   SELECT candidate.*, iterativelengthoperator(src, dst, <graph>) AS result      -- shortestpathoperator
            FROM candidate [, endpoints]                                                 -- when a path is projected
candidate:  SELECT <a's key or rowid> AS src, <b's key or rowid> AS dst, <inputs>
            FROM a, b, <other elements> WHERE <conditions>
```

Reach mode:

```
outer:      SELECT <COLUMNS, over the inputs, the result and b>
            FROM pairs [JOIN <destination table> b ON CAST(b.<key or rowid> AS BIGINT) = result[1]]
            WHERE result[2] BETWEEN l AND u
operator:   SELECT candidate.*, reachoperator(src, src, <graph>) AS result
            FROM candidate [, endpoints]
candidate:  SELECT <a's key or rowid> AS src, <the same> AS dst, <inputs>
            FROM a, <other elements> WHERE <conditions>
```

- `<graph>` is `V, E, '<cache key>'[, u[, l]]`, preceded on the build route by `struct_pack(src := ..., dst := ...)`
  over the endpoint subquery. Over an index there is no endpoint input and the cache key names the index. The upper
  bound `u` is passed when the quantifier has one, so the search stops at that depth. The lower bound `l` is passed
  when it is 1, after `u` or after a 0 that stands for no upper bound.
- With the lower bound 1 a search does not start with its source reached: it finds the source again at the length
  of the shortest cycle through it, or not at all. A pair of a vertex with itself then has that length, and that
  cycle as its path, instead of length 0, and a reach lists the source at that length. A self-loop is a cycle of
  length 1, and an undirected edge one of length 2 for both of its ends. A pair of a vertex with itself is not
  searched from both ends, whose two sides would start at the same vertex, but from the source.
- The destination table is left out of the candidate query (`PathFindingOperatorPlan::IsReachDestination`). The
  marker keeps its two endpoint arguments; the second repeats the source and the operator ignores it.
- The columns are computed in the outer query, in both modes (`PGQComputeAfterOperator`). The candidate query passes
  the element columns they read as inputs under generated names, so that columns of the same name do not meet
  there; in reach mode the columns of the destination come from its table instead. `path_length(p)` becomes
  `result[2]` in reach mode, wherever it stands in the expression. What depends on the matches cannot be computed
  before the operator: the candidate query holds the sources, or the pairs with those without a path, so a window
  function (`MATCHNUM()` is `row_number() OVER ()` by then) or an aggregate would range over the wrong rows there.
- Unqualified names are resolved before the operator is planned (`PGQPrepareOperatorColumns` in
  `match_operator_columns.cpp`), in the order of DuckDB's binder. A column of exactly one element table is qualified
  with its variable. A name that no element table has can be the alias of another column (`a.id AS x, x + 1 AS y`);
  it stays as written and is resolved in the outer query, where that column is.
- A column with a reference that is still unresolved (section 2, rule 3) is computed in the candidate query and
  passed through as a whole. That is not possible when it also needs the outer query: with a path function in the
  same column `DeferPathFunctions` leaves the path to the SQL translation, and with a window function or a reference
  to an alias in the same column, or an aggregate in any column, `PGQPrepareOperatorColumns` leaves the whole
  `MATCH` to it.
- The destination table is joined only when a column uses it. A query that projects nothing of the destination, such
  as a count per source, has no join.
- The join column is the vertex key over an index and `rowid` on the build route, matching what the operator
  returns on that route.
- The bounds are also a filter on `result[2]`, `BETWEEN l AND u`, or `>= l` without an upper bound. With `{0,u}` the
  source itself is in the result at length 0; with `{1,u}` it is there only at the length of a cycle.
- The function also moves conditions on the destination to the outer query. Under the rule of section 2 there are
  none.

## 4. What the operator returns in reach mode

`reachoperator` is a marker function (`src/core/functions/scalar/reach_operator.cpp`) with the argument forms of
`iterativelengthoperator`; the optimizer rule replaces it by the operator in the mode `REACH`. For each input row it
yields one row per vertex the source reaches, with the input row's columns repeated and the result `[dst, len]`, a
`LIST(BIGINT)`:

- `dst` is the vertex, as its key over an index and as its row id otherwise;
- `len` is the hop distance; the source itself is in the result at distance 0, or, when the marker's lower bound is
  1, at the length of the shortest cycle through it if there is one.

The result is a list and not a struct because DuckDB's optimizer pulls the extraction of a struct field up through
projections, which fails on the marker's column.

A reach always searches forward, from the source. Over an index a source key that the index does not know (a
vertex without edges) reaches only itself, and nothing when the lower bound is 1. The operator keeps every source's reached set until it is emitted and
charges it to a budget derived from `memory_limit` (`ReachResultBudget`); a result that does not fit fails the query
with an out-of-memory error.

## 5. Paths in pair mode

A `MATCH` that uses the path stays in pair mode, with `shortestpathoperator`, whose result is the list
`[v0, e0, v1, ..., vk]`. The outer query derives `path_length(p)` as half its length, `vertices(p)` and `edges(p)`
as its even and odd positions, and `element_id(p)` as the list itself.

`vertices(p)` and `element_id(p)` name a vertex by its key on both routes. Over an index the operator returns keys.
On the build route the path holds row ids of the vertex table, and the outer query wraps it in
`duckpgq_path_vertex_keys`, which replaces each vertex row id by the key of that row. The row ids stay when the
vertex key has several columns or is not an integer that fits a `BIGINT`. Edges are row ids of the edge table on
both routes.

## 6. Limits

- One quantified edge per `MATCH` goes to the operator, so at most one reach.
- Any predicate on the destination keeps the pair mode, also one that selects most of the vertex table. The rule
  does not estimate selectivity.
- A reach returns every vertex in the CSR that the source reaches. Over an index that is used with
  `duckpgq_csr_index_requires_foreign_key` off, that can include a key with no row in the vertex table; such a row
  is dropped only when the destination table is joined.
- Paths are not available in reach mode.
