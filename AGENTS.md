# AGENTS.md

This file is for people and for coding agents working on DuckPGQ. It says where code goes, what to reuse and which
conventions a change is held to. Sections 1 to 8 describe the code as it is; section 9 lists where it deviates from
what it should be, and section 10 states the rules. For C++ style, naming, the vector API and error handling in
general, `duckdb/AGENTS.md` and `duckdb/CONTRIBUTING.md` apply as if this were DuckDB's tree; they are not repeated
here.

## 1. Overview

DuckPGQ is a DuckDB extension for SQL/PGQ (ISO/IEC 9075-16): property graphs defined over tables, `GRAPH_TABLE (g
MATCH ... COLUMNS (...))` pattern matching with path finding, and graph algorithms as table functions. It does not
patch DuckDB. It adds a grammar extension for the syntax, and translates every graph query into an ordinary DuckDB
query plus a few scalar functions that build and search a CSR (compressed sparse row) of an edge table.

Design notes: `docs/GRAMMAR_EXTENSION.md` (syntax and how it is wired in), `docs/SQLPGQ_CONFORMANCE.md` (what
`GRAPH_TABLE` supports per feature ID and the choices made where the standard leaves them open),
`docs/FACTORIZED_JOINS.md` (the optimizer rule), `docs/UPDATING.md` (bumping DuckDB).

## 2. Build, test, format

```bash
GEN=ninja make release                              # build/release: duckdb, unittest, the loadable extension
GEN=ninja make reldebug                             # with debug info, for profiling and debuggers
./build/release/test/unittest 'test/sql/path_finding/*'   # one directory; one filter per invocation
./build/release/test/unittest test/sql/conformance/G070_label_disjunction.test
./build/release/test/unittest 'test/sql/*'          # the whole SQL suite, about 10 minutes
make test_cpp                                       # C++ API tests in test/cpp, after make release; not run by CI
make test_configs                                   # the SQL suite under DuckDB's statement verification, as CI runs it
make format-fix                                     # clang-format; CI fails on any drift
```

What is particular to this extension:

- The grammar is activated per connection. Every connection, and every sqllogictest after `require duckpgq`,
  `load` or `reconnect`, needs `SET active_grammar_extensions = ['duckpgq'];` before PGQ syntax; `restart` keeps
  the settings of the connection, so a test of what works without the grammar resets it.
  DuckDB parses a whole batch before it runs the `SET`, so the `SET` cannot share a batch with the PGQ statements.
- The test runner registers the extension itself. The CLI loads it from its file:
  `build/release/duckdb -unsigned`, then `LOAD 'build/release/extension/duckpgq/duckpgq.duckdb_extension';` and
  the `SET` above. A coding agent starts the CLI with `-no-agent` as well: in its agent mode the CLI plans every
  statement once before running it, which a user's CLI does not do (cwida/duckpgq-extension#360).
- SQL `PREPARE` accepts a `GRAPH_TABLE` query, with parameters (`test/sql/prepared_statement.test`), but not
  `CREATE`, `ALTER` or `DROP PROPERTY GRAPH`, which DuckDB rejects with `EXTENSION_STATEMENT is not a preparable
  statement`. Clients that prepare every statement (`duckdb_prepare`, `Connection::Prepare`) do prepare those
  three, and that path is only reachable from C or C++: a test in `test/cpp/`, or a small program linked against
  `build/release/src/libduckdb` that opens the database with `allow_unsigned_extensions` and loads the file as
  above.
- `.github/duckdb-version` and the `duckdb` submodule commit must be equal; bump them only on purpose.
- MSVC is a CI target: no compiler intrinsics, use DuckDB's operators (`TryAddOperator` and friends).

## 3. The path of a query

```
SQL text
   ↓  DuckDB PEG parser + the `duckpgq` GrammarExtension            src/core/parser/*.gram, *_grammar.cpp
   ├─ CREATE / ALTER / DROP PROPERTY GRAPH
   │     → ExtensionStatement(DuckPGQParseData{CreateStatement | DropStatement})
   │     ↓  ParserExtension plan callback duckpgq_plan               src/core/parser/duckpgq_parser.cpp
   │     │  stores the parse data in DuckPGQState::parse_data, plans a table function
   │     ↓  create_property_graph / alter_property_graph / drop_property_graph (bind takes the parse data)
   │     ↓  DuckPGQState::StagePropertyGraph → TransactionCommit → __duckpgq_internal (other connection)
   ├─ DESCRIBE / SHOW / SUMMARIZE PROPERTY GRAPH → SELECT * FROM describe_/summarize_property_graph('g')
   └─ GRAPH_TABLE (g MATCH ... COLUMNS ...)
         → TableFunctionRef duckpgq_match(), MatchExpression carried in bind_info (DuckPGQMatchInfo)
         │  stored (a view in a file, a serialized statement) as duckpgq_match('<the clause as text>')
         ↓  PGQMatchFunction::MatchBindReplace                       src/core/functions/table/match.cpp
         │  graph from DuckPGQState, PGQExpandLabelDisjunctions → TranslateMatch per branch (UNION ALL BY NAME)
         ↓  a SubqueryRef: joins of vertex and edge tables, and for quantified edges CTEs that call
         │  create_csr_vertex/create_csr_edge(csr_id, ...) and WHERE/SELECT calls to iterativelength(...),
         │  shortestpath(...), iterativelengthbounded/shortestpathbounded(...)
         ↓  DuckDB binder, planner, built-in optimizers
         ↓  FactorizedJoinOptimizer (OptimizerExtension, every query)  src/core/optimizer/
         │  → LogicalFactorizedGroupJoin → PhysicalFactorizedGroupJoin  src/core/operator/
         ↓  execution: the CSR is built in DuckPGQState::csr_list by the create_csr_* scalars, searched by the
            path-finding scalars, and erased at DuckPGQState::QueryEnd (csr_to_delete)
```

The graph algorithms (`pagerank`, `personalized_pagerank`, `weakly_connected_component`, `strongly_connected_component`,
`local_clustering_coefficient`, `dijkstra`, `bellman_ford`, `graph_coloring`, `label_propagation`, `k_hop_neighborhood`,
`astar`, `k_core`, `triangle_count`, `hits`) take the same last
steps: their table function's `bind_replace` returns a query with a CSR CTE and a call to the scalar kernel.

## 4. The parts

**Entry and registration.** `src/duckpgq_extension.cpp` is the extension entry point; `src/core/module.cpp`
calls `Register` of `CoreTableFunctions` (`src/include/duckpgq/core/functions/table.hpp`), `CoreScalarFunctions`
(`scalar.hpp`), `CorePGQParser`, `CorePGQPragma` and `CoreOptimizer`. Each new function gets a
`Register...` member there, and every new source file is listed in the `CMakeLists.txt` of its directory.
Headers are under `src/include/`; `src/include/duckpgq/` mirrors the directories of `src/` (the headers of
`src/core/functions/table/` are in `src/include/duckpgq/core/functions/table/`). There is no top-level `include/`.

**Connection state** (`src/duckpgq_state.cpp`, `src/include/duckpgq_state.hpp`). `DuckPGQState` is a
`ClientContextState` registered under `"duckpgq"` and reached only through `GetDuckPGQState(context)`
(`duckpgq_utils.cpp`), which creates it and runs `EnsureInitialized` (load the persisted graphs from
`__duckpgq_internal` if it exists; only `CREATE` and `ALTER PROPERTY GRAPH` create that table, through
`InitializeInternalTable`, so a read leaves the database unchanged). It owns the registry of property graphs (`registered_property_graphs`, keyed by name, with an
undo log for the transaction hooks), the hand-over of a parsed DDL statement to its table function
(`parse_data`), and the CSRs of the running query (`csr_list`, `csr_lock`, `csr_to_delete`, `NextCSRId`). It does
not translate or validate graphs.

**Parse tree** (`src/parser/`, `src/include/duckpgq/parser/`). The data the grammar produces and the catalog of graphs
stores: `CreatePropertyGraphInfo`, `AlterPropertyGraphInfo`, `DropPropertyGraphInfo`, `PropertyGraphTable` (one
element table: keys, labels, properties), `MatchExpression`, `PathPattern`, `PathReference` with `PathElement`
and `SubPath`, and `GraphTableRef`, the table reference of a `GRAPH_TABLE` clause, with the `DuckPGQMatchInfo` that
carries its `MatchExpression`. Each has `ToString`, `Equals`, `Copy` and, where it is stored,
`Serialize`/`Deserialize`. The `ToString` of a `GRAPH_TABLE` clause is text that parses to the same clause: it is
the SQL of a view over it, and what `GraphTableRef::Serialize` stores, as the argument of a call of `duckpgq_match`.
The same holds for `CREATE`, `ALTER` and `DROP PROPERTY GRAPH`, and a `Copy` shares
nothing with its original. CI runs the SQL suite from copies, from printed text and serialized (`make test_configs`,
`docs/GRAMMAR_EXTENSION.md`). No catalog access and no translation logic belong here.

**Grammar and planning of statements** (`src/core/parser/`). The `.gram` files under `grammar/` (embedded at build
time), the transforms that turn parse results into the parse tree (`create_property_graph_grammar.cpp`,
`graph_table_grammar.cpp`, `graph_management_grammar.cpp`), `duckpgq_grammar_extension.cpp` that combines them, and
`duckpgq_parser.cpp`, whose plan callback maps a DDL statement to its table function. A transform checks only
what the syntax decides; anything that needs the catalog or the graph is checked at bind time.

**Table functions** (`src/core/functions/table/`). Three kinds share this directory:

- DDL and introspection: `create_property_graph.cpp`, `alter_property_graph.cpp`, `drop_property_graph.cpp`,
  `describe_property_graph.cpp`, `summarize_property_graph.cpp`. They validate against the catalog and change graphs
  only through `DuckPGQState::StagePropertyGraph`.
- The `GRAPH_TABLE` translation: `PGQMatchFunction`, declared in `match.hpp`, with one file per stage. The class
  holds only the steps that more than one file calls, grouped in `match.hpp` by the file that defines them; a helper
  that one stage alone uses is local to that stage's file, and a free function that stages share is declared in the
  header of the stage that defines it (`match_edge_joins.hpp`, `match_path_finding.hpp`, ...). `match.cpp` holds the entry, `MatchBindReplace`, which expands the
  branches and unions their translations, and `TranslateMatch`, a sequence of named steps over one branch, with
  `ProcessPathList`, which walks a path pattern. The labels of element patterns written without one are resolved,
  and the sublabel filters and `CheckInheritance` applied, in `match_element_labels.cpp`
  (`PGQResolveElementLabels`); property references are normalized, checked and resolved to columns in
  `match_property_refs.cpp`; label disjunctions are expanded into branches in `match_label_disjunctions.cpp`
  (`PGQExpandLabelDisjunctions`); the joins of a single edge (`AddEdgeJoins`, the `UNION ALL` of an undirected edge)
  are in `match_edge_joins.cpp`, those of quantified edges (`AddPathFinding`, `GetPathFindingCSR`, the
  shortest-path CTEs of named paths) in `match_path_finding.cpp`, and an edge quantified with `?` in
  `match_optional_segment.cpp`; `VertexEliminationPlanner` (`match_vertex_elimination.hpp`) is in
  `match_vertex_elimination.cpp`. `ELEMENT_ID`, `MATCHNUM` and bare element variables are rewritten in
  `match_element_rewrite.cpp` (`PGQRewriteMatchFunctions`), which hands the predicates on element variables
  (`IS DIRECTED`, `IS LABELED`, `IS SOURCE OF`, `IS DESTINATION OF`, `ALL_DIFFERENT`, `SAME`, `PROPERTY_EXISTS`) to
  `match_element_predicates.cpp` (`PGQRewriteElementPredicate`); the stars of `COLUMNS` are expanded in
  `match_column_stars.cpp` (`PGQExpandColumnStars`). `match_zero_length.cpp` expands `{0,1}` edges into the branches that take the edge
  once and zero times (`PGQExpandZeroOrOneEdges`, after the label disjunctions) and binds the variable of a `{0,0}`
  edge to nulls (`PGQBindZeroLengthEdges`). `match_repeated_vertex.cpp` gives the vertex after a quantified edge
  that returns to the same variable, `(a)-[e]->{1,5}(a)`, a generated variable equal to it on the rowid
  (`PGQSeparateRepeatedPathEndpoints`), so that path finding sees two endpoints. `match_endpoint_conditions.cpp`
  moves the conditions of the `WHERE` after the pattern that restrict an endpoint of a searched edge into its
  shortest-path CTE (`PGQTakeEndpointConditions`). The path functions of a path
  variable are translated in `match_path_functions.cpp` (`CheckNamedSubpath`). `match_path_finding_operator.cpp`
  holds what the path-finding operator adds behind `duckpgq_path_finding_operator`: `PlanPathFindingOperator` takes
  a quantified edge out of the SQL translation, and `FinishPathFindingOperator` wraps the translated MATCH in the
  queries that run the operator; the stages share a `PathFindingOperatorPlan`. `match_operator_columns.cpp` holds what
  the operator needs to know of the columns of `COLUMNS`: it resolves their unqualified names and aliases and decides
  whether they can be computed around the operator (`PGQPrepareOperatorColumns`). `ANY CHEAPEST` with its `COST` and
  `path_cost(p)` are translated in `match_cheapest_path.cpp` (`PGQMatchFunction::CheapestPathCost`, over the
  weighted CSR of `GetPathFindingCSR`).
  A stored reference arrives as the text of its clause, `duckpgq_match('GRAPH_TABLE (...)')`, which
  `match_clause_text.cpp` parses back into the pattern (`PGQParseClauseText`).
- Algorithm front ends: `pagerank.cpp` (`pagerank` and `personalized_pagerank`), `weakly_connected_component.cpp`, `strongly_connected_component.cpp`,
  `local_clustering_coefficient.cpp`, `graph_coloring.cpp`, `label_propagation.cpp`, `k_hop_neighborhood.cpp`,
  `astar.cpp`, `k_core.cpp`, `triangle_count.cpp`, `hits.cpp`, and `single_source_cheapest_path.cpp` (`SingleSourceCheapestPathFunction`, one class for `dijkstra`,
  `bellman_ford` and any other cheapest-path search from one source), each a `bind_replace` that builds SQL; and `pgq_scan.cpp`, the inspection functions `get_csr_v/e/w` and
  `get_pg_vtablenames/etablenames/vcolnames/ecolnames`.

**Scalar functions** (`src/core/functions/scalar/`, bind data in `src/core/functions/function_data/`, headers in
`src/include/duckpgq/core/functions/function_data/`). The execution kernels: CSR
construction (`csr_creation.cpp`: `create_csr_vertex`, `create_csr_edge`), `delete_csr`, `csr_get_w_type`, path
finding (`iterativelength.cpp`, `shortest_path.cpp` with the bounded variants, `cheapest_path_length.cpp`, and
`iterativelength2`, `iterativelength_bidirectional`, `reachability`, which the translation does not generate), and
the algorithm kernels (`pagerank.cpp`, for both PageRanks, `weakly_connected_component.cpp`, `strongly_connected_component.cpp`,
`local_clustering_coefficient.cpp`, `dijkstra.cpp`, `bellman_ford.cpp`, `graph_coloring.cpp`, `label_propagation.cpp`,
`k_hop_neighborhood.cpp`, `astar.cpp`, `k_core.cpp`, `triangle_count.cpp`, `hits.cpp`, with `hits_hub` and `hits_authority` reading one run). A kernel whose only bound argument is
the CSR id binds with `CSRIdFunctionData::Bind` (`csr_id_function_data.hpp`). A cheapest-path search from one source is only its search function, registered with
`CreateSingleSourceCheapestPathFunction` (`single_source_cheapest_path.cpp`), which owns the bind, the once-per-query
state and the output. They read the CSR by the id in their first argument. No SQL generation and no graph lookups belong here.

**Optimizer and operator** (`src/core/optimizer/`, `src/core/operator/`). `FactorizedJoinOptimizer` rewrites
aggregates over n:m joins, for every query on the connection (`docs/FACTORIZED_JOINS.md`); it may emit
`LogicalFactorizedGroupJoin`, which plans to `PhysicalFactorizedGroupJoin`. They know nothing of property graphs.

**Path-finding operator and CSR index** (behind `duckpgq_path_finding_operator`; `docs/REACH_MODE_MATCH_PLANNING.md`,
`docs/CSR_INDEX_DESIGN.md`). The translation emits the marker functions of
`src/core/functions/scalar/iterativelength_operator.cpp`, `shortest_path_operator.cpp` and `reach_operator.cpp`, which
never execute: `path_finding_optimizer_rule.cpp` (`src/core/optimizer/`) replaces each with `PhysicalPathFinding`.
The operator is in `src/core/operator/`, one file per stage (`path_finding_sink.cpp`, `path_finding_finalize.cpp`,
`path_finding_batch_events.cpp`, `source_grouped_schedule_event.cpp`, `path_finding_source.cpp`), with the kernels in
`iterative_length/`, `bidirectional_pair_search.cpp` and `bfs_state.cpp`, and the CSR it builds for a query in
`local_csr/` and `path_finding_csr_build.cpp`. `path_finding_strategy.cpp` reports the route and kernel of the last
query. The CSR index (`CREATE INDEX ... USING CSR`) is `src/core/index/csr_index.cpp`, with its inspection and
maintenance functions in `csr_index_functions.cpp`. The settings and the table of internal thresholds are in
`src/core/option/duckpgq_option.cpp`.

**Pragmas** (`src/core/pragma/`). `PRAGMA show_property_graphs` and `PRAGMA create_vertex_table(...)`, both query
substitutions.

**Utilities** (`src/core/utils/`, `src/include/duckpgq/core/utils/`). Shared helpers, listed in section 6.

**Tests** (`test/`). `test/sql/<area>/` by area: `create_pg`, `grammar_extension`, `pattern_matching`,
`path_finding`, `conformance` (one file per SQL/PGQ feature group, see its `README.md`), `scalar`, `pragma`, `cte`,
`snb` (LDBC SNB queries on `data/`); `test/cpp/` for prepared property graph statements and the text form of `GRAPH_TABLE`; `test/python`,
`test/nodejs` for clients.

## 5. Where things go

**A graph algorithm.** The kernel is a scalar function in `src/core/functions/scalar/<name>.cpp` with its bind
data in `src/core/functions/function_data/` (header in `src/include/duckpgq/core/functions/function_data/`), registered in `CoreScalarFunctions`. The user-facing table function
`<name>(graph, vertex_label, edge_label)` goes in `src/core/functions/table/<name>.cpp`; its `bind_replace` uses
`ValidateVertexAndEdgeTable` (which reads the three arguments, rejects a NULL one, and finds the graph with
`DuckPGQState::GetPropertyGraph` and the tables by label; `ValidateSingleSourceEdgeTable` also checks a source
vertex argument, `GetStringArgument` reads a further string argument the same way, and `GetNamedParameter` an
option with its default),
`CreateSelectNode`, `CreateTableFunctionSubquery` and a CSR CTE builder (`CreateDirectedCSRCTE`,
`CreateUndirectedCSRCTE`), the way `personalized_pagerank` in `pagerank.cpp` does. Take the CSR id from
`DuckPGQState::NextCSRId` and pass it to both the CTE builder and `CreateSelectNode`; an algorithm without further
vertex or property arguments is that whole query in one call of `CreateDirectedAlgorithmQuery` or, over the undirected
CSR, `CreateUndirectedAlgorithmQuery` (both pass constant options on to the kernel as extra arguments), the way `pagerank` and `k_core.cpp` do. An algorithm that does
not depend on the direction of the edges (`weakly_connected_component`) takes the directed CSR, which is cheaper to
build. Keep the working state out of the bind data
(cwida/duckpgq-extension#435), and
compare results with networkx, igraph or Neo4j GDS on a graph large enough to matter. Tests in `test/sql/scalar/` or a new `test/sql/algorithms/`.

**A pattern feature in `MATCH`.** Read the feature's row in `docs/SQLPGQ_CONFORMANCE.md` first. Syntax: a rule in
`grammar/graph_table.gram` and its transform in `graph_table_grammar.cpp`; the new information is a field of the
parse-tree class it belongs to (`PathElement`, `SubPath`, `PathPattern`, `MatchExpression`), with `Copy`, `Equals`
and `ToString` extended; `make test_cpp` checks over every `GRAPH_TABLE` clause in `test/sql` that the printed
clause parses to an equal one, and `make test_configs` runs the suite from printed text, from copies and serialized.
Views in database files hold the printed text, so the grammar keeps accepting what earlier versions printed.
Translation: a function in the `match_<stage>.cpp` of the stage it extends, or a file of its own under
`src/core/functions/table/`, that `TranslateMatch` or `ProcessPathList` calls; `match.cpp` gets the call only.
An unsupported combination raises `NotImplementedException` naming the construct. Tests in
`test/sql/conformance/G<id>_<name>.test`, and the inventory row and progress log of the conformance document are
updated.

**A DDL statement.** A rule in `grammar/create_property_graph.gram` or `graph_management.gram` and its transform; an
info class in `src/parser/parsed_data/` wrapped in an `ExtensionStatement` with `DuckPGQParseData`; a case in
`duckpgq_plan_statement` (`duckpgq_parser.cpp`); a table function in `src/core/functions/table/` whose bind takes
the statement with `DuckPGQState::TakeParseData`. Graph changes go through `StagePropertyGraph`, so the transaction hooks persist and roll
them back. A new persisted field is a column of `__duckpgq_internal` added in `CreateInternalTable` with
`ADD COLUMN IF NOT EXISTS`, so that older databases still load; `docs/GRAMMAR_EXTENSION.md` is updated. The info
class prints the statement as text that parses to it and copies every field (`make test_configs` runs the suite
both ways; `test/sql/grammar_extension/property_graph_statement_text.test`).

**A setting.** `config.AddExtensionOption` in the `Register` function of the component that reads it, the name
`duckpgq_<what>` as a `SETTING_NAME` constant on its class, read with `context.TryGetCurrentSetting`. Existing
settings: `duckpgq_factorized_joins`, `duckpgq_factorized_join_operator`, `duckpgq_factorized_join_directory`
(`factorized_join_optimizer.cpp`), `duckpgq_vertex_join_elimination` (`VertexEliminationPlanner`, registered in
`match.cpp`), and
`duckpgq_path_finding_operator`, `duckpgq_csr_index_requires_foreign_key`, `duckpgq_csr_index_fold_ratio`. The
translation of MATCH, the optimizer rule, the path-finding operator and the CSR index all depend on those three, so
their component is `CorePGQOptions` (`src/core/option/duckpgq_option.cpp`): it registers them, names them with its
`..._SETTING_NAME` constants and is the only code that reads them from the context; the other components call its
typed getters (`GetPathFindingOption`, `GetCSRIndexRequiresForeignKey`, `GetCSRIndexFoldRatio`). Test both values.
The operator's internal thresholds are not settings: they are constants in the table of that file, which a test overrides through
`duckpgq_path_finding_debug = 'key=value,...'` when a small graph has to reach the code a threshold keeps for a
large one. A new threshold is an entry of that table, not a new setting.

**A test.** A sqllogictest in the `test/sql/` directory of the area, starting with `require duckpgq` and the `SET`
of section 2; slow ones as `.test_slow`; rows of `query ... rowsort` in sorted order. Test the error cases, not only
the result. A prepared `GRAPH_TABLE` query is tested with SQL `PREPARE` in a sqllogictest; a prepared `CREATE`,
`ALTER` or `DROP PROPERTY GRAPH` goes in `test/cpp/`. After `SET debug_verify_statement = 'reparse_statement'` a
sqllogictest runs each statement from its printed text (`test/sql/grammar_extension/graph_table_to_string.test`).

## 6. What to reuse

- **SQL text.** `DuckPGQSQL` (`duckpgq_sql.hpp`): `Identifier`, `StringLiteral`, `QualifiedTableName`, `TableRef`,
  `Column` quote correctly; `CountTable` (rows of an element table) and `CSRCountQuery`/`CSRCountTableRef`/`CSRCountColumn`
  (the always-zero count that makes a query depend on a CSR CTE) build the recurring subqueries; `ParseSelect`, `ParseCTE`, `ParseSubqueryRef`, `ParseFromTableRef`, `ParseExpression`
  turn generated text into AST nodes with an error that says which query failed. Generated SQL is built from these,
  never by concatenating raw names.
- **AST helpers.** `duckpgq_utils.hpp`: `CreateColumnRefExpression`, `CreateBaseTableRef`, `CreateSelectNode`,
  `CreateTableFunctionSubquery`, `GetPropertyGraphTableEntry` (catalog entry of an element table; throws for a view
  or a missing catalog), `TryGetPropertyGraphTableEntry` and `TryGetTableEntry` (null for anything that is not a
  table), `TryGetCatalogEntry` (the same for an entry of any type).
- **CSR construction.** `compressed_sparse_row.hpp`: `CreateDirectedCSRCTE` (with `weight_sql` for a weighted
  CSR, and `CreateDirectedAlgorithmQuery`, the table function query around it), `CreateUndirectedCSRCTE` (and
  `CreateUndirectedAlgorithmQuery`) and their
  `Heterogeneous` forms (edge tables between two vertex tables, numbered by `PathFindingSourceCountSQL` /
  `PathFindingVertexCountSQL`), `CSRFilteredEdgesSQL` for a CSR over filtered edges, `EdgeEndpointsJoinSQL` (the
  join of edges to their source and destination vertices on all key columns, which every builder uses), and the
  `CSR` class itself.
  In `match_path_finding.cpp`, `GetPathFindingCSR` shares one CSR between quantified edges with the same table, direction and
  filter.
- **Weighted searches.** `weighted_csr.hpp`, for the table functions (`dijkstra`, `bellman_ford`, `astar`): `GetNumericProperty`
  (a property checked to be a number) and `CreateWeightedCSR` (the weighted CSR CTE over the edges with a weight);
  the rowid of a vertex given by its key is `SourceVertexRowidSQL` (`duckpgq_utils.hpp`). `weighted_search.hpp`, for their kernels:
  `WeightedSearchHeap` (a min-heap counted against `memory_limit`), `CheckNonNegativeWeights`, `AddPathLength`.
- **State.** `GetDuckPGQState`; `DuckPGQState::GetPropertyGraph` / `TryGetPropertyGraph` (with the catalog and
  schema check) and `ResolvePropertyGraphName`; `StagePropertyGraph`; `TakeParseData` (the parsed DDL statement for
  its table function's bind; throws a `BinderException` when the function was called from SQL); `NextCSRId`; the CSR
  accessors, which all take `csr_lock`: `GetCompleteCSR`, the CSR of every kernel that searches one, which raises an
  `InvalidInputException` when it is missing or its vertices are not built and completes one that no edge reached as
  a graph without edges; `GetCSR`, the same check without the completion, for the functions that inspect a CSR
  (`get_csr_*`, `csr_get_w_type`); `TryGetCSR`, null when missing, for the kernels to which a missing CSR is a graph
  without edges; `csr_to_delete`. A kernel reads the offsets of a complete CSR with `CSR::Offsets()`.
- **Scalar kernels.** `BindCSRId` (`duckpgq_utils.hpp`) checks and registers the CSR id argument in a bind, and
  `BindConstantArgument` evaluates a further argument that must be constant;
  `ComputeCSRVertexValues<T>` (`csr_vertex_values.hpp`) computes a per-vertex result once per query, under a lock,
  into a slot per CSR and kernel (and per source for `personalized_pagerank` or per options for `pagerank`: the overload with a slot name) that `DuckPGQState` drops with the CSR, so the result stays out of the bind data and
  every thread reads the same values (`graph_coloring.cpp`, `pagerank.cpp`, `label_propagation.cpp`, `weakly_connected_component.cpp` and `strongly_connected_component.cpp` use both).
  `RenumberDensely` (`dense_numbering.hpp`) numbers communities 0, 1, ... in rowid order of their first vertex.
- **Multi-lane searches.** `RunLaneSearches` and `ExecuteLaneSearches` (`lane_search.hpp`) answer one search per row,
  `LANE_LIMIT` rows at a time on bit lanes, with NULL and equal endpoints, the passes and the interrupt checks in one
  place; a search supplies the expansion step and what it writes per row (`iterativelength`, `iterativelength2`,
  `iterativelengthbidirectional`, `shortestpath`). They reject a vertex count other than the CSR's and answer a row
  with NULL when an endpoint is NULL or not a vertex (`IsLaneSearchRow`). `ExpandLanes` is the BFS step, with an edge visitor for a search that records more per edge
  (the parents of `shortestpath`).
- **Interrupts.** `InterruptChecker` (`interrupt_checker.hpp`) for the loops of a kernel, see section 8.
- **Memory.** `DuckPGQMemoryReservation` (`memory_reservation.hpp`), see section 7. `TrackedVector<T>`
  (`tracked_vector.hpp`) for a stack, heap or result list that grows while the query runs, and `DuckPGQBitmap` for a
  per-vertex bit set; both reserve their memory themselves.
- **Patterns the code follows.** Graph queries become SQL through `bind_replace`, so DuckDB plans, parallelises and
  optimises them; a new physical operator is the exception (the factorized join) and needs a design note. A CSR is
  built by a CTE that calls `create_csr_*`; the functions that read it are made to depend on it through the
  always-zero `temp` column of that CTE. Labels are resolved on the parsed pattern before any join is built
  (`PGQResolveElementLabels`). The vertex-edge joins are collected in a `VertexJoinMap` and emitted at the end of
  `TranslateMatch`, so that `VertexEliminationPlanner` can leave out vertex tables that are joined only for their
  key; a new join between a vertex and an edge goes through that map.

## 7. Memory

The rule: whatever grows with the data (the CSR, frontiers, per-vertex or per-edge arrays, buffers of paths) is
allocated through DuckDB, so that `memory_limit` applies and `duckdb_memory()` shows it under
`MemoryTag::EXTENSION`: the buffer manager's allocator, a reservation with the buffer manager, or the temporary
memory manager inside an operator.

How it is done today: `DuckPGQMemoryReservation` wraps `BufferManager::ReserveMemory` (which accounts under
`MemoryTag::EXTENSION`) and frees it on destruction. The bytes are reserved first, then allocated with `new[]` or
`std::vector`; a request over the limit fails with an Out of Memory Error before the allocation.

Every reservation goes through `DuckPGQReservedMemory` (`memory_reservation.hpp`), one object per database that sums
what DuckPGQ has reserved. It rejects a request that does not fit under `memory_limit` next to that sum before the
buffer manager sees it: `ReserveMemory` counts a request as used memory while it evicts blocks for it, so a request
that can never fit would make the allocations of other queries fail until it is given up. Do not call
`ReserveMemory` directly. Memory that is in use already and must not fail a commit or a read (`MemoryReservation` in
`managed_array.hpp`, for the CSR index) goes through `DuckPGQReservedMemory::Account`, which counts it beyond the
limit when it does not fit. A request that fails only because of memory DuckDB itself holds still has that effect, and
so has a buffer allocated from the buffer manager (`ManagedArray`, `BFSWorkingSet`), which the sum does not include.

Tracked:

- The CSR: `v`, `e`, `edge_ids`, `w`, `w_double` (`CSR::memory`, reserved in `csr_creation.cpp`).
- The working arrays of `iterativelength`, `iterativelength2`, `iterativelength_bidirectional`, `reachability`,
  `shortestpath`, `shortestpathbounded`, `iterativelengthbounded`, `cheapest_path_length`, `dijkstra`,
  `bellman_ford`, `k_hop_neighborhood`, `astar` and `local_clustering_coefficient`.
- The working arrays and the results of `graph_coloring`, `pagerank`, `personalized_pagerank`, `label_propagation`,
  `k_core`, `leiden`, `triangle_count`, `hits`, `weakly_connected_component` and `strongly_connected_component`.
- The hash table of `PhysicalFactorizedGroupJoin`, which is DuckDB's `RadixPartitionedHashTable`.
- The CSR the path-finding operator builds for a query: the arrays of every partition are buffers of the database's
  buffer manager (`ManagedArray`), and `v`, the row ids and the predecessors of the reverse side (`PullCSR`) are
  reserved before they are allocated. The buffers of the forward and the reverse build grow by appending and are
  reserved in steps of 64 KiB (`DuckPGQSteppedMemoryReservation`, one per build partition or thread); the sort
  arrays of a partition are reserved at the partition's size.
- The searches of the operator: the lane sets (`BFSWorkingSet`, buffers of the buffer manager) and the frontier
  lists of sparse lane levels; the per-vertex arrays of a search from one source (`BytesPerVertex`), its frontier
  lists (in steps, per level) and the paths it extracts (in steps, per path); the bitmaps and the lists of a search
  from both ends (`BidirectionalPairSearch`, `PairSearchScratchPool`); the reach results, entries and the byte
  form, through `ReachResultBudget`, which reserves what it is charged and keeps its own cap as a second bound.
- The CSR index (`docs/CSR_INDEX_DESIGN.md`, section 10): the epochs, the change log and the overlay of a snapshot,
  and of a build the edge lists, the buckets, the sort and merge arrays and the dictionary's bitmap.

Not tracked:

- The key directory of `PhysicalFactorizedGroupJoin` (`new int64_t[directory_range]` per thread and two shared
  arrays). The optimizer only chooses it when the worst case stays under 2^23 entries and a sixteenth of
  `memory_limit` (`GetDirectoryBounds`).
- Of the path-finding operator, what is kept per pair of the query rather than per vertex or edge: the
  destinations registered with a search (`SourceGroupTargets`, `TargetDistances`, `pending_targets`), the rows and
  output states of the source groups, and the events and tasks of the scheduler. They are a few words per pair next
  to the pairs themselves, which DuckDB holds in a `ColumnDataCollection`; counting them needs a reservation
  threaded through the scheduling code.
- Of a stepped reservation, the last step that is not yet full (under 64 KiB each), and of every `vector` that
  grows by appending the capacity beyond its size (up to twice the bytes counted). The reach recorder of the lanes
  charges its entries in blocks of 2^20 and at the end of a level, so up to a block per worker is charged after it
  is filled.
- Of a CSR index: the temporaries with which a build emits one partition (arrays of the partition's vertex count,
  per thread), the staging buffer of a load and the byte stream of a checkpoint, which DuckDB's serializer owns.
- Metadata that does not grow with the data: the graph registry, parse trees, generated SQL.

## 8. Conventions that follow for this code base

- **Ownership.** `unique_ptr` for what a thing owns, `shared_ptr` only for what is shared (the
  `PropertyGraphTable`s of a graph are), `optional_ptr`/`reference` for what it looks at. Bind data and function
  state own or copy what they keep for later; they do not keep references into the parse tree or the state.
- **Bind data** is what bind produced and does not change during execution; per-query working state belongs in a
  local or global state.
- **Vectors.** `Vector::Values<T>()` to read, `FlatVector::Writer<T>()` to write, executors for element-wise
  scalars. The multi-lane searches answer rows out of row order and write with `FlatVector::ScatterWriter<T>()`. No
  new `ToUnifiedFormat` loops; only the type-erased key handling of `PhysicalFactorizedGroupJoin` keeps one.
- **Long loops** (per vertex, per edge, per BFS pass, until a fixpoint) report their work to an `InterruptChecker`
  (`interrupt_checker.hpp`) made from the `ClientContext` of the `ExpressionState`, so that the query can be
  cancelled and `max_execution_time` holds; see `test/sql/scalar/max_execution_time.test`. A bare
  `context.InterruptCheck()` reads the clock only on every 256th call, so it suits a loop of many short steps (as in
  `dijkstra`), not one of few long passes.
- **Parallel work** goes through DuckDB's task scheduler, never through threads the extension starts: pipeline
  events and tasks in an operator, and `ParallelFor` (`parallel_for.hpp`) for a loop inside one step, given the
  `ClientContext` of the query or, where there is none (a commit, a load from storage), the `TaskScheduler` of the
  database. Thread counts come from `TaskScheduler::NumberOfThreads()`, so `SET threads` bounds the work. A chunk
  takes no lock its caller holds, since the caller waits for the chunks.
- **Errors.** What user input can cause is a typed exception naming the thing: `ParserException` in transforms,
  `BinderException` for graphs, labels, variables and properties that do not resolve, `InvalidInputException` for
  argument values, `NotImplementedException` for an unsupported combination (never wrong rows),
  `ConstraintException` for data that violates the graph (non-unique vertex keys). `InternalException` and
  `D_ASSERT` are for states that SQL cannot reach. No magic numbers, no commented-out code, short comments that say
  what the code is for.
- **Generated SQL** goes through `DuckPGQSQL`, so names are quoted and case is kept.

## 9. Where the code deviates today

- **Long functions in the translation.** The stages have files of their own (cwida/duckpgq-extension#413), but
  `ProcessPathList` (`match.cpp`) is about 125 lines, `PGQExpandLabelDisjunctions` (`match_label_disjunctions.cpp`)
  about 110 and `CreatePathRowids` (`match_path_finding.cpp`) about 80. They should be split into named steps the
  way `TranslateMatch` is.
- **Two lane drivers of their own.** `reachability` (one lane per distinct source, run to a fixpoint) and the
  multi-source form of `iterativelengthbounded` (`BoundedLengthLanes` in `shortest_path.cpp`, lanes grouped by bounds)
  assign their lanes differently from `RunLaneSearches` and keep their own drivers; `reachability` shares only the
  plain `ExpandLanes` step, the check of the vertex count and `IsLaneSearchRow`. The bounded searches answer an endpoint
  outside `v_size` with NULL but do not compare `v_size` with the CSR. `delete_csr` erases from
  `csr_list` without `csr_lock`: cwida/duckpgq-extension#434.
- **`CSR` allocates its arrays outside the buffer manager.** `v` is an `unsafe_unique_array` and `e`, `edge_ids`
  and the weights are `std::vector`s, all counted by the reservation in `CSR::memory`; they could be buffer-manager
  allocations: cwida/duckpgq-extension#428.
- **Algorithm state lives in bind data.** `LeidenFunctionData` holds the result array, a flag and a mutex and
  changes them during execution, and it, like the bind data of `iterativelength`, keeps a `ClientContext &`. The
  results should move to the per-CSR slot of `ComputeCSRVertexValues`, as `pagerank`, `weakly_connected_component`
  and `strongly_connected_component` did: cwida/duckpgq-extension#435.
- **Errors of the wrong kind.** `ConstraintException` stands for syntax and binding errors (a lower bound above the upper bound in `graph_table_grammar.cpp`, a
  duplicate label, an unbounded `ALL` in `match.cpp`), which should be `ParserException` or `BinderException`;
  that is a change of error messages users see, to be done with the code it is in rather than on its own.
- **Raw pointers across calls.** `GetPropertyGraph` returns `CreatePropertyGraphInfo *` and the translation passes
  `PathElement *` and `SubPath *` between steps. They should be references or `optional_ptr`; with the translation split by stage
  (cwida/duckpgq-extension#413) this can be done one stage at a time.

## 10. Rules

The maintainers agreed on these rules; a change to them is a change to this file.

1. A change goes where section 5 says. New code in a file or function that is already large (over about 1,000 or 80
   lines) is a unit of its own that the existing code calls. `match.cpp` and `shortest_path.cpp` grow by calls only.
2. Before adding a helper, `git grep` for one that does the job; the third copy of a pattern becomes a helper in
   `src/core/utils/`.
3. A refactoring changes no behaviour, passes `test/sql/*` before and after, and is a commit of its own ahead of
   the change that needs it.
4. Memory that grows with the data is reserved or allocated through the buffer manager (section 7). A pull
   request that adds such memory says what is tracked and what is not.
5. Bind data is immutable after bind and owns or copies what it keeps.
6. New vector code uses `Values`, `Writer` and the executors; a reworked function loses its `ToUnifiedFormat` loop.
7. Every loop per vertex, per edge, per pass or until a fixpoint calls `InterruptCheck()`.
8. Every error SQL can reach is a typed exception that names the thing; an unsupported combination raises
   `NotImplementedException` and never returns rows.
9. Generated SQL is built with `DuckPGQSQL`; no raw names in string concatenation.
10. Property graphs change only through `StagePropertyGraph`; a change to what is persisted keeps older databases
    loadable.
11. Each CSR of a query gets its id from `NextCSRId`.
12. A change to what `GRAPH_TABLE` accepts or returns updates `docs/SQLPGQ_CONFORMANCE.md` and has a test in
    `test/sql/conformance/`.
13. A change to an area with a design note in `docs/` updates the note; a new subsystem (an operator, a new kind of
    statement) gets one.
14. Settings are named `duckpgq_*` and registered by the component that reads them.
