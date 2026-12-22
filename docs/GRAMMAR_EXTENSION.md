# SQL/PGQ grammar extension

DuckPGQ adds its SQL/PGQ syntax through the `GrammarExtension` API of DuckDB v2.0-cyanoptera: `CREATE`, `ALTER`, `DROP`,
`DESCRIBE`/`SHOW`, and `SUMMARIZE PROPERTY GRAPH`, and `GRAPH_TABLE`. DuckDB itself is not patched, no parser code is
vendored, and the submodule points at upstream `duckdb/duckdb`.

## Activation

Loading DuckPGQ registers the `duckpgq` grammar extension. Activation is explicit and connection-local:

```sql
LOAD duckpgq;
SET active_grammar_extensions = ['duckpgq'];

CREATE TABLE vertices(id BIGINT, name VARCHAR);
CREATE PROPERTY GRAPH example VERTEX TABLES (vertices);
```

If other grammar extensions are in use, include their names in the same list. `RESET active_grammar_extensions`
restores the base grammar. Loading DuckPGQ no longer changes `allow_parser_override_extension` or intercepts every
SQL query. A new connection must activate the grammar independently.

Execute activation before sending queries containing PGQ syntax: DuckDB parses a query batch before executing
its `SET` statement. SQL `PREPARE` is currently unavailable for extension statements.

## Supported syntax

### CREATE PROPERTY GRAPH

- `CREATE PROPERTY GRAPH`, `CREATE OR REPLACE PROPERTY GRAPH`, and `CREATE PROPERTY GRAPH IF NOT EXISTS`.
  `OR REPLACE` and `IF NOT EXISTS` cannot be combined.
- A required non-empty `VERTEX TABLES (...)` clause and an optional non-empty `EDGE TABLES (...)` clause.
- Quoted and qualified table names; `AS` table aliases; explicit labels and discriminator sublabels.
- Omitted properties, `ALL PROPERTIES`, `NO PROPERTIES`, `PROPERTIES [ARE] ALL COLUMNS`,
  `PROPERTIES [ARE] ALL COLUMNS EXCEPT (...)`, and explicit property lists. An `AS` alias on a property is parsed
  and stored, but the match rewrite does not yet resolve it: patterns must use the column name.
- Explicit source/destination key references, including composite keys, or short references inferred from table
  primary/foreign-key constraints.
- Existing create-graph binding, validation, metadata storage, and conflict policies.

Graph names are unique per database, and every graph records the catalog and schema it was created in (the
current catalog and `main` when unqualified; the schema must exist). A qualified reference anywhere, in
`GRAPH_TABLE`, `DROP`, `DESCRIBE`, or `SUMMARIZE`, must match that catalog and schema, so `DROP PROPERTY GRAPH
other.g` can never remove `main.g`. A graph of the database that holds `__duckpgq_internal` is stored there with an
empty `graph_catalog`, so it belongs to that database under whatever name it is opened (a copied or renamed file,
`IMPORT DATABASE` into a database of another name); a graph of another attached database is stored with that
database's name. Table/reference qualification is preserved. Temporary property graphs,
vertex-key declarations, and arbitrary property expressions are not supported.

Edge metadata stores resolved physical vertex names and qualification rather than statement-local aliases, so
new connections can reconstruct graphs created with aliased references.

### ALTER PROPERTY GRAPH

The actions of SQL/PGQ 11.20 that fit DuckPGQ's model of one main label (plus discriminator sublabels) per element
table:

```sql
ALTER PROPERTY GRAPH g ADD VERTEX TABLES (...) [ADD EDGE TABLES (...)];
ALTER PROPERTY GRAPH g ADD EDGE TABLES (...);
ALTER PROPERTY GRAPH g DROP {VERTEX | EDGE} TABLES (t, ...) [CASCADE | RESTRICT];
ALTER PROPERTY GRAPH g ALTER {VERTEX | EDGE} TABLE t ALTER LABEL l ADD PROPERTIES (column [AS name], ...);
ALTER PROPERTY GRAPH g ALTER {VERTEX | EDGE} TABLE t ALTER LABEL l DROP PROPERTIES (name, ...) [CASCADE | RESTRICT];
```

- Added element tables take the same definitions as in CREATE and are validated the same way. Edge tables may
  reference vertex tables already in the graph. Labels stay unique.
- Element tables are named by their table name `[[catalog.]schema.]t`, in `DROP ... TABLES`, `ALTER ... TABLE` and in
  edge references to vertex tables already in the graph. An unqualified name matches the element tables with that
  table name (11.21 SR 4b), whatever the catalog would resolve it to; when tables of several schemas or catalogs share
  the name, it is ambiguous and must be qualified. A qualified name matches the element table over the table it resolves to, so
  `main.t` and `memory.main.t` name the same one. Aliases are not persisted, so they do not name element tables (an
  edge added in the same statement may still reference a vertex table added there by its alias). A table can be a
  vertex (or edge) table of a graph only once; a graph created with the same table twice can be extended, but the
  repeated table cannot be named, so it cannot be dropped or altered.
- `DROP VERTEX TABLES` is `RESTRICT` by default: it fails while an edge table references the vertex table. `CASCADE`
  also drops those edge tables. The last vertex table cannot be dropped; use `DROP PROPERTY GRAPH`.
- Properties belong to the element table, so `l` may be the table's main label or one of its sublabels and the change
  applies to all of them. Property names must be unique per element table; one column may be exposed under several
  names. MATCH, however, still resolves properties by column name, as for CREATE (cwida/duckpgq-extension#364).
- `CASCADE` and `RESTRICT` on `DROP PROPERTIES` behave the same: dependencies of views on a property (or on an element
  table) are not tracked, so `RESTRICT` does not fail for a view that uses it, and the view fails when it is next
  queried. `DROP PROPERTY GRAPH` does not track views either.
- Edge tables added by ALTER are checked for incomplete edges like in CREATE. A graph that is not verified (an edge
  table could not be checked) has all its edge tables checked again on every ALTER, so it becomes verified once those
  tables are readable or dropped; an incomplete edge in an existing edge table then keeps it unverified rather than
  failing the ALTER.
- ALTER takes part in the transaction, like CREATE and DROP PROPERTY GRAPH: the new definition is visible at once in
  the connection that ran it, and is published to the other connections and written to `__duckpgq_internal` (on a
  separate connection) when the transaction commits; a `ROLLBACK` restores the previous definition
  (`DuckPGQState::StagePropertyGraph` and its transaction hooks). Concurrent changes of one graph in different
  transactions are not detected as a conflict; the last one to commit wins.
- `ADD LABEL` and `DROP LABEL` are not supported. The statement is transformed into an `AlterPropertyGraphInfo`
  (derived from `CreatePropertyGraphInfo`) and planned onto `AlterPropertyGraphFunction`, which builds the altered
  definition from the registered graph and stores it the way `CREATE OR REPLACE` does.

### GRAPH_TABLE

- `GRAPH_TABLE (...)` and `GRAPH TABLE (...)` as a table reference anywhere DuckDB accepts one: FROM lists, joins,
  CTEs, subqueries, `CREATE TABLE AS`, `INSERT ... SELECT`, `COPY`, `EXPLAIN`, prepared statements, views and table
  macros.
- A view or a table macro over `GRAPH_TABLE` in a database file is stored with the clause as text, in the call
  `duckpgq_match('GRAPH_TABLE (...)')`. With the extension loaded it returns its rows on a connection that has not
  activated the grammar as well. The graph is looked up where the view is read, in the registry of the database the
  instance was opened on (see above), so a view in a database that is only attached finds its graph when that
  registry has it. Once the database has been opened again, `duckdb_views()` reports that call where it reported
  the clause before; both are SQL that creates the view. The same form is what `json_serialize_sql` writes.
- The call can be written as well: `duckpgq_match` takes the text of one clause and returns what the clause returns,
  with the grammar or without it, and an alias goes after the call. A text that is not a clause, or that has
  anything after the clause, is an `Invalid Input Error`. A prepared-statement parameter in the text gets the value
  of the same parameter of the statement, and is a `Binder Error` when the statement has no such parameter.
- The clause prints as `GRAPH_TABLE (...)` text that parses to the same clause, so the SQL that `duckdb_views()`
  reports for a view, or `duckdb_functions()` for a table macro, creates it again. The text is canonical, not the
  text that was typed: `:` for `IS`, `-[]->` for an abbreviated edge, `{0,n}` for `{,n}`, the stars of the named
  vertices where `COLUMNS` was left out, DuckDB's own printing of the expressions, and a predicate on an element
  variable as the call it parses to (`__pgq_is_directed(e)` for `e IS DIRECTED`, in `COLUMNS` with the predicate as
  written for its name).
- Path patterns with vertex and edge elements, `:label` or `IS label`, element-local and pattern-level `WHERE`, and
  an optional `COLUMNS (...)`. Without `COLUMNS`, every vertex binding's columns are exposed.
- Label disjunctions `:A|B|...` on vertices and edges. `PathElement::label_disjunction` keeps the labels; the match
  rewrite (`PGQExpandLabelDisjunctions`) checks labels of one table together and translates the MATCH once per
  combination of the tables of several, as a `UNION ALL BY NAME`.
- Predicates on element variables (SQL/PGQ 8.2 to 8.4): `e IS [NOT] DIRECTED`, `x IS [NOT] LABELED A|B`, `v IS [NOT]
  SOURCE OF e` and `v IS [NOT] DESTINATION OF e`. `DuckPGQElementPredicate` is prepended to DuckDB's
  `SingleExpression`, since the grammar cannot tell a `GRAPH_TABLE` expression from another one; it parses to a call
  of an internal function (`PGQElementPredicate` in `element_predicate.hpp`) that the match rewrite translates
  (`match_element_predicates.cpp`). Outside `GRAPH_TABLE` such a call is a catalog error. `PROPERTY_EXISTS(x, name)`
  needs no rule: it is a function call that the same rewrite translates. The colon form `x : A` is not accepted.
- Edge directions `-[e]->`, `<-[e]-`, `-[e]-`, and the spaced spellings the old parser accepted.
- Quantifiers `*`, `+`, `?`, `{n}`, `{m,n}`, `{m,}`, `{,n}`, including the forms the tokenizer fuses with the arrow
  (`->*`, `->?`, `-*`, `-?`).
- `?` is an optional match, not the quantifier `{0,1}`: the edge and the vertex after it are `LEFT JOIN`ed onto the
  rest of the match, so rows without such an edge are kept with NULL for both variables. Element-local `WHERE`s in
  the optional part go into the join condition; the pattern-level `WHERE` filters the result. The optional edge must
  be the last edge of its path pattern, its edge and vertex variables cannot occur elsewhere in the MATCH, and it
  cannot be under a path variable. Several optional edges from one vertex are written as separate path patterns:
  `(a:Student)-[s:studyAt]->?(u:University), (a:Student)-[w:workAt]->?(c:Company)`.
- Path variables, `ANY SHORTEST`, `ALL SHORTEST`, `SHORTEST k`, and the `WALK`/`TRAIL`/`SIMPLE`/`ACYCLIC` modes.
  Which of these the match rewrite can execute is decided in the rewrite, not the grammar.
- `ANY CHEAPEST` and `COST <expression>` at the end of an edge body, `-[e:Knows WHERE ... COST e.weight]->*`, a
  DuckPGQ extension. The cost is `SubPath::cost` of the edge's subpath (an edge with a cost and no quantifier becomes a
  `{1,1}` subpath), `PathPattern::cheapest` marks the prefix. The transform rejects a `COST` without `ANY CHEAPEST`
  and `ANY CHEAPEST` without a `COST`; the rest is checked in `match_cheapest_path.cpp`.

### Graph-management statements

- `DROP PROPERTY GRAPH [IF EXISTS] name` transforms to the existing `DropPropertyGraphInfo` inside an
  `ExtensionStatement`, planned onto the `drop_property_graph` table function like CREATE.
- `CREATE`, `ALTER` and `DROP PROPERTY GRAPH` print as text that parses to the same statement
  (`CreatePropertyGraphInfo::ToString`, `AlterPropertyGraphInfo::ToString`, `DropPropertyGraphInfo::ToString`, with
  `PropertyGraphTable::ToString` for an element table), and their `Copy` is a statement of its own: the edge tables
  of the copy reference the copy's vertex tables. The text is canonical: every element table has its `LABEL`, no
  `PROPERTIES` clause stands for all columns, and an edge table names a vertex table of the statement by its alias
  if it has one. `DuckPGQParseData::ToString` prints a `DROP` through `DropPropertyGraphInfo`, because
  `DropStatement` prints through `DropInfo`, which knows DuckDB's catalog types only.
- `DESCRIBE`, `SHOW`, and `SUMMARIZE PROPERTY GRAPH name` join DuckDB's native `DescribeStatement` family and rewrite
  to `SELECT * FROM describe_property_graph('name')` or `summarize_property_graph('name')`. They therefore also work
  as subqueries, e.g. `FROM (DESCRIBE PROPERTY GRAPH g)`. `describe_property_graph` now takes the graph name as its
  argument instead of reading parser state.

The GRAPH_TABLE transform builds the existing `MatchExpression` and returns a `GraphTableRef`, a `TableFunctionRef`
to `duckpgq_match`.
The pattern travels in `TableFunctionRef::bind_info`, DuckDB's process-local slot that survives statement copies,
so it is never bound as a scalar argument and prepared statements can be rebound. For `GRAPH_TABLE`,
`duckpgq_match` takes no arguments and its `bind_replace` reads the pattern from `bind_input.ref.bind_info`,
rewriting a copy of it.
`GraphTableRef` exists for what `TableFunctionRef` cannot know of the pattern: it prints the reference as the
clause (`MatchExpression::ToString`, `PathPattern::ToString` and the `ToString` of `SubPath` and `PathElement`),
compares two references by their patterns, copies to a `GraphTableRef`, and serializes.

DuckDB refuses to serialize a `TableFunctionRef` with `bind_info`, and reads every table function reference back as
a plain `TableFunctionRef`, which has no place for a pattern. `GraphTableRef::Serialize` therefore writes a plain
reference to the call `duckpgq_match('<the clause as text>')`, with the alias, the column names and the sample of
the original. That form needs no class of the extension to be read, and it prints as SQL that runs. The second
overload of `duckpgq_match`, with one `VARCHAR` argument, binds it: `PGQParseClauseText`
(`match_clause_text.cpp`) parses `SELECT * FROM <text>`, checks that the statement is that one clause and nothing
more, and hands the pattern to the same translation. Its parser has DuckDB's built-in settings and the PGQ grammar
alone (`CompiledGrammar::Create`), not the settings or the other grammar extensions of the connection that reads,
so that the text parses to the clause that printed it on every connection. Two things follow. The text in a database file was printed by the version that wrote it, so the
grammar has to keep accepting what earlier versions printed. And the position that an error in a stored clause
reports is one in the stored text, shown against the query that reads the view, as it is for any view that DuckDB
reads from a file.
The old plan-time interception of SELECT statements and the operator-extension bind hook are removed.

## Integration

The `.gram` files under `src/core/parser/grammar/` define the namespaced `DuckPGQ*` rules, one complete rule per
non-comment line. CMake embeds each file in a generated header under the build directory (`duckpgq_embed_grammar`
in `src/core/parser/CMakeLists.txt`) and reconfigures when a `.gram` file changes. No generation script is required.

`create_property_graph_grammar.cpp`, `graph_table_grammar.cpp`, and `graph_management_grammar.cpp` register their
rules, attach handwritten transform callbacks with `SetTransformProcess`, and prepend their entry rules to the native
`Statement`, `InnerTableRef`, and `DescribeStatement` choices. `duckpgq_grammar_extension.cpp` combines them into the
single `duckpgq` grammar extension. Built-in
`QualifiedName`, `BaseTableName`, `TableAlias`, `ColId`, `Identifier`, `NumberLiteral`, `WhereClause`, `TargetList`,
`Parens`, and `List` rules/transforms are reused rather than copied. Keyword literals that are not DuckDB keywords
match by text, so no reserved words are added; the create-graph words are registered as unreserved keywords.

The rule transforms to the existing `CreatePropertyGraphInfo`, wrapped in a native `ExtensionStatement` carrying
`DuckPGQParseData`. The existing parser-extension plan callback invokes the create-graph table function. Before the
create, alter and drop functions change a graph, they call `DuckPGQState::CheckPersistable`, which rejects the
statement with the error DuckDB gives a write to a read-only database when `DuckPGQState::InternalTableDatabase` (the
default database of new connections, where `PersistPropertyGraphs` writes `__duckpgq_internal`) is read-only; a drop
of a graph that does not exist changes nothing, is not rejected and behaves as `DROP TABLE` does. The plan result does
not declare that database as modified: the rows are written on a connection of its own at commit, so the user's
transaction may write another database. The parser extension is retained for planning only: no parser override or parse fallback is registered. DuckDB handles
tokenization, statement boundaries, native SQL transforms, and syntax-error locations.

## Verification

Build static/loadable extensions, the shell, and the test runner, then run:

```sh
./build/release/test/unittest 'test/sql/grammar_extension/*'
```

The focused suite verifies activation/reset and connection isolation, ordinary SQL coexistence, mixed statements,
quoted/schema-qualified names, table/property aliases, property modes, labels, inferred/explicit references,
conflict policies, the SQL `PREPARE` limitation, GRAPH_TABLE in every table-reference position, the graph-management
statements, and syntax/semantic errors.

The text form of `GRAPH_TABLE` has two tests. `graph_table_to_string.test` checks the SQL of views per grammar rule
and, with `SET debug_verify_statement = 'reparse_statement'`, runs its queries from their printed text. `make
test_cpp` parses, prints and parses again every `GRAPH_TABLE` clause found in `test/sql`, and compares the two parse
trees; it binds nothing, so it also covers the clauses that the binder rejects.
`property_graph_statement_text.test` runs `CREATE`, `ALTER` and `DROP PROPERTY GRAPH` as parsed, from a copy and
from the printed text, and compares the graphs they leave behind.
`graph_table_serialization.test` creates views and macros in a database file and reads them after the database is
opened again, from a checkpoint and from the write-ahead log, on a connection without the grammar; it also covers
the written call with its errors and, with `SET debug_verify_statement = 'serialize_statement'`, statements that
are serialized before they run. `graph_table_json_serialization.test` does the round trip of `json_serialize_sql`.

The whole suite also runs under four of DuckDB's statement verification configs (`duckdb/test/configs`), in CI and
locally with `make test_configs`:

| Config | Each statement runs | Suite |
|---|---|---|
| `verify_statement_copy.json` | from a copy of the parsed statement | passes |
| `verify_statement_to_string.json` | from the text the parsed statement prints | passes |
| `verify_statement_prepare.json` | prepared, then executed | passes |
| `verify_statement_serialization.json` | serialized and read back, for `SELECT`, `INSERT`, `UPDATE` and `DELETE` | passes |

In CI the configs run on the build that is tested anyway. The distribution workflow sets `DUCKPGQ_TEST_CONFIGS=1`
for the test step of a build (its `test_config` input), and with that variable `make test_release` gives DuckDB's
test runner (`duckdb/scripts/ci/run_tests.py`) five configs: `test/configs/plain.json`, an empty config for the
tests as they are written, and the four above. The runner runs the suite once per config on the same binaries,
goes on after a config that fails and names the failed configs at the end. The Makefile passes the configs by
absolute path, because the runner is started from the repository or from `duckdb/`, depending on the version of
`extension-ci-tools`. On Windows the test step runs the tests as they are written only; the configs have not been
tried there.

The full suite (`./build/release/test/unittest 'test/sql/*'`) passes. Every legacy test activates the grammar right
after its `require` lines, once per connection it uses, because activation is connection-local. Expected
parser-error messages in `parser_arrow_kleene.test` no longer pin the offending token, since DuckDB's tokenizer
decides token boundaries (for example `/->` or `<->` are single operator tokens).
