# SQL/PGQ conformance status

This document records how far `GRAPH_TABLE` in DuckPGQ conforms to the pattern-matching semantics of
ISO/IEC 9075-16:2023 (SQL/PGQ). Feature IDs are the optional-feature identifiers of Annex D; clause
numbers refer to the same part. Features marked **mandatory** are required by clause 18.1 for any
conformance claim.

The conformance tests live in `test/sql/conformance/`, one file per feature group, named after the
feature IDs they exercise. Each test file states the clause it is derived from.

## Implementation-defined choices

| Item | Choice |
|---|---|
| Default match mode (ID022) | `REPEATABLE ELEMENTS`. Vertices and edges may repeat within a match. |
| Element identity | A graph element is a row of one vertex or edge table; `rowid` is its identity. Every element pattern therefore binds to exactly one table. |
| Element pattern without a label | Standard: matches any element. DuckPGQ: an occurrence of a variable that is labelled elsewhere in the `MATCH` takes that label (4.7.4); otherwise a named element whose variable is a registered label uses that label (historical reading, `(a)` is `(a:a)`); otherwise the table is inferred. A vertex next to a labelled edge binds to the only vertex table that every such edge table can end at on that side in the pattern's direction (with the labelled vertex at the edge's other end taken into account, and the edges next to all occurrences of a variable together); a vertex with no labelled edge next to it binds to the only vertex table of the graph; an edge binds to the only edge table connecting its endpoint tables in the pattern's direction (for `<-[]->`, which is matched as an edge in each direction, in both). With a label disjunction, each combination of tables infers its own, and a combination in which no table fits a vertex is left out like one that no edge table connects. Anything else is a binder error. |
| `ELEMENT_ID` of an element variable (6.6) | `STRUCT(label VARCHAR, rowid BIGINT)`: the main label of the element table and the element's `rowid`. NULL for an unmatched element on the optional side of `?`. |
| `MATCHNUM()` (6.7) | `row_number() OVER ()` of the translated `SELECT`, a `BIGINT`. With a label disjunction over several tables, branch `b` of `n` numbers its matches `(r - 1) * n + b`. |
| Tie-breaking in `ANY SHORTEST` | Whichever path the breadth-first search reaches first; not stable across runs. |
| Edge tables with a `source` equal to the `destination` table | Undirected patterns `-[e]-` match each edge in both directions. |

## Deviations and extensions

| Item | Status |
|---|---|
| `vertices(p)`, `edges(p)`, `element_id(p)` on a path variable | DuckPGQ extensions returning lists of `rowid`s. With the experimental setting `duckpgq_path_finding_operator`, `vertices(p)` and the vertex positions of `element_id(p)` hold the vertex key instead, whether the operator or the SQL translation searches the path; a vertex stays a `rowid` when the path has more than one edge pattern, the vertex key has several columns or is not an integer, or the edge table connects two different vertex tables. Edges are `rowid`s in both cases. Part 16 only has `PATH_LENGTH`. Like it, they may stand in any expression of `COLUMNS` and are rejected in the graph pattern `WHERE` and in element-local `WHERE` (`NotImplementedException`). |
| Unqualified `COLUMNS (*)` | DuckPGQ extension; Part 16 only has `v.*` (7.1, G904). It stands for the properties of every element variable, in the order in which the variables first occur in the pattern. Anonymous elements add no columns, nor does the variable of an edge quantified to no step or to more than one (`{0,0}`, `*`, `+`, `{n,m}` with `m > 1`). |
| `OPTIONAL MATCH` | Not in Part 16. Not implemented. |
| `ANY CHEAPEST` with `COST` | Not in Part 16. `p = ANY CHEAPEST (a)-[e COST <expr>]->*(b)` keeps, per pair of endpoints, a walk whose edges have the lowest total cost, and `path_cost(p)` in `COLUMNS` is that total: `BIGINT` for an integer `COST`, `DOUBLE` for another number. The `COST` references only properties of its edge and is a value of one edge (an aggregate, a window function or a subquery is a `BinderException`); an edge whose cost is NULL is not traversed, a negative cost is an `InvalidInputException`, and a total cost that overflows `BIGINT` an `OutOfRangeException`. Only a single directed edge quantified with `*` (or `{0,}`) between two vertex patterns, over an edge table whose endpoints are one vertex table; anything else, and `path_length`, `vertices`, `edges` and `element_id` of the path, raise `NotImplementedException` (`test/sql/conformance/any_cheapest.test`). |

## Feature inventory

Status values: **yes** (implemented and tested), **partial** (see notes), **parse** (accepted by the
grammar, rejected by the binder with a clear error), **no**.

| Feature ID | Feature | Status | Notes |
|---|---|---|---|
| **G900** | `GRAPH_TABLE` | yes | |
| **G920, G924, G925** | Property graph DDL with key, label and properties clauses | yes | |
| **G000, G008** | Graph pattern with `WHERE` | yes | |
| **G001** | `REPEATABLE ELEMENTS` match mode | yes | Default; not spelled out in the grammar yet |
| G002, G003 | `DIFFERENT EDGES`, explicit `REPEATABLE ELEMENTS` | no | |
| **G034** | Path concatenation | yes | |
| **G040** | Vertex pattern | yes | A vertex without a label binds to the only vertex table a labelled edge next to it can end at, or else to the only vertex table of the graph; otherwise a label is required |
| **G042** | Basic full edge patterns `-[]->`, `<-[]-`, `-[]-` | yes | Anonymous `-[]->` binds to the only edge table that connects its endpoints in that direction. `-[]-` over keys of different lengths is not implemented |
| G043 | Complete full edge patterns `<-[]->`, `~[]~`, `<~[]~`, `~[]~>` | partial | `<-[]->` only, and not with a quantifier |
| G044, G045 | Abbreviated edge patterns `->`, `<-`, `-`, `<->` | yes | Anonymous edges; `~` undirected spellings are not accepted (no undirected edge tables) |
| G046, G047 | Relaxed topological consistency | no | |
| **G070** | Label disjunction `\|` | partial | Not on a quantified edge, nor on an edge quantified with `?` or the vertex after it. A variable used twice repeats the same disjunction |
| G071, G072, G074, G075 | Label `&`, `!`, `%`, parentheses | no | |
| **G073** | Individual label name | yes | Sublabels via `LABEL x IN column (a, b)`; a sublabel also applies on an edge pattern with a `WHERE` or a quantifier |
| **G090** | Property reference | yes | Checked in every expression of `COLUMNS`, `WHERE` and element-local `WHERE`. A qualifier that is not an element variable is left to DuckDB, so a lateral `GRAPH_TABLE` can reference an outer table. Referencing a whole element (`COLUMNS (a)`) yields the row as a struct including unexported columns, also when an element table has a column named like the variable; an undirected edge is its stored row in both directions, and so are its properties and `rowid`. An element on the unmatched side of `?` is a struct of NULLs, not NULL |
| G004 | Path variables | yes | |
| G005 | Path search prefix in a path pattern | partial | See selectors |
| G006, G007 | `KEEP` | no | |
| G010 | `WALK` | yes | |
| G011 to G013 | `TRAIL`, `SIMPLE`, `ACYCLIC` | parse | Need path enumeration |
| G014 | `PATH` / `PATHS` keywords | no | |
| G015 | `ALL` path search | partial | Single-edge patterns are correct. With a quantifier the result is one row per endpoint pair that some walk within the bounds connects |
| G016 | `ANY [k]` | no | |
| G017 | `ALL SHORTEST` | parse | |
| G018 | `ANY SHORTEST` | partial | With bounds, the shortest walk whose length lies within them (9.8), found by `shortestpathbounded()`; a vertex can reach itself through a cycle. Two cases still return more than one row per endpoint pair: a pattern with two quantified edges (one row per intermediate vertex), and a single edge without a quantifier over parallel edges (one row per edge) |
| G019 | `SHORTEST k` | parse | `k` must lie between 1 and 2^31 - 1; the search raises `NotImplementedException` |
| G020 | `SHORTEST k GROUP` | no | |
| G030 to G033 | Path alternation `\|`, `\|+\|` | no | |
| G035, G036 | Quantified paths and edges | partial | Edges only; a lower bound is met by the shortest walk at least that long, not by the shortest path. `{0,1}` matches each edge once and each vertex once with itself; the edge variable is null for the zero-length match. With a label disjunction on a vertex next to the edge, the one-edge match binds that vertex to the tables the edge reaches and the zero-length match to the table of the vertex on the other side. Both endpoints may be one vertex variable, `(a)-[e]->{1,5}(a)`, a walk back to the vertex. Every `{0,1}` edge doubles the translations of the MATCH, and with label disjunctions at most 1024 are made |
| G037 | Questioned path primary `?` | partial | Treated as `{0,1}`; variables are not exposed as conditional singletons |
| G038, G048 to G051 | Parenthesised path patterns, subpath variables and modes | parse | |
| G060, G061 | Bounded / unbounded quantifiers | partial | `{0,0}` is accepted but must be rejected (10.7 SR 3). A bound that is not an unsigned integer (`{1.6}`) is a parser error |
| G039, G080 to G082 | Simplified path pattern expression `-/ /->` | no | |
| G100 | `ELEMENT_ID` | yes | Vertex and edge variables, undirected edges `-[e]-` included, in `COLUMNS`, `WHERE` and element-local `WHERE`; the variable of a quantified edge is rejected (a group variable). On a path variable only in `COLUMNS` |
| G800 to G803 | `PATH_NAME`, `ELEMENT_NUMBER`, `PATH_LENGTH`, `MATCHNUM` | partial | `PATH_LENGTH` and `MATCHNUM` (G803) only. Both may stand in any expression of `COLUMNS` and are binder errors elsewhere (6.10 SR 1 for `PATH_LENGTH`) |
| G110 | `IS DIRECTED` | yes | True for every edge: DuckPGQ has no undirected edge tables. The operand is an edge variable |
| G111 | `IS LABELED` | partial | `x IS [NOT] LABELED A\|B`: a label name or a disjunction; the main label holds for every row of its table, a sublabel for the rows with its discriminator bit, a label of another table for none. The form `x : A` is a parser error, since `:` in an expression would conflict with list slices and struct literals |
| G112 | `IS SOURCE OF`, `IS DESTINATION OF` | yes | The key comparison by which the edge references the vertex, on the edge row as stored, so it tells the direction in which `-[e]-` matched; false when the vertex table is not that end of the edge table |
| G113 | `ALL_DIFFERENT` | yes | A comparison of `rowid`s for each pair of operands of the same element table; a pair of elements of different tables always differs. At least two operands, all vertex variables or all edge variables, each bound to exactly one element: the variable of a quantified edge and one on the optional side of `?` are binder errors (8.5 SR) |
| G114 | `SAME` | yes | A comparison of `rowid`s when all operands are of one element table, false otherwise. The operands as for `ALL_DIFFERENT` (8.6 SR) |
| G115 | `PROPERTY_EXISTS` | yes | Whether the element table exports a property of that name (the property name, not the column behind it) |
| G810, G811 | `IS BOUND` | no | |
| G120, G840 | Within-match aggregates | no | |
| G901 to G903, G910 | `ONE ROW PER MATCH / VERTEX / STEP` | no | |
| G904, G905 | `v.*`, optional `COLUMNS` | yes | The unqualified `COLUMNS (*)` is an extension, see above. A star over an element without properties selects nothing; a `COLUMNS` that is left empty by it is a binder error |
| G906 to G909 | `EXPORT` clause | no | |

## Progress log

Most recent first. Each entry names the commit's scope and the feature IDs it touched.

- With the experimental setting `duckpgq_path_finding_operator`, a path function inside a larger expression of `COLUMNS`, such as `path_length(p) * 2` or `len(vertices(p))`, sent the whole `MATCH` to the SQL translation (6.10, G802, G803; issue #556). The operator now serves it, and the expression is computed over its result. A path function in one column with a subquery keeps the SQL translation, and so does a window function, an aggregate or a reference to the alias of another column with one; a window function with a subquery raised a `NotImplementedException`. Also with the setting, columns of the same name no longer take each other's values, an aggregate in `COLUMNS` ranges over the matches, and an unqualified property of both ends of the path is ambiguous, all as without it. Adds `test/sql/path_finding/path_finding_operator_expressions.test`.
- `SAME(x, y, ...)` and `ALL_DIFFERENT(x, y, ...)`, which failed as unknown functions (8.5, 8.6, G113, G114; issue #382), are translated in the bind into comparisons of the `rowid`s of their operands, in any expression of `COLUMNS`, `WHERE` and element-local `WHERE`. Elements of different element tables, also of one table listed twice under different labels, are never the same. Vertex-join elimination keeps a vertex whose `rowid` is compared. Adds `G113_all_different.test` and `G114_same.test`.
- A quantified edge that starts and ends at one vertex variable, `(a)-[k]->{1,5}(a)` and `p = ANY SHORTEST (a)-[k]->+(a)`, failed with a binder error about a duplicate alias `a` in the generated query (4.7.4, 10.7, G035, G036; issue #510). The second occurrence is now searched as a vertex of its own that must be the same row, so the pattern returns the rows of `(a)-[k]->{1,5}(b) WHERE a.id = b.id`. Adds the cycle queries to `G000_repeated_variables.test`.
- Predicates on element variables, which were syntax errors or an unknown function (8.2 to 8.4, 8.8, G110 to G112, G115; issue #383): `e IS [NOT] DIRECTED`, `x IS [NOT] LABELED <label expression>` with a label name or `|`, `v IS [NOT] SOURCE OF e`, `v IS [NOT] DESTINATION OF e` and `PROPERTY_EXISTS(x, name)`. Each is translated into a condition over the tables its variables are bound to, in any expression of `COLUMNS`, `WHERE` and element-local `WHERE`; it is unknown (NULL) for an element that is not bound, on the unmatched side of `?`, and the variable of a quantified edge is rejected except in that edge's own `WHERE`. Adds `G110_is_directed.test`, `G111_is_labeled.test`, `G112_source_destination.test` and `G115_property_exists.test`.
- The experimental setting `duckpgq_path_finding_operator` (off by default) searches a quantified edge with a physical operator instead of the path-finding scalar functions. With it, `vertices(p)` and `element_id(p)` list a vertex by its key instead of its `rowid`; without it nothing changes. A lower bound of 2 or more, a longer named path, an edge with a `WHERE`, or a sublabel, a left-pointing edge, a MATCH of several branches and `ANY CHEAPEST` keep the SQL translation. With a lower bound of 1 (`+`, `{1,n}`) the operator matches a vertex with itself over the shortest cycle through it, as the SQL translation does; before, it left those rows out. Without a CSR index it raises an error while the vertex table has rows inserted in the open transaction. Adds `path_vertices_are_keys.test`, `path_finding_operator_fallbacks.test`, `path_finding_operator_lower_bound.test`, `path_finding_operator_sublabel.test` and `path_finding_operator_transaction_local_vertices.test`.
- The unqualified `COLUMNS (*)` listed the element variables in the order of a hash table, so the order of the columns changed with the names of the variables and with the platform. `(a:Person)-[w:WorksAt]->(c)` gave `c, w, a` on macOS and `c, a, w` on Linux, and `(x)-[y]->(z)` gave `y, z, x` on macOS. The variables are now listed in the order in which they first occur in the pattern (7.1, G904; the unqualified star is a DuckPGQ extension). Adds `G904_all_properties_reference.test`.
- `ANY CHEAPEST` with a `COST` on the quantified edge and `path_cost(p)`, a DuckPGQ extension that is not in Part 16 (issue #14): the cheapest walk between each pair of endpoints by the total cost of its edges, searched by `cheapest_path_length` over a weighted CSR. Adds `any_cheapest.test`.
- An undirected edge `-[e]-` matched in reverse had its source and destination key properties swapped, so `e.src` was not the stored value and a `WHERE` on it dropped the reverse matches, and `e.rowid`, `element_id(e)` and `element_id(p)` of a path over it failed: the subquery the edge is matched through wrote the oriented keys under the edge's own column names and left out `rowid`. The oriented keys now have internal names and the subquery carries `rowid`. A star over an element without properties, `COLUMNS (k.*)` of a `NO PROPERTIES` edge, fell back to every column of the translated query and now selects nothing (6.5, 6.6, G042, G090, G100, G904; issue #355). Extends `G042_edge_direction.test`, `G090_property_reference.test` and `G100_element_id.test`.
- A full edge any direction `-[e]-` over an edge table with a composite key reversed only the first key column, so the reverse direction of each edge was lost, or with vertex join elimination returned vertex keys that exist nowhere; every key column is now reversed, paired with the destination column that references the same vertex column. A source and a destination key of different lengths raise `NotImplementedException` (10.6, G042; issue #354). Extends `G042_edge_direction.test`.
- An edge pattern `<-[k]->` next to an element variable named `k0` returned no rows: the second copy of the edge table that `<-[k]->` joins was named `k0` as well, so both edges were read from one row. The copy now has a generated name, `__pgq_reverse_k_0`, like anonymous elements (10.6, G043; issue #357). Adds `G043_complete_edge_patterns.test`.
- An edge quantified with `{0,1}`, `(a)-[k]->{0,1}(b)`, matched only the one-edge walks and left out the zero-length match `b = a`, unlike `{0,2}` (10.7, G035, G036; issue #349). The MATCH is now translated once with the edge taken and once with it taken zero times, unioned; the edge variable of a zero-length match, also of `{0,0}`, is the null value. Under `ANY SHORTEST` the branch that takes the edge leaves out walks from a vertex to itself. A translation whose vertex tables the edge cannot connect, taken once or zero times, is left out, also when it comes from a label disjunction. Adds `G035_quantified_edges.test`.
- `path_length(p)` inside an expression of `COLUMNS`, `path_length(p) * 2`, was a catalog error (no function `path_length`), and so were `vertices(p)` and `edges(p)`; they are now translated wherever they stand in `COLUMNS`, and `element_id(p)` no longer has to be a whole column. In the graph pattern `WHERE` or an element-local `WHERE`, `path_length(p)` is a binder error (6.10 SR 1, G802) and the three extensions are not implemented (issue #483). Adds `G802_path_length.test`.
- `SHORTEST k` with a `k` above 2^31 - 1 was an internal error; it is now a parser error that names the limit, like `SHORTEST 0` (10.6, G019; issue #455). Adds `G019_shortest_k.test`.
- A quantifier bound or the `k` of `SHORTEST k` written as a decimal or float literal, `{1.6}`, `{0.4,0.4}`, `{1e0,2e0}`, was rounded to an integer; it is now a parser error, since these are unsigned integers (10.6, 10.7, G060, G061; issue #459). Adds `G060_quantifier_bounds.test`.
- A bare element variable named like a column of an element table, `(x:Thing) ... COLUMNS (x)` with a column `x`, was an ambiguous column or silently that column; it is now always the whole element, a struct of its row, in `COLUMNS`, `WHERE` and element-local `WHERE` (6.5, G090; issue #410). Extends `G090_property_reference.test`.
- A vertex pattern without a label, `(a:Person)-[w:WorksAt]->(c)`, binds to the vertex table that the labelled edges next to it can end at, in a graph with several vertex tables (10.6, G040; issue #441). No fitting table, or more than one, is a binder error naming the edges; in a label disjunction, a combination without a fitting table is left out. Extends `G040_anonymous_elements.test`.

- `ELEMENT_ID(x)` of a vertex or edge variable (6.6, G100) and `MATCHNUM()` (6.7, G803; issue #384). An element id is the element table's main label with the `rowid`, so equal for the same element and different across tables; a vertex whose id is used is kept by vertex-join elimination. `element_id` of a name that is no variable of the MATCH now says so. Adds `G100_element_id.test` and `G803_matchnum.test`.
- A variable declared more than once denotes the same element (4.7.4): an occurrence without a label takes the label declared elsewhere in the `MATCH`, and labels of different tables for one variable are a binder error instead of an empty result. Adds `G000_repeated_variables.test`.
- A sublabel on an edge pattern with a `WHERE` or a quantifier, `-[w:intern WHERE ...]->` and `-[k:colleague]->{1,2}`, was ignored and matched every edge of the table. It is now part of the element-local `WHERE`, so under a quantifier it restricts the edges of the walk (G073). Adds `G073_label_name.test`.
- Property references are checked wherever they occur, not only as a bare column in `COLUMNS`: inside functions and aggregates, in `WHERE` and in element-local `WHERE`. The error names the properties the element exports (6.5, G090; issue #198). Adds `G090_property_reference.test`.
- Left-pointing edges under a quantifier in a path with a path variable, `p = ANY SHORTEST (a)<-[e]-*(b)`: searched along the edge direction, with the element list reversed so it reads from `a` to `b` (4.7.2). Adds `G042_edge_direction.test`.
- Abbreviated edge patterns `->`, `<-`, `-` and `<->`, with quantifiers (10.6, G044, G045). Adds `G044_abbreviated_edges.test`.
- Label disjunction `(a:A|B)`, `-[e:A|B]->` (10.8, G070; issue #168). Labels of one table become an `OR` of discriminator checks; labels of several tables translate the MATCH once per combination of tables, unioned `BY NAME`, leaving out combinations no edge table connects. A property of only some tables is NULL for the others. Adds `G070_label_disjunction.test`.
- Anonymous vertex and edge patterns `()`, `(:L)`, `-[]->`, `-[:L]->` (10.6, G040, G042; issue #195). The label of an anonymous element is inferred when exactly one table fits; otherwise the binder names the candidates. Adds `G040_anonymous_elements.test`.
- Added this document and the `test/sql/conformance/` layout.
