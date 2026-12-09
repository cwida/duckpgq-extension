# Testing this extension
This directory contains all the tests for this extension. The `sql` directory holds tests that are written as [SQLLogicTests](https://duckdb.org/dev/sqllogictest/intro.html). DuckDB aims to have most its tests in this format as SQL statements, so for the quack extension, this should probably be the goal too.

The root makefile contains targets to build and run all of these tests. To run the SQLLogicTests:
```bash
make test
```
or 
```bash
make test_debug
```

The `cpp` directory holds tests written against DuckDB's C++ API, for paths that a SQLLogicTest cannot reach, such as a PGQ statement run through `Connection::Prepare` (what `duckdb_prepare` and clients that prepare every statement do). They are not part of the default build; after `make release`, build and run them with:
```bash
make test_cpp
```