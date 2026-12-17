// Statements that go through Connection::Prepare, as duckdb_prepare and clients such as duckdb-go do.
// sqllogictest and the CLI never prepare a statement, and SQL PREPARE does not accept CREATE, ALTER or DROP
// PROPERTY GRAPH (it does accept a GRAPH_TABLE query), so these paths are only reachable from the C or C++ API.

#define CATCH_CONFIG_MAIN
#include "catch.hpp"

#include "duckdb.hpp"

using namespace duckdb;

namespace {

void RequireOk(QueryResult &result) {
	INFO(result.GetError());
	REQUIRE(!result.HasError());
}

unique_ptr<QueryResult> Run(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	RequireOk(*result);
	return result;
}

// Prepares the statement and executes it later, so that whatever ran in between has ended its query.
unique_ptr<QueryResult> ExecutePrepared(PreparedStatement &prepared) {
	INFO(prepared.GetError());
	REQUIRE(!prepared.HasError());
	auto result = prepared.Execute();
	RequireOk(*result);
	return result;
}

string SingleValue(Connection &con, const string &sql) {
	auto result = Run(con, sql);
	auto chunk = result->FetchRaw();
	REQUIRE(chunk);
	REQUIRE(chunk->size() == 1);
	return chunk->GetValue(0, 0).ToString();
}

// A database with the extension loaded from the build, and the two tables of cwida/duckpgq-extension#390.
struct PgqDatabase {
	PgqDatabase() : db(nullptr, MakeConfig()), con(db) {
		Run(con, "LOAD '" DUCKPGQ_LOADABLE_EXTENSION "'");
		Run(con, "SET active_grammar_extensions = ['duckpgq']");
		Run(con, "CREATE TABLE Person (id TEXT PRIMARY KEY)");
		Run(con, "CREATE TABLE Knows (src TEXT, dst TEXT)");
		Run(con, "CREATE TABLE Likes (src TEXT, dst TEXT)");
		Run(con, "INSERT INTO Person VALUES ('a'), ('b'), ('c')");
		Run(con, "INSERT INTO Knows VALUES ('a', 'b'), ('b', 'c')");
		Run(con, "INSERT INTO Likes VALUES ('c', 'a')");
	}

	static DBConfig *MakeConfig() {
		static DBConfig config;
		config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
		return &config;
	}

	DuckDB db;
	Connection con;
};

string CreateGraph(const string &name, const string &edge_table) {
	return "CREATE PROPERTY GRAPH " + name + " VERTEX TABLES (Person) EDGE TABLES (" + edge_table +
	       " SOURCE KEY (src) REFERENCES Person (id) DESTINATION KEY (dst) REFERENCES Person (id))";
}

string Paths(Connection &con, const string &graph, const string &label) {
	return SingleValue(con, "SELECT string_agg(f || '->' || t, ',' ORDER BY f, t) FROM GRAPH_TABLE (" + graph +
	                            " MATCH (p:Person)-[e:" + label + "]->{1,2}(q:Person) COLUMNS (p.id AS f, q.id AS t))");
}

bool GraphExists(Connection &con, const string &graph) {
	return SingleValue(con, "SELECT count(*) FROM __duckpgq_internal WHERE property_graph = '" + graph + "'") != "0";
}

} // namespace

TEST_CASE("Prepared CREATE and DROP PROPERTY GRAPH", "[duckpgq][prepared]") {
	PgqDatabase pgq;
	auto &con = pgq.con;

	auto create = con.Prepare(CreateGraph("g", "Knows"));
	ExecutePrepared(*create);
	REQUIRE(Paths(con, "g", "Knows") == "a->b,a->c,b->c");

	auto drop = con.Prepare("DROP PROPERTY GRAPH g");
	ExecutePrepared(*drop);
	REQUIRE(!GraphExists(con, "g"));
	REQUIRE(con.Query("FROM GRAPH_TABLE (g MATCH (p:Person) COLUMNS (p.id))")->HasError());
}

TEST_CASE("Prepared CREATE and DROP PROPERTY GRAPH with other statements before execution", "[duckpgq][prepared]") {
	PgqDatabase pgq;
	auto &con = pgq.con;

	// Another PGQ statement runs between prepare and execute and replaces the connection's parse data.
	auto create_g = con.Prepare(CreateGraph("g", "Knows"));
	Run(con, CreateGraph("h", "Likes"));
	ExecutePrepared(*create_g);
	REQUIRE(Paths(con, "g", "Knows") == "a->b,a->c,b->c");
	REQUIRE(Paths(con, "h", "Likes") == "c->a");

	auto drop_g = con.Prepare("DROP PROPERTY GRAPH g");
	Run(con, "FROM GRAPH_TABLE (h MATCH (p:Person) COLUMNS (p.id))");
	ExecutePrepared(*drop_g);
	REQUIRE(!GraphExists(con, "g"));
	REQUIRE(GraphExists(con, "h"));
	REQUIRE(Paths(con, "h", "Likes") == "c->a");
}

namespace {

string ElementTables(Connection &con, const string &graph) {
	return SingleValue(con, "SELECT string_agg(table_name, ',' ORDER BY table_name) FROM describe_property_graph('" +
	                            graph + "')");
}

void RequireExecuteError(PreparedStatement &prepared, const string &message) {
	INFO(prepared.GetError());
	REQUIRE(!prepared.HasError());
	auto result = prepared.Execute();
	REQUIRE(result->HasError());
	INFO(result->GetError());
	REQUIRE(StringUtil::Contains(result->GetError(), message));
}

} // namespace

TEST_CASE("Prepared ALTER PROPERTY GRAPH alters the graph as it is when it runs", "[duckpgq][prepared]") {
	PgqDatabase pgq;
	auto &con = pgq.con;
	Run(con, "CREATE TABLE Company (id TEXT PRIMARY KEY)");
	Run(con, "CREATE TABLE City (id TEXT PRIMARY KEY)");
	Run(con, CreateGraph("g", "Knows"));

	// A change made between prepare and execute is kept.
	auto add_company = con.Prepare("ALTER PROPERTY GRAPH g ADD VERTEX TABLES (Company)");
	auto drop_knows = con.Prepare("ALTER PROPERTY GRAPH g DROP EDGE TABLES (Knows)");
	Run(con, "ALTER PROPERTY GRAPH g ADD VERTEX TABLES (City)");
	ExecutePrepared(*add_company);
	REQUIRE(ElementTables(con, "g") == "City,Company,Knows,Person");

	ExecutePrepared(*drop_knows);
	REQUIRE(ElementTables(con, "g") == "City,Company,Person");
	// The edge table is no longer in the graph.
	RequireExecuteError(*drop_knows, "is not part of property graph g");
	REQUIRE(ElementTables(con, "g") == "City,Company,Person");

	// A dropped graph is not brought back.
	Run(con, "DROP PROPERTY GRAPH g");
	RequireExecuteError(*add_company, "Property graph g does not exist");
	REQUIRE(!GraphExists(con, "g"));
	REQUIRE(con.Query("FROM GRAPH_TABLE (g MATCH (p:Person) COLUMNS (p.id))")->HasError());
}
