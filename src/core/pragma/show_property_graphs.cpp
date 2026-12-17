#include "duckdb/function/pragma_function.hpp"
#include <duckpgq/core/pragma/duckpgq_pragma.hpp>
#include "duckpgq_state.hpp"

namespace duckdb {

static string PragmaShowPropertyGraphs(ClientContext &context, const FunctionParameters &parameters) {
	// A database in which no graph was ever defined has no internal table.
	if (!DuckPGQState::InternalTableExists(context)) {
		return "SELECT NULL::VARCHAR AS property_graph WHERE false";
	}
	return "SELECT DISTINCT property_graph from __duckpgq_internal";
}

void CorePGQPragma::RegisterShowPropertyGraphs(ExtensionLoader &loader) {
	// Define the pragma function
	auto pragma_func = PragmaFunction::PragmaCall("show_property_graphs",   // Name of the pragma
	                                              PragmaShowPropertyGraphs, // Query substitution function
	                                              {} // Parameter types (mail_limit is an integer)
	);

	// Register the pragma function
	loader.RegisterFunction(pragma_func);
}

} // namespace duckdb
