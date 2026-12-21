#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/iterative_length_function_data.hpp"

#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/lane_search.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

namespace {

//! The lanes of iterativelength2: as iterativelength, but a vertex is marked seen when it is expanded, and the
//! destination is found when it enters the frontier.
class IterativeLength2Search {
public:
	IterativeLength2Search(ClientContext &context, const CSR &csr, int64_t v_size_p, Vector &result)
	    : v_size(v_size_p), v(csr.Offsets()), e(csr.e), memory(context),
	      result_writer(FlatVector::ScatterWriter<int64_t>(result)) {
		memory.Reserve<LaneSet>(3 * v_size);
		seen.resize(NumericCast<idx_t>(v_size));
		visit.resize(NumericCast<idx_t>(v_size));
		next.resize(NumericCast<idx_t>(v_size));
	}

	void Clear() {
		for (int64_t i = 0; i < v_size; i++) {
			seen[i] = 0;
			visit[i] = 0;
		}
	}
	void Start(idx_t lane, int64_t source, int64_t) {
		visit[source][lane] = true;
	}
	bool Expand(int64_t) {
		LaneSet change;
		for (int64_t i = 0; i < v_size; i++) {
			seen[i] |= visit[i];
			next[i] = 0;
		}
		for (int64_t i = 0; i < v_size; i++) {
			if (visit[i].none()) {
				continue;
			}
			for (auto offset = v[i]; offset < v[i + 1]; offset++) {
				auto n = e[offset];
				auto unseen = visit[i] & ~seen[n];
				next[n] |= unseen;
				change |= unseen;
			}
		}
		std::swap(visit, next);
		return change.any();
	}
	bool Reached(idx_t lane, int64_t destination) const {
		return visit[destination][lane];
	}
	void WriteNull(idx_t row) {
		result_writer.SetInvalid(row);
	}
	void WriteSameVertex(idx_t row, int64_t) {
		result_writer[row] = 0;
	}
	void WriteFound(idx_t row, idx_t, int64_t, int64_t, int64_t length) {
		result_writer[row] = length;
	}

private:
	const int64_t v_size;
	const int64_t *v;
	const vector<int64_t> &e;
	DuckPGQMemoryReservation memory;
	vector<LaneSet> seen;
	vector<LaneSet> visit;
	vector<LaneSet> next;
	VectorScatterWriter<int64_t> result_writer;
};

} // namespace

static void IterativeLength2Function(DataChunk &args, ExpressionState &state, Vector &result) {
	ExecuteLaneSearches<IterativeLength2Search>(args, state, result, "iterativelength2");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterIterativeLength2ScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function(
	    "iterativelength2", {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	    LogicalType::BIGINT, IterativeLength2Function, IterativeLengthFunctionData::IterativeLengthBind);
	// A CSR id that is not a CSR of the query, or lanes over the memory limit, are reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
