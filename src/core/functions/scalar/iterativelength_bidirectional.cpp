#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/iterative_length_function_data.hpp"

#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/lane_search.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

namespace {

//! The lanes of one direction of the bidirectional search.
struct LaneFrontier {
	vector<LaneSet> seen;
	vector<LaneSet> visit;
	vector<LaneSet> next;

	void Resize(idx_t size) {
		seen.resize(size);
		visit.resize(size);
		next.resize(size);
	}
};

//! The lanes of iterativelengthbidirectional: a BFS from the source and one from the destination take turns, one
//! pass each, and a lane is done when the vertices the two have seen meet.
class IterativeLengthBidirectionalSearch {
public:
	IterativeLengthBidirectionalSearch(ClientContext &context, const CSR &csr, int64_t v_size_p, Vector &result)
	    : v_size(v_size_p), v(csr.Offsets()), e(csr.e), memory(context),
	      result_writer(FlatVector::ScatterWriter<int64_t>(result)) {
		memory.Reserve<LaneSet>(6 * v_size);
		from_source.Resize(NumericCast<idx_t>(v_size));
		from_destination.Resize(NumericCast<idx_t>(v_size));
	}

	void Clear() {
		for (int64_t i = 0; i < v_size; i++) {
			from_source.seen[i] = 0;
			from_source.visit[i] = 0;
			from_destination.seen[i] = 0;
			from_destination.visit[i] = 0;
		}
	}
	void Start(idx_t lane, int64_t source, int64_t destination) {
		from_source.visit[source][lane] = true;
		from_source.seen[source][lane] = true;
		from_destination.visit[destination][lane] = true;
		from_destination.seen[destination][lane] = true;
	}
	bool Expand(int64_t pass) {
		// odd passes expand from the source, even passes from the destination
		auto &side = pass % 2 == 1 ? from_source : from_destination;
		if (!ExpandLanes(v_size, v, e, side.seen, side.visit, side.next)) {
			return false;
		}
		std::swap(side.visit, side.next);
		met = 0;
		for (int64_t i = 0; i < v_size; i++) {
			met |= from_source.seen[i] & from_destination.seen[i];
		}
		return true;
	}
	bool Reached(idx_t lane, int64_t) const {
		return met[lane];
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
	LaneFrontier from_source;
	LaneFrontier from_destination;
	//! The lanes whose two searches have seen a common vertex
	LaneSet met;
	VectorScatterWriter<int64_t> result_writer;
};

} // namespace

static void IterativeLengthBidirectionalFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	ExecuteLaneSearches<IterativeLengthBidirectionalSearch>(args, state, result, "iterativelengthbidirectional");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterIterativeLengthBidirectionalScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("iterativelengthbidirectional",
	                        {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	                        LogicalType::BIGINT, IterativeLengthBidirectionalFunction,
	                        IterativeLengthFunctionData::IterativeLengthBind);
	// A CSR id that is not a CSR of the query, or lanes over the memory limit, are reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
