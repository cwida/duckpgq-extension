//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/interrupt_checker.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/client_context.hpp"

namespace duckdb {

//! Lets a graph kernel be cancelled, and stopped by max_execution_time, while it loops over vertices and edges.
//! The kernel reports the work it does with Step(); after every CHECK_INTERVAL units the checker throws an
//! InterruptException if the query was interrupted or its deadline passed. It reads the clock on each check
//! (ClientContext::BlockingInterruptCheck), because ClientContext::InterruptCheck reads it only on every 256th call,
//! which a kernel that checks once per pass over the graph may never reach.
class InterruptChecker {
public:
	explicit InterruptChecker(ClientContext &context_p) : context(context_p) {
	}

	//! Counts units of work, such as vertices or edges visited.
	void Step(idx_t units = 1) {
		pending += units;
		if (pending >= CHECK_INTERVAL) {
			pending = 0;
			context.BlockingInterruptCheck();
		}
	}

private:
	//! Units of work between two checks, so that a check costs little next to the work between them.
	static constexpr idx_t CHECK_INTERVAL = 1 << 16;

	ClientContext &context;
	idx_t pending = 0;
};

} // namespace duckdb
