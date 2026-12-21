#pragma once

#include "duckpgq/common.hpp"
#include "duckdb/common/optional_ptr.hpp"

#include <functional>

namespace duckdb {

class ClientContext;
class TaskScheduler;

//! Where ParallelFor schedules its chunks: the query of a ClientContext, or, for code without a query (a commit,
//! the load of an index from storage), the TaskScheduler of the database
class ParallelScheduler {
public:
	ParallelScheduler(ClientContext &context);                               // NOLINT: allow implicit conversion
	ParallelScheduler(TaskScheduler &scheduler_p) : scheduler(scheduler_p) { // NOLINT: allow implicit conversion
	}

public:
	TaskScheduler &scheduler;
	optional_ptr<ClientContext> context;
};

//! Runs run_chunk(chunk_idx) for every chunk in [0, chunk_count) as tasks of DuckDB's task scheduler; the calling
//! thread works on them as well and returns when all are done. The first chunk (by index) that threw has its
//! exception rethrown as it was thrown, and chunks that had not started by then are not run. With a context the
//! tasks are tasks of its query, and a chunk does not start once the query is interrupted.
void RunParallelChunks(ParallelScheduler where, idx_t chunk_count, const std::function<void(idx_t)> &run_chunk);

//! Runs fn(begin, end, chunk_idx) over [0, count) in at most thread_count chunks and rethrows the first exception.
//! The chunks are tasks of DuckDB's scheduler, so `SET threads` bounds the threads that run them; a single chunk
//! runs inline. chunk_idx is below thread_count and belongs to one chunk, so it can index per-chunk arrays. A chunk
//! must not take a lock the caller holds: the caller waits for the chunks.
template <class FUNC>
void ParallelFor(ParallelScheduler where, idx_t count, idx_t thread_count, FUNC &&fn) {
	thread_count = MaxValue<idx_t>(1, MinValue<idx_t>(thread_count, count));
	if (thread_count == 1) {
		fn(idx_t(0), count, idx_t(0));
		return;
	}
	const idx_t chunk = (count + thread_count - 1) / thread_count;
	const idx_t chunk_count = (count + chunk - 1) / chunk;
	RunParallelChunks(where, chunk_count, [&fn, chunk, count](idx_t chunk_idx) {
		auto begin = chunk_idx * chunk;
		fn(begin, MinValue<idx_t>(count, begin + chunk), chunk_idx);
	});
}

} // namespace duckdb
