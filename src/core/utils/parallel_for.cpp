#include "duckpgq/core/utils/parallel_for.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_executor.hpp"

#include <exception>

namespace duckdb {

namespace {

//! The chunks of one ParallelFor and what they threw
struct ParallelChunks {
	ParallelChunks(optional_ptr<ClientContext> context_p, idx_t chunk_count,
	               const std::function<void(idx_t)> &run_chunk_p)
	    : context(context_p), run_chunk(run_chunk_p), errors(chunk_count) {
	}

	//! Never throws: the exception is kept as thrown, where the executor would keep its message and type code only
	void Run(idx_t chunk_idx) noexcept {
		if (failed) {
			return;
		}
		try {
			if (context) {
				context->InterruptCheck();
			}
			run_chunk(chunk_idx);
		} catch (...) {
			errors[chunk_idx] = std::current_exception();
			failed = true;
		}
	}

	void Rethrow() {
		for (auto &error : errors) {
			if (error) {
				std::rethrow_exception(error);
			}
		}
	}

	optional_ptr<ClientContext> context;
	const std::function<void(idx_t)> &run_chunk;
	vector<std::exception_ptr> errors;
	atomic<bool> failed {false};
};

class ParallelChunkTask : public BaseExecutorTask {
public:
	ParallelChunkTask(TaskExecutor &executor, ParallelChunks &chunks_p, idx_t chunk_idx_p)
	    : BaseExecutorTask(executor), chunks(chunks_p), chunk_idx(chunk_idx_p) {
	}

public:
	void ExecuteTask() override {
		chunks.Run(chunk_idx);
	}

	string TaskType() const override {
		return "duckpgq::ParallelChunkTask";
	}

private:
	ParallelChunks &chunks;
	const idx_t chunk_idx;
};

} // namespace

ParallelScheduler::ParallelScheduler(ClientContext &context_p)
    : scheduler(TaskScheduler::GetScheduler(context_p)), context(&context_p) {
}

void RunParallelChunks(ParallelScheduler where, idx_t chunk_count, const std::function<void(idx_t)> &run_chunk) {
	ParallelChunks chunks(where.context, chunk_count, run_chunk);
	// Declared after the chunks: its destructor waits for tasks that are still queued when an exception leaves
	unique_ptr<TaskExecutor> executor;
	if (where.context) {
		executor = make_uniq<TaskExecutor>(*where.context);
	} else {
		executor = make_uniq<TaskExecutor>(where.scheduler);
	}
	vector<unique_ptr<BaseExecutorTask>> tasks;
	tasks.reserve(chunk_count);
	for (idx_t chunk_idx = 0; chunk_idx < chunk_count; chunk_idx++) {
		tasks.push_back(make_uniq<ParallelChunkTask>(*executor, chunks, chunk_idx));
	}
	executor->ScheduleTasks(std::move(tasks));
	// This thread takes chunks too and waits for the ones other threads took; it runs no task but its own
	executor->WorkOnTasks();
	chunks.Rethrow();
}

} // namespace duckdb
