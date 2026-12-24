#pragma once

#include <cstddef>
#include <exception>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_ref.h>

namespace service::access::delivery {

// 所有子任务都借用本批数据。即使启动失败也要先取消、等待，再向上抛出异常。
template <typename Operation>
ruvia::task<void> runBatch(ruvia::worker_ref worker, std::size_t count, ruvia::stop_token stop, Operation operation) {
    if (count == 0) {
        co_return;
    }
    if (count == 1) {
        co_await operation(0, stop);
        co_return;
    }
    ruvia::task_group scope(worker);
    const ruvia::stop_group batchStop{ stop, scope.token() };
    std::exception_ptr failure;
    try {
        for (std::size_t index = 0; index < count; ++index) {
            scope.spawn(operation(index, batchStop.token()));
        }
    } catch (...) {
        failure = std::current_exception();
        scope.request_stop();
    }
    try {
        co_await scope.join();
    } catch (...) {
        if (!failure) {
            throw;
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::access::delivery
