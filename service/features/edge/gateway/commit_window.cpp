#include "service/features/edge/gateway/commit_window.h"

#include <exception>
#include <utility>

namespace service::edge::gateway {

CommitWindow::CommitWindow(const ruvia::worker_ref& worker, ruvia::task_group& scope, std::function<void(std::string_view)> failed)
    : scope_(scope), failed_(std::move(failed)), released_(worker) {}

void CommitWindow::track(telemetry::Receipt receipt, ruvia::task<void> confirm) {
    ++pending_; // spawn 会同步执行到首个挂起点。
    scope_.spawn(settle(std::move(receipt), std::move(confirm)));
}

ruvia::task<void> CommitWindow::settle(telemetry::Receipt receipt, ruvia::task<void> confirm) {
    struct Release final {
        CommitWindow& window;

        ~Release() {
            --window.pending_;
            window.released_.notify();
        }
    } release{ *this };

    try {
        co_await receipt.wait(scope_.token());
        // 前面的样本已失败时会话正在关闭，不再确认。
        if (!scope_.stop_requested()) {
            co_await std::move(confirm);
        }
    } catch (const std::exception& error) {
        if (!scope_.stop_requested()) {
            failed_(error.what());
        }
    }
}

ruvia::task<void> CommitWindow::available(ruvia::stop_token stop) {
    while (pending_ >= kCapacity && !stop.stop_requested()) {
        (void)co_await released_.wait({ .stop_token_ = stop });
    }
}

} // namespace service::edge::gateway
