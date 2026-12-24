#include "service/features/edge/gateway/commit_window.h"

#include <exception>
#include <utility>

namespace service::edge::gateway {

CommitWindow::CommitWindow(const ruvia::worker_ref& worker, ruvia::task_group& scope, telemetry::Buffer& buffer, std::function<void(std::string_view)> failed)
    : scope_(scope), buffer_(buffer), failed_(std::move(failed)), released_(worker) {}

ruvia::task<void> CommitWindow::track(std::optional<message::ParsedDeviceMessage>& sample, ruvia::task<void> confirm) {
    // 每个会话至多暂存一条等待交接的样本。后续样本不能抢先入队，但不阻塞 Ping 和重传去重。
    while (sample && handingOff_ && !scope_.stop_requested()) {
        (void)co_await released_.wait({ .stop_token_ = scope_.token() });
    }
    if (scope_.stop_requested()) {
        co_return;
    }
    ++pending_; // spawn 会同步执行到首个挂起点。
    if (sample && !buffer_.claim(sample->deviceId)) {
        handingOff_ = true;
        scope_.spawn(settle(handoff(std::move(*sample)), std::move(confirm)));
    } else {
        const auto receipt = sample ? buffer_.submit({ &*sample, 1 }) : telemetry::Receipt{};
        scope_.spawn(settle(receipt.wait(scope_.token()), std::move(confirm)));
    }
}

ruvia::task<void> CommitWindow::handoff(message::ParsedDeviceMessage sample) {
    do {
        co_await buffer_.waitForTurn(sample.deviceId, scope_.token());
        if (scope_.stop_requested()) {
            co_return;
        }
    } while (!buffer_.claim(sample.deviceId));
    const auto receipt = buffer_.submit({ &sample, 1 });
    handingOff_ = false;
    released_.notify();
    co_await receipt.wait(scope_.token());
}

ruvia::task<void> CommitWindow::settle(ruvia::task<void> committed, ruvia::task<void> confirm) {
    struct Release final {
        CommitWindow& window;

        ~Release() {
            --window.pending_;
            window.released_.notify();
        }
    } release{ *this };

    try {
        co_await std::move(committed);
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
