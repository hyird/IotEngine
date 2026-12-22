#include "service/features/collector/ingress/ingress.runtime.h"

#include <utility>

namespace service::collector {

IngressQueue::IngressQueue(ruvia::task_group& scope, PacketHandler consume, EventHandler event, std::size_t capacity)
    : scope_(scope), consume_(std::move(consume)), event_(std::move(event)), capacity_(capacity) {}

bool IngressQueue::push(IngressPacket&& packet) {
    if (stopped_ || work_.size() >= capacity_) {
        return false;
    }
    work_.emplace_back(std::move(packet));
    startDrain();
    return true;
}

void IngressQueue::push(ConnectionEvent event) {
    if (!stopped_) {
        work_.emplace_back(std::move(event));
        startDrain();
    }
}

void IngressQueue::startDrain() {
    if (ruvia::lane_lease lease{ draining_ }) {
        scope_.spawn(drain(std::move(lease)));
    }
}

ruvia::task<void> IngressQueue::drain(ruvia::lane_lease lease) {
    // 在 final_suspend 之前释放，避免等待任务组回收帧时漏掉新入队的事件。
    const auto active = std::move(lease);
    while (!work_.empty()) {
        auto item = std::move(work_.front());
        work_.pop_front();
        if (auto* packet = std::get_if<IngressPacket>(&item)) {
            co_await consume_(std::move(*packet));
        } else {
            co_await event_(std::get<ConnectionEvent>(std::move(item)));
        }
    }
}

void IngressQueue::stop() noexcept {
    stopped_ = true;
    work_.clear();
}

} // namespace service::collector
