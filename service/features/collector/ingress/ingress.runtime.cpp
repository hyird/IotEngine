#include "service/features/collector/ingress/ingress.runtime.h"

#include <exception>
#include <optional>
#include <utility>

#include <ruvia/worker_signal.h>

namespace service::collector {

struct IngressQueue::Completion {
    ruvia::worker_signal done;
    std::exception_ptr error;
};

IngressQueue::IngressQueue(ruvia::task_group& scope, PacketHandler consume, EventHandler event, std::size_t capacity, std::size_t connectionCapacity)
    : scope_(scope), consume_(std::move(consume)), event_(std::move(event)), capacity_(capacity), connectionCapacity_(connectionCapacity) {}

bool IngressQueue::push(IngressPacket&& packet) {
    if (stopped_ || queuedPackets_ >= capacity_ || connectionCapacity_ == 0) {
        return false;
    }
    const auto [lane, inserted] = lanes_.try_emplace(packet.connectionId);
    if (lane->second.packets >= connectionCapacity_) {
        return false;
    }
    enqueue(lane, inserted, std::move(packet));
    return true;
}

void IngressQueue::push(ConnectionEvent event) {
    if (!stopped_) {
        const auto [lane, inserted] = lanes_.try_emplace(event.info.connectionId);
        enqueue(lane, inserted, std::move(event));
    }
}

void IngressQueue::post(const std::string& connectionId, ruvia::task<void> operation) {
    if (!stopped_) {
        const auto [lane, inserted] = lanes_.try_emplace(connectionId);
        enqueue(lane, inserted, Operation{ std::move(operation) });
    }
}

ruvia::task<void> IngressQueue::run(const ruvia::worker_ref& worker, const std::string& connectionId, ruvia::task<void> operation) {
    if (stopped_) {
        co_return;
    }
    Completion completion{ ruvia::worker_signal(worker), {} };
    const auto [lane, inserted] = lanes_.try_emplace(connectionId);
    enqueue(lane, inserted, Operation{ std::move(operation), &completion });
    co_await completion.done.wait();
    if (completion.error) {
        std::rethrow_exception(completion.error);
    }
}

void IngressQueue::enqueue(Lanes::iterator lane, bool inserted, Work work) {
    if (!inserted) {
        auto& queue = lane->second;
        queue.pending.emplace_back(std::move(work));
        if (std::holds_alternative<IngressPacket>(queue.pending.back())) {
            ++queue.packets;
            ++queuedPackets_;
        }
        return;
    }

    // spawn 同步启动子任务，返回时该连接可能已排空并移除。首项无需分配 deque 缓冲。
    try {
        scope_.spawn(drain(lane, std::move(work)));
    } catch (...) {
        lanes_.erase(lane);
        throw;
    }
}

ruvia::task<void> IngressQueue::drain(Lanes::iterator lane, Work first) {
    auto& queue = lane->second;
    std::exception_ptr failure;
    std::optional<Work> work(std::move(first));
    for (;;) {
        auto* operation = std::get_if<Operation>(&*work);
        auto* completion = operation ? operation->completion : nullptr;
        try {
            if (operation) {
                co_await std::move(operation->task);
            } else if (auto* packet = std::get_if<IngressPacket>(&*work)) {
                co_await consume_(std::move(*packet));
            } else {
                co_await event_(std::get<ConnectionEvent>(std::move(*work)));
            }
        } catch (...) {
            if (completion) {
                completion->error = std::current_exception();
            } else if (!failure) {
                failure = std::current_exception();
            }
        }
        if (completion) {
            completion->done.notify();
        }
        if (queue.pending.empty()) {
            break;
        }
        work.emplace(std::move(queue.pending.front()));
        queue.pending.pop_front();
        if (std::holds_alternative<IngressPacket>(*work)) {
            --queue.packets;
            --queuedPackets_;
        }
    }
    lanes_.erase(lane);
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::collector
