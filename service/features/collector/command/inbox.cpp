#include "service/features/collector/command/inbox.h"

#include <algorithm>
#include <utility>

namespace service::collector {
namespace {

constexpr std::size_t kMaxCommands = 10000;
constexpr std::size_t kMaxBytes = 64 * 1024 * 1024;
constexpr std::size_t kBatchBytes = 256 * 1024;

std::size_t footprint(const message::CommandResult& result) noexcept {
    return sizeof(result) + result.commandId.size() + result.deviceId.size() + result.reason.size();
}

std::size_t footprint(const message::ProtocolTask& task) noexcept {
    auto bytes = sizeof(task) + task.messageId.size() + task.causationId.size() + task.protocol.size() + task.transport.size() + task.kind.size() + task.linkId.size() + task.deviceId.size() + task.deviceCode.size() + task.connectionId.size() + task.payload.size() + task.readbackPayload.size() + task.expectedReadbackData.size() + task.expectedValue.size() + task.mqttMessageId.size();
    for (const auto& element : task.elements) {
        bytes += sizeof(element) + element.first.size() + element.second.size();
    }
    return bytes;
}

} // namespace

void Commands::Receiver::notify() const {
    if (worker.is_current()) {
        if (auto latch = wake.lock()) {
            latch->notify();
        }
    } else if (worker.valid()) {
        (void)worker.defer_completion([weak = wake] {
            if (auto latch = weak.lock()) {
                latch->notify();
            }
        });
    }
}

void Commands::bind(std::size_t index, ruvia::worker_ref worker, std::weak_ptr<infra::WakeLatch> wake) {
    const std::lock_guard lock(mutex_);
    targets_.at(index).receiver = { std::move(worker), std::move(wake) };
}

void Commands::unbind(std::size_t index) {
    Target retired;
    {
        const std::lock_guard lock(mutex_);
        auto& target = targets_.at(index);
        target.receiver = {};
        retired.queues.swap(target.queues);
    }
    for (auto& queue : retired.queues) {
        for (auto& task : queue) {
            complete(std::move(task), false, "engine_device_offline");
        }
    }
}

std::string_view Commands::enqueue(std::size_t index, bool high, message::ProtocolTask&& task, std::size_t maximum) {
    const auto bytes = footprint(task);
    Receiver receiver;
    {
        const std::lock_guard lock(mutex_);
        if (index >= targets_.size() || !targets_[index].receiver.worker.valid()) {
            return "stale_session_epoch";
        }
        auto& target = targets_[index];
        auto& queue = target.queues[high];
        if (queue.size() >= maximum || reserved_ >= kMaxCommands || bytes_ >= kMaxBytes || bytes > kMaxBytes - bytes_) {
            return "queue_capacity_exceeded";
        }
        if (queue.empty()) {
            receiver = target.receiver;
        }
        task.reservedBytes = bytes;
        queue.push_back(std::move(task));
        ++reserved_;
        bytes_ += bytes;
    }
    receiver.notify();
    return {};
}

std::vector<message::ProtocolTask> Commands::take(std::size_t index, bool high, std::size_t count) {
    std::vector<message::ProtocolTask> tasks;
    const std::lock_guard lock(mutex_);
    auto& queue = targets_[index].queues[high];
    tasks.reserve(std::min(count, queue.size()));
    std::size_t bytes = 0;
    while (tasks.size() < count && !queue.empty()) {
        bytes += queue.front().reservedBytes;
        if (!tasks.empty() && bytes > kBatchBytes) {
            break;
        }
        tasks.push_back(std::move(queue.front()));
        queue.pop_front();
    }
    return tasks;
}

void Commands::complete(message::ProtocolTask&& task, bool success, std::string_view reason) {
    Receiver receiver;
    message::CommandResult result{ .commandId = std::move(task.messageId), .deviceId = std::move(task.deviceId), .success = success, .reason = std::string(reason) };
    {
        const std::lock_guard lock(mutex_);
        if (results_.empty()) {
            receiver = dispatcher_;
        }
        results_.push_back(std::move(result));
        bytes_ = bytes_ - task.reservedBytes + footprint(results_.back());
    }
    receiver.notify();
}

void Commands::bindDispatch(ruvia::worker_ref worker, std::weak_ptr<infra::WakeLatch> wake) {
    const std::lock_guard lock(mutex_);
    dispatcher_ = { std::move(worker), std::move(wake) };
    requested_ = true;
}

void Commands::unbindDispatch() {
    const std::lock_guard lock(mutex_);
    dispatcher_ = {};
}

void Commands::notifyDispatch() {
    Receiver receiver;
    {
        const std::lock_guard lock(mutex_);
        if (std::exchange(requested_, true)) {
            return;
        }
        receiver = dispatcher_;
    }
    receiver.notify();
}

bool Commands::takeDispatchRequest() {
    const std::lock_guard lock(mutex_);
    return std::exchange(requested_, false);
}

std::vector<message::CommandResult> Commands::takeResults() {
    std::vector<message::CommandResult> results;
    const std::lock_guard lock(mutex_);
    const auto count = std::min<std::size_t>(256, results_.size());
    results.reserve(count);
    std::size_t bytes = 0;
    while (results.size() < count) {
        const auto& result = results_.front();
        bytes += footprint(result);
        if (!results.empty() && bytes > kBatchBytes) {
            break;
        }
        results.push_back(std::move(results_.front()));
        results_.pop_front();
    }
    return results;
}

void Commands::settled(std::span<const message::CommandResult> results) {
    std::size_t bytes{};
    for (const auto& result : results) {
        bytes += footprint(result);
    }
    const std::lock_guard lock(mutex_);
    reserved_ -= results.size();
    bytes_ -= bytes;
}

} // namespace service::collector
