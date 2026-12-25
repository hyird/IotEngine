#include "service/features/collector/command/inbox.h"

#include <algorithm>
#include <ranges>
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
    auto bytes = sizeof(task) + task.messageId.size() + task.causationId.size() + task.protocol.size() + task.transport.size() + task.kind.size() + task.linkId.size() + task.deviceId.size() + task.deviceCode.size() + task.connectionId.size() + task.executionVersion.size() + task.payload.size() + task.readbackPayload.size() + task.expectedReadbackData.size() + task.expectedValue.size() + task.mqttMessageId.size();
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
    std::array<std::deque<message::ProtocolTask>, 2> retired;
    {
        const std::lock_guard lock(mutex_);
        auto& target = targets_.at(index);
        target.receiver = {};
        retired.swap(target.queues);
    }
    for (auto& queue : retired) {
        for (auto& task : queue) {
            complete(index, std::move(task), false, "engine_device_offline");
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

void Commands::complete(std::size_t index, message::ProtocolTask&& task, bool success, std::string_view reason) {
    auto& state = local(index);
    const auto& result = state.pending_.emplace_back(message::CommandResult{ .commandId = std::move(task.messageId), .deviceId = std::move(task.deviceId), .success = success, .reason = std::string(reason) });
    {
        const std::lock_guard lock(mutex_);
        bytes_ = bytes_ - task.reservedBytes + footprint(result);
    }
    state.receipts.notify();
}

std::shared_ptr<infra::WakeLatch> Commands::Signal::listen(const ruvia::worker_ref& worker) {
    auto wake = std::make_shared<infra::WakeLatch>(worker);
    wake_ = wake;
    if (std::exchange(pending_, false)) {
        wake->notify();
    }
    return wake;
}

void Commands::Signal::notify() {
    if (auto wake = wake_.lock()) {
        wake->notify();
    } else {
        pending_ = true;
    }
}

void Commands::DeviceSchedule::request(ruvia::uuid device, Time at) {
    const bool earlier = ordered_.empty() || at < ordered_.begin()->first;
    const auto [entry, inserted] = devices_.try_emplace(device);
    if (inserted) {
        entry->second = ordered_.emplace(at, device);
    } else if (at < entry->second->first) {
        auto node = ordered_.extract(entry->second);
        node.key() = at;
        entry->second = ordered_.insert(std::move(node));
    }
    if (earlier) {
        signal_.notify();
    }
}

std::optional<Commands::Time> Commands::DeviceSchedule::next() const {
    if (ordered_.empty()) {
        return std::nullopt;
    }
    return ordered_.begin()->first;
}

std::span<const ruvia::uuid> Commands::DeviceSchedule::take(Time now, std::span<ruvia::uuid> storage) {
    std::size_t count{};
    while (count < storage.size() && !ordered_.empty() && ordered_.begin()->first <= now) {
        const auto entry = ordered_.begin();
        storage[count++] = entry->second;
        devices_.erase(entry->second);
        ordered_.erase(entry);
    }
    return storage.first(count);
}

bool Commands::recover() {
    const std::lock_guard lock(mutex_);
    return std::exchange(recover_, false);
}

void Commands::Local::recheck(Verification verification) {
    uncertain.emplace(std::chrono::steady_clock::now(), std::move(verification));
    verify.notify();
}

std::optional<Commands::Time> Commands::Local::nextRetry() const {
    if (retry_.empty()) {
        return std::nullopt;
    }
    return std::ranges::min_element(retry_, {}, &decltype(retry_)::value_type::second)->second;
}

std::vector<message::CommandResult> Commands::Local::takeResults(Time now) {
    // 首次按到达顺序合批。失败后一次只取一个到期设备，隔离其事务；
    // 同设备新回执留在旧回执之后，其他设备不必等它的退避。
    auto due = std::ranges::min_element(retry_, {}, &decltype(retry_)::value_type::second);
    const bool retryDue = due != retry_.end() && due->second <= now;
    // 多个设备的慢事务可能轮番超过退避时间；重试之间准许另一批新回执先行。
    const bool isolated = retryDue && (!preferFresh_ || std::ranges::none_of(pending_, [&](const auto& result) {
                              return !retry_.contains(result.deviceId);
                          }));
    preferFresh_ = isolated;
    std::vector<message::CommandResult> results;
    const auto count = std::min<std::size_t>(256, pending_.size());
    std::size_t bytes{};
    for (auto it = pending_.begin(); it != pending_.end() && results.size() < count;) {
        if (isolated ? it->deviceId != due->first : retry_.contains(it->deviceId)) {
            ++it;
            continue;
        }
        bytes += footprint(*it);
        if (!results.empty() && bytes > kBatchBytes) {
            break;
        }
        if (results.empty() && !isolated) {
            results.reserve(count);
        }
        results.push_back(std::move(*it));
        it = pending_.erase(it);
    }
    if (isolated) {
        retry_.erase(due);
    }
    return results;
}

void Commands::Local::retry(std::vector<message::CommandResult>&& results, Time now) {
    const bool mixed = std::ranges::any_of(results, [&](const auto& result) {
        return result.deviceId != results.front().deviceId;
    });
    const auto deadline = mixed ? now : now + std::chrono::milliseconds(250);
    for (auto& result : std::views::reverse(results)) {
        retry_.try_emplace(result.deviceId, deadline);
        pending_.push_front(std::move(result));
    }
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
