#include "service/features/ingest/ingest.processor.h"

#include <algorithm>
#include <stdexcept>
#include <thread>
#include <utility>

#include <ruvia/model_scalars.h>

namespace service::telemetry {

// 计数由各归属 Worker 递减；其余成员只在发起 Worker 上访问。
struct Commit final {
    Commit(ruvia::worker_ref worker, std::size_t count) : origin(std::move(worker)), remaining(count) {}

    const ruvia::worker_ref origin;
    std::atomic<std::size_t> remaining;
    std::atomic<bool> rejected{ false };
    bool finished{};
    infra::WakeLatch* waiter{};
};

namespace {

// 样本在内存中的近似占用，只统计变长内容。
std::size_t footprint(const message::ParsedDeviceMessage& sample) noexcept {
    std::size_t bytes = 1024 + sample.valuesJson.size() + sample.derivedJson.size();
    for (const auto& payload : sample.rawPayloads) {
        bytes += payload.size();
    }
    return bytes;
}

} // namespace

void Delivery::settle(bool accepted) noexcept {
    const auto commit = std::move(commit_);
    if (!commit) {
        return;
    }
    if (!accepted) {
        commit->rejected.store(true, std::memory_order_relaxed);
    }
    if (commit->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        (void)commit->origin.defer_completion([commit] {
            commit->finished = true;
            if (commit->waiter) {
                commit->waiter->notify();
            }
        });
    }
}

bool Inbox::push(message::ParsedDeviceMessage& sample, std::shared_ptr<Commit> commit) {
    const auto bytes = footprint(sample);
    const auto limit = commit ? kPushBytes : kPollBytes;
    ruvia::worker_ref worker;
    {
        const std::lock_guard lock(mutex_);
        if (!worker_.valid() || bytes_.load(std::memory_order_relaxed) + bytes > limit) {
            rejected_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        const bool urgent = commit && urgent_++ == 0;
        items_.emplace_back(std::move(sample), std::move(commit), bytes);
        bytes_.fetch_add(bytes, std::memory_order_relaxed);
        // 首条样本、首条等待确认的样本唤醒归属方；攒批期间只在达到目标数量时再唤醒一次。
        if (!urgent && items_.size() != 1 && items_.size() != demand_) {
            return true;
        }
        worker = worker_;
    }
    wake(worker);
    return true;
}

void Inbox::wake(const ruvia::worker_ref& worker) {
    (void)worker.defer_completion([self = shared_from_this()] {
        if (self->wake_) {
            self->wake_->notify();
        }
    });
}

void Inbox::open(ruvia::worker_ref worker, infra::WakeLatch& wake) {
    wake_ = &wake;
    const std::lock_guard lock(mutex_);
    worker_ = std::move(worker);
}

void Inbox::close() noexcept {
    wake_ = nullptr;
    // 结算会通知来源 Worker，放在锁外。
    std::deque<Delivery> rejected;
    {
        const std::lock_guard lock(mutex_);
        worker_ = {};
        urgent_ = 0;
        rejected.swap(items_);
    }
    std::size_t bytes = 0;
    for (const auto& delivery : rejected) {
        bytes += delivery.bytes();
    }
    release(bytes);
}

void Inbox::demand(std::size_t count) {
    const std::lock_guard lock(mutex_);
    demand_ = count;
}

Inbox::Backlog Inbox::backlog() const {
    const std::lock_guard lock(mutex_);
    return { .samples = items_.size(), .urgent = urgent_ != 0 };
}

std::vector<Delivery> Inbox::take(std::size_t limit) {
    std::vector<Delivery> result;
    const std::lock_guard lock(mutex_);
    const auto count = (std::min)(limit, items_.size());
    result.reserve(count);
    for (std::size_t index = 0; index < count; ++index) {
        urgent_ -= items_.front().awaited() ? 1 : 0;
        result.push_back(std::move(items_.front()));
        items_.pop_front();
    }
    return result;
}

bool Receipt::ready() const noexcept {
    return !commit_ || commit_->finished;
}

ruvia::task<void> Receipt::wait(ruvia::stop_token stop) const& {
    const auto commit = commit_;
    if (!commit) {
        co_return;
    }
    infra::WakeLatch wake(commit->origin);

    struct Binding final {
        Commit& commit;

        ~Binding() { commit.waiter = nullptr; }
    } binding{ *commit };

    commit->waiter = &wake;
    while (!commit->finished) {
        if (co_await wake.wait({ .stop_token_ = stop }) != ruvia::wait_status::value && !commit->finished) {
            throw std::runtime_error("telemetry commit wait was interrupted");
        }
    }
    if (commit->rejected.load(std::memory_order_relaxed)) {
        throw std::runtime_error("telemetry owner rejected the samples");
    }
}

std::size_t Router::ownerOf(std::string_view deviceId) const {
    const auto id = ruvia::uuid::try_parse(deviceId);
    if (!id) {
        throw std::invalid_argument("telemetry device ID is not a UUID");
    }
    // UUID 末段是随机位，直接取模即可均分。
    std::uint32_t low = 0;
    for (const auto byte : std::span(id->bytes()).last(sizeof(low))) {
        low = low << 8U | std::to_integer<std::uint32_t>(byte);
    }
    return low % owners_.size();
}

bool Router::drain(std::chrono::milliseconds limit) const {
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (std::ranges::any_of(owners_, [](const auto& inbox) {
        return inbox->bytes() != 0;
    })) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return true;
}

bool Router::offer(message::ParsedDeviceMessage& sample) const {
    return owners_[ownerOf(sample.deviceId)]->push(sample, nullptr);
}

Receipt Router::submit(const ruvia::worker_ref& origin, std::span<message::ParsedDeviceMessage> samples) const {
    if (samples.empty()) {
        return {};
    }
    auto commit = std::make_shared<Commit>(origin, samples.size());
    for (auto& sample : samples) {
        if (!owners_[ownerOf(sample.deviceId)]->push(sample, commit)) {
            // 已入箱的样本照常落库；来源重投时按标识去重。
            Delivery({}, commit, 0).settle(false);
        }
    }
    return Receipt(std::move(commit));
}

} // namespace service::telemetry
