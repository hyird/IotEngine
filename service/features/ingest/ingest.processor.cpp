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
    std::size_t bytes = 1024;
    if (sample.report) {
        for (const auto& [id, point] : sample.report->get<"values">()) {
            bytes += sizeof(point) + id.view().size();
            if (const auto& value = point.get<"value">()) {
                bytes += value->view().size();
            }
            for (const auto* field : { &point.get<"name">(), &point.get<"unit">(), &point.get<"value_text">(), &point.get<"dataType">(), &point.get<"quality">() }) {
                if (*field) {
                    bytes += (*field)->view().size();
                }
            }
        }
    }
    // 即使共享原文，最后一个持有它的信箱也必须有足够额度。
    for (const auto& payload : sample.rawPayloads) {
        bytes += payload->size();
    }
    return bytes;
}

void settleCommit(const std::shared_ptr<Commit>& commit, std::size_t count, bool accepted) noexcept {
    if (!accepted) {
        commit->rejected.store(true, std::memory_order_relaxed);
    }
    if (commit->remaining.fetch_sub(count, std::memory_order_acq_rel) == count) {
        (void)commit->origin.defer_completion([commit] {
            commit->finished = true;
            if (commit->waiter) {
                commit->waiter->notify();
            }
        });
    }
}

} // namespace

void Delivery::settle(bool accepted) noexcept {
    if (const auto commit = std::move(commit_)) {
        settleCommit(commit, 1, accepted);
    }
}

std::size_t Inbox::push(std::span<const Input> inputs, const std::shared_ptr<Commit>& commit) {
    const bool poll = !commit;
    ruvia::worker_ref worker;
    std::size_t rejected = inputs.size();
    {
        const std::lock_guard lock(mutex_);
        const auto before = items_.size();
        const auto used = bytes();
        auto free = kCapacity - used;
        if (worker_.valid()) {
            for (const auto& input : inputs) {
                const auto room = kPollBytes - pollBytes_;
                if (input.bytes > free || (poll ? input.bytes > room : free - input.bytes < (std::min)(kPollReserve, room))) {
                    break;
                }
                items_.emplace_back(std::move(input.sample), commit, input.bytes);
                free -= input.bytes;
                if (poll) {
                    pollBytes_ += input.bytes;
                }
                --rejected;
            }
        }
        if (rejected) {
            rejected_.fetch_add(rejected, std::memory_order_relaxed);
        }
        if (before == items_.size()) {
            return rejected;
        }
        const auto after = kCapacity - free;
        bytes_.store(after, std::memory_order_relaxed);
        if (!before) {
            since_ = std::chrono::steady_clock::now();
        } else if (!(before < demand_ && items_.size() >= demand_) && !(used - heldBytes_ < byteDemand_ && after - heldBytes_ >= byteDemand_)) {
            return rejected;
        }
        worker = worker_;
    }
    wake(worker);
    return rejected;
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
        rejected.swap(items_);
        pollBytes_ = heldPollBytes_;
        bytes_.store(heldBytes_, std::memory_order_relaxed);
    }
}

void Inbox::demand(std::size_t count, std::size_t bytes) {
    const std::lock_guard lock(mutex_);
    demand_ = count;
    byteDemand_ = bytes;
}

Inbox::Backlog Inbox::backlog() const {
    const std::lock_guard lock(mutex_);
    return { .samples = items_.size(), .bytes = bytes() - heldBytes_, .since = since_ };
}

std::vector<Delivery> Inbox::take(std::size_t limit, std::size_t byteLimit) {
    std::vector<Delivery> result;
    const std::lock_guard lock(mutex_);
    const auto count = (std::min)(limit, items_.size());
    result.reserve(count);
    const auto start = heldBytes_;
    for (std::size_t index = 0; index < count; ++index) {
        // 超大单条独占一批，不能永久堵住队首。
        if (index && heldBytes_ - start + items_.front().bytes() > byteLimit) {
            break;
        }
        const auto& delivery = result.emplace_back(std::move(items_.front()));
        heldBytes_ += delivery.bytes();
        if (!delivery.awaited()) {
            heldPollBytes_ += delivery.bytes();
        }
        items_.pop_front();
    }
    return result;
}

void Inbox::release() noexcept {
    const std::lock_guard lock(mutex_);
    pollBytes_ -= std::exchange(heldPollBytes_, 0);
    bytes_.store(bytes() - std::exchange(heldBytes_, 0), std::memory_order_relaxed);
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

std::size_t Router::transfer(std::span<message::ParsedDeviceMessage> samples, const std::shared_ptr<Commit>& commit) const {
    if (samples.size() == 1) {
        auto& sample = samples.front();
        const Inbox::Input input{ sample, footprint(sample) };
        return owners_[ownerOf(sample.deviceId)]->push({ &input, 1 }, commit);
    }
    // 先完成整批路由和计费；UUID 无效时尚未移动任何样本。
    std::vector<std::vector<Inbox::Input>> groups(owners_.size());
    for (auto& sample : samples) {
        groups[ownerOf(sample.deviceId)].push_back({ sample, footprint(sample) });
    }
    std::size_t rejected = 0;
    for (std::size_t i = 0; i < groups.size(); ++i) {
        if (!groups[i].empty()) {
            rejected += owners_[i]->push(groups[i], commit);
        }
    }
    return rejected;
}

std::size_t Router::offer(std::span<message::ParsedDeviceMessage> samples) const {
    return transfer(samples, nullptr);
}

Receipt Router::submit(const ruvia::worker_ref& origin, std::span<message::ParsedDeviceMessage> samples) const {
    if (samples.empty()) {
        return {};
    }
    auto commit = std::make_shared<Commit>(origin, samples.size());
    if (const auto rejected = transfer(samples, commit)) {
        // 其余归属方照常提交；整批不确认，来源重投时按标识去重。
        settleCommit(commit, rejected, false);
    }
    return Receipt(std::move(commit));
}

} // namespace service::telemetry
