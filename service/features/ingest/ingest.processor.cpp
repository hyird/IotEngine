#include "service/features/ingest/ingest.processor.h"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include <ruvia/worker_ref.h>

namespace service::telemetry {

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
    // 共享原文可能跨批次，最后一条样本也要有足够额度。
    for (const auto& payload : sample.rawPayloads) {
        bytes += payload->size();
    }
    return bytes;
}

} // namespace

ruvia::task<void> Receipt::waitFor(std::shared_ptr<Pending> pending, ruvia::stop_token stop) {
    if (!pending) {
        co_return;
    }
    if (pending->remaining) {
        infra::WakeLatch wake(ruvia::worker_ref::current());

        struct Binding final {
            Pending& pending;

            ~Binding() { pending.waiter = nullptr; }
        } binding{ *pending };

        pending->waiter = &wake;
        if (co_await wake.wait({ .stop_token_ = std::move(stop) }) != ruvia::wait_status::value && pending->remaining) {
            throw std::runtime_error("telemetry commit wait was interrupted");
        }
    }
    if (pending->rejected) {
        throw std::runtime_error("telemetry samples were rejected");
    }
}

void Delivery::settle(bool accepted) noexcept {
    if (const auto pending = std::move(pending_)) {
        pending->rejected |= !accepted;
        if (--pending->remaining == 0 && pending->waiter) {
            pending->waiter->notify();
        }
    }
}

void Buffer::open(infra::WakeLatch& wake, std::shared_ptr<WriteDirectory> directory, std::function<void(const std::string&)> review) {
    directory_ = std::move(directory);
    submitted_ = 0;
    wake_ = &wake;
    if (review) {
        review_ = std::make_shared<WriteDirectory::Review>([this, review = std::move(review)](const std::string& device) {
            if (owned_.contains(device)) {
                review(device);
            }
        });
    }
    retire_ = std::make_shared<WriteDirectory::Retire>([this](std::string device) {
        // 此回调只在原 Worker 执行。封住后续准入，记下已接纳的最后一条。
        owned_.erase(device);
        retiring_.push_back({ std::move(device), submitted_ });
        wake_->notify();
    });
}

bool Buffer::claim(const std::string& device) {
    if (owned_.contains(device)) {
        return true;
    }
    if (!directory_) {
        throw std::runtime_error("telemetry intake is closed");
    }
    {
        const std::lock_guard lock(directory_->mutex_);
        if (!directory_->entries_.try_emplace(device, ruvia::worker_ref::current(), retire_, review_, std::vector<WriteDirectory::Waiter>{}).second) {
            return false;
        }
    }
    owned_.insert(device);
    if (review_) {
        (*review_)(device);
    }
    return true;
}

void Buffer::review(const std::string& device) {
    ruvia::worker_ref worker;
    std::weak_ptr<WriteDirectory::Review> review;
    {
        const std::lock_guard lock(directory_->mutex_);
        if (const auto it = directory_->entries_.find(device); it != directory_->entries_.end()) {
            worker = it->second.worker;
            review = it->second.review;
        }
    }
    if (!worker.valid()) {
        // 并发接入先取得归属时，新归属方在 claim 中读取已经发布的版本。
        (void)claim(device);
    } else if (worker.is_current()) {
        if (const auto local = review.lock()) {
            (*local)(device);
        }
    } else {
        (void)worker.defer_completion([review, device] {
            if (const auto local = review.lock()) {
                (*local)(device);
            }
        });
    }
}

ruvia::task<void> Buffer::waitForTurn(const std::string& device, ruvia::stop_token stop) {
    const auto worker = ruvia::worker_ref::current();
    auto wake = std::make_shared<infra::WakeLatch>(worker);
    ruvia::worker_ref previous;
    std::weak_ptr<WriteDirectory::Retire> retire;
    {
        const std::lock_guard lock(directory_->mutex_);
        const auto it = directory_->entries_.find(device);
        if (it == directory_->entries_.end()) {
            co_return;
        }
        auto& entry = it->second;
        if (entry.waiting.empty()) {
            previous = entry.worker;
            retire = entry.retire;
        } else {
            // 旧连接可能在数据库恢复前反复断开；只保留仍在等待的会话。
            std::erase_if(entry.waiting, [](const auto& waiter) {
                return waiter.wake.expired();
            });
        }
        entry.waiting.push_back({ worker, wake });
    }
    if (previous.valid() && !previous.defer_completion([retire, device] {
            if (const auto release = retire.lock()) {
                (*release)(device);
            }
        })) {
        throw std::runtime_error("previous telemetry worker stopped");
    }
    if (co_await wake->wait({ .stop_token_ = std::move(stop) }) != ruvia::wait_status::value) {
        throw std::runtime_error("telemetry handoff interrupted");
    }
}

void Buffer::relinquish(const std::string& device) noexcept {
    std::vector<WriteDirectory::Waiter> waiting;
    {
        const std::lock_guard lock(directory_->mutex_);
        auto entry = directory_->entries_.extract(device);
        waiting = std::move(entry.mapped().waiting);
    }
    for (const auto& waiter : waiting) {
        (void)waiter.worker.defer_completion([wake = waiter.wake] {
            if (const auto current = wake.lock()) {
                current->notify();
            }
        });
    }
}

void Buffer::retireReady(const std::function<void(const std::string&)>& forget) {
    if (retiring_.empty() || heldBytes_) {
        return;
    }
    const auto completed = submitted_ - items_.size();
    while (!retiring_.empty() && retiring_.front().through <= completed) {
        const auto& device = retiring_.front().device;
        forget(device);
        relinquish(device);
        retiring_.pop_front();
    }
}

Receipt Buffer::submit(std::span<message::ParsedDeviceMessage> samples) {
    Receipt receipt;
    if (!samples.empty()) {
        receipt.pending_ = std::make_shared<Receipt::Pending>();
        push(samples, receipt);
    }
    return receipt;
}

std::size_t Buffer::push(std::span<message::ParsedDeviceMessage> samples, const Receipt& receipt) {
    const auto before = backlog();
    const bool poll = !receipt.pending_;
    if (wake_) {
        for (auto& sample : samples) {
            const auto size = footprint(sample);
            const auto free = kCapacity - bytes_;
            const auto room = kPollBytes - pollBytes_;
            if (size > free || (poll ? size > room : free - size < (std::min)(kPollReserve, room))) {
                break;
            }
            items_.emplace_back(std::move(sample), receipt, size);
            bytes_ += size;
            if (poll) {
                pollBytes_ += size;
            } else {
                ++receipt.pending_->remaining;
            }
        }
    }
    const auto accepted = items_.size() - before.samples;
    const auto rejected = samples.size() - accepted;
    rejected_ += rejected;
    if (!poll) {
        receipt.pending_->rejected = rejected != 0;
    }
    if (accepted) {
        submitted_ += accepted;
        if (!before.samples) {
            since_ = std::chrono::steady_clock::now();
        }
        // 唤醒可能立即取走并结算整批，先完成计费和回执初始化。
        if (!before.samples || (before.samples < demand_ && items_.size() >= demand_) || (before.bytes < byteDemand_ && bytes_ - heldBytes_ >= byteDemand_)) {
            wake_->notify();
        }
    }
    return rejected;
}

void Buffer::close() noexcept {
    wake_ = nullptr;
    retire_.reset();
    review_.reset();
    for (const auto& id : owned_) {
        relinquish(id);
    }
    for (const auto& item : retiring_) {
        relinquish(item.device);
    }
    owned_.clear();
    retiring_.clear();
    directory_.reset();
    if (!items_.empty()) {
        // 析构可能唤醒等待确认的会话；先把排队项和在途额度分开。
        std::deque<Delivery> rejected;
        rejected.swap(items_);
        pollBytes_ = heldPollBytes_;
        bytes_ = heldBytes_;
    }
}

std::vector<Delivery> Buffer::take(std::size_t limit, std::size_t byteLimit) {
    std::vector<Delivery> result;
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

void Buffer::release() noexcept {
    pollBytes_ -= std::exchange(heldPollBytes_, 0);
    bytes_ -= std::exchange(heldBytes_, 0);
}

} // namespace service::telemetry
