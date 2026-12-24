#include "service/features/ingest/ingest.processor.h"

#include <algorithm>
#include <map>
#include <stdexcept>
#include <utility>

#include <ruvia/worker_ref.h>

#include "service/common/live/live.message.h"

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

void WriteDirectory::Target::send(Action action, const std::string& device) const {
    if (worker.is_current()) {
        if (const auto local = notify.lock()) {
            (*local)(action, device);
        }
        return;
    }
    if (!worker.defer_completion([notify = notify, action, device] {
            if (const auto local = notify.lock()) {
                (*local)(action, device);
            }
        }) &&
        action == Action::Retire) {
        throw std::runtime_error("previous telemetry worker stopped");
    }
}

void WriteDirectory::Waiter::resume() const {
    (void)worker.defer_completion([wake = wake] {
        if (const auto local = wake.lock()) {
            local->notify();
        }
    });
}

void WriteDirectory::invalidate(std::string_view csvIds) {
    // 同一归属方只投递一次。空范围只携带失效信号，不展开成每台设备的清单。
    struct Scope {
        ruvia::worker_ref worker;
        std::vector<std::string> devices;
    };

    std::map<std::weak_ptr<Notify>, Scope, std::owner_less<>> scopes;
    const auto ids = message::live::splitIds(csvIds);
    {
        const std::lock_guard lock(mutex_);
        const auto collect = [&](const auto& item) {
            const auto& [id, entry] = item;
            if (!entry.granted) {
                auto& scope = scopes.try_emplace(entry.owner.notify, entry.owner.worker).first->second;
                if (!csvIds.empty()) {
                    scope.devices.push_back(id);
                }
            }
        };
        if (csvIds.empty()) {
            for (const auto& item : entries_) {
                collect(item);
            }
        } else {
            for (const auto id : ids) {
                if (const auto it = entries_.find(std::string(id)); it != entries_.end()) {
                    collect(*it);
                }
            }
        }
    }
    for (auto& [target, scope] : scopes) {
        auto invalidate = [target, devices = std::move(scope.devices)] {
            if (const auto local = target.lock()) {
                if (devices.empty()) {
                    (*local)(Action::Invalidate, {});
                } else {
                    for (const auto& device : devices) {
                        (*local)(Action::Invalidate, device);
                    }
                }
            }
        };
        if (scope.worker.is_current()) {
            invalidate();
        } else {
            (void)scope.worker.defer_completion(std::move(invalidate));
        }
    }
}

void Buffer::open(infra::WakeLatch& wake, std::shared_ptr<WriteDirectory> directory, DeviceAction review, Hooks hooks) {
    directory_ = std::move(directory);
    wake_ = &wake;
    hooks_ = std::move(hooks);
    using Action = WriteDirectory::Action;
    notify_ = std::make_shared<WriteDirectory::Notify>([this, review = std::move(review)](Action action, const std::string& device) {
        const auto it = owned_.find(device);
        if (action == Action::Invalidate) {
            if (hooks_.invalidate && (device.empty() || it != owned_.end())) {
                hooks_.invalidate(device);
            }
        } else if (it != owned_.end()) {
            if (action == Action::Review) {
                if (review) {
                    review(device);
                }
            } else {
                // 只封住这台设备。其他设备可能还在重试提交，不等整个批次。
                auto& state = it->second;
                state.retiring = true;
                if (!hooks_.forget) {
                    retiring_.push_back(device);
                    wake_->notify();
                } else if (!state.busy()) {
                    retire(device, state, hooks_.forget);
                }
            }
        }
    });
}

bool Buffer::claim(const std::string& device) {
    if (const auto it = owned_.find(device); it != owned_.end()) {
        return !it->second.retiring;
    }
    if (!directory_) {
        throw std::runtime_error("telemetry intake is closed");
    }
    {
        const std::lock_guard lock(directory_->mutex_);
        if (!directory_->entries_.try_emplace(device, WriteDirectory::Target{ ruvia::worker_ref::current(), notify_ }).second) {
            return false;
        }
    }
    owned_.try_emplace(device);
    (*notify_)(WriteDirectory::Action::Review, device);
    return true;
}

void Buffer::review(const std::string& device) {
    WriteDirectory::Target owner;
    {
        const std::lock_guard lock(directory_->mutex_);
        if (const auto it = directory_->entries_.find(device); it != directory_->entries_.end()) {
            if (it->second.granted) {
                return; // 接管方将按新版本重建全部截止。
            }
            owner = it->second.owner;
        }
    }
    if (owner.worker.valid()) {
        owner.send(WriteDirectory::Action::Review, device);
    } else {
        // 并发接入先取得归属时，新归属方在 claim 中读取已经发布的版本。
        (void)claim(device);
    }
}

ruvia::task<void> Buffer::waitForTurn(const std::string& device, ruvia::stop_token stop) {
    const auto worker = ruvia::worker_ref::current();
    const auto directory = directory_;
    const std::weak_ptr<WriteDirectory::Notify> registration = notify_;
    auto wake = std::make_shared<infra::WakeLatch>(worker);
    while (!stop.stop_requested() && !registration.expired()) {
        if (claim(device)) {
            co_return;
        }
        WriteDirectory::Target previous;
        {
            const std::lock_guard lock(directory->mutex_);
            const auto it = directory->entries_.find(device);
            if (it == directory->entries_.end()) {
                continue;
            }
            auto& entry = it->second;
            if (entry.waiting.empty()) {
                previous = entry.owner;
            } else {
                // 获准的队首在处理取消时也必须完成交接，不能提前删掉。
                std::erase_if(entry.waiting, [](const auto& waiter) {
                    return waiter.wake.expired();
                });
            }
            entry.waiting.push_back({ worker, wake, stop });
        }
        if (previous.worker.valid()) {
            previous.send(WriteDirectory::Action::Retire, device);
        }
        const auto granted = [&](const auto& it) {
            return it != directory->entries_.end() && it->second.granted && it->second.waiting.front().wake.lock() == wake;
        };
        if (co_await wake->wait({ .stop_token_ = stop }) != ruvia::wait_status::value) {
            {
                const std::lock_guard lock(directory->mutex_);
                if (!granted(directory->entries_.find(device))) {
                    break;
                }
            }
            // 取消与放行交错时，仍等旧方实际清理完毕；随后只恢复责任，不接收报文。
            (void)co_await wake->wait();
        }
        std::vector<WriteDirectory::Waiter> waiting;
        {
            const std::lock_guard lock(directory->mutex_);
            const auto it = directory->entries_.find(device);
            if (!granted(it)) {
                continue;
            }
            waiting = std::move(it->second.waiting);
            if (!registration.expired()) {
                it->second = { { worker, registration }, {} };
            } else {
                directory->entries_.erase(it);
            }
        }
        if (!registration.expired()) {
            owned_.try_emplace(device);
            if (hooks_.takeover) {
                hooks_.takeover(device);
            } else {
                (*notify_)(WriteDirectory::Action::Review, device);
            }
        }
        for (std::size_t i = 1; i < waiting.size(); ++i) {
            waiting[i].resume();
        }
    }
    throw std::runtime_error("telemetry handoff interrupted");
}

void Buffer::retire(const std::string& device, Device& state, const DeviceAction& forget) {
    WriteDirectory::Waiter next;
    {
        const std::lock_guard lock(directory_->mutex_);
        auto& entry = directory_->entries_.at(device);
        std::erase_if(entry.waiting, [](const auto& waiter) {
            return waiter.stop.stop_requested() || waiter.wake.expired();
        });
        if (entry.waiting.empty()) {
            // 等待方都已断开，保留原来的状态、截止和同步待办。
            state.retiring = false;
            return;
        }
        entry.granted = true;
        next = entry.waiting.front();
    }
    const auto previous = owned_.extract(device);
    forget(previous.key());
    next.resume();
}

void Buffer::retireReady(const DeviceAction& forget) {
    std::erase_if(retiring_, [&](const std::string& device) {
        auto& state = owned_.at(device);
        if (state.busy()) {
            return false;
        }
        retire(device, state, forget);
        return true;
    });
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
            auto it = owned_.find(sample.deviceId);
            if (it == owned_.end()) {
                if (!claim(sample.deviceId)) {
                    break;
                }
                it = owned_.find(sample.deviceId);
            }
            if (it->second.retiring) {
                break;
            }
            items_.emplace_back(std::move(sample), receipt, size);
            ++it->second.queued;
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
        if (!before.samples) {
            since_ = std::chrono::steady_clock::now();
        }
        // 唤醒可能立即取走并结算整批，先完成计费和回执初始化。
        if (!before.samples || (before.samples < demand_ && items_.size() >= demand_) || (before.bytes < byteDemand_ && backlog().bytes >= byteDemand_)) {
            wake_->notify();
        }
    }
    return rejected;
}

void Buffer::close() noexcept {
    wake_ = nullptr;
    notify_.reset();
    hooks_ = {};
    held_.clear();
    for (const auto& [id, state] : owned_) {
        std::vector<WriteDirectory::Waiter> waiting;
        {
            const std::lock_guard lock(directory_->mutex_);
            auto entry = directory_->entries_.extract(id);
            waiting = std::move(entry.mapped().waiting);
        }
        for (const auto& waiter : waiting) {
            waiter.resume();
        }
    }
    owned_.clear();
    retiring_.clear();
    directory_.reset();
    if (!items_.empty() || !delayed_.empty()) {
        // 析构可能唤醒等待确认的会话；先把排队项和在途额度分开。
        std::deque<Delivery> rejected;
        rejected.swap(items_);
        pollBytes_ = heldPollBytes_;
        bytes_ = heldBytes_;
        delayedBytes_ = 0;
        delayed_.clear();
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
        auto& node = *owned_.find(delivery.sample.deviceId);
        auto& device = node.second;
        --device.queued;
        if (!device.held++) {
            device.slot = held_.size();
            held_.push_back(&node);
        }
        heldBytes_ += delivery.bytes();
        if (!delivery.awaited()) {
            heldPollBytes_ += delivery.bytes();
        }
        items_.pop_front();
    }
    return result;
}

void Buffer::defer(Delivery&& delivery) {
    if (delayed_.empty()) {
        delayedSince_ = since_;
    }
    const auto& item = delayed_.emplace_back(std::move(delivery));
    delayedBytes_ += item.bytes();
    heldBytes_ -= item.bytes();
    if (!item.awaited()) {
        heldPollBytes_ -= item.bytes();
    }
    ++owned_.at(item.sample.deviceId).queued;
    finished(item.sample.deviceId, 1);
}

void Buffer::resume() {
    if (delayed_.empty()) {
        return;
    }
    if (items_.empty()) {
        items_.swap(delayed_);
    } else {
        while (!delayed_.empty()) {
            items_.push_front(std::move(delayed_.back()));
            delayed_.pop_back();
        }
    }
    since_ = delayedSince_;
    delayedBytes_ = 0;
    wake_->notify();
}

void Buffer::holdDeadline(const std::string& device) {
    owned_.at(device).deadline = true;
}

void Buffer::finished(const std::string& device, std::size_t samples) {
    auto& state = owned_.at(device);
    if (!samples) {
        state.deadline = false;
    } else {
        state.held -= samples;
        if (!state.held) {
            held_[state.slot] = held_.back();
            held_.back()->second.slot = state.slot;
            held_.pop_back();
        }
    }
    if (state.retiring && !state.busy() && hooks_.forget) {
        retire(device, state, hooks_.forget);
    }
}

void Buffer::release() noexcept {
    while (!held_.empty()) {
        const auto& [id, state] = *held_.back();
        finished(id, state.held);
    }
    pollBytes_ -= std::exchange(heldPollBytes_, 0);
    bytes_ -= std::exchange(heldBytes_, 0);
}

} // namespace service::telemetry
