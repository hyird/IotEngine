#include "service/features/gb28181/projection/projection_queue.h"

#include <algorithm>
#include <iterator>
#include <utility>
#include <variant>

namespace service::gb28181 {

std::uint64_t ProjectionQueue::Write::generation() const {
    return std::visit([](const auto& projection) {
        return projection.owner.generation;
    },
                      event);
}

bool ProjectionQueue::reserveWrite() {
    if (!full()) {
        return true;
    }
    // Even a partially accepted multi-stream action must not receive success.
    rejected_ = ++sequence_;
    return false;
}

void ProjectionQueue::append(ProjectionEvent event) {
    pending_.push_back({ std::move(event), ++sequence_ });
    tails_.insert_or_assign(pending_.back().generation(), std::prev(pending_.end()));
}

void ProjectionQueue::touch(Pending::iterator position) {
    position->sequence = ++sequence_;
    // Keep the entries touched by this action contiguous, even when a
    // previously queued snapshot was updated rather than appended.
    pending_.splice(pending_.end(), pending_, position);
}

bool ProjectionQueue::pushDevice(const device::Device& device, device::DeviceChange change, Owner owner) {
    const bool catalog = change == device::DeviceChange::Catalog;
    if (const auto it = tails_.find(owner.generation); it != tails_.end()) {
        if (auto* queued = std::get_if<DeviceProjection>(&it->second->event); queued && queued->device.id == device.id) {
            if (catalog) {
                queued->device = device;
                queued->catalog = true;
            } else {
                queued->device.lastSeen = device.lastSeen;
                queued->device.online = device.online;
            }
            touch(it->second);
            return true;
        }
    }
    if (!reserveWrite()) {
        return false;
    }
    // A Keepalive needs only status, not another copy of the entire catalog.
    if (catalog) {
        append(DeviceProjection{ device, true, owner });
    } else {
        append(DeviceProjection{ { .id = device.id, .name = device.name, .manufacturer = device.manufacturer, .remoteAddress = device.remoteAddress, .registrationSource = device.registrationSource, .online = device.online, .lastSeen = device.lastSeen }, false, owner });
    }
    return true;
}

bool ProjectionQueue::pushStream(const media::StreamStatus& stream, Owner owner) {
    if (const auto it = tails_.find(owner.generation); it != tails_.end()) {
        if (auto* queued = std::get_if<StreamProjection>(&it->second->event); queued && queued->stream.stream == stream.stream &&
            queued->stream.app == stream.app && queued->stream.schema == stream.schema) {
            queued->stream = stream;
            touch(it->second);
            return true;
        }
    }
    if (!reserveWrite()) {
        return false;
    }
    append(StreamProjection{ stream, owner });
    return true;
}

bool ProjectionQueue::pushRename(RenameProjection rename) {
    if (!reserveWrite()) {
        return false;
    }
    append(std::move(rename));
    return true;
}

void ProjectionQueue::pushBarrier(ProjectionCompletion completion, std::uint64_t after) {
    if (barriersFull() || rejected_ > after || pending_.empty() || pending_.back().sequence <= after) {
        completion(false);
        return;
    }
    auto barrier = std::make_shared<Barrier>(std::move(completion));
    for (auto it = pending_.rbegin(); it != pending_.rend() && it->sequence > after; ++it) {
        it->barriers.push_back(barrier);
        ++barrier->remaining;
    }
    ++barriers_;
}

std::optional<ProjectionQueue::Write> ProjectionQueue::takeReady() {
    if (active_.size() == concurrency_) {
        return std::nullopt;
    }
    const auto it = std::ranges::find_if(pending_, [this](const Write& write) {
        return !active_.contains(write.generation());
    });
    if (it == pending_.end()) {
        return std::nullopt;
    }
    const auto generation = it->generation();
    active_.insert(generation);
    if (const auto tail = tails_.find(generation); tail->second == it) {
        tails_.erase(tail);
    }
    Write result = std::move(*it);
    pending_.erase(it);
    return result;
}

void ProjectionQueue::settle(Write& write, bool persisted) {
    for (auto& barrier : write.barriers) {
        barrier->success &= persisted;
        if (--barrier->remaining == 0) {
            --barriers_;
            barrier->complete(barrier->success);
        }
    }
}

void ProjectionQueue::finish(Write& write, bool persisted) {
    active_.erase(write.generation());
    settle(write, persisted);
}

void ProjectionQueue::clear() {
    tails_.clear();
    Pending cancelled;
    cancelled.swap(pending_);
    for (auto& write : cancelled) {
        settle(write, false);
    }
}

} // namespace service::gb28181
