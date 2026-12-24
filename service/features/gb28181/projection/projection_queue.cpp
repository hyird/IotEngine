#include "service/features/gb28181/projection/projection_queue.h"

#include <algorithm>
#include <iterator>
#include <utility>
#include <variant>

namespace service::gb28181 {

void ProjectionSequenceRange::append(std::uint64_t sequence) {
    if (sequence > last + 1) {
        gaps.push_back({ last + 1, sequence - 1 });
    }
    last = sequence;
}

bool ProjectionSequenceRange::overlaps(std::uint64_t after, std::uint64_t through) const {
    if (through <= after || through < first || after >= last) {
        return false;
    }
    // A nonempty overlapping window misses the entire projection only if
    // one gap contains it. Gaps are ordered, disjoint and never touch.
    const auto gap = std::ranges::lower_bound(gaps, after + 1, {}, &Gap::last);
    return gap == gaps.end() || gap->first > after + 1 || gap->last < through;
}

void ProjectionQueue::pushDevice(const device::Device& device, device::DeviceChange change, Owner owner) {
    const auto sequence = ++sequence_;
    auto key = aggregateKey("device", device.id, owner);
    if (const auto found = pending_.find(key); found != pending_.end()) {
        auto& queued = std::get<DeviceProjection>(*found->second);
        queued.device = device;
        queued.changes.add(change);
        queued.sequences.append(sequence);
        return;
    }
    events_.push_back(DeviceProjection{
        .device = device,
        .changes = device::DeviceChangeSet(change),
        .owner = owner,
        .sequences = { sequence, sequence },
    });
    pending_.emplace(std::move(key), std::prev(events_.end()));
}

void ProjectionQueue::pushStream(const media::StreamStatus& stream, Owner owner) {
    const auto sequence = ++sequence_;
    auto key = aggregateKey("stream", media::StreamStatus::identity(stream.app, stream.stream, stream.schema), owner);
    if (const auto found = pending_.find(key); found != pending_.end()) {
        auto& queued = std::get<StreamProjection>(*found->second);
        queued.stream = stream;
        queued.sequences.append(sequence);
        return;
    }
    events_.push_back(StreamProjection{
        .stream = stream,
        .owner = owner,
        .sequences = { sequence, sequence },
    });
    pending_.emplace(std::move(key), std::prev(events_.end()));
}

void ProjectionQueue::pushBarrier(ProjectionCompletion completion, std::uint64_t after) {
    events_.push_back(ProjectionBarrier{ std::move(completion), after, sequence_ });
    barrierAfters_.insert(after);
}

ProjectionEvent ProjectionQueue::pop() {
    auto event = std::move(events_.front());
    unindex(event, events_.begin());
    events_.pop_front();
    return event;
}

bool ProjectionQueue::failedBetween(std::uint64_t after, std::uint64_t through) const {
    for (const auto& failure : failures_) {
        if (failure.overlaps(after, through)) {
            return true;
        }
    }
    return false;
}

void ProjectionQueue::pruneFailures(std::uint64_t oldestNeeded) {
    if (!barrierAfters_.empty()) {
        oldestNeeded = std::min(oldestNeeded, *barrierAfters_.begin());
    }
    std::erase_if(failures_, [oldestNeeded](const ProjectionSequenceRange& failure) {
        return failure.last <= oldestNeeded;
    });
}

std::vector<ProjectionBarrier> ProjectionQueue::clear() {
    std::vector<ProjectionBarrier> barriers;
    for (auto& event : events_) {
        if (auto* barrier = std::get_if<ProjectionBarrier>(&event)) {
            barriers.push_back(std::move(*barrier));
        }
    }
    events_.clear();
    pending_.clear();
    barrierAfters_.clear();
    failures_.clear();
    return barriers;
}

std::string ProjectionQueue::aggregateKey(std::string_view kind, std::string_view aggregateId, Owner owner) {
    return std::string(kind) + ':' + std::to_string(owner.collector) + ':' + std::to_string(owner.generation) + ':' + std::string(aggregateId);
}

std::optional<std::string> ProjectionQueue::stateKey(const ProjectionEvent& event) {
    if (const auto* device = std::get_if<DeviceProjection>(&event)) {
        return aggregateKey("device", device->device.id, device->owner);
    }
    if (const auto* stream = std::get_if<StreamProjection>(&event)) {
        return aggregateKey("stream", media::StreamStatus::identity(stream->stream.app, stream->stream.stream, stream->stream.schema), stream->owner);
    }
    return std::nullopt;
}

void ProjectionQueue::unindex(const ProjectionEvent& event, EventList::iterator position) {
    if (const auto* barrier = std::get_if<ProjectionBarrier>(&event)) {
        if (const auto found = barrierAfters_.find(barrier->after); found != barrierAfters_.end()) {
            barrierAfters_.erase(found);
        }
        return;
    }
    if (const auto key = stateKey(event)) {
        if (const auto found = pending_.find(*key); found != pending_.end() && found->second == position) {
            pending_.erase(found);
        }
    }
}

} // namespace service::gb28181
