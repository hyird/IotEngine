#include "service/features/gb28181/projection/projection_queue.h"

#include <algorithm>
#include <iterator>
#include <utility>
#include <variant>

namespace service::gb28181 {

void ProjectionQueue::pushDevice(const device::Device& device, device::DeviceChange change, std::string ownerToken, std::string projectionId) {
    const auto sequence = ++sequence_;
    auto key = aggregateKey("device", device.id, ownerToken);
    if (const auto found = pending_.find(key); found != pending_.end()) {
        auto& queued = std::get<DeviceProjection>(*found->second);
        queued.device = device;
        queued.changes.add(change);
        queued.sequences.last = sequence;
        return;
    }
    events_.push_back(DeviceProjection{
        .device = device,
        .changes = device::DeviceChangeSet(change),
        .ownerToken = std::move(ownerToken),
        .projectionId = std::move(projectionId),
        .sequences = { sequence, sequence },
    });
    pending_.emplace(std::move(key), std::prev(events_.end()));
}

void ProjectionQueue::pushStream(const media::StreamStatus& stream, std::string ownerToken, std::string projectionId) {
    const auto sequence = ++sequence_;
    auto key = aggregateKey("stream", media::StreamStatus::identity(stream.app, stream.stream, stream.schema), ownerToken);
    if (const auto found = pending_.find(key); found != pending_.end()) {
        auto& queued = std::get<StreamProjection>(*found->second);
        queued.stream = stream;
        queued.sequences.last = sequence;
        return;
    }
    events_.push_back(StreamProjection{
        .stream = stream,
        .ownerToken = std::move(ownerToken),
        .projectionId = std::move(projectionId),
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

void ProjectionQueue::retry(ProjectionEvent event) {
    events_.push_front(std::move(event));
    const auto front = events_.begin();
    if (const auto* barrier = std::get_if<ProjectionBarrier>(&*front)) {
        barrierAfters_.insert(barrier->after);
    } else if (auto key = stateKey(*front)) {
        pending_.try_emplace(std::move(*key), front);
    }
}

bool ProjectionQueue::failedBetween(std::uint64_t after, std::uint64_t through) const {
    for (const auto& failure : failures_) {
        if (failure.last > after && failure.first <= through) {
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

std::string ProjectionQueue::aggregateKey(std::string_view kind, std::string_view aggregateId, std::string_view ownerToken) {
    std::string key;
    key.reserve(kind.size() + aggregateId.size() + ownerToken.size() + 2);
    key.append(kind).push_back('\n');
    key.append(aggregateId).push_back('\n');
    key.append(ownerToken);
    return key;
}

std::optional<std::string> ProjectionQueue::stateKey(const ProjectionEvent& event) {
    if (const auto* device = std::get_if<DeviceProjection>(&event)) {
        return aggregateKey("device", device->device.id, device->ownerToken);
    }
    if (const auto* stream = std::get_if<StreamProjection>(&event)) {
        return aggregateKey("stream", media::StreamStatus::identity(stream->stream.app, stream->stream.stream, stream->stream.schema), stream->ownerToken);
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
