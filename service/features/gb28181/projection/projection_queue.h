#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <list>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "service/features/gb28181/gb28181.types.h"

namespace service::gb28181 {

// Ordered projection queue of one Collector actor.
//
// State projections are coalesced per aggregate and registration: a later
// snapshot replaces the queued one in place and retains its exact sequence
// coverage. The number of queued state projections is
// therefore bounded by the aggregates this actor owns.  Barriers are bounded by
// `barrierCapacity`; a rejected barrier is reported to the caller, which fails
// the waiting SIP transaction or control command instead of queueing it.
// A failed write affects only barriers containing a sequence it carried.
class ProjectionQueue final {
  public:
    explicit ProjectionQueue(std::size_t barrierCapacity) : barrierCapacity_(barrierCapacity) {}

    [[nodiscard]] bool empty() const noexcept { return events_.empty(); }

    [[nodiscard]] std::size_t size() const noexcept { return events_.size(); }

    [[nodiscard]] std::uint64_t sequence() const noexcept { return sequence_; }

    void pushDevice(const device::Device& device, device::DeviceChange change, Owner owner);

    void pushStream(const media::StreamStatus& stream, Owner owner);

    [[nodiscard]] bool barriersFull() const noexcept { return barrierAfters_.size() >= barrierCapacity_; }

    // The caller checks barriersFull() first and fails a rejected barrier.
    void pushBarrier(ProjectionCompletion completion, std::uint64_t after);

    [[nodiscard]] ProjectionEvent pop();

    void recordFailure(ProjectionSequenceRange range) { failures_.push_back(std::move(range)); }

    [[nodiscard]] bool failedBetween(std::uint64_t after, std::uint64_t through) const;

    // Drops failures that no queued or future barrier can observe.
    void pruneFailures(std::uint64_t oldestNeeded);

    // Removes every queued event; the caller completes the returned barriers.
    [[nodiscard]] std::vector<ProjectionBarrier> clear();

  private:
    using EventList = std::list<ProjectionEvent>;

    static std::string aggregateKey(std::string_view kind, std::string_view aggregateId, Owner owner);

    static std::optional<std::string> stateKey(const ProjectionEvent& event);

    void unindex(const ProjectionEvent& event, EventList::iterator position);

    std::size_t barrierCapacity_;
    std::uint64_t sequence_{ 0 };
    EventList events_;
    std::unordered_map<std::string, EventList::iterator> pending_;
    std::multiset<std::uint64_t> barrierAfters_;
    std::deque<ProjectionSequenceRange> failures_;
};

} // namespace service::gb28181
