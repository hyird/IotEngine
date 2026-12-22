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
#include <vector>

#include "service/features/gb28181/gb28181.types.h"

namespace service::gb28181 {

// Ordered projection queue of one Collector actor.
//
// State projections are coalesced per aggregate and owner token: a later
// snapshot replaces the queued one in place, keeps its projection id and
// widens its sequence range.  The number of queued state projections is
// therefore bounded by the aggregates this actor owns.  Barriers are bounded by
// `barrierCapacity`; a rejected barrier is reported to the caller, which fails
// the waiting SIP transaction or control command instead of queueing it.
// A failed coalesced projection fails every barrier that overlaps its range.
class ProjectionQueue final {
  public:
    explicit ProjectionQueue(std::size_t barrierCapacity) : barrierCapacity_(barrierCapacity) {}

    [[nodiscard]] bool empty() const noexcept { return events_.empty(); }

    [[nodiscard]] std::size_t size() const noexcept { return events_.size(); }

    [[nodiscard]] std::uint64_t sequence() const noexcept { return sequence_; }

    void pushDevice(const device::Device& device, device::DeviceChange change, std::string ownerToken, std::string projectionId);

    void pushStream(const media::StreamStatus& stream, std::string ownerToken, std::string projectionId);

    [[nodiscard]] bool barriersFull() const noexcept { return barrierAfters_.size() >= barrierCapacity_; }

    // The caller checks barriersFull() first and fails a rejected barrier.
    void pushBarrier(ProjectionCompletion completion, std::uint64_t after);

    [[nodiscard]] ProjectionEvent pop();

    // Puts an event that could not be processed back at the front.  A newer
    // queued snapshot of the same aggregate keeps receiving later changes.
    void retry(ProjectionEvent event);

    void recordFailure(ProjectionSequenceRange range) { failures_.push_back(range); }

    [[nodiscard]] bool failedBetween(std::uint64_t after, std::uint64_t through) const;

    // Drops failures that no queued or future barrier can observe.
    void pruneFailures(std::uint64_t oldestNeeded);

    // Removes every queued event; the caller completes the returned barriers.
    [[nodiscard]] std::vector<ProjectionBarrier> clear();

  private:
    using EventList = std::list<ProjectionEvent>;

    static std::string aggregateKey(std::string_view kind, std::string_view aggregateId, std::string_view ownerToken);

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
