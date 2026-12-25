#pragma once

#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "service/features/gb28181/gb28181.types.h"

namespace service::gb28181 {

// Worker-local. Only the tail of a registration can coalesce, so neither a
// rename nor another stream's write can be crossed. Receipts belong to the
// actual writes touched by one synchronous SIP/HTTP action, not a FIFO fence.
class ProjectionQueue final {
    struct Barrier {
        ProjectionCompletion complete;
        std::size_t remaining{};
        bool success{ true };
    };

  public:
    struct Write {
        ProjectionEvent event;
        std::uint64_t sequence;
        std::vector<std::shared_ptr<Barrier>> barriers{};

        [[nodiscard]] std::uint64_t generation() const;
    };

    ProjectionQueue(std::size_t barrierCapacity, std::size_t concurrency)
        : barrierCapacity_(barrierCapacity), concurrency_(concurrency) {}

    [[nodiscard]] bool empty() const noexcept { return pending_.empty() && active_.empty(); }

    [[nodiscard]] std::size_t size() const noexcept { return pending_.size() + active_.size(); }

    [[nodiscard]] bool busy(std::uint64_t generation) const { return active_.contains(generation) || tails_.contains(generation); }

    [[nodiscard]] std::uint64_t sequence() const noexcept { return sequence_; }

    [[nodiscard]] bool barriersFull() const noexcept { return barriers_ >= barrierCapacity_; }

    [[nodiscard]] bool full() const noexcept { return size() >= 2 * barrierCapacity_; }

    bool pushDevice(const device::Device& device, device::DeviceChange change, Owner owner);
    bool pushStream(const media::StreamStatus& stream, Owner owner);
    bool pushRename(RenameProjection rename);
    // Arm before yielding the Worker. A rejected receipt completes negatively.
    void pushBarrier(ProjectionCompletion completion, std::uint64_t after);

    [[nodiscard]] std::optional<Write> takeReady();
    void finish(Write& write, bool persisted);
    void clear();

  private:
    using Pending = std::list<Write>;
    [[nodiscard]] bool reserveWrite();
    void append(ProjectionEvent event);
    void touch(Pending::iterator position);
    void settle(Write& write, bool persisted);

    const std::size_t barrierCapacity_;
    const std::size_t concurrency_;
    std::size_t barriers_{};
    std::uint64_t sequence_{};
    std::uint64_t rejected_{};
    Pending pending_;
    // Session generations are unique across all devices on this SIP Worker.
    std::unordered_map<std::uint64_t, Pending::iterator> tails_;
    std::unordered_set<std::uint64_t> active_;
};

} // namespace service::gb28181
