#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/edge/edge.message.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/worker/identity.h"
#include "service/features/edge/projection/projection.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::edge::projection {

// Consumes this Worker's projector Stream (and recovers Streams of expired
// owners) under a fenced lease. One instance per Service Worker; its state is
// Worker-local and never shared.
class ProjectionRuntime final {
  public:
    explicit ProjectionRuntime(observability::RuntimeDiagnostics& diagnostics);

    ProjectionRuntime(const ProjectionRuntime&) = delete;
    ProjectionRuntime& operator=(const ProjectionRuntime&) = delete;

    ~ProjectionRuntime();

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept;

  private:
    static constexpr std::size_t kBatchSize = 512;
    static constexpr auto kLeaseRenewInterval = std::chrono::seconds(5);
    static constexpr auto kRetryDelay = std::chrono::milliseconds(250);

    // Streams read by this Worker: its own plus recovered Streams of expired owners.
    struct ReadSet final {
        ProjectorStreamOwner current;
        std::vector<std::string> streams;
        std::map<std::string, ProjectorStreamOwner, std::less<>> dead;
        bool recovering{ true };
        std::size_t revision = 0;
        std::chrono::steady_clock::time_point nextDiscovery{};

        void add(ProjectorStreamOwner owner);

        std::map<std::string, ProjectorStreamOwner, std::less<>>::iterator
        drop(std::map<std::string, ProjectorStreamOwner, std::less<>>::iterator entry);
    };

    struct DerivedExpiry final {
        std::string nodeId;
        std::uint64_t generation = 0;
        std::shared_ptr<ruvia::stop_source> stop;
    };

    bool canProject() const noexcept;

    ruvia::task<void> pause(ruvia::web_worker_context& context);

    ruvia::task<void> run(ruvia::web_worker_context& context, service::infra::StartupSignal& ready);

    // Takes this Worker's lease, starts its renewal, adopts dead Streams and
    // hydrates the Worker-local catalog before the first read.
    ruvia::task<void> acquire(ruvia::web_worker_context& context, ReadSet& reads);

    // A dead owner is recovered only after its lease expired; the recovery lease
    // is held before its consumer group is created or its first entry is read.
    ruvia::task<void> adoptDeadStreams(const ruvia::redis_executor& redis, ReadSet& reads);

    ruvia::task<void> consume(ruvia::web_worker_context& context, ReadSet& reads, service::infra::WakeLatch& notifications, std::size_t revision);

    // Reads the next batches; std::nullopt means the read failed and was retried later.
    ruvia::task<std::optional<std::vector<service::infra::redis::StreamBatch>>>
    read(ruvia::web_worker_context& context, ReadSet& reads, const std::string& consumer, service::infra::WakeLatch& notifications);

    // Releases recovered Streams that are fully drained. Returns false after a failure.
    ruvia::task<bool> eraseDrainedStreams(ruvia::web_worker_context& context, ReadSet& reads);

    // A lost recovery lease removes its Stream from the read set before any
    // further entry of that Stream can be acknowledged.
    void dropLostRecoveryStreams(ReadSet& reads);

    // Projects and acknowledges one Stream batch under its lease. Returns false
    // when the lease is gone and the remaining batches must not be processed.
    ruvia::task<bool> projectBatch(ruvia::web_worker_context& context, ReadSet& reads, const service::infra::redis::StreamBatch& batch);

    void lostLease(ruvia::web_worker_context& context, ReadSet& reads, const ProjectorStreamOwner& owner);

    // Stops the heartbeat and releases every lease this Worker still holds.
    ruvia::task<void> release(ruvia::web_worker_context& context, const ReadSet& reads);

    void markLeaseLost(ruvia::web_worker_context& context) noexcept;

    std::vector<std::pair<std::string, std::string>> recoveryLeaseSnapshot() const;

    ruvia::task<void> maintainLeases(ruvia::web_worker_context& context, ProjectorStreamOwner current, ruvia::stop_token scopeStop);

    void cancelDerivedExpiries(std::string_view nodeId);

    void scheduleDerivedExpiry(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage parsed, service::configuration::DerivedConfiguration config, std::optional<std::int64_t> deadline);

    void scheduleDerivedExpiryAfter(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage parsed, service::configuration::DerivedConfiguration config, std::chrono::milliseconds delay);

    ruvia::task<void> expireDerived(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage parsed, service::configuration::DerivedConfiguration config, std::chrono::milliseconds delay, std::uint64_t generation, std::shared_ptr<ruvia::stop_source> stop);

    observability::RuntimeDiagnostics& diagnostics_;
    ProjectionState state_;
    std::map<std::string, DerivedExpiry> derivedExpiry_;
    std::uint64_t derivedGeneration_ = 0;
    std::string instance_;
    infra::WorkerTaskGroup<> tasks_;
    ruvia::stop_token stop_;
    std::unique_ptr<ruvia::task_group> leaseScope_;
    std::size_t workerIndex_ = 0;
    bool leaseLost_ = false;
    bool leaseAcquired_{ false };
    bool heartbeatStarted_{ false };
    std::map<std::string, std::string, std::less<>> recoveryLeases_;
    std::set<std::string, std::less<>> lostRecoveryLeases_;
};

} // namespace service::edge::projection
