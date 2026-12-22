#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/features/edge/projection/projection.types.h"
#include "service/infra/worker/wake.h"

namespace service::observability {
class RuntimeDiagnostics;
}

namespace service::edge::projection {
inline constexpr std::string_view kIngressGroup{ "iot-engine:edge-projector" };

// Lease, fencing and dead-Stream recovery of the projector Streams in Redis.
class ProjectorStreams final {
  public:
    static ruvia::task<void> withNotifications(ruvia::web_worker_context& context, std::span<const std::string> streams, ruvia::stop_token stop, std::function<ruvia::task<void>(infra::WakeLatch&)> consume);
    static ProjectorStreamOwner current(std::size_t workerIndex, std::string_view instance);
    static ruvia::task<bool> claimLease(const ruvia::redis_executor& redis, std::string_view key, std::string_view token);
    static ruvia::task<bool> renewLease(const ruvia::redis_executor& redis, std::string_view key, std::string_view token);
    static ruvia::task<bool> leaseOwned(const ruvia::redis_executor& redis, std::string_view key, std::string_view token);
    static ruvia::task<bool> releaseLease(const ruvia::redis_executor& redis, std::string_view key, std::string_view token);
    static ruvia::task<void> registerStream(const ruvia::redis_executor& redis, std::string_view streamName);
    static ruvia::task<void> cleanupRegistry(const ruvia::redis_executor& redis);
    static ruvia::task<std::vector<ProjectorStreamOwner>> discoverDeadStreams(const ruvia::redis_executor& redis, std::string_view currentStream, std::size_t workerIndex, std::string_view instance);
    static ruvia::task<bool> eraseDeadStream(const ruvia::redis_executor& redis, const ProjectorStreamOwner& deadStream);
    static ruvia::task<bool> acknowledgeFenced(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, const ProjectorStreamOwner& owner, const std::vector<service::message::StreamMessage>& messages);
    static ruvia::task<std::chrono::milliseconds> nextRecoveryDelay(const ruvia::redis_executor& redis);
};

// Lease-bound ingress and metadata events share only this Worker's projection state.
class EdgeProjector final {
  public:
    static ruvia::task<void> initialize(ruvia::web_worker_context& context);
    static void failWorker(ruvia::web_worker_context& context, observability::RuntimeDiagnostics& diagnostics);
    static ruvia::task<void> project(ruvia::web_worker_context& context, ProjectionState& state, std::string_view wire, std::string_view receivedAtText, ProjectionBatch& batch);
    static ruvia::task<void> refreshMetadata(ruvia::web_worker_context& context, ProjectionState& state, std::string_view nodeId);
};

} // namespace service::edge::projection
