#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task_scope.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/features/edge/gateway/gateway.protocol.h"
#include "service/features/edge/gateway/gateway.service.h"
#include "service/features/edge/gateway/gateway.transport.h"
#include "service/features/edge/gateway/gateway.types.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"
#include "service/utils/worker_task.h"

namespace service::edge::gateway {

class GatewayRuntime final {
  private:
    struct LiveSession {
        ruvia::upgraded_context* context{};
        ruvia::websocket* socket{};
        GatewayProtocol::Session* session{};
        ruvia::task_scope* scope{};
        bool active{ true };
        bool flushPending{};
        bool flushing{};
        std::uint64_t commandProbeNonce{};
        bool commandProbeReady{};
        std::chrono::steady_clock::time_point commandProbeConfirmedAt{};
        std::shared_ptr<ruvia::stop_source> commandProbeStop;
        std::string inFlightCommandId;
        std::shared_ptr<ruvia::stop_source> inFlightCommandStop;
    };

    static constexpr auto kProtocolError = ruvia::websocket_close_code(1002);
    static constexpr auto kPolicyViolation = ruvia::websocket_close_code(1008);

  public:
    static ruvia::task<void> runConnection(ruvia::upgraded_context& c, ruvia::websocket& socket);

  private:
    static ruvia::task<void> sendEnrollment(ruvia::upgraded_context& c, ruvia::websocket& socket, GatewayProtocol::Session& session) {
        auto reply = makeEnvelope(c, session);
        GatewayProtocol::enrollmentPending(reply);
        co_await send(socket, reply);
    }

    static pb::Envelope makeEnvelope(ruvia::upgraded_context& c, GatewayProtocol::Session& session);

    static ruvia::task<void> send(ruvia::websocket& socket, const pb::Envelope& envelope) {
        return socket.binary(GatewayProtocol::serialize(envelope));
    }

    static ruvia::task<void> sendSessionEnvelope(
        ruvia::upgraded_context& c,
        ruvia::websocket& socket,
        pb::Envelope& envelope
    );

    // This worker's SessionDispatcher wakes the worker-local session when one of its
    // reliable queues changes. Redis reads are non-blocking and reuse this
    // worker's ordinary pool; no callback or socket crosses worker boundaries.
    static void requestFlush(const std::shared_ptr<LiveSession>& live);

    static ruvia::task<void> maintainSession(std::shared_ptr<LiveSession> live);

    static void clearInFlightCommand(const std::shared_ptr<LiveSession>& live);

    static ruvia::task<void> expireInFlightCommand(
        std::shared_ptr<LiveSession> live,
        std::string commandId,
        std::chrono::milliseconds timeout,
        std::shared_ptr<ruvia::stop_source> stop
    );

    static void trackInFlightCommand(const std::shared_ptr<LiveSession>& live, const pb::CommandRequest& command);

    static ruvia::task<int> drainCommandQueue(const std::shared_ptr<LiveSession>& live, std::string_view key);

    static ruvia::task<void> expireCommandProbe(
        std::shared_ptr<LiveSession> live,
        std::uint64_t nonce,
        std::shared_ptr<ruvia::stop_source> stop
    );

    static void startCommandProbe(const std::shared_ptr<LiveSession>& live);

    static ruvia::task<void> flushEgress(std::shared_ptr<LiveSession> live);

    static ruvia::task<void> deliverQueuedItem(
        ruvia::upgraded_context& c,
        ruvia::websocket& socket,
        GatewayProtocol::Session& session,
        std::string_view key,
        gateway::QueuedEnvelope& item
    );

    static ruvia::task<int> drainQueue(LiveSession& live, std::string_view key, int limit);

    static gateway::ConnectionIdentity connectionIdentity(const GatewayProtocol::Session& session) {
        return { session.nodeId, session.epoch, session.workerIndex };
    }

    static ruvia::task<void> handle(ruvia::upgraded_context& c, GatewayProtocol::Session& session, const pb::Envelope& input);

    static ruvia::task<void> sendFirmwareChunk(
        ruvia::upgraded_context& c,
        GatewayProtocol::Session& session,
        const pb::FirmwareChunkRequest& request
    );
};

// Firmware storage cleanup driver, one instance per Service Worker. It sleeps
// until the earliest deadline computed by GatewayService (no deadline: until an
// event), then performs the cleanup only if it wins the storage claim. The
// driver, its wakeup source and the RPC handler all run on the owning Worker.
class FirmwareCleanupRuntime final {
  public:
    explicit FirmwareCleanupRuntime(std::filesystem::path directory)
        : directory_(std::filesystem::absolute(std::move(directory)).lexically_normal()) {}

    FirmwareCleanupRuntime(const FirmwareCleanupRuntime&) = delete;
    FirmwareCleanupRuntime& operator=(const FirmwareCleanupRuntime&) = delete;

    ~FirmwareCleanupRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop();

  private:
    // Backoff after a lost claim, an empty claimed run or a failure, before the
    // deadline is recomputed.
    static constexpr auto kRetry = std::chrono::seconds(5);

    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop);

    const std::filesystem::path directory_;
    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
    std::unique_ptr<ruvia::stop_source> wake_;
};

} // namespace service::edge::gateway
