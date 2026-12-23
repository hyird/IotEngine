#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/lane_lease.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/websocket.h>
#include <ruvia/worker_timer.h>

#include "service/features/edge/acquisition/acquisition.processor.h"
#include "service/features/edge/gateway/commit_window.h"
#include "service/features/edge/gateway/gateway.protocol.h"
#include "service/features/edge/gateway/gateway.types.h"
#include "service/infra/worker/task_group.h"

namespace service::edge::gateway {

class GatewayRuntime final {
  private:
    struct InFlight {
        std::string id;
        std::uint64_t generation{};
        ruvia::worker_timer_registration timer;

        void clear() noexcept;
    };

    struct LiveSession {
        LiveSession(ruvia::upgraded_context& connection, ruvia::websocket& peer, GatewayProtocol::Session& state, const ConnectionIdentity& owner, ruvia::task_group& tasks);

        ruvia::upgraded_context& context;
        ruvia::websocket& socket;
        GatewayProtocol::Session& session;
        const ConnectionIdentity& identity;
        ruvia::task_group& scope;
        const ruvia::stop_token connectionStop{ context.stop_token() };
        const ruvia::stop_token workerStop{ context.worker_stop_token() };
        acquisition::NodeAcquisition acquisition;
        CommitWindow commits;
        bool flushPending{};
        // Redis 队列可能有新内容。只有确认要发时不必读队列。
        bool queuesPending{};
        bool flushing{};
        std::uint64_t commandProbeNonce{};
        bool commandProbeReady{};
        std::chrono::steady_clock::time_point commandProbeConfirmedAt{};
        ruvia::worker_timer_registration commandProbeTimer;
        ruvia::worker_timer_registration renewalTimer;
        InFlight command;
        InFlight vpn;

        [[nodiscard]] bool running() const noexcept;
        void stop() noexcept;
        void abort() noexcept;
    };

    static constexpr auto kProtocolError = ruvia::websocket_close_code(1002);
    static constexpr auto kPolicyViolation = ruvia::websocket_close_code(1008);

  public:
    static ruvia::task<void> runConnection(ruvia::upgraded_context& c, ruvia::websocket& socket);

  private:
    static ruvia::task<void> sendEnrollment(ruvia::upgraded_context& c, ruvia::websocket& socket, GatewayProtocol::Session& session);

    static pb::Envelope makeEnvelope(ruvia::upgraded_context& c, GatewayProtocol::Session& session);

    static ruvia::task<void> send(ruvia::websocket& socket, const pb::Envelope& envelope);

    static ruvia::task<void> sendSessionEnvelope(LiveSession& live, pb::Envelope& envelope);

    // This worker's SessionDispatcher wakes the worker-local session when one of its
    // reliable queues changes. Redis reads are non-blocking and reuse this
    // worker's ordinary pool; no callback or socket crosses worker boundaries.
    static void requestFlush(const std::shared_ptr<LiveSession>& live);

    static void requestDrain(const std::shared_ptr<LiveSession>& live);

    static void armTimer(
        const std::shared_ptr<LiveSession>& live,
        ruvia::worker_timer_registration& timer,
        std::chrono::milliseconds delay,
        auto onExpiry
    );

    static void scheduleRenewal(const std::shared_ptr<LiveSession>& live);

    static ruvia::task<void> maintainSession(std::shared_ptr<LiveSession> live);

    static void trackInFlight(const std::shared_ptr<LiveSession>& live, InFlight& slot, const pb::Envelope& envelope);

    static void startCommandProbe(const std::shared_ptr<LiveSession>& live);

    static ruvia::task<void> flushEgress(std::shared_ptr<LiveSession> live, ruvia::lane_lease lease);

    static ruvia::task<int> drainQueue(const std::shared_ptr<LiveSession>& live, std::string_view key, int limit, InFlight* slot = nullptr);

    static ruvia::task<void> handle(const std::shared_ptr<LiveSession>& live, const pb::Envelope& input);

    static void acknowledge(LiveSession& live, const pb::Envelope& input);

    static void respond(LiveSession& live, pb::Envelope& reply);

    // 样本已提交：回收分片上传，登记回执并确认。
    static ruvia::task<void> confirm(std::shared_ptr<LiveSession> live, std::string completedUpload, pb::Envelope reply);

    static ruvia::task<void> sendFirmwareChunk(
        ruvia::upgraded_context& c,
        GatewayProtocol::Session& session,
        const pb::FirmwareChunkRequest& request
    );
};

// Firmware storage cleanup driver, one instance per Service Worker. It sleeps
// until the earliest deadline computed by GatewayProcessor (no deadline: until an
// event), then performs the cleanup only if it wins the storage claim. The
// driver, its wakeup source and the RPC handler all run on the owning Worker.
class FirmwareCleanupRuntime final {
  public:
    explicit FirmwareCleanupRuntime(std::filesystem::path directory);

    FirmwareCleanupRuntime(const FirmwareCleanupRuntime&) = delete;
    FirmwareCleanupRuntime& operator=(const FirmwareCleanupRuntime&) = delete;

    ~FirmwareCleanupRuntime();

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    // Backoff after a lost claim, an empty claimed run or a failure, before the
    // deadline is recomputed.
    static constexpr auto kRetry = std::chrono::seconds(5);

    ruvia::task<void> run(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop);

    const std::filesystem::path directory_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::edge::gateway
