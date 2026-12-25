#pragma once

#include <chrono>
#include <cstdint>
#include <deque>
#include <exception>
#include <memory>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/lane_lease.h>
#include <ruvia/pool_lease.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/websocket.h>
#include <ruvia/worker_timer.h>

#include "service/features/edge/acquisition/acquisition.processor.h"
#include "service/features/edge/gateway/commit_window.h"
#include "service/features/edge/gateway/gateway.protocol.h"
#include "service/features/edge/gateway/gateway.types.h"
#include "service/features/edge/session/session.processor.h"

namespace service::edge::gateway {

class GatewayRuntime final {
  private:
    struct InFlight {
        std::string id;
        std::uint64_t version{};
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
        const EgressQueues queues;
        QueueSet queuesPending;
        QueueSet draining;
        ruvia::pool_lease_scheduler writer;
        bool flushing{};
        // 只预读有限数量的已验界帧，保留业务顺序，探活 Pong 不依赖数据库投影。
        static constexpr std::size_t kReadAhead = 32;
        std::deque<pb::Envelope> inbound;
        // 定向失效和配置超时与入站投影共用一份解码配置，不能并发替换。
        infra::WakeLatch projectionFinished;
        bool projecting{};
        bool configurationChanged{};
        bool configurationPending{};
        std::uint64_t expiredDelivery{};
        std::uint64_t sendingRevision{};
        InFlight configuration;
        bool vpnExpired{};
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

  public:
    static ruvia::task<void> runConnection(ruvia::upgraded_context& c, ruvia::websocket& socket);

  private:
    static ruvia::task<bool> waitForEnrollmentChange(ruvia::upgraded_context& c, ruvia::websocket& socket, GatewayProtocol::Session& session, ruvia::stop_token changed);

    static pb::Envelope makeEnvelope(ruvia::upgraded_context& c, GatewayProtocol::Session& session);

    static ruvia::task<void> send(ruvia::websocket& socket, const pb::Envelope& envelope);

    static ruvia::task<void> sendSessionEnvelope(LiveSession& live, pb::Envelope& envelope);

    // This worker's SessionDispatcher wakes the worker-local session when one of its
    // reliable queues changes. Redis reads are non-blocking and reuse this
    // worker's ordinary pool; no callback or socket crosses worker boundaries.
    static void requestFlush(const std::shared_ptr<LiveSession>& live);

    static void requestDrain(const std::shared_ptr<LiveSession>& live, Queue queue);

    static void requestConfigurationCheck(const std::shared_ptr<LiveSession>& live);
    static void requestProjection(const std::shared_ptr<LiveSession>& live);
    static ruvia::task<void> project(std::shared_ptr<LiveSession> live);
    static bool admitConfiguration(LiveSession& live, const pb::Envelope& input);
    static void observeConfiguration(const std::shared_ptr<LiveSession>& live, const pb::Envelope& input);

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
    static ruvia::task<void> drain(std::shared_ptr<LiveSession> live, Queue queue);
    static ruvia::task<void> failSession(LiveSession& live, std::exception_ptr failure);

    static ruvia::task<void> flushReplies(LiveSession& live);
    static ruvia::task<void> drainCommands(const std::shared_ptr<LiveSession>& live);
    static ruvia::task<void> drainVpn(const std::shared_ptr<LiveSession>& live);
    static ruvia::task<void> drainQueue(const std::shared_ptr<LiveSession>& live, Queue queue, std::string_view key, InFlight* slot = nullptr);

    static ruvia::task<void> handle(const std::shared_ptr<LiveSession>& live, const pb::Envelope& input);

    static void acknowledge(LiveSession& live, const pb::Envelope& input);

    static void respond(LiveSession& live, pb::Envelope& reply);

    // 样本已提交：回收分片上传，登记回执并确认。
    static ruvia::task<void> confirm(std::shared_ptr<LiveSession> live, std::string completedUpload, pb::Envelope reply);

    static ruvia::task<void> sendFirmwareChunk(LiveSession& live, const pb::FirmwareChunkRequest& request);
};

} // namespace service::edge::gateway
