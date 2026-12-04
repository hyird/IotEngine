#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <memory>
#include <optional>
#include <stdexcept>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <string>
#include <string_view>
#include <ruvia/task_scope.h>
#include <utility>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/message.h"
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
        ruvia::context* context{};
        transport::Connection* socket{};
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
    static ruvia::task<void> runConnection(ruvia::context& c, transport::Connection& socket) {
        const auto workerIndex = c.worker_state<std::optional<service::common::WorkerIdentity>>().value().index;
        auto first = co_await socket.read();
        if (!first || !first->binary()) {
            co_await socket.close(kProtocolError, "binary hello required");
            co_return;
        }
        pb::Envelope input;
        if (!GatewayProtocol::decodeHello(first->payload(), input)) {
            co_await socket.close(kProtocolError, "invalid hello");
            co_return;
        }
        const auto enrollment = co_await gateway::GatewayService::acceptHello(
            c,
            workerIndex,
            first->payload(),
            input.hello().imei()
        );
        if (!enrollment) {
            co_await socket.close(kPolicyViolation, "worker lease unavailable");
            co_return;
        }
        const std::string imei(input.hello().imei());
        std::string nodeId = enrollment->nodeId;
        bool approved = enrollment->approved;
        auto session = GatewayProtocol::makeSession(
            nodeId,
            input.platform_id(),
            workerIndex,
            GatewayService::newSessionEpoch()
        );
        if (!approved) {
            co_await sendEnrollment(c, socket, session);

            session.inboundSequence = input.sequence();
            while (auto message = co_await socket.read()) {
                if (!message->binary() ||
                    !GatewayProtocol::decodePendingHeartbeat(message->payload(), input, session)) {
                    co_await socket.close(kProtocolError, "invalid pending heartbeat");
                    co_return;
                }
                session.inboundSequence = input.sequence();

                const auto refreshed = co_await gateway::GatewayService::loadEnrollment(c, imei, nodeId);
                nodeId = refreshed.nodeId;
                approved = refreshed.approved;
                if (approved) {
                    break;
                }

                auto heartbeat = makeEnvelope(c, session);
                auto* heartbeatAck = heartbeat.mutable_heartbeat_ack();
                heartbeatAck->set_platform_time_ms(service::message::utcNowMilliseconds());
                if (input.heartbeat().has_nonce()) {
                    heartbeatAck->set_nonce(input.heartbeat().nonce());
                }
                bool sampleAvailable = false;
                try {
                    heartbeatAck->set_database_time_ms(
                        co_await gateway::GatewayService::databaseTimeMilliseconds(c)
                    );
                    sampleAvailable = true;
                } catch (const std::exception& error) {
                    LOG_ERROR << "pending edge heartbeat database time sample failed: " << error.what();
                }
                if (!sampleAvailable) {
                    co_await socket.close(ruvia::websocket_close_status::internal_error, "database time sample unavailable");
                    co_return;
                }
                co_await send(socket, heartbeat);
            }
            if (!approved) {
                co_return;
            }
            session = GatewayProtocol::approveSession(
                session,
                nodeId,
                GatewayService::newSessionEpoch()
            );
        }

        const auto identity = connectionIdentity(session);
        const auto opened = co_await gateway::GatewayService::openSession(c, identity);
        if (opened != gateway::IngressStatus::Accepted) {
            co_await socket.close(
                kPolicyViolation,
                opened == gateway::IngressStatus::SessionReplaced
                    ? "session replaced"
                    : "worker lease lost"
            );
            co_return;
        }
        auto ack = makeEnvelope(c, session);
        GatewayProtocol::helloAcknowledgement(session, input, ack, service::message::utcNowMilliseconds());
        auto* helloAck = ack.mutable_hello_ack();
        bool sampleAvailable = false;
        try {
            helloAck->set_database_time_ms(
                co_await gateway::GatewayService::databaseTimeMilliseconds(c)
            );
            sampleAvailable = true;
        } catch (const std::exception& error) {
            LOG_ERROR << "edge hello database time sample failed: " << error.what();
        }
        if (!sampleAvailable) {
            co_await gateway::GatewayService::closeSession(c, identity);
            co_await socket.close(ruvia::websocket_close_status::internal_error, "database time sample unavailable");
            co_return;
        }
        co_await send(socket, ack);
        std::exception_ptr sessionFailure;
        std::optional<std::pair<ruvia::websocket_close_code, std::string_view>> closeFrame;
        // Egress must not wait for the node to speak first. This worker's own
        // dispatcher wakes only sessions accepted by this worker.
        ruvia::task_scope egressScope(c.worker());
        auto live = std::make_shared<LiveSession>(LiveSession{
            .context = &c,
            .socket = &socket,
            .session = &session,
            .scope = &egressScope,
        });
        try {
            std::weak_ptr<LiveSession> weak = live;
            gateway::GatewayService::ConnectionRegistration registration(
                c,
                identity,
                [weak] {
                    if (const auto current = weak.lock()) {
                        requestFlush(current);
                    }
                },
                [weak](std::string_view) {
                    if (const auto current = weak.lock()) {
                        if (!current->active) {
                            return;
                        }
                        current->active = false;
                        current->scope->request_stop();
                        // The business registration invokes this callback only
                        // on the same Service Worker that accepted the socket.
                        current->socket->abort();
                    }
                }
            );
            egressScope.spawn(maintainSession(live));
            // Reliable per-node queues may already contain work from while the
            // node was offline; connection establishment is itself a wakeup.
            requestFlush(live);
            while (auto message = co_await socket.read()) {
                if (!message->binary() || !GatewayProtocol::decodeInbound(message->payload(), input, session)) {
                    closeFrame.emplace(kProtocolError, "invalid envelope");
                    break;
                }
                const auto telemetry = GatewayProtocol::telemetryDecision(session, input, service::message::utcNowMilliseconds());
                const auto accepted = co_await gateway::GatewayService::acceptIngress(
                    c,
                    identity,
                    input,
                    message->payload(),
                    telemetry.publish
                );
                if (accepted != gateway::IngressStatus::Accepted) {
                    closeFrame.emplace(
                        kPolicyViolation,
                        accepted == gateway::IngressStatus::SessionReplaced
                            ? "session replaced"
                            : "worker lease lost"
                    );
                    break;
                }
                session.inboundSequence = input.sequence();
                if (live->active && input.has_pong() && live->commandProbeNonce != 0 &&
                    input.pong().nonce() == live->commandProbeNonce) {
                    live->commandProbeNonce = 0;
                    live->commandProbeReady = true;
                    live->commandProbeConfirmedAt = std::chrono::steady_clock::now();
                    if (live->commandProbeStop) {
                        live->commandProbeStop->request_stop();
                        live->commandProbeStop.reset();
                    }
                }
                if (live->active && GatewayProtocol::completesInFlightCommand(input, live->inFlightCommandId)) {
                    clearInFlightCommand(live);
                }
                if (telemetry.acknowledge) {
                    co_await handle(c, session, input);
                }
                requestFlush(live);
            }
        } catch (...) {
            sessionFailure = std::current_exception();
        }
        live->active = false;
        egressScope.request_stop();
        try {
            co_await egressScope.join();
        } catch (...) {
            if (!sessionFailure) {
                sessionFailure = std::current_exception();
            }
        }
        // Ruvia shares the application write lane between Binary and Close.
        // A rejection stops egress first, then waits for its in-flight write.
        if (closeFrame && !sessionFailure) {
            try {
                co_await socket.close(closeFrame->first, closeFrame->second);
            } catch (...) {
                sessionFailure = std::current_exception();
            }
        }
        try {
            co_await gateway::GatewayService::closeSession(c, identity);
        } catch (...) {
            if (!sessionFailure) {
                sessionFailure = std::current_exception();
            }
        }
        if (sessionFailure) {
            std::rethrow_exception(sessionFailure);
        }
    }

  private:
    static ruvia::task<void> sendEnrollment(ruvia::context& c, transport::Connection& socket, GatewayProtocol::Session& session) {
        auto reply = makeEnvelope(c, session);
        GatewayProtocol::enrollmentPending(reply);
        co_await send(socket, reply);
    }

    static pb::Envelope makeEnvelope(ruvia::context& c, GatewayProtocol::Session& session) {
        pb::Envelope result;
        GatewayProtocol::stampEnvelope(
            session,
            result,
            service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()),
            service::message::utcNowMilliseconds()
        );
        return result;
    }

    static ruvia::task<void> send(transport::Connection& socket, const pb::Envelope& envelope) {
        const auto wire = GatewayProtocol::serialize(envelope);
        co_await socket.write(wire);
    }

    static ruvia::task<void> sendSessionEnvelope(
        ruvia::context& c,
        transport::Connection& socket,
        pb::Envelope& envelope
    ) {
        if (envelope.has_heartbeat_ack() && envelope.heartbeat_ack().has_nonce()) {
            if (envelope.heartbeat_ack().nonce() == 0) {
                throw std::runtime_error("correlated heartbeat nonce is invalid");
            }
            envelope.mutable_heartbeat_ack()->set_database_time_ms(
                co_await gateway::GatewayService::databaseTimeMilliseconds(c)
            );
        }
        co_await send(socket, envelope);
    }

    // This worker's SessionDispatcher wakes the worker-local session when one of its
    // reliable queues changes. Redis reads are non-blocking and reuse this
    // worker's ordinary pool; no callback or socket crosses worker boundaries.
    static void requestFlush(const std::shared_ptr<LiveSession>& live) {
        if (!live->active || live->scope->stop_requested()) {
            return;
        }
        live->flushPending = true;
        if (live->flushing) {
            return;
        }
        live->flushing = true;
        try {
            live->scope->spawn(flushEgress(live));
        } catch (...) {
            live->flushing = false;
            throw;
        }
    }

    static ruvia::task<void> maintainSession(std::shared_ptr<LiveSession> live) {
        const auto interval = live->socket->probeInterval();
        try {
            while (live->active && !live->scope->stop_requested()) {
                (void)co_await ruvia::sleep_for(live->context->worker(), interval, live->scope->token());
                if (!live->active || live->scope->stop_requested()) {
                    break;
                }
                const auto renewed = co_await gateway::GatewayService::renewSession(
                    *live->context,
                    connectionIdentity(*live->session)
                );
                if (!live->active || live->scope->stop_requested()) {
                    break;
                }
                if (!renewed) {
                    live->socket->abort();
                    break;
                }
            }
        } catch (const std::exception& error) {
            LOG_ERROR << "edge session maintenance failed: " << error.what();
            live->socket->abort();
        } catch (...) {
            LOG_ERROR << "edge session maintenance failed: unknown error";
            live->socket->abort();
        }
    }

    static void clearInFlightCommand(const std::shared_ptr<LiveSession>& live) {
        live->inFlightCommandId.clear();
        if (live->inFlightCommandStop) {
            live->inFlightCommandStop->request_stop();
            live->inFlightCommandStop.reset();
        }
    }

    static ruvia::task<void> expireInFlightCommand(
        std::shared_ptr<LiveSession> live,
        std::string commandId,
        std::chrono::milliseconds timeout,
        std::shared_ptr<ruvia::stop_source> stop
    ) {
        const ruvia::stop_group waitStop{ live->scope->token(), stop->token() };
        const auto result = co_await ruvia::sleep_for(live->context->worker(), timeout, waitStop.token());
        if (result == ruvia::sleep_status::elapsed && live->active &&
            live->inFlightCommandId == commandId) {
            live->inFlightCommandId.clear();
            live->inFlightCommandStop.reset();
            requestFlush(live);
        }
    }

    static void trackInFlightCommand(const std::shared_ptr<LiveSession>& live, const pb::CommandRequest& command) {
        if (command.command_id().empty()) {
            return;
        }
        clearInFlightCommand(live);
        auto stop = std::make_shared<ruvia::stop_source>();
        live->inFlightCommandId = command.command_id();
        live->inFlightCommandStop = stop;
        live->scope->spawn(expireInFlightCommand(
            live,
            live->inFlightCommandId,
            GatewayProtocol::commandInFlightTimeout(command.timeout_ms()),
            std::move(stop)
        ));
    }

    static ruvia::task<int> drainCommandQueue(const std::shared_ptr<LiveSession>& live, std::string_view key) {
        auto& c = *live->context;
        auto& socket = *live->socket;
        auto& session = *live->session;
        for (int scanned = 0; scanned < 64 && live->active && !live->scope->stop_requested(); ++scanned) {
            auto item = co_await gateway::GatewayService::takeQueuedEnvelope(
                c,
                connectionIdentity(session),
                key
            );
            if (!item) {
                co_return 0;
            }
            if (!item->deliver) {
                continue;
            }
            co_await deliverQueuedItem(c, socket, session, key, *item);
            if (live->active && item->envelope.has_command_request()) {
                trackInFlightCommand(live, item->envelope.command_request());
            }
            co_return 1;
        }
        co_return 0;
    }

    static ruvia::task<void> expireCommandProbe(
        std::shared_ptr<LiveSession> live,
        std::uint64_t nonce,
        std::shared_ptr<ruvia::stop_source> stop
    ) {
        const ruvia::stop_group probeStop{ live->scope->token(), stop->token() };
        const auto result = co_await ruvia::sleep_for(live->context->worker(), std::chrono::seconds(8), probeStop.token());
        if (result == ruvia::sleep_status::elapsed && live->active &&
            live->commandProbeNonce == nonce) {
            live->active = false;
            live->socket->abort();
        }
    }

    static void startCommandProbe(const std::shared_ptr<LiveSession>& live) {
        auto probe = makeEnvelope(*live->context, *live->session);
        const auto nonce = probe.sequence();
        if (nonce == 0) {
            throw std::runtime_error("edge command probe sequence exhausted");
        }
        probe.mutable_ping()->set_nonce(nonce);
        auto stop = std::make_shared<ruvia::stop_source>();
        live->commandProbeNonce = nonce;
        live->commandProbeStop = stop;
        GatewayProtocol::enqueue(*live->session, probe);
        live->scope->spawn(expireCommandProbe(live, nonce, std::move(stop)));
    }

    static ruvia::task<void> flushEgress(std::shared_ptr<LiveSession> live) {
        auto& c = *live->context;
        auto& socket = *live->socket;
        auto& session = *live->session;
        const auto queues = gateway::GatewayService::egressQueues(session.nodeId);
        std::exception_ptr failure;
        try {
            while (live->active && !live->scope->stop_requested() &&
                   live->flushPending) {
                live->flushPending = false;
                for (;;) {
                    if (!live->active || live->scope->stop_requested()) {
                        break;
                    }
                    int replies = 0;
                    while (replies < 64 && live->active && !live->scope->stop_requested()) {
                        auto envelope = GatewayProtocol::nextOutbound(session);
                        if (!envelope) {
                            break;
                        }
                        co_await sendSessionEnvelope(c, socket, *envelope);
                        ++replies;
                    }
                    const auto configs =
                        co_await drainQueue(*live, queues.configuration, 64);
                    if (configs != 0) {
                        session.configSentAtMs = service::message::utcNowMilliseconds();
                    }
                    const auto keystrokes =
                        co_await drainQueue(*live, queues.terminal, 64);
                    const auto serialRequests =
                        co_await drainQueue(*live, queues.serialDebug, 64);
                    if (!live->active || live->scope->stop_requested()) {
                        break;
                    }
                    int commands = 0;
                    bool attemptedCommand = false;
                    if (live->commandProbeReady &&
                        std::chrono::steady_clock::now() - live->commandProbeConfirmedAt >= std::chrono::seconds(2)) {
                        live->commandProbeReady = false;
                    }
                    // Keep at most one command in flight per edge session so bulk writes
                    // never overflow the node's bounded per-device write queue.
                    if (live->inFlightCommandId.empty()) {
                        if (live->commandProbeReady && live->active && !live->scope->stop_requested()) {
                            live->commandProbeReady = false;
                            attemptedCommand = true;
                            commands = co_await drainCommandQueue(live, queues.command);
                        } else if (live->commandProbeNonce == 0) {
                            const auto pending = co_await ruvia::redis(c).lrange(queues.command, 0, 0);
                            if (!pending.empty() && live->active && !live->scope->stop_requested()) {
                                // Do not claim a physical command until this connection has
                                // completed an on-demand round trip. The queue survives an
                                // unresponsive connection and wakes the next owner.
                                startCommandProbe(live);
                                continue;
                            }
                        }
                    }
                    const auto tasks =
                        co_await drainQueue(*live, queues.task, 64);
                    if (replies + configs + keystrokes + serialRequests + commands + tasks == 0 && !attemptedCommand) {
                        break;
                    }
                }
            }
        } catch (...) {
            failure = std::current_exception();
        }
        live->flushing = false;
        if (failure) {
            if (live->active) {
                live->active = false;
                try {
                    co_await socket.close(ruvia::websocket_close_status::internal_error, "edge egress failed");
                } catch (...) {
                    socket.abort();
                }
            }
            std::rethrow_exception(failure);
        }
    }

    static ruvia::task<void> deliverQueuedItem(
        ruvia::context& c,
        transport::Connection& socket,
        GatewayProtocol::Session& session,
        std::string_view key,
        gateway::QueuedEnvelope& item
    ) {
        auto& envelope = item.envelope;
        GatewayProtocol::bindQueuedEnvelope(session, envelope);
        std::exception_ptr failure;
        try {
            co_await sendSessionEnvelope(c, socket, envelope);
        } catch (...) {
            failure = std::current_exception();
        }
        if (failure) {
            co_await gateway::GatewayService::returnUndelivered(c, key, item);
            std::rethrow_exception(failure);
        }
    }

    static ruvia::task<int> drainQueue(LiveSession& live, std::string_view key, int limit) {
        auto& c = *live.context;
        auto& socket = *live.socket;
        auto& session = *live.session;
        int sent = 0;
        for (int count = 0; count < limit && live.active && !live.scope->stop_requested(); ++count) {
            auto item = co_await gateway::GatewayService::takeQueuedEnvelope(
                c,
                connectionIdentity(session),
                key
            );
            if (!item) {
                break;
            }
            if (!item->deliver) {
                continue;
            }
            co_await deliverQueuedItem(c, socket, session, key, *item);
            ++sent;
        }
        co_return sent;
    }

    static gateway::ConnectionIdentity connectionIdentity(const GatewayProtocol::Session& session) {
        return { session.nodeId, session.epoch, session.workerIndex };
    }

    static ruvia::task<void> handle(ruvia::context& c, GatewayProtocol::Session& session, const pb::Envelope& input) {
        co_await gateway::GatewayService::acceptPayload(
            c,
            connectionIdentity(session),
            input,
            session.capabilitySeen,
            session.configSentAtMs
        );
        if (input.has_firmware_chunk_request()) {
            co_await sendFirmwareChunk(c, session, input.firmware_chunk_request());
            co_return;
        }
        pb::Envelope reply;
        if (GatewayProtocol::acknowledgePayload(session, input, reply, service::message::utcNowMilliseconds())) {
            GatewayProtocol::stampEnvelope(
                session,
                reply,
                service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()),
                service::message::utcNowMilliseconds()
            );
            GatewayProtocol::enqueue(session, reply);
        }
    }

    static ruvia::task<void> sendFirmwareChunk(
        ruvia::context& c,
        GatewayProtocol::Session& session,
        const pb::FirmwareChunkRequest& request
    ) {
        if (request.request_id().size() != 16) {
            co_return;
        }
        auto chunk = co_await gateway::GatewayService::firmwareChunk(
            c,
            session.nodeId,
            session.firmwareTransfer,
            request
        );
        auto reply = makeEnvelope(c, session);
        *reply.mutable_firmware_chunk() = std::move(chunk);
        GatewayProtocol::enqueue(session, reply);
    }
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

    void start(ruvia::web_worker_ref worker) {
        if (stop_) {
            return;
        }
        stop_ = std::make_unique<ruvia::stop_source>();
        try {
            service::utils::startWorkerTask(
                worker,
                stop_->token(),
                stopped_,
                [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
                    return run(context, ready, stop);
                }
            );
        } catch (...) {
            stop_.reset();
            throw;
        }
    }

    void stop() {
        if (!stop_) {
            return;
        }
        stop_->request_stop();
        service::utils::joinWorkerTask(stopped_);
        stop_.reset();
    }

  private:
    // Backoff after a lost claim, an empty claimed run or a failure, before the
    // deadline is recomputed.
    static constexpr auto kRetry = std::chrono::seconds(5);

    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        auto& signal = context.worker_state<FirmwareCleanupSignal>();
        signal.bind([this] {
            if (wake_) {
                wake_->request_stop();
            }
        });
        ready.set_value();
        try {
            std::optional<std::chrono::steady_clock::time_point> due;
            bool recompute = true;
            while (!stop.stop_requested()) {
                if (signal.consume() || recompute) {
                    recompute = false;
                    bool scheduled = false;
                    try {
                        const auto delay = co_await GatewayService::nextFirmwareCleanupDelay(context, directory_);
                        due = delay ? std::optional(std::chrono::steady_clock::now() + *delay) : std::nullopt;
                        scheduled = true;
                    } catch (const std::exception& error) {
                        LOG_ERROR << "firmware cleanup schedule failed: " << error.what();
                    }
                    if (!scheduled) {
                        recompute = true;
                        (void)co_await ruvia::sleep_for(context.worker(), kRetry, stop);
                        continue;
                    }
                    if (signal.pending()) {
                        continue;
                    }
                }
                wake_ = std::make_unique<ruvia::stop_source>();
                const auto wait = due ? std::max(*due - std::chrono::steady_clock::now(), std::chrono::steady_clock::duration::zero())
                                      : std::chrono::steady_clock::duration::max();
                const ruvia::stop_group wakeStop{ stop, wake_->token() };
                (void)co_await ruvia::sleep_for(context.worker(), wait, wakeStop.token());
                wake_.reset();
                if (stop.stop_requested()) {
                    break;
                }
                if (signal.pending() || !due || std::chrono::steady_clock::now() < *due) {
                    continue;
                }
                recompute = true;
                bool backoff = true;
                try {
                    const auto result = co_await GatewayService::cleanupFirmwares(context, directory_);
                    // A claimed run that removed nothing means the deadline is not
                    // actually collectable yet; never spin on it.
                    backoff = !result.claimed || result.removedRecords + result.removedFiles == 0;
                } catch (const std::exception& error) {
                    LOG_ERROR << "firmware cleanup failed: " << error.what();
                }
                if (backoff) {
                    (void)co_await ruvia::sleep_for(context.worker(), kRetry, stop);
                }
            }
        } catch (const std::exception& error) {
            LOG_ERROR << "firmware cleanup stopped: " << error.what();
        } catch (...) {
            LOG_ERROR << "firmware cleanup stopped: unknown error";
        }
        signal.bind({});
        wake_.reset();
    }

    const std::filesystem::path directory_;
    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
    std::unique_ptr<ruvia::stop_source> wake_;
};

} // namespace service::edge::gateway
