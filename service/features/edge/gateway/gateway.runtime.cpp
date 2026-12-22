#include "service/features/edge/gateway/gateway.runtime.h"

#include <algorithm>
#include <exception>
#include <stdexcept>
#include <utility>

#include <ruvia/redis_executor.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/worker_timer.h>

#include "service/common/edge/edge.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/edge/gateway/gateway.processor.h"
#include "service/features/edge/gateway/gateway.transport.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/wake.h"

namespace service::edge::gateway {

void GatewayRuntime::InFlight::clear() noexcept {
    timer.cancel();
    id.clear();
}

bool GatewayRuntime::LiveSession::running() const noexcept {
    return !scope.stop_requested() && !connectionStop.stop_requested() && !workerStop.stop_requested();
}

void GatewayRuntime::LiveSession::stop() noexcept {
    scope.request_stop();
    renewalTimer.cancel();
    commandProbeTimer.cancel();
    command.clear();
    vpn.clear();
}

void GatewayRuntime::LiveSession::abort() noexcept {
    if (!scope.stop_requested()) {
        stop();
        socket.abort();
    }
}

ruvia::task<void> GatewayRuntime::sendEnrollment(ruvia::upgraded_context& c, ruvia::websocket& socket, GatewayProtocol::Session& session) {
    auto reply = makeEnvelope(c, session);
    GatewayProtocol::enrollmentPending(reply);
    co_await send(socket, reply);
}

ruvia::task<void> GatewayRuntime::send(ruvia::websocket& socket, const pb::Envelope& envelope) {
    return socket.binary(GatewayProtocol::serialize(envelope));
}

gateway::ConnectionIdentity GatewayRuntime::connectionIdentity(const GatewayProtocol::Session& session) {
    return { session.nodeId, session.epoch, session.workerIndex };
}

auto GatewayRuntime::runConnection(ruvia::upgraded_context& c, ruvia::websocket& socket) -> ruvia::task<void> {
    const auto workerIndex = c.worker_state<std::optional<service::common::WorkerIdentity>>().value().index;
    auto first = co_await socket.read();
    if (!first || !first->is_binary()) {
        co_await socket.close({ .code_ = kProtocolError, .reason_ = "binary hello required" });
        co_return;
    }
    pb::Envelope input;
    if (!GatewayProtocol::decodeHello(first->text(), input)) {
        co_await socket.close({ .code_ = kProtocolError, .reason_ = "invalid hello" });
        co_return;
    }
    const auto enrollment = co_await gateway::GatewayProcessor::acceptHello(
        c,
        workerIndex,
        first->text(),
        input.hello().imei()
    );
    if (!enrollment) {
        co_await socket.close({ .code_ = kPolicyViolation, .reason_ = "worker lease unavailable" });
        co_return;
    }
    const std::string imei(input.hello().imei());
    std::string nodeId = enrollment->nodeId;
    bool approved = enrollment->approved;
    auto session = GatewayProtocol::makeSession(
        nodeId,
        input.platform_id(),
        workerIndex,
        GatewayProcessor::newSessionEpoch()
    );
    if (!approved) {
        co_await sendEnrollment(c, socket, session);

        session.inboundSequence = input.sequence();
        while (auto message = co_await socket.read()) {
            if (!message->is_binary() ||
                !GatewayProtocol::decodePendingHeartbeat(message->text(), input, session)) {
                co_await socket.close({ .code_ = kProtocolError, .reason_ = "invalid pending heartbeat" });
                co_return;
            }
            session.inboundSequence = input.sequence();

            const auto refreshed = co_await gateway::GatewayProcessor::loadEnrollment(c, imei, nodeId);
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
                    co_await gateway::GatewayProcessor::databaseTimeMilliseconds(c)
                );
                sampleAvailable = true;
            } catch (const std::exception& error) {
                LOG_ERROR << "pending edge heartbeat database time sample failed: " << error.what();
            }
            if (!sampleAvailable) {
                co_await socket.close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "database time sample unavailable" });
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
            GatewayProcessor::newSessionEpoch()
        );
    }

    const auto identity = connectionIdentity(session);
    const auto opened = co_await gateway::GatewayProcessor::openSession(c, identity);
    if (opened != gateway::IngressStatus::Accepted) {
        co_await socket.close({
            .code_ = kPolicyViolation,
            .reason_ = opened == gateway::IngressStatus::SessionReplaced ? "session replaced" : "worker lease lost",
        });
        co_return;
    }
    auto ack = makeEnvelope(c, session);
    GatewayProtocol::helloAcknowledgement(session, input, ack, service::message::utcNowMilliseconds());
    auto* helloAck = ack.mutable_hello_ack();
    bool sampleAvailable = false;
    try {
        helloAck->set_database_time_ms(
            co_await gateway::GatewayProcessor::databaseTimeMilliseconds(c)
        );
        sampleAvailable = true;
    } catch (const std::exception& error) {
        LOG_ERROR << "edge hello database time sample failed: " << error.what();
    }
    if (!sampleAvailable) {
        co_await gateway::GatewayProcessor::closeSession(c, identity);
        co_await socket.close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "database time sample unavailable" });
        co_return;
    }
    co_await send(socket, ack);
    std::exception_ptr sessionFailure;
    std::optional<std::pair<ruvia::websocket_close_code, std::string_view>> closeFrame;
    // Egress must not wait for the node to speak first. This worker's own
    // dispatcher wakes only sessions accepted by this worker.
    ruvia::task_group egressScope(c.worker());
    auto live = std::make_shared<LiveSession>(c, socket, session, egressScope);
    try {
        std::weak_ptr<LiveSession> weak = live;
        gateway::GatewayProcessor::ConnectionRegistration registration(
            c,
            identity,
            [weak] {
                if (const auto current = weak.lock()) {
                    requestFlush(current);
                }
            },
            [weak](std::string_view) {
                if (const auto current = weak.lock()) {
                    current->abort();
                }
            }
        );
        scheduleRenewal(live);
        // Reliable per-node queues may already contain work from while the
        // node was offline; connection establishment is itself a wakeup.
        requestFlush(live);
        while (auto message = co_await socket.read()) {
            if (!message->is_binary() || !GatewayProtocol::decodeInbound(message->text(), input, session)) {
                closeFrame.emplace(kProtocolError, "invalid envelope");
                break;
            }
            const auto telemetry = GatewayProtocol::telemetryDecision(session, input, service::message::utcNowMilliseconds());
            const auto accepted = co_await gateway::GatewayProcessor::acceptIngress(
                c,
                identity,
                input,
                message->text(),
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
            if (live->running()) {
                if (input.has_pong() && live->commandProbeNonce != 0 &&
                    input.pong().nonce() == live->commandProbeNonce) {
                    live->commandProbeTimer.cancel();
                    live->commandProbeNonce = 0;
                    live->commandProbeReady = true;
                    live->commandProbeConfirmedAt = std::chrono::steady_clock::now();
                }
                if (GatewayProtocol::completesInFlightCommand(input, live->command.id)) {
                    live->command.clear();
                }
                if (input.has_vpn_config_result() && !live->vpn.id.empty() && input.vpn_config_result().request_id() == live->vpn.id) {
                    live->vpn.clear();
                }
            }
            if (telemetry.acknowledge) {
                co_await handle(c, session, input);
            }
            requestFlush(live);
        }
    } catch (...) {
        sessionFailure = std::current_exception();
    }
    live->stop();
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
            co_await socket.close({ .code_ = closeFrame->first, .reason_ = closeFrame->second });
        } catch (...) {
            sessionFailure = std::current_exception();
        }
    }
    try {
        co_await gateway::GatewayProcessor::closeSession(c, identity);
    } catch (...) {
        if (!sessionFailure) {
            sessionFailure = std::current_exception();
        }
    }
    if (sessionFailure) {
        std::rethrow_exception(sessionFailure);
    }
}

auto GatewayRuntime::makeEnvelope(ruvia::upgraded_context& c, GatewayProtocol::Session& session) -> pb::Envelope {
    pb::Envelope result;
    GatewayProtocol::stampEnvelope(
        session,
        result,
        service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()),
        service::message::utcNowMilliseconds()
    );
    return result;
}

auto GatewayRuntime::sendSessionEnvelope(LiveSession& live, pb::Envelope& envelope) -> ruvia::task<void> {
    if (envelope.has_heartbeat_ack() && envelope.heartbeat_ack().has_nonce()) {
        if (envelope.heartbeat_ack().nonce() == 0) {
            throw std::runtime_error("correlated heartbeat nonce is invalid");
        }
        envelope.mutable_heartbeat_ack()->set_database_time_ms(
            co_await gateway::GatewayProcessor::databaseTimeMilliseconds(live.context)
        );
    }
    if (live.running()) {
        co_await send(live.socket, envelope);
    }
}

auto GatewayRuntime::requestFlush(const std::shared_ptr<LiveSession>& live) -> void {
    if (!live->running()) {
        return;
    }
    live->flushPending = true;
    if (ruvia::lane_lease lease{ live->flushing }) {
        live->scope.spawn(flushEgress(live, std::move(lease)));
    }
}

void GatewayRuntime::armTimer(
    const std::shared_ptr<LiveSession>& live,
    ruvia::worker_timer_registration& timer,
    std::chrono::milliseconds delay,
    auto onExpiry
) {
    // The registration lives in the session. Its completion must not own it.
    if (!timer.schedule(live->context.worker(), ruvia::deadline_after(delay), [weak = std::weak_ptr{ live }, onExpiry](ruvia::worker_timer_status status) noexcept {
            if (status != ruvia::worker_timer_status::expired) {
                return;
            }
            const auto current = weak.lock();
            if (!current || !current->running()) {
                return;
            }
            try {
                onExpiry(current);
            } catch (...) {
                current->abort();
                LOG_ERROR << "edge session timer dispatch failed";
            }
        })) {
        throw std::runtime_error("edge session timer queue stopped");
    }
}

void GatewayRuntime::scheduleRenewal(const std::shared_ptr<LiveSession>& live) {
    armTimer(live, live->renewalTimer, transport::probeInterval(), [](const auto& current) {
        current->scope.spawn(maintainSession(current));
    });
}

auto GatewayRuntime::maintainSession(std::shared_ptr<LiveSession> live) -> ruvia::task<void> {
    try {
        const auto renewed = co_await gateway::GatewayProcessor::renewSession(
            live->context,
            connectionIdentity(live->session)
        );
        if (!live->running()) {
            co_return;
        }
        if (!renewed) {
            live->abort();
            co_return;
        }
        scheduleRenewal(live);
    } catch (const std::exception& error) {
        LOG_ERROR << "edge session maintenance failed: " << error.what();
        live->abort();
    } catch (...) {
        LOG_ERROR << "edge session maintenance failed: unknown error";
        live->abort();
    }
}

void GatewayRuntime::trackInFlight(const std::shared_ptr<LiveSession>& live, InFlight& slot, const pb::Envelope& envelope) {
    const bool vpn = &slot == &live->vpn;
    slot.id = vpn ? envelope.vpn_config_request().request_id() : envelope.command_request().command_id();
    if (slot.id.empty()) {
        return;
    }
    const auto timeout = vpn ? std::chrono::seconds(60) : GatewayProtocol::commandInFlightTimeout(envelope.command_request().timeout_ms());
    armTimer(live, slot.timer, timeout, [vpn, generation = ++slot.generation](const auto& current) {
        auto& pending = vpn ? current->vpn : current->command;
        if (pending.generation == generation && !pending.id.empty()) {
            pending.clear();
            requestFlush(current);
        }
    });
}

auto GatewayRuntime::startCommandProbe(const std::shared_ptr<LiveSession>& live) -> void {
    auto probe = makeEnvelope(live->context, live->session);
    const auto nonce = probe.sequence();
    if (nonce == 0) {
        throw std::runtime_error("edge command probe sequence exhausted");
    }
    probe.mutable_ping()->set_nonce(nonce);
    live->commandProbeNonce = nonce;
    armTimer(live, live->commandProbeTimer, std::chrono::seconds(8), [nonce](const auto& current) {
        if (current->commandProbeNonce == nonce) {
            current->abort();
        }
    });
    GatewayProtocol::enqueue(live->session, probe);
}

auto GatewayRuntime::flushEgress(std::shared_ptr<LiveSession> live, ruvia::lane_lease lease) -> ruvia::task<void> {
    // Release before final_suspend: task-group retirement may run after a new wake.
    const auto active = std::move(lease);
    auto& c = live->context;
    auto& socket = live->socket;
    auto& session = live->session;
    std::exception_ptr failure;
    try {
        const auto queues = gateway::GatewayProcessor::egressQueues(session.nodeId);
        while (live->running() && live->flushPending) {
            live->flushPending = false;
            while (live->running()) {
                int replies = 0;
                while (replies < 64 && live->running()) {
                    auto frame = GatewayProtocol::nextOutboundFrame(session);
                    if (!frame) {
                        break;
                    }
                    if (!frame->needsDatabaseTime) {
                        co_await socket.binary(std::move(frame->wire));
                    } else {
                        pb::Envelope envelope;
                        if (!protocol::decode(frame->wire, envelope)) {
                            throw std::runtime_error("edge envelope decode failed");
                        }
                        co_await sendSessionEnvelope(*live, envelope);
                    }
                    ++replies;
                }
                const auto configs =
                    co_await drainQueue(live, queues.configuration, 64);
                if (configs != 0) {
                    session.configSentAtMs = service::message::utcNowMilliseconds();
                }
                const auto keystrokes =
                    co_await drainQueue(live, queues.terminal, 64);
                const auto serialRequests =
                    co_await drainQueue(live, queues.serialDebug, 64);
                if (!live->running()) {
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
                if (live->command.id.empty()) {
                    if (live->commandProbeReady) {
                        live->commandProbeReady = false;
                        attemptedCommand = true;
                        commands = co_await drainQueue(live, queues.command, 100, &live->command);
                    } else if (live->commandProbeNonce == 0) {
                        const auto pending = co_await ruvia::redis(c).lrange(queues.command, 0, 0);
                        if (!pending.empty() && live->running()) {
                            // Do not claim a physical command until this connection has
                            // completed an on-demand round trip. The queue survives an
                            // unresponsive connection and wakes the next owner.
                            startCommandProbe(live);
                            continue;
                        }
                    }
                }
                int vpn = 0;
                if (live->vpn.id.empty()) {
                    vpn = co_await drainQueue(live, queues.vpn, 100, &live->vpn);
                }
                const auto tasks =
                    co_await drainQueue(live, queues.task, 64);
                if (replies + configs + keystrokes + serialRequests + commands + vpn + tasks == 0 && !attemptedCommand) {
                    break;
                }
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure) {
        if (live->running()) {
            live->stop();
            try {
                co_await socket.close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "edge egress failed" });
            } catch (...) {
                socket.abort();
            }
        }
        std::rethrow_exception(failure);
    }
}

auto GatewayRuntime::drainQueue(const std::shared_ptr<LiveSession>& live, std::string_view key, int limit, InFlight* slot) -> ruvia::task<int> {
    auto& c = live->context;
    auto& session = live->session;
    int sent = 0;
    for (int count = 0; count < limit && live->running(); ++count) {
        auto item = co_await gateway::GatewayProcessor::takeQueuedEnvelope(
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
        if (!live->running()) {
            co_await gateway::GatewayProcessor::returnUndelivered(c, key, *item);
            break;
        }
        std::exception_ptr failure;
        try {
            // A fast result may arrive before the writer resumes.
            if (slot) {
                trackInFlight(live, *slot, item->envelope);
            }
            GatewayProtocol::bindQueuedEnvelope(session, item->envelope);
            co_await sendSessionEnvelope(*live, item->envelope);
        } catch (...) {
            failure = std::current_exception();
        }
        if (failure) {
            if (slot) {
                slot->clear();
            }
            co_await gateway::GatewayProcessor::returnUndelivered(c, key, *item);
            std::rethrow_exception(failure);
        }
        ++sent;
        if (slot) {
            break;
        }
    }
    co_return sent;
}

auto GatewayRuntime::handle(ruvia::upgraded_context& c, GatewayProtocol::Session& session, const pb::Envelope& input) -> ruvia::task<void> {
    co_await gateway::GatewayProcessor::acceptPayload(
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
            service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()),
            service::message::utcNowMilliseconds()
        );
        GatewayProtocol::enqueue(session, reply);
    }
}

auto GatewayRuntime::sendFirmwareChunk(
    ruvia::upgraded_context& c,
    GatewayProtocol::Session& session,
    const pb::FirmwareChunkRequest& request
) -> ruvia::task<void> {
    if (request.request_id().size() != 16) {
        co_return;
    }
    auto chunk = co_await gateway::GatewayProcessor::firmwareChunk(
        c,
        session.nodeId,
        session.firmwareTransfer,
        request
    );
    auto reply = makeEnvelope(c, session);
    *reply.mutable_firmware_chunk() = std::move(chunk);
    GatewayProtocol::enqueue(session, reply);
}

FirmwareCleanupRuntime::FirmwareCleanupRuntime(std::filesystem::path directory)
    : directory_(std::filesystem::absolute(std::move(directory)).lexically_normal()) {}

FirmwareCleanupRuntime::~FirmwareCleanupRuntime() {
    stop();
}

void FirmwareCleanupRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return run(context, ready, stop);
    });
}

auto FirmwareCleanupRuntime::run(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop) -> ruvia::task<void> {
    auto& signal = context.worker_state<FirmwareCleanupSignal>();
    infra::WakeLatch wake(context.worker());
    signal.bind([&wake] {
        wake.notify();
    });
    try {
        ready.markReady();
        ruvia::operation_deadline due;
        bool recompute = true;
        while (!stop.stop_requested()) {
            if (signal.consume() || recompute) {
                recompute = false;
                bool scheduled = false;
                try {
                    const auto delay = co_await GatewayProcessor::nextFirmwareCleanupDelay(context, directory_);
                    due = delay ? ruvia::operation_deadline(ruvia::deadline_after(*delay)) : ruvia::operation_deadline{};
                    scheduled = true;
                } catch (const std::exception& error) {
                    LOG_ERROR << "firmware cleanup schedule failed: " << error.what();
                }
                if (!scheduled) {
                    recompute = true;
                    if (co_await ruvia::sleep_for(context.worker(), kRetry, stop) != ruvia::sleep_status::elapsed) {
                        break;
                    }
                    continue;
                }
                if (signal.pending()) {
                    continue;
                }
            }
            const auto status = co_await wake.wait({ .timeout_ = due.timeout(), .stop_token_ = stop });
            if (stop.stop_requested() || (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out)) {
                break;
            }
            if (signal.pending() || !due.expired()) {
                continue;
            }
            recompute = true;
            bool backoff = true;
            try {
                const auto result = co_await GatewayProcessor::cleanupFirmwares(context, directory_);
                // A claimed run that removed nothing means the deadline is not
                // actually collectable yet; never spin on it.
                backoff = !result.claimed || result.removedRecords + result.removedFiles == 0;
            } catch (const std::exception& error) {
                LOG_ERROR << "firmware cleanup failed: " << error.what();
            }
            if (backoff && co_await ruvia::sleep_for(context.worker(), kRetry, stop) != ruvia::sleep_status::elapsed) {
                break;
            }
        }
    } catch (const std::exception& error) {
        LOG_ERROR << "firmware cleanup stopped: " << error.what();
    } catch (...) {
        LOG_ERROR << "firmware cleanup stopped: unknown error";
    }
    signal.bind({});
}

} // namespace service::edge::gateway
