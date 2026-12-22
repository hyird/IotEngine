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
#include "service/utils/log.h"
#include "service/utils/uuid.h"

namespace service::edge::gateway {

void GatewayRuntime::InFlight::clear() {
    id.clear();
    if (stop) {
        std::exchange(stop, nullptr)->request_stop();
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
    auto live = std::make_shared<LiveSession>(LiveSession{
        .context = &c,
        .socket = &socket,
        .session = &session,
        .scope = &egressScope,
    });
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
            if (live->active && GatewayProtocol::completesInFlightCommand(input, live->command.id)) {
                live->command.clear();
            }
            if (live->active && input.has_vpn_config_result() && !live->vpn.id.empty() && input.vpn_config_result().request_id() == live->vpn.id) {
                live->vpn.clear();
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
        service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()),
        service::message::utcNowMilliseconds()
    );
    return result;
}

auto GatewayRuntime::sendSessionEnvelope(
    ruvia::upgraded_context& c,
    ruvia::websocket& socket,
    pb::Envelope& envelope
) -> ruvia::task<void> {
    if (envelope.has_heartbeat_ack() && envelope.heartbeat_ack().has_nonce()) {
        if (envelope.heartbeat_ack().nonce() == 0) {
            throw std::runtime_error("correlated heartbeat nonce is invalid");
        }
        envelope.mutable_heartbeat_ack()->set_database_time_ms(
            co_await gateway::GatewayProcessor::databaseTimeMilliseconds(c)
        );
    }
    co_await send(socket, envelope);
}

auto GatewayRuntime::requestFlush(const std::shared_ptr<LiveSession>& live) -> void {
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

auto GatewayRuntime::maintainSession(std::shared_ptr<LiveSession> live) -> ruvia::task<void> {
    const auto interval = transport::probeInterval();
    try {
        while (live->active && !live->scope->stop_requested()) {
            (void)co_await ruvia::sleep_for(live->context->worker(), interval, live->scope->token());
            if (!live->active || live->scope->stop_requested()) {
                break;
            }
            const auto renewed = co_await gateway::GatewayProcessor::renewSession(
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

auto GatewayRuntime::expireInFlight(
    std::shared_ptr<LiveSession> live,
    InFlight& slot,
    std::chrono::milliseconds timeout,
    std::shared_ptr<ruvia::stop_source> stop
) -> ruvia::task<void> {
    const ruvia::stop_group waitStop{ live->scope->token(), stop->token() };
    const auto result = co_await ruvia::sleep_for(live->context->worker(), timeout, waitStop.token());
    if (result == ruvia::sleep_status::elapsed && live->active && slot.stop == stop) {
        slot.id.clear();
        slot.stop.reset();
        requestFlush(live);
    }
}

auto GatewayRuntime::drainSingleFlightQueue(const std::shared_ptr<LiveSession>& live, std::string_view key) -> ruvia::task<int> {
    auto& c = *live->context;
    auto& socket = *live->socket;
    auto& session = *live->session;
    for (int scanned = 0; scanned < 100 && live->active && !live->scope->stop_requested(); ++scanned) {
        auto item = co_await gateway::GatewayProcessor::takeQueuedEnvelope(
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
        // Register before the send can suspend: a fast result may already have
        // arrived by the time the writer resumes.
        const bool vpn = item->envelope.has_vpn_config_request();
        auto& slot = vpn ? live->vpn : live->command;
        slot.id = vpn ? item->envelope.vpn_config_request().request_id() : item->envelope.command_request().command_id();
        if (!slot.id.empty()) {
            slot.stop = std::make_shared<ruvia::stop_source>();
            const auto timeout = vpn ? std::chrono::seconds(60) : GatewayProtocol::commandInFlightTimeout(item->envelope.command_request().timeout_ms());
            live->scope->spawn(expireInFlight(live, slot, timeout, slot.stop));
        }
        co_await deliverQueuedItem(c, socket, session, key, *item);
        co_return 1;
    }
    co_return 0;
}

auto GatewayRuntime::expireCommandProbe(
    std::shared_ptr<LiveSession> live,
    std::uint64_t nonce,
    std::shared_ptr<ruvia::stop_source> stop
) -> ruvia::task<void> {
    const ruvia::stop_group probeStop{ live->scope->token(), stop->token() };
    const auto result = co_await ruvia::sleep_for(live->context->worker(), std::chrono::seconds(8), probeStop.token());
    if (result == ruvia::sleep_status::elapsed && live->active &&
        live->commandProbeNonce == nonce) {
        live->active = false;
        live->socket->abort();
    }
}

auto GatewayRuntime::startCommandProbe(const std::shared_ptr<LiveSession>& live) -> void {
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

auto GatewayRuntime::flushEgress(std::shared_ptr<LiveSession> live) -> ruvia::task<void> {
    auto& c = *live->context;
    auto& socket = *live->socket;
    auto& session = *live->session;
    const auto queues = gateway::GatewayProcessor::egressQueues(session.nodeId);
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
                        co_await sendSessionEnvelope(c, socket, envelope);
                    }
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
                if (live->command.id.empty()) {
                    if (live->commandProbeReady && live->active && !live->scope->stop_requested()) {
                        live->commandProbeReady = false;
                        attemptedCommand = true;
                        commands = co_await drainSingleFlightQueue(live, queues.command);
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
                int vpn = 0;
                if (live->vpn.id.empty()) {
                    vpn = co_await drainSingleFlightQueue(live, queues.vpn);
                }
                const auto tasks =
                    co_await drainQueue(*live, queues.task, 64);
                if (replies + configs + keystrokes + serialRequests + commands + vpn + tasks == 0 && !attemptedCommand) {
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
                co_await socket.close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "edge egress failed" });
            } catch (...) {
                socket.abort();
            }
        }
        std::rethrow_exception(failure);
    }
}

auto GatewayRuntime::deliverQueuedItem(
    ruvia::upgraded_context& c,
    ruvia::websocket& socket,
    GatewayProtocol::Session& session,
    std::string_view key,
    gateway::QueuedEnvelope& item
) -> ruvia::task<void> {
    auto& envelope = item.envelope;
    GatewayProtocol::bindQueuedEnvelope(session, envelope);
    std::exception_ptr failure;
    try {
        co_await sendSessionEnvelope(c, socket, envelope);
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure) {
        co_await gateway::GatewayProcessor::returnUndelivered(c, key, item);
        std::rethrow_exception(failure);
    }
}

auto GatewayRuntime::drainQueue(LiveSession& live, std::string_view key, int limit) -> ruvia::task<int> {
    auto& c = *live.context;
    auto& socket = *live.socket;
    auto& session = *live.session;
    int sent = 0;
    for (int count = 0; count < limit && live.active && !live.scope->stop_requested(); ++count) {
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
        co_await deliverQueuedItem(c, socket, session, key, *item);
        ++sent;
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
            service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()),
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

auto FirmwareCleanupRuntime::start(ruvia::web_worker_ref worker) -> void {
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

auto FirmwareCleanupRuntime::stop() -> void {
    if (!stop_) {
        return;
    }
    stop_->request_stop();
    service::utils::joinWorkerTask(stopped_);
    stop_.reset();
}

auto FirmwareCleanupRuntime::run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) -> ruvia::task<void> {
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
                    const auto delay = co_await GatewayProcessor::nextFirmwareCleanupDelay(context, directory_);
                    due = delay ? std::optional(ruvia::deadline_after(*delay)) : std::nullopt;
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
            const ruvia::stop_group wakeStop{ stop, wake_->token() };
            (void)co_await ruvia::sleep_until(context.worker(), due.value_or(std::chrono::steady_clock::time_point::max()), wakeStop.token());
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
                const auto result = co_await GatewayProcessor::cleanupFirmwares(context, directory_);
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

} // namespace service::edge::gateway
