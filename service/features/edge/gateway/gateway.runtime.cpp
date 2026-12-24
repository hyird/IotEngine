#include "service/features/edge/gateway/gateway.runtime.h"

#include <exception>
#include <span>
#include <stdexcept>
#include <utility>

#include <ruvia/redis_executor.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/worker_timer.h>

#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/edge/gateway/gateway.processor.h"
#include "service/features/edge/gateway/gateway.transport.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/wake.h"
#include "service/modules/edge_node/firmware/firmware.service.h"

namespace service::edge::gateway {

void GatewayRuntime::InFlight::clear() noexcept {
    timer.cancel();
    id.clear();
}

GatewayRuntime::LiveSession::LiveSession(ruvia::upgraded_context& connection, ruvia::websocket& peer, GatewayProtocol::Session& state, const ConnectionIdentity& owner, ruvia::task_group& tasks)
    : context(connection), socket(peer), session(state), identity(owner), scope(tasks),
      acquisition(owner.nodeId, owner.epoch), commits(connection.worker(), tasks, [this](std::string_view reason) {
          if (running()) {
              LOG_ERROR << "edge telemetry commit failed: node=" << identity.nodeId << " error=" << reason;
          }
          abort();
      }) {}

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

auto GatewayRuntime::runConnection(ruvia::upgraded_context& c, ruvia::websocket& socket) -> ruvia::task<void> {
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
    const std::string imei(input.hello().imei());
    auto [nodeId, approved] = co_await GatewayProcessor::acceptHello(c, input.hello());
    auto session = GatewayProtocol::makeSession(nodeId, input.platform_id(), GatewayProcessor::newSessionEpoch());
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

            auto refreshed = co_await GatewayProcessor::loadEnrollment(c, imei);
            nodeId = std::move(refreshed.nodeId);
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
                    co_await GatewayProcessor::databaseTimeMilliseconds(c)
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

    const auto identity = GatewayProcessor::connectionIdentity(c, session.nodeId, session.epoch);
    co_await GatewayProcessor::openSession(c, identity);
    auto ack = makeEnvelope(c, session);
    GatewayProtocol::helloAcknowledgement(session, input, ack, service::message::utcNowMilliseconds());
    auto* helloAck = ack.mutable_hello_ack();
    bool sampleAvailable = false;
    try {
        helloAck->set_database_time_ms(
            co_await GatewayProcessor::databaseTimeMilliseconds(c)
        );
        sampleAvailable = true;
    } catch (const std::exception& error) {
        LOG_ERROR << "edge hello database time sample failed: " << error.what();
    }
    if (!sampleAvailable) {
        co_await GatewayProcessor::closeSession(c, identity);
        co_await socket.close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "database time sample unavailable" });
        co_return;
    }
    std::exception_ptr sessionFailure;
    // Egress must not wait for the node to speak first. This worker's own
    // dispatcher wakes only sessions accepted by this worker.
    ruvia::task_group scope(c.worker());
    auto live = std::make_shared<LiveSession>(c, socket, session, identity, scope);
    bool rejected = false;
    try {
        co_await send(socket, ack);
        const std::weak_ptr<LiveSession> weak = live;
        GatewayProcessor::ConnectionRegistration registration(c, identity);
        SessionCallbacks callbacks{
            .wake = [weak] {
                if (const auto current = weak.lock()) {
                    requestDrain(current);
                }
            },
            .changed = [weak](std::span<const std::string_view> ids) {
                if (const auto current = weak.lock()) {
                    current->acquisition.invalidate(ids);
                }
            },
            .replaced = [weak] {
                if (const auto current = weak.lock()) {
                    current->abort();
                }
            },
        };
        co_await registration.bind(c, std::move(callbacks));
        scheduleRenewal(live);
        // Reliable per-node queues may already contain work from while the
        // node was offline; connection establishment is itself a wakeup.
        requestDrain(live);
        for (;;) {
            // 提交跟不上时停止读取，由 TCP 把背压传给节点。
            co_await live->commits.available(live->connectionStop);
            if (!live->running()) {
                break;
            }
            const auto message = co_await socket.read();
            if (!message) {
                break;
            }
            if (!message->is_binary() || !GatewayProtocol::decodeInbound(message->text(), input, session)) {
                rejected = true;
                break;
            }
            session.inboundSequence = input.sequence();
            switch (GatewayProtocol::admit(session, input, service::message::utcNowMilliseconds())) {
                case GatewayProtocol::Admission::Process:
                    co_await handle(live, input);
                    break;
                case GatewayProtocol::Admission::Acknowledge:
                    acknowledge(*live, input);
                    break;
                case GatewayProtocol::Admission::Ignore:
                    break;
            }
            requestFlush(live);
        }
    } catch (...) {
        sessionFailure = std::current_exception();
    }
    if (sessionFailure && live->running()) {
        LOG_ERROR << "edge session failed: node=" << identity.nodeId << " error=" << ruvia::exception_text(sessionFailure);
    }
    live->stop();
    try {
        co_await scope.join();
    } catch (...) {
        if (!sessionFailure) {
            sessionFailure = std::current_exception();
        }
    }
    // Ruvia shares the application write lane between Binary and Close.
    // A rejection stops egress first, then waits for its in-flight write.
    if (rejected && !sessionFailure) {
        try {
            co_await socket.close({ .code_ = kProtocolError, .reason_ = "invalid envelope" });
        } catch (...) {
            sessionFailure = std::current_exception();
        }
    }
    try {
        co_await GatewayProcessor::closeSession(c, identity);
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
            co_await GatewayProcessor::databaseTimeMilliseconds(live.context)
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

auto GatewayRuntime::requestDrain(const std::shared_ptr<LiveSession>& live) -> void {
    live->queuesPending = true;
    requestFlush(live);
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
        const auto renewed = co_await GatewayProcessor::renewSession(live->context, live->identity);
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
            requestDrain(current);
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
        const auto queues = GatewayProcessor::egressQueues(session.nodeId);
        while (live->running() && live->flushPending) {
            live->flushPending = false;
            const bool drain = std::exchange(live->queuesPending, false);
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
                if (!drain) {
                    if (replies == 0) {
                        break;
                    }
                    continue;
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
        auto item = co_await GatewayProcessor::takeQueuedEnvelope(c, live->identity, key);
        if (!item) {
            break;
        }
        if (!item->deliver) {
            // 一个合并唤醒可能覆盖整条队列。无效前缀填满本批也不能阻塞后面的任务。
            if (count + 1 == limit && sent == 0) {
                requestDrain(live);
            }
            continue;
        }
        if (!live->running()) {
            co_await GatewayProcessor::returnUndelivered(c, live->identity.nodeId, key, *item);
            break;
        }
        // 节点收到新配置后会立即按它上报，先使会话缓存的当前配置过期。
        if (item->envelope.has_config_begin()) {
            live->acquisition.invalidate();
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
            co_await GatewayProcessor::returnUndelivered(c, live->identity.nodeId, key, *item);
            std::rethrow_exception(failure);
        }
        ++sent;
        if (slot) {
            break;
        }
    }
    co_return sent;
}

auto GatewayRuntime::handle(const std::shared_ptr<LiveSession>& live, const pb::Envelope& input) -> ruvia::task<void> {
    auto& c = live->context;
    auto& session = live->session;
    // 探测通过或上一条完成后才能取下一条；心跳兜底检查遗漏的唤醒。
    if (input.has_pong() && live->commandProbeNonce != 0 && input.pong().nonce() == live->commandProbeNonce) {
        live->commandProbeTimer.cancel();
        live->commandProbeNonce = 0;
        live->commandProbeReady = true;
        live->commandProbeConfirmedAt = std::chrono::steady_clock::now();
        live->queuesPending = true;
    }
    if (GatewayProtocol::completesInFlightCommand(input, live->command.id)) {
        live->command.clear();
        live->queuesPending = true;
    }
    if (input.has_vpn_config_result() && !live->vpn.id.empty() && input.vpn_config_result().request_id() == live->vpn.id) {
        live->vpn.clear();
        live->queuesPending = true;
    }
    if (input.has_heartbeat()) {
        live->queuesPending = true;
    }
    if (input.has_firmware_chunk_request()) {
        co_await sendFirmwareChunk(c, session, input.firmware_chunk_request());
        co_return;
    }
    auto projected = co_await GatewayProcessor::acceptPayload(c, live->identity, live->acquisition, input, session.capabilitySeen, session.configSentAtMs);
    if (!live->running()) {
        co_return;
    }
    if (!projected.sample && !input.has_telemetry_batch()) {
        acknowledge(*live, input);
        co_return;
    }
    telemetry::Receipt receipt;
    if (projected.sample) {
        auto& buffer = c.worker_state<telemetry::Buffer>();
        while (!buffer.claim(projected.sample->deviceId)) {
            co_await buffer.waitForTurn(projected.sample->deviceId, live->scope.token());
            if (!live->running()) {
                co_return;
            }
        }
        receipt = buffer.submit(std::span(&*projected.sample, 1));
    }
    pb::Envelope reply;
    (void)GatewayProtocol::acknowledgePayload(session, input, reply, service::message::utcNowMilliseconds());
    live->commits.track(std::move(receipt), confirm(live, std::move(projected.completedUpload), std::move(reply)));
}

auto GatewayRuntime::confirm(std::shared_ptr<LiveSession> live, std::string completedUpload, pb::Envelope reply) -> ruvia::task<void> {
    if (!completedUpload.empty()) {
        using acquisition::TelemetryUploads;
        co_await TelemetryUploads::finish(ruvia::redis(live->context), completedUpload, TelemetryUploads::Outcome::Committed);
    }
    if (!live->running()) {
        co_return;
    }
    if (reply.has_telemetry_ack()) {
        GatewayProtocol::commitTelemetry(live->session, reply.telemetry_ack().accepted_record_ids(0), service::message::utcNowMilliseconds());
    }
    respond(*live, reply);
    requestFlush(live);
}

auto GatewayRuntime::acknowledge(LiveSession& live, const pb::Envelope& input) -> void {
    pb::Envelope reply;
    if (GatewayProtocol::acknowledgePayload(live.session, input, reply, service::message::utcNowMilliseconds())) {
        respond(live, reply);
    }
}

auto GatewayRuntime::respond(LiveSession& live, pb::Envelope& reply) -> void {
    GatewayProtocol::stampEnvelope(live.session, reply, service::infra::nextUuidV7(live.context.worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds());
    GatewayProtocol::enqueue(live.session, reply);
}

auto GatewayRuntime::sendFirmwareChunk(
    ruvia::upgraded_context& c,
    GatewayProtocol::Session& session,
    const pb::FirmwareChunkRequest& request
) -> ruvia::task<void> {
    if (request.request_id().size() != 16) {
        co_return;
    }
    auto chunk = co_await GatewayProcessor::firmwareChunk(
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
    if (context.worker_state<std::optional<common::WorkerIdentity>>().value().index == 0) {
        (void)co_await edge_node::FirmwareService::recoverUploads(context.worker(), directory_, stop);
    }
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
