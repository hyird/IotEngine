#include "service/features/edge/gateway/gateway.runtime.h"

#include <exception>
#include <optional>
#include <stdexcept>
#include <system_error>
#include <utility>

#include <ruvia/redis_executor.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/worker_timer.h>

#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/features/edge/control/control.processor.h"
#include "service/features/edge/gateway/gateway.processor.h"
#include "service/features/edge/gateway/gateway.transport.h"
#include "service/features/edge/node_snapshot/node_snapshot.processor.h"
#include "service/features/edge/projection/projection.processor.h"
#include "service/features/edge/task_result/task_result.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::edge::gateway {
namespace {

struct WriteTurn final {
    ruvia::pool_lease_scheduler& writer;

    ~WriteTurn() { writer.release(0); }
};

} // namespace

void GatewayRuntime::InFlight::clear() noexcept {
    timer.cancel();
    id.clear();
    version = 0;
}

GatewayRuntime::LiveSession::LiveSession(ruvia::upgraded_context& connection, ruvia::websocket& peer, GatewayProtocol::Session& state, const ConnectionIdentity& owner, ruvia::task_group& tasks)
    : context(connection), socket(peer), session(state), identity(owner), scope(tasks),
      acquisition(owner.nodeId, owner.epoch), commits(connection.worker(), tasks, connection.worker_state<telemetry::Buffer>(), [this](std::string_view reason) {
          if (running()) {
              LOG_ERROR << "edge telemetry commit failed: node=" << identity.nodeId << " error=" << reason;
          }
          abort();
      }),
      queues(GatewayProcessor::egressQueues(owner.nodeId)), writer(1, connection.worker()), projectionFinished(connection.worker()) {}

bool GatewayRuntime::LiveSession::running() const noexcept {
    return !scope.stop_requested() && !connectionStop.stop_requested() && !workerStop.stop_requested();
}

void GatewayRuntime::LiveSession::stop() noexcept {
    scope.request_stop();
    (void)writer.close();
    projectionFinished.notify();
    renewalTimer.cancel();
    commandProbeTimer.cancel();
    configuration.clear();
    projectionFinished.close();
    command.clear();
    vpn.clear();
}

void GatewayRuntime::LiveSession::abort() noexcept {
    if (!scope.stop_requested()) {
        stop();
        socket.abort();
    }
}

ruvia::task<bool> GatewayRuntime::waitForEnrollmentChange(ruvia::upgraded_context& c, ruvia::websocket& socket, GatewayProtocol::Session& session, ruvia::stop_token changed) {
    const ruvia::stop_group readStop({ c.stop_token(), changed });
    pb::Envelope pending;
    while (!changed.stop_requested()) {
        std::optional<ruvia::websocket_message> message;
        try {
            message = co_await socket.read({ .stop_token_ = readStop.token() });
        } catch (const std::system_error& error) {
            if (error.code() != std::errc::operation_canceled || !changed.stop_requested()) {
                throw;
            }
            break;
        }
        if (!message) {
            co_return false;
        }
        if (!message->is_binary() || !GatewayProtocol::decodePendingHeartbeat(message->text(), pending, session)) {
            co_await socket.close({ .code_ = kProtocolError, .reason_ = "invalid pending heartbeat" });
            co_return false;
        }
        session.inboundSequence = pending.sequence();
        session.activeRevision = pending.heartbeat().active_config_version();

        auto heartbeat = makeEnvelope(c, session);
        auto* heartbeatAck = heartbeat.mutable_heartbeat_ack();
        heartbeatAck->set_platform_time_ms(service::message::utcNowMilliseconds());
        heartbeatAck->set_nonce(pending.heartbeat().nonce());
        try {
            heartbeatAck->set_database_time_ms(co_await GatewayProcessor::databaseTimeMilliseconds(c));
        } catch (const std::exception& error) {
            LOG_ERROR << "pending edge heartbeat database time sample failed: " << error.what();
        }
        if (!heartbeatAck->has_database_time_ms()) {
            co_await socket.close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "database time sample unavailable" });
            co_return false;
        }
        co_await send(socket, heartbeat);
    }
    co_return !c.stop_token().stop_requested() && !c.worker_stop_token().stop_requested();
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
    auto& directory = *c.worker_state<std::shared_ptr<SessionDirectory>>();
    const auto epoch = GatewayProcessor::newSessionEpoch();
    std::optional<SessionDirectory::Opening> opening(std::in_place, directory, input.hello().imei(), c.worker());
    if (!co_await opening->ready(c.stop_token())) {
        co_return;
    }
    auto [nodeId, approved] = co_await projection::NodeSnapshotProjection::saveHello(c, input.hello(), epoch, service::message::utcNowMilliseconds());
    if (nodeId.empty()) {
        co_await socket.close({ .reason_ = "registration removed" });
        co_return;
    }
    auto session = GatewayProtocol::makeSession(nodeId, input.platform_id(), approved ? epoch : GatewayProcessor::newSessionEpoch());
    session.activeRevision = input.hello().last_applied_config_version();
    if (!approved) {
        opening.reset();
        session.inboundSequence = input.sequence();
        auto reply = makeEnvelope(c, session);
        GatewayProtocol::enrollmentPending(reply);
        co_await send(socket, reply);

        for (;;) {
            // 覆盖 Hello 写回至监听建立之间的审批；之后仅在变更通知到达时复核。
            SessionDirectory::EnrollmentWatch enrollment(directory, nodeId);
            opening.emplace(directory, input.hello().imei(), c.worker());
            if (!co_await opening->ready(c.stop_token())) {
                co_return;
            }
            const auto refreshed = co_await GatewayProcessor::loadEnrollment(c, input.hello().imei(), epoch);
            if (nodeId != refreshed.nodeId) {
                opening.reset();
                co_await socket.close({ .reason_ = "registration removed" });
                co_return;
            }
            if (refreshed.approved) {
                break;
            }
            opening.reset();
            if (!co_await waitForEnrollmentChange(c, socket, session, enrollment.token())) {
                co_return;
            }
        }
        session = GatewayProtocol::approveSession(session, nodeId, epoch);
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
            .wake = [weak](QueueSet queues) {
                if (const auto current = weak.lock()) {
                    if (queues.test(queueIndex(Queue::Configuration))) {
                        // 新设备还不在反向索引里，实际快照入队也要失效。
                        current->acquisition.invalidate();
                        current->configurationChanged = false;
                    }
                    current->queuesPending |= queues;
                    requestFlush(current);
                }
            },
            .changed = [weak] {
                if (const auto current = weak.lock()) {
                    current->acquisition.invalidate();
                    // 写入者会主动发布快照，不能在它之前抢建一个无操作者的版本。
                    // 未收到下发通知时，下一次状态上报只核对这一次变更。
                    current->configurationChanged = true;
                }
            },
            .replaced = [weak] {
                if (const auto current = weak.lock()) {
                    current->abort();
                }
            },
        };
        co_await registration.bind(c, std::move(callbacks));
        opening.reset();
        scheduleRenewal(live);
        // Reliable per-node queues may already contain work from while the
        // node was offline; connection establishment is itself a wakeup.
        live->queuesPending.set();
        requestFlush(live);
        for (;;) {
            // 业务投影或提交跟不上时停止预读，由 TCP 把背压传给节点。
            while (live->running() && live->inbound.size() >= LiveSession::kReadAhead) {
                (void)co_await live->projectionFinished.wait({ .stop_token_ = live->connectionStop });
            }
            if (!live->running()) {
                break;
            }
            const auto message = co_await socket.read();
            if (!message) {
                break;
            }
            const auto inbound = message->is_binary() ? GatewayProtocol::decodeInbound(message->text(), input, session) : GatewayProtocol::Inbound::Reject;
            if (inbound == GatewayProtocol::Inbound::Reject) {
                rejected = true;
                break;
            }
            if (inbound == GatewayProtocol::Inbound::IgnorePendingHeartbeat) {
                continue;
            }
            if (input.has_pong()) {
                if (live->commandProbeNonce && input.pong().nonce() == live->commandProbeNonce) {
                    live->commandProbeTimer.cancel();
                    live->commandProbeNonce = 0;
                    live->commandProbeReady = true;
                    live->commandProbeConfirmedAt = std::chrono::steady_clock::now();
                    requestDrain(live, Queue::Command);
                }
                continue;
            }
            if (!admitConfiguration(*live, input)) {
                continue;
            }
            switch (GatewayProtocol::admit(session, input, service::message::utcNowMilliseconds())) {
                case GatewayProtocol::Admission::Process:
                    live->inbound.emplace_back(std::move(input));
                    requestProjection(live);
                    break;
                case GatewayProtocol::Admission::Acknowledge:
                    acknowledge(*live, input);
                    requestFlush(live);
                    break;
                case GatewayProtocol::Admission::Ignore:
                    break;
            }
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
    if (!live->session.outbound.empty()) {
        if (ruvia::lane_lease lease{ live->flushing }) {
            live->scope.spawn(flushEgress(live, std::move(lease)));
        }
    }
    // 各队列至多一个出队者、一个在途帧。认领数据库任务时不占用 WebSocket 写通道。
    if (live->queuesPending.any()) {
        for (const auto queue : { Queue::Configuration, Queue::Terminal, Queue::SerialDebug, Queue::Command, Queue::Vpn, Queue::Task }) {
            const auto index = queueIndex(queue);
            if (live->queuesPending.test(index) && !live->draining.test(index)) {
                live->draining.set(index);
                live->scope.spawn(drain(live, queue));
            }
        }
    }
}

auto GatewayRuntime::requestDrain(const std::shared_ptr<LiveSession>& live, Queue queue) -> void {
    live->queuesPending.set(queueIndex(queue));
    requestFlush(live);
}

void GatewayRuntime::requestConfigurationCheck(const std::shared_ptr<LiveSession>& live) {
    if (!live->running()) {
        return;
    }
    live->configurationChanged = false;
    live->configurationPending = true;
    requestProjection(live);
}

void GatewayRuntime::requestProjection(const std::shared_ptr<LiveSession>& live) {
    if (!live->projecting && live->running()) {
        live->projecting = true;
        live->scope.spawn(project(live));
    }
}

ruvia::task<void> GatewayRuntime::project(std::shared_ptr<LiveSession> live) {
    std::exception_ptr failure;
    try {
        while (live->running()) {
            if (std::exchange(live->configurationPending, false)) {
                const auto expired = std::exchange(live->expiredDelivery, 0);
                co_await projection::EdgeProjector::recoverConfiguration(live->context, live->acquisition);
                if (expired && live->configuration.generation == expired) {
                    live->configuration.clear();
                }
            } else if (!live->inbound.empty()) {
                co_await live->commits.available(live->scope.token());
                if (!live->running()) {
                    break;
                }
                co_await handle(live, live->inbound.front());
                if (live->inbound.size() == LiveSession::kReadAhead) {
                    live->projectionFinished.notify();
                }
                live->inbound.pop_front();
                requestFlush(live);
            } else {
                break;
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure) {
        co_await failSession(*live, failure);
    }
    live->projecting = false;
}

bool GatewayRuntime::admitConfiguration(LiveSession& live, const pb::Envelope& input) {
    auto& delivery = live.configuration;
    if (input.has_config_applied()) {
        const auto& applied = input.config_applied();
        if (!delivery.version || applied.revision() != delivery.version || applied.sha256() != delivery.id) {
            return false;
        }
    } else if (input.has_config_rejected()) {
        const auto rejected = input.config_rejected().revision();
        if (!rejected || (rejected != delivery.version && rejected != live.sendingRevision)) {
            return false;
        }
        if (rejected == live.sendingRevision) {
            live.sendingRevision = 0;
        }
    } else {
        return true;
    }
    // 在读到匹配回执时停止重投，不能让持久化等待行锁的时间计入设备响应超时。
    if (live.expiredDelivery && live.expiredDelivery == delivery.generation) {
        live.configurationPending = false;
        live.expiredDelivery = 0;
    }
    delivery.clear();
    return true;
}

void GatewayRuntime::observeConfiguration(const std::shared_ptr<LiveSession>& live, const pb::Envelope& input) {
    auto& delivery = live->configuration;
    auto& active = live->session.activeRevision;
    if (input.has_heartbeat()) {
        const auto reported = input.heartbeat().active_config_version();
        const bool changed = std::exchange(active, reported) != reported;
        if (changed) {
            live->acquisition.invalidate();
        }
        if (delivery.version != 0 && reported == delivery.version) {
            // EdgeNode 0.3.70 支持只报版本号的确认。
            delivery.clear();
        } else if (live->session.capabilitySeen && !live->sendingRevision && !delivery.version && (changed || live->configurationChanged)) {
            requestConfigurationCheck(live);
        }
    } else if (input.has_config_applied()) {
        active = input.config_applied().revision();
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
    if (envelope.has_config_commit()) {
        slot.clear();
        slot.version = envelope.config_commit().revision();
        slot.id = envelope.config_commit().sha256();
        armTimer(live, slot.timer, transport::configurationTimeout(), [generation = ++slot.generation](const auto& current) {
            auto& pending = current->configuration;
            if (pending.generation == generation && pending.version != 0) {
                // 超时只触发核对，重投开始前仍能接收原版本迟到的有效回执。
                current->expiredDelivery = generation;
                requestConfigurationCheck(current);
            }
        });
    } else if (envelope.has_vpn_config_request()) {
        slot.id = envelope.vpn_config_request().request_id();
        slot.version = envelope.vpn_config_request().config_version();
        armTimer(live, slot.timer, transport::vpnInFlightTimeout(), [generation = ++slot.generation](const auto& current) {
            if (current->vpn.generation == generation && !current->vpn.id.empty()) {
                current->vpnExpired = true;
                requestDrain(current, Queue::Vpn);
            }
        });
    } else {
        slot.id = envelope.command_request().command_id();
        const auto timeout = GatewayProtocol::commandInFlightTimeout(envelope.command_request().timeout_ms());
        armTimer(live, slot.timer, timeout, [generation = ++slot.generation](const auto& current) {
            if (current->command.generation == generation && !current->command.id.empty()) {
                current->command.clear();
                requestDrain(current, Queue::Command);
            }
        });
    }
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

ruvia::task<void> GatewayRuntime::failSession(LiveSession& live, std::exception_ptr failure) {
    if (live.running()) {
        LOG_ERROR << "edge session failed: node=" << live.identity.nodeId << " error=" << ruvia::exception_text(failure);
        if ((co_await live.writer.acquire()).has_value()) {
            const WriteTurn turn{ live.writer };
            if (live.running()) {
                live.stop();
                try {
                    co_await live.socket.close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "edge session failed" });
                } catch (...) {
                    live.socket.abort();
                }
            }
        }
    }
    std::rethrow_exception(failure);
}

auto GatewayRuntime::flushEgress(std::shared_ptr<LiveSession> live, ruvia::lane_lease lease) -> ruvia::task<void> {
    const auto active = std::move(lease);
    std::exception_ptr failure;
    try {
        if ((co_await live->writer.acquire()).has_value()) {
            const WriteTurn turn{ live->writer };
            co_await flushReplies(*live);
        }
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure) {
        co_await failSession(*live, failure);
    }
}

ruvia::task<void> GatewayRuntime::drain(std::shared_ptr<LiveSession> live, Queue queue) {
    const auto index = queueIndex(queue);
    const auto& queues = live->queues;
    std::exception_ptr failure;
    try {
        while (live->running() && live->queuesPending.test(index)) {
            live->queuesPending.reset(index);
            switch (queue) {
                case Queue::Configuration:
                    co_await drainQueue(live, queue, queues.configuration);
                    break;
                case Queue::Terminal:
                    co_await drainQueue(live, queue, queues.terminal);
                    break;
                case Queue::SerialDebug:
                    co_await drainQueue(live, queue, queues.serialDebug);
                    break;
                case Queue::Command:
                    co_await drainCommands(live);
                    break;
                case Queue::Vpn:
                    co_await drainVpn(live);
                    break;
                case Queue::Task:
                    co_await drainQueue(live, queue, queues.task);
                    break;
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }
    live->draining.reset(index);
    if (failure) {
        co_await failSession(*live, failure);
    }
}

ruvia::task<void> GatewayRuntime::flushReplies(LiveSession& live) {
    while (live.running()) {
        auto frame = GatewayProtocol::nextOutboundFrame(live.session);
        if (!frame) {
            break;
        }
        if (!frame->needsDatabaseTime) {
            co_await live.socket.binary(std::move(frame->wire));
        } else {
            pb::Envelope envelope;
            if (!protocol::decode(frame->wire, envelope)) {
                throw std::runtime_error("edge envelope decode failed");
            }
            co_await sendSessionEnvelope(live, envelope);
        }
    }
}

ruvia::task<void> GatewayRuntime::drainCommands(const std::shared_ptr<LiveSession>& live) {
    // 在途或探活期间的新命令由回执/实际到期接续，不需轮询。
    if (!live->command.id.empty() || live->commandProbeNonce != 0) {
        co_return;
    }
    if (std::exchange(live->commandProbeReady, false) &&
        std::chrono::steady_clock::now() - live->commandProbeConfirmedAt < std::chrono::seconds(2)) {
        co_await drainQueue(live, Queue::Command, live->queues.command, &live->command);
        co_return;
    }
    const auto head = co_await GatewayProcessor::commandHead(live->context, live->identity, live->queues.command);
    if (head == GatewayProcessor::CommandHead::Discarded) {
        live->queuesPending.set(queueIndex(Queue::Command));
    } else if (head == GatewayProcessor::CommandHead::Ready && live->running()) {
        // 只有可执行的队首才探活；探活成功前不认领物理命令。
        startCommandProbe(live);
        requestFlush(live);
    }
}

ruvia::task<void> GatewayRuntime::drainVpn(const std::shared_ptr<LiveSession>& live) {
    auto& slot = live->vpn;
    if (std::exchange(live->vpnExpired, false) && !slot.id.empty()) {
        co_await projection::VpnTaskEvents::expireVpn(live->context, live->identity, slot.id, slot.version);
        slot.clear();
    }
    if (slot.id.empty()) {
        co_await drainQueue(live, Queue::Vpn, live->queues.vpn, &slot);
    }
}

ruvia::task<void> GatewayRuntime::drainQueue(const std::shared_ptr<LiveSession>& live, Queue queue, std::string_view key, InFlight* slot) {
    auto& c = live->context;
    auto& session = live->session;
    constexpr int limit = 64;
    for (int count = 0; count < limit; ++count) {
        if (!live->running()) {
            co_return;
        }
        auto item = co_await GatewayProcessor::takeQueuedEnvelope(c, live->identity, key, queue);
        if (!item) {
            co_return;
        }
        if (!item->deliver) {
            continue;
        }
        auto& envelope = item->envelope;
        std::exception_ptr failure;
        bool writeStarted = false;
        try {
            // 等待写通道时还没有分配序号；接管或停机则按确定未发送结算。
            const bool waited = live->writer.leased_count() != 0;
            if ((co_await live->writer.acquire()).has_value()) {
                const WriteTurn turn{ live->writer };
                const bool recheck = waited || queue == Queue::Task || queue == Queue::Command || queue == Queue::Vpn || !session.outbound.empty();
                if (!session.outbound.empty()) {
                    co_await flushReplies(*live);
                }
                if (live->running()) {
                    // 出队时已经校验原代次。在最终租约检查之前占用序号，之后到达的回执不会越过本帧。
                    GatewayProtocol::bindQueuedEnvelope(session, envelope);
                    if (recheck) {
                        const auto owner = co_await ruvia::redis(c).get(live->identity.sessionKey);
                        if (!owner || *owner != live->identity.lease) {
                            live->abort();
                        }
                    }
                }
                if (live->running() && GatewayProcessor::queuedEnvelopeIsCurrent(envelope, live->identity, service::message::utcNowMilliseconds())) {
                    // 队列可能只剩旧连接的尾部，或者写通道等待期间节点已拒绝本版本。
                    if (queue == Queue::Configuration && !envelope.has_config_begin()) {
                        const auto revision = envelope.has_config_item() ? envelope.config_item().revision() : envelope.config_commit().revision();
                        if (!live->sendingRevision || live->sendingRevision != revision) {
                            continue;
                        }
                    }
                    if (envelope.has_config_begin()) {
                        live->configuration.clear();
                        live->sendingRevision = envelope.config_begin().revision();
                        live->acquisition.invalidate();
                    }
                    auto wire = GatewayProtocol::serialize(envelope);
                    if (queue == Queue::Task) {
                        if (!NodeCommandDispatcher::admitControl(c, envelope)) {
                            continue;
                        }
                        GatewayProtocol::trackControl(session, envelope, service::message::utcNowMilliseconds());
                    }
                    // 快速回执可能先于写协程恢复；必须在交给 socket 之前登记。
                    if (slot) {
                        trackInFlight(live, *slot, envelope);
                    } else if (envelope.has_config_commit()) {
                        live->sendingRevision = 0;
                        trackInFlight(live, live->configuration, envelope);
                    }
                    writeStarted = true;
                    co_await live->socket.binary(std::move(wire));
                }
            }
        } catch (...) {
            failure = std::current_exception();
        }
        if (failure || !writeStarted) {
            if (slot) {
                slot->clear();
            }
            co_await GatewayProcessor::returnUndelivered(c, live->identity, std::move(*item), writeStarted);
            if (failure) {
                std::rethrow_exception(failure);
            }
            continue;
        }
        if (slot) {
            co_return;
        }
    }
    // 合并通知可能覆盖整条队列，包括一整批失效前缀。
    live->queuesPending.set(queueIndex(queue));
}

auto GatewayRuntime::handle(const std::shared_ptr<LiveSession>& live, const pb::Envelope& input) -> ruvia::task<void> {
    auto& c = live->context;
    auto& session = live->session;
    if (input.has_firmware_chunk_request()) {
        co_await sendFirmwareChunk(*live, input.firmware_chunk_request());
        co_return;
    }
    auto projected = co_await GatewayProcessor::acceptPayload(c, live->identity, live->acquisition, input);
    if (!live->running()) {
        co_return;
    }
    observeConfiguration(live, input);
    if (input.has_firmware_update_result() && input.firmware_update_result().state() == pb::FIRMWARE_UPDATE_FAILED) {
        session.firmwareTransfer = {};
    }
    if (GatewayProtocol::completesInFlightCommand(input, live->command.id)) {
        live->command.clear();
        live->queuesPending.set(queueIndex(Queue::Command));
    }
    if (input.has_vpn_config_result() && !live->vpn.id.empty() && input.vpn_config_result().request_id() == live->vpn.id &&
        input.vpn_config_result().config_version() == live->vpn.version) {
        live->vpn.clear();
        live->vpnExpired = false;
        live->queuesPending.set(queueIndex(Queue::Vpn));
    }
    if (!projected.sample && !input.has_telemetry_batch()) {
        acknowledge(*live, input);
        co_return;
    }
    pb::Envelope reply;
    (void)GatewayProtocol::acknowledgePayload(session, input, reply, service::message::utcNowMilliseconds());
    co_await live->commits.track(projected.sample, confirm(live, std::move(projected.completedUpload), std::move(reply)));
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

auto GatewayRuntime::sendFirmwareChunk(LiveSession& live, const pb::FirmwareChunkRequest& request) -> ruvia::task<void> {
    if (request.request_id().size() != 16) {
        co_return;
    }
    auto chunk = co_await GatewayProcessor::firmwareChunk(live.context, live.identity, live.session.firmwareTransfer, request);
    auto reply = makeEnvelope(live.context, live.session);
    *reply.mutable_firmware_chunk() = std::move(chunk);
    GatewayProtocol::enqueue(live.session, reply);
}

} // namespace service::edge::gateway
