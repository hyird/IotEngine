#include "service/features/collector/session/session.runtime.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <utility>

#include "service/common/messaging/envelope.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/collector/dlt645/dlt645.protocol.h"
#include "service/features/collector/fins/fins.protocol.h"
#include "service/features/collector/mc/mc.protocol.h"
#include "service/features/collector/modbus/modbus.protocol.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"
#include "service/features/collector/s7/s7.protocol.h"
#include "service/features/collector/sl651/sl651.protocol.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/utils/hex.h"

namespace service::collector {

SessionRuntime::SessionRuntime(ruvia::redis_executor redis, telemetry::Buffer& buffer, common::UuidV7State& uuidState, const common::WorkerIdentity& identity, Directory& directory, Commands& commands, const SnapshotStore& snapshots, ruvia::worker_ref worker, DeadlineScheduler& scheduler, TcpTransport& tcp)
    : redis_(std::move(redis)), uuidState_(uuidState), identity_(identity), snapshots_(snapshots), worker_(std::move(worker)), lanes_(worker_), tcp_(tcp), engine_(protocols()),
      routes_(directory, identity_, connections_),
      packets_(identity_.index, engine_, connections_, routes_.index()), commands_(commands, identity_.index), buffer_(buffer), samples_(buffer), ingress_(lanes_, [this](IngressPacket packet) {
          return consumeIngress(std::move(packet));
      },
                                                                                                                                                           [this](IngressQueue::ConnectionEvent event) {
                                                                                                                                                               return consumeConnectionEvent(std::move(event));
                                                                                                                                                           }),
      deadlines_(scheduler, ingress_, [this](std::string id, std::uint64_t token) {
          return protocolDue(std::move(id), token);
      }) {}

void SessionRuntime::stop() noexcept {
    stopping_ = true;
    ingress_.stop();
    commitWaits_.request_stop();
    deadlines_.stop();
    routes_.stop();
}

auto SessionRuntime::protocols() -> ProtocolSessionFactoryRegistry {
    ProtocolSessionFactoryRegistry result;
    result.add(std::make_unique<modbus::SessionFactory>());
    result.add(std::make_unique<s7::SessionFactory>());
    result.add(std::make_unique<mc::SessionFactory>());
    result.add(std::make_unique<fins::SessionFactory>());
    result.add(std::make_unique<dlt645::SessionFactory>());
    result.add(std::make_unique<mqtt::Factory>());
    result.add(std::make_unique<sl651::SessionFactory>());
    return result;
}

void SessionRuntime::initialize(std::shared_ptr<const RuntimeSnapshot> snapshot) {
    engine_.reload(snapshot);
    tcp_.reload(*snapshot);
}

RuntimeReconcilePlan SessionRuntime::reconcile(std::shared_ptr<const RuntimeSnapshot> snapshot) {
    if (stopping_) {
        return {};
    }
    auto plan = engine_.planReconcile(*engine_.snapshot(), *snapshot);
    tcp_.reconcile(*snapshot, plan);
    engine_.reloadRetainingSessions(std::move(snapshot));
    return plan;
}

ruvia::task<void> SessionRuntime::refresh(const RuntimeReconcilePlan& plan) {
    ruvia::task_group changes(worker_);
    for (const auto& [link, target] : plan.refreshClientSessions) {
        const auto id = tcp_.connectionId(link, target);
        if (!id.empty() && connections_.network(id)) {
            changes.spawn(ingress_.run(worker_, id, refreshClient(id)));
        }
    }
    co_await changes.join();
}

ruvia::task<void> SessionRuntime::refreshClient(std::string connectionId) {
    if (!connections_.network(connectionId)) {
        co_return;
    }
    auto refresh = engine_.refreshClientSession(connectionId);
    if (!refresh) {
        co_return;
    }
    refresh->sessionEpoch = tcp_.advanceSessionEpoch(connectionId);
    refresh->retiredEpoch = connections_.advance(connectionId, refresh->sessionEpoch);
    deadlines_.disconnect(connectionId);
    routes_.refresh(*refresh);
    co_await applyActions(connectionId, refresh->retiredEpoch, std::move(refresh->retiredActions));
    debugPolls_.erase(connectionId);
    co_await finishDebugResponse(connectionId, refresh->retiredEpoch, false, "configuration_reloaded");
    failPendingForConnection(connectionId, "configuration_reloaded");
    co_await applyActions(connectionId, refresh->sessionEpoch, std::move(refresh->startedActions));
}

void SessionRuntime::received(IngressPacket packet) {
    if (!stopping_) {
        packets_.ingressReceived(packet);
        if (!ingress_.push(std::move(packet))) {
            packets_.ingressDropped(packet);
            tcp_.close(packet.connectionId, "raw_ingress_backpressure");
        }
    }
}

void SessionRuntime::connected(ProtocolConnectionInfo info) {
    if (!stopping_) {
        connections_.opened(info);
        packets_.connectionOpened(info);
        ingress_.push({ .connected = true, .info = std::move(info), .reason = {} });
    }
}

void SessionRuntime::disconnected(std::string connectionId, std::string reason) {
    if (stopping_) {
        return;
    }
    auto info = connections_.closed(connectionId);
    if (!info) {
        return;
    }
    routes_.offline(connectionId, info->sessionEpoch);
    packets_.connectionClosed(*info, reason);
    ingress_.push({ .connected = false, .info = std::move(*info), .reason = std::move(reason) });
}

ruvia::task<void> SessionRuntime::protocolDue(std::string connectionId, std::uint64_t token) {
    packets_.deadlineFired(connectionId, token);
    auto actions = engine_.deadline(connectionId, token);
    if (actions.empty()) {
        packets_.deadlineUnresolved(connectionId);
    }
    const auto epoch = connections_.session(connectionId).value_or(0);
    co_await applyActions(std::move(connectionId), epoch, std::move(actions));
}

ruvia::task<void> SessionRuntime::dispatch(message::ProtocolTask task, bool high) {
    if (stopping_) {
        commands_.failUndeliverable(std::move(task), "engine_device_offline", {});
        co_return;
    }
    packets_.discoveryRequested(task);
    if (task.kind == "discovery" && task.connectionId.empty()) {
        const auto connections = tcp_.connectionIds(task.linkId);
        if (connections.empty()) {
            packets_.discoveryUnavailable(task);
            commands_.failUndeliverable(std::move(task), "discovery_no_connections", {});
            co_return;
        }
        commands_.startBroadcast(task, connections.size());
        packets_.broadcastStarted(task, connections.size());
        ruvia::task_group targets(worker_);
        for (const auto& id : connections) {
            targets.spawn(ingress_.run(worker_, id, dispatchTarget(task, high, id)));
        }
        co_await targets.join();
        co_return;
    }
    if (task.connectionId.empty()) {
        commands_.failUndeliverable(std::move(task), "connection_route_missing", {});
        co_return;
    }
    co_await ingress_.run(worker_, task.connectionId, dispatchTarget(task, high, task.connectionId));
}

bool SessionRuntime::canSend(const message::ProtocolTask& task, std::string_view connectionId, std::uint64_t epoch) const {
    if (!epoch || (!task.connectionId.empty() && (task.connectionId != connectionId || task.sessionEpoch != epoch))) {
        return false;
    }
    if (task.kind == "discovery") {
        // 探测针对链路，尚无设备路由；广播子任务也必须留在创建它的连接代次。
        return !stopping_ && connections_.live(connectionId, epoch);
    }
    return engine_.matchesExecution(task, *snapshots_.current()) && routes_.current(task.deviceId, connectionId, epoch);
}

ruvia::task<void> SessionRuntime::dispatchTarget(message::ProtocolTask& task, bool high, std::string connectionId) {
    const auto makeCommand = [&](std::string id) {
        return ProtocolCommand{
            .id = std::move(id),
            .deviceId = task.deviceId,
            .deviceCode = task.deviceCode,
            .transport = task.transport,
            .kind = task.kind,
            .protocol = task.protocol,
            .payload = utils::fromHex(task.payload),
            .readbackPayload = utils::fromHex(task.readbackPayload),
            .expectedReadbackData = utils::fromHex(task.expectedReadbackData),
            .expectedValue = task.expectedValue,
            .elements =
                [&task] {
                    std::vector<CommandElementValue> elements;
                    elements.reserve(task.elements.size());
                    for (const auto& [elementId, value] : task.elements) {
                        elements.push_back({ elementId, value });
                    }
                    return elements;
                }(),
            .mqttMessageId = task.mqttMessageId,
            .highPriority = high,
            .expectsResponse = task.expectsResponse,
            .timeout = std::chrono::milliseconds(
                std::clamp<std::int64_t>(task.responseTimeoutMs, 100, 60000)
            )
        };
    };
    const auto epoch = connections_.session(connectionId);
    if (task.connectionId.empty()) {
        const auto childId = service::infra::nextUuidV7(uuidState_);
        commands_.addBroadcastTarget(childId, task.messageId);
        packets_.broadcastTarget(task, connectionId, childId);
        if (!epoch || !canSend(task, connectionId, *epoch)) {
            finishCommand(childId, false, "engine_device_offline");
            co_return;
        }
        co_await applyActions(connectionId, *epoch, engine_.execute(connectionId, makeCommand(childId)));
        co_return;
    }
    // 接收队列可能排在配置刷新或设备重新注册之后；编码前先核对执行版本。
    if (!epoch || !canSend(task, connectionId, *epoch)) {
        commands_.failUndeliverable(std::move(task), "stale_session_epoch", connections_.remoteAddress(connectionId));
        co_return;
    }
    if (task.expired(message::utcNowMilliseconds())) {
        commands_.failUndeliverable(std::move(task), "dispatch_deadline_expired", connections_.remoteAddress(connectionId));
        co_return;
    }
    auto command = makeCommand(task.messageId);
    packets_.discoveryStarted(task);
    commands_.track(std::move(task));
    co_await applyActions(connectionId, *epoch, engine_.execute(connectionId, std::move(command)));
}

auto SessionRuntime::consumeConnectionEvent(IngressQueue::ConnectionEvent event) -> ruvia::task<void> {
    const auto& connectionId = event.info.connectionId;
    try {
        if (event.connected) {
            if (!connections_.activate(event.info)) {
                packets_.staleConnection(event.info);
                co_return;
            }
            auto actions = engine_.connected(event.info);
            if (auto* session = dynamic_cast<mqtt::Session*>(engine_.session(connectionId))) {
                // 已排队的连接事件可能晚于 EOF，不能再用旧连接打开日志。
                if (!connections_.live(connectionId, event.info.sessionEpoch)) {
                    co_return;
                }
                auto fields = co_await mqtt::loadSession(redis_, session->identity());
                if (!connections_.live(connectionId, event.info.sessionEpoch)) {
                    co_return;
                }
                // Only an explicit reassignment of this Broker + Client ID needs
                // a one-off clean CONNECT. Normal reconnects retain the queue.
                if (session->restore(std::move(fields))) {
                    actions = session->connected();
                }
            }
            co_await applyActions(connectionId, event.info.sessionEpoch, std::move(actions));
        } else if (connections_.session(connectionId) == event.info.sessionEpoch) {
            auto actions = engine_.disconnected(connectionId, event.reason);
            // EOF 已摘除公开路由；这里按连接顺序清理协议代次和在途命令。
            co_await finishDebugResponse(connectionId, event.info.sessionEpoch, false, event.reason);
            deadlines_.disconnect(connectionId);
            connections_.retire(connectionId, event.info.sessionEpoch);
            routes_.disconnect(connectionId, event.info.sessionEpoch);
            co_await applyActions(connectionId, event.info.sessionEpoch, std::move(actions));
            failPendingForConnection(connectionId, event.reason);
        }
    } catch (const std::exception& error) {
        LOG_ERROR << "[Collector] connection_event_failed: connection_id=" << connectionId << " " << error.what();
        if (event.connected) {
            tcp_.close(connectionId, "connection_event_failed");
        }
    } catch (...) {
        LOG_ERROR << "[Collector] connection_event_failed: connection_id=" << connectionId << " unknown error";
        if (event.connected) {
            tcp_.close(connectionId, "connection_event_failed");
        }
    }
    if (!event.connected && !connections_.session(connectionId)) {
        debugPolls_.erase(connectionId);
    }
}

auto SessionRuntime::consumeIngress(IngressPacket packet) -> ruvia::task<void> {
    if (connections_.session(packet.connectionId) != packet.sessionEpoch ||
        !engine_.contains(packet.connectionId)) {
        packets_.ingressRejected(packet);
        co_return;
    }
    const bool mqttSession = dynamic_cast<mqtt::Session*>(engine_.session(packet.connectionId)) != nullptr;
    if (mqttSession && !connections_.live(packet.connectionId, packet.sessionEpoch)) {
        co_return;
    }
    std::string failure;
    try {
        auto actions = engine_.consume(packet);
        const auto pendingDebug = debugPendingSends_.find(packet.connectionId);
        const bool pending = pendingDebug != debugPendingSends_.end() && pendingDebug->second.sessionEpoch == packet.sessionEpoch;
        std::string inputAcquisition;
        if (pending) {
            inputAcquisition = pendingDebug->second.acquisitionId;
        }
        for (auto& action : actions) {
            if (action.kind == ProtocolActionKind::ObserveParsed || action.kind == ProtocolActionKind::PublishParsed) {
                if (action.parsed.acquisitionId.empty()) {
                    if (inputAcquisition.empty()) {
                        inputAcquisition = service::infra::nextUuidV7(uuidState_);
                    }
                    action.parsed.acquisitionId = inputAcquisition;
                }
                if (pending && (action.parsed.acquisitionId == pendingDebug->second.acquisitionId || (!action.commandId.empty() && action.commandId == pendingDebug->second.causationId))) {
                    action.replyToPacketId = pendingDebug->second.messageId;
                }
            }
        }
        // 完整解析帧在 PublishParsed 中记录；同一网络读取不能再记录一遍。
        // 非完整帧（包括分片、握手和解析失败）仍保留传输层原文。
        if (engine_.snapshot()->isDebugLink(packet.linkId)) {
            const bool completeFrame = std::any_of(actions.begin(), actions.end(), [&](const auto& action) {
                return (action.kind == ProtocolActionKind::PublishParsed ||
                        action.kind == ProtocolActionKind::ObserveParsed) &&
                    std::ranges::any_of(action.parsed.rawPayloads, [&](const auto& raw) {
                           return *raw == packet.payload;
                       });
            });
            if (!completeFrame) {
                // 调试记录也会挂起，不能让并发命令取走入站确认的前置写入。
                if (mqttSession && !co_await checkpointMqtt(packet.connectionId, packet.sessionEpoch)) {
                    co_return;
                }
                if (inputAcquisition.empty()) {
                    inputAcquisition = service::infra::nextUuidV7(uuidState_);
                }
                co_await captureDebug(packet.linkId, packet.connectionId, packet.sessionEpoch, packet.remoteAddress, "RX", packet.payload, packet.occurredAtMs, {}, false, packet.messageId, "received", {}, {}, {}, inputAcquisition);
            }
        }
        co_await applyActions(packet.connectionId, packet.sessionEpoch, std::move(actions));
        co_return;
    } catch (const std::exception& error) {
        failure = error.what();
    } catch (...) {
        failure = "unknown_protocol_exception";
    }
    // 已接收响应可能已经撤销命令期限。投递失败必须清理会话，不能留下没有回执的命令。
    if (mqttSession || dynamic_cast<sl651::Session*>(engine_.session(packet.connectionId))) {
        tcp_.close(packet.connectionId, mqttSession ? "mqtt_ingress_failed" : "sl651_ingress_failed");
    }
    LOG_ERROR << "[Collector] ingress_processing_failed: connection_id=" << packet.connectionId << " " << failure;
    packets_.ingressFailed(packet, failure);
}

ruvia::task<bool> SessionRuntime::checkpointMqtt(const std::string& connectionId, std::uint64_t sessionEpoch) {
    auto* session = dynamic_cast<mqtt::Session*>(engine_.session(connectionId));
    if (!session || !connections_.live(connectionId, sessionEpoch)) {
        co_return false;
    }
    if (!session->hasChanges()) {
        co_return true;
    }
    try {
        co_await mqttSessions_.commit(session->identity(), session->takeChanges());
    } catch (const std::exception& error) {
        // 检查点可能已生效，不能重发；先结算在途命令，不能把异常带出本连接的处理队列。
        LOG_ERROR << "[Collector] mqtt_checkpoint_failed: connection_id=" << connectionId << " " << error.what();
        if (connections_.session(connectionId) == sessionEpoch) {
            failPendingForConnection(connectionId, "mqtt_checkpoint_failed");
            if (connections_.live(connectionId, sessionEpoch)) {
                tcp_.close(connectionId, "mqtt_checkpoint_failed");
            }
        }
        co_return false;
    }
    co_return connections_.live(connectionId, sessionEpoch);
}

ruvia::task<void> SessionRuntime::applyActions(std::string connectionId, std::uint64_t sessionEpoch, std::vector<ProtocolAction> actions) {
    // 命令和上报确认产生的状态也必须先于对应的报文提交。
    if (auto* session = dynamic_cast<mqtt::Session*>(engine_.session(connectionId)); session && session->hasChanges() && !co_await checkpointMqtt(connectionId, sessionEpoch)) {
        co_return;
    }
    const auto* network = connections_.network(connectionId);
    const bool debug = network && engine_.snapshot()->isDebugLink(network->linkId);
    std::vector<message::ParsedDeviceMessage> batch;
    Publication pending;
    for (auto& action : actions) {
        if (action.connectionId.empty()) {
            action.connectionId = connectionId;
        }
        if (action.commandId.empty() && !action.acquisitionId.empty() && !action.deviceId.empty() &&
            (action.kind == ProtocolActionKind::Send || action.kind == ProtocolActionKind::ObserveParsed)) {
            const auto* current = connections_.network(connectionId);
            if (engine_.snapshot()->isDebugLink(current ? current->linkId : action.parsed.linkId)) {
                debugPolls_[connectionId].insert_or_assign(action.deviceId, action.acquisitionId);
            }
        }
        if (action.responseSuccess.has_value()) {
            const auto failure = std::find_if(actions.begin(), actions.end(), [](const auto& value) {
                return value.kind == ProtocolActionKind::FailCommand || value.kind == ProtocolActionKind::Close;
            });
            co_await finishDebugResponse(action.connectionId, sessionEpoch, *action.responseSuccess, failure == actions.end() ? std::string_view{} : std::string_view(failure->reason));
        }
        switch (action.kind) {
            case ProtocolActionKind::FinishAcquisition: {
                bool recorded = false;
                if (const auto polls = debugPolls_.find(connectionId); polls != debugPolls_.end()) {
                    recorded = std::erase_if(polls->second, [&](const auto& device) {
                                   return device.second == action.acquisitionId;
                               }) != 0;
                    if (polls->second.empty()) {
                        debugPolls_.erase(polls);
                    }
                }
                if (!action.acquisitionSummary || debug || recorded) {
                    co_await CollectorPacketProcessor::completeAcquisition(redis_, identity_.channels, action);
                }
                break;
            }
            case ProtocolActionKind::Send:
                co_await sendDirect(
                    action.connectionId,
                    sessionEpoch,
                    std::move(action.bytes),
                    action.commandId,
                    action.acquisitionId,
                    action.replyToPacketId
                );
                break;
            case ProtocolActionKind::Close: {
                co_await finishDebugResponse(action.connectionId, sessionEpoch, false, action.reason);
                packets_.protocolClosed(action);
                tcp_.close(action.connectionId, action.reason.empty() ? "protocol_closed" : action.reason);
                break;
            }
            case ProtocolActionKind::BindDevice:
                if (const auto* bound = routes_.index().bindings(action.connectionId, sessionEpoch); bound && bound->contains(action.deviceId)) {
                    break;
                }
                if (routes_.bind(action, sessionEpoch)) {
                    packets_.deviceBound(action);
                }
                break;
            case ProtocolActionKind::ObserveParsed:
            case ProtocolActionKind::DiscardCollection:
            case ProtocolActionKind::PublishParsed: {
                auto& sample = action.parsed;
                const auto& scope = sample.packetScope;
                if (action.parsed.acquisitionId.empty()) {
                    action.parsed.acquisitionId = action.commandId.empty() ? service::infra::nextUuidV7(uuidState_) : action.commandId;
                }
                if (!action.acquisitionSummary && engine_.snapshot()->isDebugLink(sample.linkId)) {
                    while (sample.rawPacketIds.size() < sample.rawPayloads.size()) {
                        sample.rawPacketIds.push_back(service::infra::nextUuidV7(uuidState_));
                    }
                    const bool restricted = scope && scope->devices.size() != 1;
                    if (restricted && batch.empty()) {
                        // 整包原文只记一次到链路，设备调试只展示自己的解析结果。
                        co_await captureDebug(sample.linkId, action.connectionId, sessionEpoch, "", "RX", *sample.rawPayloads.front(), sample.occurredAtMs, {}, false, {}, "transport_only", {}, nullptr, {}, service::infra::nextUuidV7(uuidState_));
                    }
                    std::size_t rawIndex = 0;
                    for (const auto& raw : action.parsed.rawPayloads) {
                        const auto& rawId = action.parsed.rawPacketIds[rawIndex++];
                        co_await captureDebug(action.parsed.linkId, action.connectionId, sessionEpoch, "", "RX", restricted ? std::span<const std::uint8_t>{} : std::span<const std::uint8_t>(*raw), action.parsed.occurredAtMs, action.parsed.deviceId, restricted, rawId, action.kind == ProtocolActionKind::DiscardCollection ? "acquisition_partial" : action.kind == ProtocolActionKind::PublishParsed ? "acquisition_success"
                                                                                                                                                                                                                                                                                                                                                                                                            : "received",
                                              action.reason,
                                              rawIndex == action.parsed.rawPayloads.size() ? action.parsed.report.get() : nullptr,
                                              action.replyToPacketId,
                                              action.acquisitionId.empty() ? action.parsed.acquisitionId : action.acquisitionId);
                    }
                }
                if (action.kind == ProtocolActionKind::PublishParsed) {
                    packets_.parsed(sample, sessionEpoch);
                    const auto count = scope ? scope->records : 1;
                    if (action.publicationToken) {
                        pending.confirmations.reserve(count);
                        pending.confirmations.push_back({ action.publicationToken, sample.rawPacketIds.empty() ? std::string{} : sample.rawPacketIds.front(), sample.acquisitionId });
                    }
                    std::span<message::ParsedDeviceMessage> records{ &sample, 1 };
                    if (count > 1) {
                        batch.reserve(count);
                        batch.push_back(std::move(sample));
                        if (batch.size() != count) {
                            break;
                        }
                        records = batch;
                    }
                    // 调试写入和接管都可能挂起。整包最后一次核对到入队之间不让出 Worker。
                    for (std::size_t index = 0; index < records.size();) {
                        const auto& id = records[index].deviceId;
                        if (buffer_.claim(id)) {
                            ++index;
                            continue;
                        }
                        if (!connections_.live(connectionId, sessionEpoch)) {
                            co_return;
                        }
                        co_await buffer_.waitForTurn(id, commitWaits_.token());
                        if (!connections_.live(connectionId, sessionEpoch)) {
                            co_return;
                        }
                        index = 0;
                    }
                    publish(connectionId, sessionEpoch, records, std::exchange(pending, {}));
                    batch.clear();
                }
                break;
            }
            case ProtocolActionKind::CompleteCommand:
            case ProtocolActionKind::FailCommand: {
                const bool success = action.kind == ProtocolActionKind::CompleteCommand;
                if (debugCommands_.contains(action.commandId)) {
                    co_await CollectorPacketProcessor::completeAcquisition(redis_, identity_.channels, action);
                }
                co_await finishDebugResponse(action.connectionId, sessionEpoch, success, success ? std::string_view{} : action.reason, action.commandId);
                const auto* task = commands_.taskForCausation(action.commandId);
                packets_.commandCompleted(action, task, success);
                finishCommand(action.commandId, success, action.reason);
                break;
            }
            case ProtocolActionKind::ScheduleDeadline:
                if (action.pollAt) {
                    deadlines_.schedule(action.connectionId, action.deadlineToken, *action.pollAt, [this] {
                        return buffer_.deferPoll();
                    });
                } else {
                    deadlines_.schedule(action.connectionId, action.deadlineToken, ruvia::deadline_after(action.deadlineAfter));
                }
                break;
            case ProtocolActionKind::CancelDeadline:
                deadlines_.cancel(action.connectionId, action.deadlineToken);
                break;
        }
    }
}

void SessionRuntime::publish(const std::string& connectionId, std::uint64_t sessionEpoch, std::span<message::ParsedDeviceMessage> samples, Publication publication) {
    if (publication.confirmations.empty()) {
        samples_.offer(samples, sessionEpoch);
        return;
    }
    publication.sessionEpoch = sessionEpoch;
    publication.receipt = samples_.submit(samples, sessionEpoch);
    const auto [queue, idle] = publications_.try_emplace(connectionId);
    queue->second.push_back(std::move(publication));
    if (idle) {
        lanes_.spawn(awaitCommits(connectionId));
    }
}

ruvia::task<void> SessionRuntime::awaitCommits(std::string connectionId) {
    const auto entry = publications_.find(connectionId);
    auto& queue = entry->second;
    while (!queue.empty()) {
        std::vector<Publication> committed;
        std::string failure;
        try {
            // 同一事务的回执一起完成，合并成一次确认。
            do {
                co_await queue.front().receipt.wait(commitWaits_.token());
                committed.push_back(std::move(queue.front()));
                queue.pop_front();
            } while (!queue.empty() && queue.front().receipt.ready());
        } catch (const std::exception& error) {
            failure = error.what();
        }
        if (stopping_) {
            break;
        }
        if (!committed.empty()) {
            co_await ingress_.run(worker_, connectionId, acknowledge(connectionId, std::move(committed)));
        }
        if (!failure.empty()) {
            // 未确认的上报由设备或 Broker 在重连后重发，已提交的按标识去重。
            const auto epoch = queue.front().sessionEpoch;
            LOG_ERROR << "[Collector] publication_rejected: connection_id=" << connectionId << " " << failure;
            std::erase_if(queue, [epoch](const auto& publication) {
                return publication.sessionEpoch == epoch;
            });
            if (connections_.session(connectionId) == epoch) {
                tcp_.close(connectionId, "publication_rejected");
            }
        }
    }
    publications_.erase(entry);
}

ruvia::task<void> SessionRuntime::acknowledge(std::string connectionId, std::vector<Publication> committed) {
    const auto epoch = committed.back().sessionEpoch;
    if (connections_.session(connectionId) != epoch || !connections_.live(connectionId, epoch)) {
        co_return;
    }
    try {
        std::vector<ProtocolAction> actions;
        for (const auto& publication : committed) {
            if (publication.sessionEpoch != epoch) {
                continue;
            }
            for (const auto& confirmation : publication.confirmations) {
                for (auto& action : engine_.parsedPublished(connectionId, confirmation.token)) {
                    if (action.acquisitionId.empty()) {
                        action.acquisitionId = confirmation.acquisitionId;
                    }
                    action.replyToPacketId = confirmation.packetId;
                    actions.push_back(std::move(action));
                }
            }
        }
        co_await applyActions(connectionId, epoch, std::move(actions));
    } catch (const std::exception& error) {
        LOG_ERROR << "[Collector] acknowledgement_failed: connection_id=" << connectionId << " " << error.what();
        tcp_.close(connectionId, "acknowledgement_failed");
    }
}

ruvia::task<void> SessionRuntime::captureDebug(std::string_view linkId, std::string_view connectionId, std::uint64_t sessionEpoch, std::string_view address, std::string_view direction, std::span<const std::uint8_t> bytes, std::int64_t timestamp, std::string_view knownDevice, bool deviceOnly, std::string_view eventId, std::string_view status, std::string_view reason, const message::PointReport* report, std::string_view replyToPacketId, std::string_view acquisitionId) {
    // 只有链路或其设备开启调试时才做设备归属与存储；其余报文不进入调试路径。
    const auto snapshot = engine_.snapshot();
    if (!snapshot->isDebugLink(linkId)) {
        co_return;
    }
    const auto* link = snapshot->findLink(linkId);
    if (!link) {
        co_return;
    }
    const bool current = connections_.session(connectionId) == sessionEpoch;
    const auto* connection = current ? connections_.network(connectionId) : nullptr;
    const auto peerAddress = !address.empty() ? std::string(address) : connection ? connection->remoteAddress
                                                                                  : std::string{};
    const auto& routes = routes_.index();
    const auto* selected = current && !(link->protocol == "MQTT" && direction == "RX" && knownDevice.empty()) ? engine_.identifyDebugDevice(*snapshot, { .linkId = linkId, .targetId = connection ? std::string_view(connection->targetId) : std::string_view{}, .direction = direction, .knownDevice = knownDevice, .deviceOnly = deviceOnly, .bytes = bytes, .boundDevices = routes.bindings(connectionId, sessionEpoch) }) : nullptr;
    co_await CollectorPacketProcessor::recordDebugPacket(redis_, identity_.channels, uuidState_, *link, selected, direction, peerAddress, bytes, timestamp, deviceOnly, eventId, status, reason, report, replyToPacketId, acquisitionId);
}

ruvia::task<void> SessionRuntime::finishDebugResponse(std::string_view connectionId, std::uint64_t sessionEpoch, bool success, std::string_view reason, std::string_view commandId) {
    const auto found = debugPendingSends_.find(connectionId);
    if (found == debugPendingSends_.end() || found->second.sessionEpoch != sessionEpoch ||
        (!commandId.empty() && found->second.causationId != commandId)) {
        co_return;
    }
    auto context = std::move(found->second);
    debugPendingSends_.erase(found);
    co_await captureDebug(context.linkId, context.connectionId, context.sessionEpoch, context.remoteAddress, "TX", context.debugPayload, context.debugTime, context.deviceId, false, context.messageId, success ? "success" : "failed", reason, {}, context.replyToPacketId, context.acquisitionId);
}

auto SessionRuntime::sendDirect(
    std::string connectionId,
    std::uint64_t sessionEpoch,
    std::vector<std::uint8_t> bytes,
    std::string commandId,
    std::string acquisitionId,
    std::string replyToPacketId
) -> ruvia::task<void> {
    if (!connections_.live(connectionId, sessionEpoch)) {
        if (!commandId.empty()) {
            finishCommand(commandId, false, "stale_session_epoch");
        }
        co_return;
    }
    EgressLogContext egressLog;
    egressLog.acquisitionId = !acquisitionId.empty() ? std::move(acquisitionId)
        : !commandId.empty()                         ? commandId
                                                     : service::infra::nextUuidV7(uuidState_);
    egressLog.replyToPacketId = std::move(replyToPacketId);
    egressLog.connectionId = connectionId;
    egressLog.messageId = service::infra::nextUuidV7(uuidState_);
    egressLog.causationId = std::move(commandId);
    egressLog.sessionEpoch = sessionEpoch;
    if (const auto* task = commands_.taskForCausation(egressLog.causationId)) {
        egressLog.operation = task->kind;
        egressLog.protocol = task->protocol;
        egressLog.linkId = task->linkId;
        egressLog.deviceId = task->deviceId;
        egressLog.deviceCode = task->deviceCode;
    } else {
        egressLog.operation = "protocol";
        if (packets_.captureBytes()) {
            egressLog.deviceCode = routes_.index().deviceCodes(connectionId, sessionEpoch);
        }
    }
    if (const auto* network = connections_.network(connectionId)) {
        if (egressLog.linkId.empty()) {
            egressLog.linkId = network->linkId;
        }
        if (egressLog.protocol.empty()) {
            egressLog.protocol = packets_.protocolForLink(network->linkId);
        }
        egressLog.remoteAddress = network->remoteAddress;
    }
    const bool logBytes = packets_.captureBytes();
    const bool debug = engine_.snapshot()->isDebugLink(egressLog.linkId);
    if (debug && !egressLog.causationId.empty()) {
        debugCommands_.insert(egressLog.causationId);
    }
    if (logBytes || debug) {
        egressLog.debugPayload = engine_.packetForLogging(egressLog.protocol, bytes);
    }
    if (logBytes) {
        packets_.sending(egressLog);
    }
    egressLog.debugTime = message::utcNowMilliseconds();
    egressLog.awaitResponse = engine_.expectsResponse(egressLog.protocol, egressLog.causationId);
    co_await captureDebug(egressLog.linkId, connectionId, sessionEpoch, egressLog.remoteAddress, "TX", egressLog.debugPayload, egressLog.debugTime, egressLog.deviceId, false, egressLog.messageId, "sending", {}, {}, egressLog.replyToPacketId, egressLog.acquisitionId);
    if (!connections_.live(connectionId, sessionEpoch)) {
        if (!egressLog.causationId.empty()) {
            finishCommand(egressLog.causationId, false, "stale_session_epoch");
        }
        co_return;
    }
    TcpTransport::WriteAdmission admit;
    if (!egressLog.causationId.empty()) {
        // 调试记录、协议排队以及前一帧异步写都可能延迟发送。直到真正交给 socket 才标记已发送。
        admit = [this, id = egressLog.causationId](const ProtocolConnectionInfo& info) {
            const auto* task = commands_.taskForCausation(id);
            if (!task || !canSend(*task, info.connectionId, info.sessionEpoch)) {
                finishCommand(id, false, "stale_session_epoch");
                return false;
            }
            if (!commands_.startSend(id, message::utcNowMilliseconds())) {
                finishCommand(id, false, "dispatch_deadline_expired");
                return false;
            }
            return true;
        };
    }
    if (egressLog.awaitResponse) {
        debugPendingSends_[connectionId] = egressLog;
    }
    tcp_.send(connectionId, std::move(bytes), [this, egressLog = std::move(egressLog)](bool success) mutable {
        if (!stopping_ && (!success || packets_.captureBytes() || engine_.snapshot()->isDebugLink(egressLog.linkId))) {
            const auto id = egressLog.connectionId;
            ingress_.post(id, completeDirectEgress(success, std::move(egressLog)));
        }
    },
              std::move(admit));
}

auto SessionRuntime::completeDirectEgress(bool success, EgressLogContext egressLog) -> ruvia::task<void> {
    const auto pending = debugPendingSends_.find(egressLog.connectionId);
    if (!egressLog.awaitResponse || (pending != debugPendingSends_.end() && pending->second.messageId == egressLog.messageId)) {
        co_await captureDebug(egressLog.linkId, egressLog.connectionId, egressLog.sessionEpoch, egressLog.remoteAddress, "TX", egressLog.debugPayload, egressLog.debugTime, egressLog.deviceId, false, egressLog.messageId, success ? (egressLog.awaitResponse ? "waiting" : "sent") : "failed", success ? "" : "socket_write_failed", {}, egressLog.replyToPacketId, egressLog.acquisitionId);
        if (!success) {
            const auto current = debugPendingSends_.find(egressLog.connectionId);
            if (current != debugPendingSends_.end() && current->second.messageId == egressLog.messageId) {
                debugPendingSends_.erase(current);
            }
        }
    }
    if (!success && egressLog.deviceId.empty() && egressLog.deviceCode.empty()) {
        egressLog.deviceCode = routes_.index().deviceCodes(egressLog.connectionId, egressLog.sessionEpoch);
    }
    packets_.sent(egressLog, success);
}

void SessionRuntime::finishCommand(std::string_view commandId, bool success, std::string_view reason) {
    if (const auto debug = debugCommands_.find(commandId); debug != debugCommands_.end()) {
        debugCommands_.erase(debug);
    }
    const auto* task = commands_.taskForCausation(commandId);
    const auto remote = task ? connections_.remoteAddress(task->connectionId) : std::string{};
    commands_.finish(commandId, success, reason, remote);
}

void SessionRuntime::failPendingForConnection(std::string_view connectionId, std::string_view reason) {
    const auto commandIds = commands_.pendingForConnection(connectionId);
    const auto failureReason = reason.empty()
        ? std::string_view("connection_closed_result_unknown")
        : reason;
    for (const auto& commandId : commandIds) {
        finishCommand(commandId, false, failureReason);
    }
}

} // namespace service::collector
