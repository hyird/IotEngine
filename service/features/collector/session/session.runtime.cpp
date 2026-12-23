#include "service/features/collector/session/session.runtime.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <utility>

#include "service/common/messaging/envelope.h"
#include "service/features/collector/dlt645/dlt645.protocol.h"
#include "service/features/collector/fins/fins.protocol.h"
#include "service/features/collector/mc/mc.protocol.h"
#include "service/features/collector/modbus/modbus.protocol.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"
#include "service/features/collector/mqtt/session_store.processor.h"
#include "service/features/collector/s7/s7.protocol.h"
#include "service/features/collector/sl651/sl651.protocol.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/utils/hex.h"

namespace service::collector {

SessionRuntime::SessionRuntime(ruvia::redis_executor redis, common::UuidV7State& uuidState, const common::WorkerIdentity& identity, const std::string& workerInstanceId, const std::string& group, const std::string& consumer, ruvia::worker_ref worker, ruvia::task_group& scope, DeadlineScheduler& scheduler, TcpTransport& tcp, TargetLeaseManager& targets)
    : redis_(std::move(redis)), uuidState_(uuidState), identity_(identity), group_(group), worker_(std::move(worker)), lanes_(worker_), tcp_(tcp), targets_(targets), engine_(protocols()),
      routes_(redis_, uuidState_, identity_, workerInstanceId, connections_, [this](std::string_view id, std::string reason) {
          tcp_.close(id, std::move(reason));
      }),
      packets_(identity_.index, engine_, connections_, routes_.index()), commands_(redis_, uuidState_, identity_, group_, consumer, message::deadLetterStream(identity_.index, identity_.instanceId)), samples_(redis_, identity_, worker_, scope, [this](const message::ParsedDeviceMessage& sample, std::uint64_t epoch, std::string_view reason) {
          LOG_ERROR << "[Collector] poll_publication_failed: connection_id=" << sample.connectionId << " device_id=" << sample.deviceId << " acquisition_id=" << sample.acquisitionId << " " << reason;
          if (connections_.live(sample.connectionId, epoch)) {
              tcp_.close(sample.connectionId, "poll_publication_failed");
          }
      }),
      ingress_(lanes_, [this](IngressPacket packet) {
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
    deadlines_.stop();
    routes_.stop();
}

ruvia::task<void> SessionRuntime::join() {
    std::exception_ptr failure;
    try {
        co_await lanes_.join();
    } catch (...) {
        failure = std::current_exception();
    }
    // 所有生产者均已退出；业务 scope 此时仍可完成 Redis 提交。
    co_await samples_.flushPolls();
    if (failure) {
        std::rethrow_exception(failure);
    }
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
    samples_.reload(*snapshot);
}

RuntimeReconcilePlan SessionRuntime::reconcile(std::shared_ptr<const RuntimeSnapshot> snapshot) {
    if (stopping_) {
        return {};
    }
    auto plan = engine_.planReconcile(*engine_.snapshot(), *snapshot);
    tcp_.reconcile(*snapshot, plan);
    engine_.reloadRetainingSessions(snapshot);
    samples_.reload(*snapshot);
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
    // 等待旧代次最后一批样本，再检查网络状态并同步切换 TCP 代次。
    co_await samples_.flushPolls(connectionId);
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
    co_await routes_.refresh(*refresh);
    co_await applyActions(connectionId, refresh->retiredEpoch, std::move(refresh->retiredActions));
    debugPolls_.erase(connectionId);
    co_await finishDebugResponse(connectionId, refresh->retiredEpoch, false, "configuration_reloaded");
    co_await failPendingForConnection(connectionId, "configuration_reloaded");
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
    if (!info->targetId.empty()) {
        targets_.release({ info->linkId, info->targetId }, std::move(connectionId));
    }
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

ruvia::task<void> SessionRuntime::dispatch(const std::string& stream, const message::StreamMessage& message, bool high) {
    if (stopping_) {
        co_return;
    }
    message::ProtocolTask task;
    std::string parseError;
    try {
        task = message::protocolTaskFrom(message);
    } catch (const std::exception& error) {
        parseError = error.what();
    }
    if (!parseError.empty()) {
        co_await commands_.rejectMessage(message, "protocol_task_invalid", parseError, stream);
        co_return;
    }
    packets_.discoveryRequested(task);
    if (task.kind == "discovery" && task.connectionId.empty()) {
        const auto connections = tcp_.connectionIds(task.linkId);
        if (connections.empty()) {
            packets_.discoveryUnavailable(task);
            co_await failUndeliverable(stream, message.id, task, "discovery_no_connections");
            co_return;
        }
        commands_.startBroadcast(stream, message.id, task, connections.size());
        packets_.broadcastStarted(task, connections.size());
        ruvia::task_group targets(worker_);
        for (const auto& id : connections) {
            targets.spawn(ingress_.run(worker_, id, dispatchTarget(stream, message.id, task, high, id)));
        }
        co_await targets.join();
        co_return;
    }
    if (task.connectionId.empty()) {
        co_await failUndeliverable(stream, message.id, task, "connection_route_missing");
        co_return;
    }
    co_await ingress_.run(worker_, task.connectionId, dispatchTarget(stream, message.id, task, high, task.connectionId));
}

ruvia::task<void> SessionRuntime::dispatchTarget(const std::string& stream, const std::string& entryId, const message::ProtocolTask& task, bool high, const std::string& connectionId) {
    co_await samples_.flushPolls(connectionId);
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
        if (!epoch || !connections_.live(connectionId, *epoch)) {
            co_await finishCommand(childId, false, "engine_device_offline");
            co_return;
        }
        co_await applyActions(connectionId, *epoch, engine_.execute(connectionId, makeCommand(childId)));
        co_return;
    }
    if (task.sessionEpoch != 0 && epoch != task.sessionEpoch) {
        co_await failUndeliverable(stream, entryId, task, "stale_session_epoch");
        co_return;
    }
    if (task.kind == "command") {
        const auto reservation = co_await CollectorCommandProcessor::reserveTransmission(
            redis_,
            task,
            message::utcNowMilliseconds()
        );
        if (reservation == TransmissionReservation::Expired) {
            co_await failUndeliverable(stream, entryId, task, "dispatch_deadline_expired");
            co_return;
        }
        if (reservation == TransmissionReservation::Duplicate) {
            co_await infra::redis::acknowledgeAndDelete(redis_, identity_.channels, stream, group_, entryId);
            co_return;
        }
    }
    // 认领 Redis 期间 EOF 会同步摘掉 socket；绝不能把已认领的命令投递到替代连接。
    if (!epoch || !connections_.live(connectionId, *epoch)) {
        co_await failUndeliverable(stream, entryId, task, "engine_device_offline");
        co_return;
    }
    commands_.track(stream, entryId, task);
    auto command = makeCommand(task.messageId);
    packets_.discoveryStarted(task);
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
                mqtt::SessionOwner owner{ event.info.linkId, event.info.targetId, targets_.ownerToken(connectionId), session->brokerIdentity() };
                auto fields = co_await mqtt::loadSession(redis_, std::move(owner));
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
            co_await samples_.flushPolls(connectionId);
            auto actions = engine_.disconnected(connectionId, event.reason);
            // 断开需先摘除路由，再等待可能耗时的命令终结通知。
            co_await finishDebugResponse(connectionId, event.info.sessionEpoch, false, event.reason);
            deadlines_.disconnect(connectionId);
            connections_.retire(connectionId, event.info.sessionEpoch);
            co_await routes_.disconnect(connectionId, event.info.sessionEpoch);
            co_await applyActions(connectionId, event.info.sessionEpoch, std::move(actions));
            co_await failPendingForConnection(connectionId, event.reason);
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
                if (pending && action.parsed.acquisitionId == pendingDebug->second.acquisitionId) {
                    action.replyToPacketId = pendingDebug->second.messageId;
                }
            }
        }
        // 完整解析帧在 PublishParsed 中记录；同一网络读取不能再记录一遍。
        // 非完整帧（包括分片、握手和解析失败）仍保留传输层原文。
        if (engine_.snapshot()->isDebugLink(packet.linkId)) {
            co_await samples_.flushPolls(packet.connectionId);
            const bool completeFrame = std::any_of(actions.begin(), actions.end(), [&](const auto& action) {
                return (action.kind == ProtocolActionKind::PublishParsed ||
                        action.kind == ProtocolActionKind::ObserveParsed) &&
                    std::find(action.parsed.rawPayloads.begin(), action.parsed.rawPayloads.end(), packet.payload) != action.parsed.rawPayloads.end();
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
    // MQTT 3.1.1 只保证重连时重投。其他协议（如 SL651）仍可在原连接重传。
    if (mqttSession) {
        tcp_.close(packet.connectionId, "mqtt_ingress_failed");
    }
    LOG_ERROR << "[Collector] ingress_processing_failed: connection_id=" << packet.connectionId << " " << failure;
    packets_.ingressFailed(packet, failure);
}

ruvia::task<bool> SessionRuntime::checkpointMqtt(const std::string& connectionId, std::uint64_t sessionEpoch) {
    auto* session = dynamic_cast<mqtt::Session*>(engine_.session(connectionId));
    const auto* info = connections_.network(connectionId);
    if (!session || !info || info->sessionEpoch != sessionEpoch) {
        co_return false;
    }
    if (!session->hasChanges()) {
        co_return true;
    }
    mqtt::SessionOwner owner{ info->linkId, info->targetId, targets_.ownerToken(connectionId), session->brokerIdentity() };
    try {
        co_await mqtt::commitSession(redis_, std::move(owner), session->takeChanges());
    } catch (...) {
        tcp_.close(connectionId, "mqtt_checkpoint_failed");
        throw;
    }
    co_return connections_.live(connectionId, sessionEpoch);
}

ruvia::task<void> SessionRuntime::applyActions(std::string connectionId, std::uint64_t sessionEpoch, std::vector<ProtocolAction> actions, std::string replyToPacketId, std::string replyAcquisitionId) {
    // 命令和 parsedPublished 产生的状态也必须先于对应的报文提交。
    if (auto* session = dynamic_cast<mqtt::Session*>(engine_.session(connectionId)); session && session->hasChanges() && !co_await checkpointMqtt(connectionId, sessionEpoch)) {
        co_return;
    }
    const auto* network = connections_.network(connectionId);
    const bool debug = network && engine_.snapshot()->isDebugLink(network->linkId);
    const bool independent = network && network->sessionEpoch == sessionEpoch && !stopping_ && !debug && !debugPolls_.contains(connectionId) &&
        std::ranges::none_of(actions, [](const auto& action) {
                                 return !action.commandId.empty() || action.publicationToken != 0 ||
                                     action.kind == ProtocolActionKind::Close || action.kind == ProtocolActionKind::BindDevice ||
                                     (action.kind == ProtocolActionKind::PublishParsed && !action.acquisitionSummary);
                             });
    if (!independent) {
        co_await samples_.flushPolls(connectionId);
    }
    std::size_t publishedEnd = 0;
    for (std::size_t i = 0; i < actions.size(); ++i) {
        auto& action = actions[i];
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
                    !action.acquisitionId.empty() ? action.acquisitionId : replyAcquisitionId,
                    replyToPacketId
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
                if (co_await routes_.bind(action, sessionEpoch)) {
                    packets_.deviceBound(action);
                }
                break;
            case ProtocolActionKind::ObserveParsed:
            case ProtocolActionKind::DiscardCollection:
            case ProtocolActionKind::PublishParsed:
                if (action.parsed.acquisitionId.empty()) {
                    action.parsed.acquisitionId = action.commandId.empty() ? service::infra::nextUuidV7(uuidState_) : action.commandId;
                }
                action.parsed.messageId = action.parsed.acquisitionId;
                for (std::size_t index = action.parsed.rawPacketIds.size(); index < action.parsed.rawPayloads.size(); ++index) {
                    action.parsed.rawPacketIds.push_back(service::infra::nextUuidV7(uuidState_));
                }
                if (!action.acquisitionSummary && engine_.snapshot()->isDebugLink(action.parsed.linkId)) {
                    std::size_t rawIndex = 0;
                    for (const auto& raw : action.parsed.rawPayloads) {
                        const auto& rawId = action.parsed.rawPacketIds[rawIndex++];
                        co_await captureDebug(action.parsed.linkId, action.connectionId, sessionEpoch, "", "RX", raw, action.parsed.occurredAtMs, action.parsed.deviceId, false, rawId, action.kind == ProtocolActionKind::DiscardCollection ? "acquisition_partial" : action.kind == ProtocolActionKind::PublishParsed ? "acquisition_success"
                                                                                                                                                                                                                                                                                                                        : "received",
                                              action.reason,
                                              (rawIndex != action.parsed.rawPayloads.size()) ? std::string_view{} : std::string_view(action.parsed.valuesJson),
                                              action.replyToPacketId,
                                              action.parsed.acquisitionId);
                    }
                }
                if (action.kind != ProtocolActionKind::PublishParsed) {
                    break;
                }
                packets_.parsed(action.parsed, sessionEpoch);
                if (independent && samples_.trySubmitPoll(action, sessionEpoch)) {
                    break;
                }
                if (i >= publishedEnd) {
                    publishedEnd = i + 1;
                    // 只合并同一批上报；控制、分片定时和调试写入都是屏障。
                    // 提交成功后仍按动作顺序逐个推进协议确认和设备绑定。
                    const bool mqtt = action.parsed.protocol == "MQTT";
                    if (!debug && (mqtt || action.parsed.protocol == "SL651")) {
                        for (; publishedEnd < actions.size(); ++publishedEnd) {
                            auto& next = actions[publishedEnd];
                            if (!next.commandId.empty() || next.responseSuccess || next.connectionId != connectionId) {
                                break;
                            }
                            if ((mqtt && next.kind == ProtocolActionKind::BindDevice) || (!mqtt && next.kind == ProtocolActionKind::ObserveParsed)) {
                                continue;
                            }
                            if (next.kind != ProtocolActionKind::PublishParsed || next.parsed.protocol != action.parsed.protocol || next.parsed.acquisitionId.empty() || next.parsed.rawPacketIds.size() != next.parsed.rawPayloads.size()) {
                                break;
                            }
                            next.parsed.messageId = next.parsed.acquisitionId;
                        }
                    }
                    co_await samples_.append(std::span(actions).subspan(i, publishedEnd - i));
                }
                if (connections_.session(action.connectionId) == sessionEpoch) {
                    co_await applyActions(action.connectionId, sessionEpoch, engine_.parsedPublished(action.connectionId, action.publicationToken), action.parsed.rawPacketIds.empty() ? std::string{} : action.parsed.rawPacketIds.front(), action.parsed.acquisitionId);
                }
                break;
            case ProtocolActionKind::CompleteCommand: {
                co_await CollectorPacketProcessor::completeAcquisition(redis_, identity_.channels, action);
                co_await finishDebugResponse(action.connectionId, sessionEpoch, true, {}, action.commandId);
                const auto* task = commands_.taskForCausation(action.commandId);
                packets_.commandCompleted(action, task, true);
                co_await finishCommand(action.commandId, true, action.reason);
                break;
            }
            case ProtocolActionKind::FailCommand: {
                co_await CollectorPacketProcessor::completeAcquisition(redis_, identity_.channels, action);
                co_await finishDebugResponse(action.connectionId, sessionEpoch, false, action.reason, action.commandId);
                const auto* task = commands_.taskForCausation(action.commandId);
                packets_.commandCompleted(action, task, false);
                co_await finishCommand(action.commandId, false, action.reason);
                break;
            }
            case ProtocolActionKind::ScheduleDeadline:
                deadlines_.schedule(action.connectionId, action.deadlineToken, action.pollAt ? *action.pollAt : ruvia::deadline_after(action.deadlineAfter));
                break;
            case ProtocolActionKind::CancelDeadline:
                deadlines_.cancel(action.connectionId, action.deadlineToken);
                break;
        }
    }
}

ruvia::task<void> SessionRuntime::captureDebug(std::string_view linkId, std::string_view connectionId, std::uint64_t sessionEpoch, std::string_view address, std::string_view direction, std::span<const std::uint8_t> bytes, std::int64_t timestamp, std::string_view knownDevice, bool deviceOnly, std::string_view eventId, std::string_view status, std::string_view reason, std::string_view parsedJson, std::string_view replyToPacketId, std::string_view acquisitionId) {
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
    const auto* selected = current ? engine_.identifyDebugDevice(*snapshot, { .linkId = linkId, .targetId = connection ? std::string_view(connection->targetId) : std::string_view{}, .direction = direction, .knownDevice = knownDevice, .deviceOnly = deviceOnly, .bytes = bytes, .boundDevices = routes.bindings(connectionId, sessionEpoch) }) : nullptr;
    co_await CollectorPacketProcessor::recordDebugPacket(redis_, identity_.channels, uuidState_, *link, selected, direction, peerAddress, bytes, timestamp, deviceOnly, eventId, status, reason, parsedJson, replyToPacketId, acquisitionId);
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
    if (connections_.session(connectionId) != sessionEpoch) {
        if (!commandId.empty()) {
            co_await finishCommand(commandId, false, "stale_session_epoch");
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
    if (logBytes || engine_.snapshot()->isDebugLink(egressLog.linkId)) {
        egressLog.debugPayload = engine_.packetForLogging(egressLog.protocol, bytes);
    }
    if (logBytes) {
        packets_.sending(egressLog);
    }
    egressLog.debugTime = message::utcNowMilliseconds();
    egressLog.awaitResponse = engine_.expectsResponse(egressLog.protocol, egressLog.causationId);
    if (egressLog.awaitResponse) {
        debugPendingSends_[connectionId] = egressLog;
    }
    co_await captureDebug(egressLog.linkId, connectionId, sessionEpoch, egressLog.remoteAddress, "TX", egressLog.debugPayload, egressLog.debugTime, egressLog.deviceId, false, egressLog.messageId, "sending", {}, {}, egressLog.replyToPacketId, egressLog.acquisitionId);
    tcp_.send(connectionId, std::move(bytes), [this, egressLog = std::move(egressLog)](bool success) mutable {
        if (!stopping_ && (!success || packets_.captureBytes() || engine_.snapshot()->isDebugLink(egressLog.linkId))) {
            const auto id = egressLog.connectionId;
            ingress_.post(id, completeDirectEgress(success, std::move(egressLog)));
        }
    });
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

ruvia::task<void> SessionRuntime::finishCommand(std::string_view commandId, bool success, std::string_view reason) {
    const auto* task = commands_.taskForCausation(commandId);
    const auto remote = task ? connections_.remoteAddress(task->connectionId) : std::string{};
    co_await commands_.finish(commandId, success, reason, remote);
}

ruvia::task<void> SessionRuntime::failUndeliverable(std::string_view stream, std::string_view entryId, const message::ProtocolTask& task, std::string_view reason) {
    co_await commands_.failUndeliverable(stream, entryId, task, reason, connections_.remoteAddress(task.connectionId));
}

auto SessionRuntime::failPendingForConnection(std::string_view connectionId, std::string_view reason) -> ruvia::task<void> {
    const auto commandIds = commands_.pendingForConnection(connectionId);
    const auto failureReason = reason.empty()
        ? std::string_view("connection_closed_result_unknown")
        : reason;
    for (const auto& commandId : commandIds) {
        co_await finishCommand(commandId, false, failureReason);
    }
}

} // namespace service::collector
