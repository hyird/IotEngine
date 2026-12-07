#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/asio_bridge.h>
#include <ruvia/event_loop.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/task_scope.h>

#include "service/common/message_envelope.h"
#include "service/common/worker.h"
#include "service/features/collector/collector.service.h"
#include "service/features/collector/dlt645/dlt645.protocol.h"
#include "service/features/collector/engine/engine.runtime.h"
#include "service/features/collector/fins/fins.protocol.h"
#include "service/features/collector/mc/mc.protocol.h"
#include "service/features/collector/modbus/modbus.protocol.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"
#include "service/features/collector/s7/s7.protocol.h"
#include "service/features/collector/scheduling/scheduling.runtime.h"
#include "service/features/collector/sl651/sl651.protocol.h"
#include "service/features/collector/tcp/tcp.transport.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"

namespace service::collector {

// 停机步骤失败只记录后继续后续步骤；只能在 catch 块内调用。
inline void logShutdownFailure(std::string_view step) noexcept {
    try {
        throw;
    } catch (const std::exception& error) {
        LOG_ERROR << "[Collector] shutdown_" << step << "_failed: " << error.what();
    } catch (...) {
        LOG_ERROR << "[Collector] shutdown_" << step << "_failed: unknown error";
    }
}

class CollectorWorker final {
  public:
    CollectorWorker(ruvia::event_loop loop, std::unique_ptr<ruvia::redis_client> redisClient, common::WorkerIdentity identity)
        : identity_(std::move(identity)),
          workerInstanceId_(service::utils::nextUuid(uuidState_)),
          consumer_("collector-" + std::to_string(identity_.index)),
          loop_(std::move(loop)),
          workerHandle_(loop_.worker()),
          redisClient_(std::move(redisClient)),
          redisBlocking_(redisClient_->redis()),
          redis_(redisClient_->redis().with_options({ .timeout_ = std::chrono::seconds(30) })),
          commands_(redis_, uuidState_, identity_, collectorGroup(), consumer_, message::deadLetterStream(identity_.index, identity_.instanceId)),
          derived_(redis_, uuidState_, identity_),
          packets_(identity_.index, loadedSnapshot_, linkIndexes_, networkConnections_, routes_),
          scheduler_(ruvia::asio_context(loop_)),
          engine_(protocols()),
          scope_(workerHandle_),
          tcp_(
              uuidState_,
              ruvia::asio_context(loop_),
              scheduler_.borrowTcpDeadlines(),
              identity_.index,
              identity_.count,
              [this](ProtocolConnectionInfo info) {
                  enqueueConnected(std::move(info));
              },
              [this](IngressPacket packet) {
                  enqueueIngress(std::move(packet));
              },
              [this](std::string connectionId, std::string reason) {
                  enqueueDisconnect(std::move(connectionId), std::move(reason));
              },
              [this](LinkState state) {
                  if (!stopping_) {
                      linkStates_.insert_or_assign(state.linkId, state);
                      scope_.spawn(publishLinkEvent(std::move(state)));
                  }
              },
              [this](std::string linkId, std::string targetId, std::string connectionId, std::function<void(bool)> completed) {
                  if (stopping_) {
                      completed(false);
                      return;
                  }
                  scope_.spawn(claimTarget(std::move(linkId), std::move(targetId), std::move(connectionId), std::move(completed)));
              },
              [this](std::string linkId, std::string targetId, std::string connectionId) {
                  releaseTargetLease(std::move(linkId), std::move(targetId), std::move(connectionId));
              }
          ) {}

    ~CollectorWorker() {
        stopping_ = true;
        tcp_.stop();
    }

    CollectorWorker(const CollectorWorker&) = delete;
    CollectorWorker& operator=(const CollectorWorker&) = delete;

    [[nodiscard]] ruvia::task<void> initialize();

    // 停止本组件业务；装配方在所有共用本 Worker Redis 的业务停止后调用 shutdownRedis()。
    [[nodiscard]] ruvia::task<void> shutdown();

    [[nodiscard]] std::size_t index() const noexcept { return identity_.index; }

    [[nodiscard]] ruvia::event_loop eventLoop() const { return loop_; }

    [[nodiscard]] ruvia::redis_executor redisExecutor() const { return redisBlocking_; }

    [[nodiscard]] ruvia::task<void> shutdownRedis() {
        co_await redisClient_->shutdown();
    }

  private:
    struct TargetLeaseDeadline {
        DeadlineScheduler::Token token;
        std::chrono::steady_clock::time_point expiresAt;
    };

    std::map<std::string, EgressLogContext> debugPendingSends_;

    struct ConnectionEvent {
        bool connected = false;
        ProtocolConnectionInfo info;
        std::string reason;
    };

    // 传输层回调按到达顺序入队，由同一个排空任务逐项交给协议引擎，保证同一连接的字节与连接事件有序。
    struct IngressWork {
        std::optional<IngressPacket> packet;
        std::optional<ConnectionEvent> connectionEvent;
    };

    static ProtocolSessionFactoryRegistry protocols();

    [[nodiscard]] std::string collectorGroup() const { return "iot-engine:collector"; }

    [[nodiscard]] std::string configGroup() const { return collectorGroup(); }

    [[nodiscard]] std::string egressGroup() const { return collectorGroup(); }

    [[nodiscard]] std::string linkEventGroup() const { return collectorGroup(); }

    [[nodiscard]] std::string configStream() const { return message::configStream(identity_.index, identity_.instanceId); }

    [[nodiscard]] std::string commandStream(bool high) const {
        return message::commandStream(identity_.index, high, identity_.instanceId);
    }

    [[nodiscard]] std::string commandGroup() const { return collectorGroup(); }

    [[nodiscard]] std::string controlStream() const { return message::controlStream(identity_.index, identity_.instanceId); }

    [[nodiscard]] std::string egressStream() const { return message::egressStream(identity_.index, identity_.instanceId); }

    [[nodiscard]] std::string linkEventStream() const {
        return message::linkEventStream(identity_.index, identity_.instanceId);
    }

    [[nodiscard]] const DeviceDefinition* findDevice(std::string_view deviceId) const noexcept {
        const auto current = deviceIndexes_.find(deviceId);
        return current == deviceIndexes_.end() ? nullptr : &loadedSnapshot_.devices[current->second];
    }

    [[nodiscard]] std::string remoteAddress(std::string_view connectionId) const {
        const auto network = networkConnections_.find(connectionId);
        return network == networkConnections_.end() ? std::string{} : network->second.remoteAddress;
    }

    // 快照替换时建立 id→下标索引与调试链路集合，并让派生服务按新快照更新已解析配置。
    void replaceLoadedSnapshot(RuntimeSnapshot snapshot);

    [[nodiscard]] const message::ProtocolTask* taskForCausation(std::string_view causationId) const noexcept {
        return commands_.taskForCausation(causationId);
    }

    [[nodiscard]] std::string targetLeaseOwner(std::string_view connectionId) const {
        return identity_.instanceId + ":worker:" + std::to_string(identity_.index) + ":" + std::string(connectionId);
    }

    ruvia::task<void> claimTarget(std::string linkId, std::string targetId, std::string connectionId, std::function<void(bool)> completed);

    void releaseTargetLease(std::string linkId, std::string targetId, std::string connectionId);

    ruvia::task<void> releaseTargetLeaseAsync(std::string linkId, std::string targetId, std::string connectionId);

    ruvia::task<void> renewTargetLeasesBatch();

    void scheduleTargetRenewal();

    void armTargetLeaseDeadline(const ClientTargetKey& target, const std::string& connectionId, std::chrono::steady_clock::time_point began);

    void scheduleTick(std::chrono::milliseconds delay = std::chrono::milliseconds(0));

    void recoverClaimedMessages(std::string error);

    ruvia::task<void> tick();

    ruvia::task<bool> consumeConfig();

    ruvia::task<bool> refreshConfigState(bool readSnapshot);

    ruvia::task<void> renewWorkerState();

    ruvia::task<bool> consumeCommand(bool high);

    ruvia::task<bool> consumeControl();

    ruvia::task<void> captureDebug(std::string_view linkId, std::string_view connectionId, std::string_view address, std::string_view direction, std::span<const std::uint8_t> bytes, std::int64_t timestamp, std::string_view knownDevice = {}, bool deviceOnly = false, std::string_view eventId = {}, std::string_view status = {}, std::string_view reason = {}, std::string_view parsedJson = {}, std::string_view replyToPacketId = {}, std::string_view acquisitionId = {}) {
        // 只有链路或其设备开启调试时才做设备归属与存储；其余报文不进入调试路径。
        if (!debugLinks_.contains(linkId)) {
            co_return;
        }
        const auto* link = packets_.findLink(linkId);
        if (!link) {
            co_return;
        }
        const auto connection = networkConnections_.find(connectionId);
        const std::string peerAddress = !address.empty() ? std::string(address) : connection == networkConnections_.end() ? std::string{}
                                                                                                                          : connection->second.remoteAddress;
        const auto routes = routes_.find(connectionId);
        const auto* selected = engine_.identifyDebugDevice(loadedSnapshot_, { .linkId = linkId, .targetId = connection == networkConnections_.end() ? std::string_view{} : connection->second.targetId, .direction = direction, .knownDevice = knownDevice, .deviceOnly = deviceOnly, .bytes = bytes, .boundDevices = routes == routes_.end() ? nullptr : &routes->second });
        co_await CollectorPacketService::recordDebugPacket(redis_, identity_.channels, uuidState_, *link, selected, direction, peerAddress, bytes, timestamp, deviceOnly, eventId, status, reason, parsedJson, replyToPacketId, acquisitionId);
    }

    void enqueueIngress(IngressPacket packet);

    void enqueueConnected(ProtocolConnectionInfo info);

    void enqueueDisconnect(std::string connectionId, std::string reason);

    void startIngressDrain();

    // 单一排空任务按到达顺序逐项处理，保证同一连接的字节与连接事件顺序；处理失败只影响该连接。
    ruvia::task<void> drainIngress();

    ruvia::task<void> consumeConnectionEvent(ConnectionEvent event);

    ruvia::task<void> consumeIngress(IngressPacket packet);

    ruvia::task<void> sendDirect(
        std::string connectionId,
        std::vector<std::uint8_t> bytes,
        std::string commandId,
        std::string acquisitionId,
        std::string replyToPacketId
    );

    ruvia::task<void> completeDirectEgress(bool success, EgressLogContext egressLog);

    ruvia::task<void> finishDebugResponse(std::string_view connectionId, bool success, std::string_view reason = {}, std::string_view commandId = {}) {
        const auto found = debugPendingSends_.find(std::string(connectionId));
        if (found == debugPendingSends_.end() ||
            (!commandId.empty() && found->second.causationId != commandId)) {
            co_return;
        }
        auto context = std::move(found->second);
        debugPendingSends_.erase(found);
        co_await captureDebug(context.linkId, context.connectionId, context.remoteAddress, "TX", context.debugPayload, context.debugTime, context.deviceId, false, context.messageId, success ? "success" : "failed", reason, {}, context.replyToPacketId, context.acquisitionId);
    }

    void spawnActions(std::string connectionId, std::vector<ProtocolAction> actions, bool disconnected = false, std::string reason = {}) {
        if (stopping_) {
            return;
        }
        scope_.spawn(applyActions(std::move(connectionId), std::move(actions), disconnected, std::move(reason)));
    }

    ruvia::task<void> applyActions(std::string connectionId, std::vector<ProtocolAction> actions, bool disconnected = false, std::string reason = {}, std::string replyToPacketId = {}, std::string replyAcquisitionId = {}) {
        // A closed socket must stop being routable before potentially slow command-result
        // publication. Otherwise one Redis failure can leave an offline device advertised as
        // online indefinitely.
        if (disconnected) {
            co_await finishDebugResponse(connectionId, false, reason);
            co_await cleanupConnection(connectionId, reason);
        }
        for (auto& action : actions) {
            if (action.connectionId.empty()) {
                action.connectionId = connectionId;
            }
            if (action.responseSuccess.has_value()) {
                const auto failure = std::find_if(actions.begin(), actions.end(), [](const auto& value) {
                    return value.kind == ProtocolActionKind::FailCommand || value.kind == ProtocolActionKind::Close;
                });
                co_await finishDebugResponse(action.connectionId, *action.responseSuccess, failure == actions.end() ? std::string_view{} : std::string_view(failure->reason));
            }
            switch (action.kind) {
                case ProtocolActionKind::FinishAcquisition:
                    co_await CollectorPacketService::completeAcquisition(redis_, identity_.channels, action);
                    break;
                case ProtocolActionKind::Send:
                    co_await sendDirect(
                        action.connectionId,
                        std::move(action.bytes),
                        action.commandId,
                        !action.acquisitionId.empty() ? action.acquisitionId : replyAcquisitionId,
                        replyToPacketId
                    );
                    break;
                case ProtocolActionKind::Close: {
                    co_await finishDebugResponse(action.connectionId, false, action.reason);
                    packets_.protocolClosed(action);
                    tcp_.close(action.connectionId, action.reason.empty() ? "protocol_closed" : action.reason);
                    break;
                }
                case ProtocolActionKind::BindDevice:
                    packets_.deviceBound(action);
                    co_await bindRouteIfConnected(action);
                    co_await restoreDerived(action);
                    break;
                case ProtocolActionKind::ObserveParsed:
                case ProtocolActionKind::DiscardCollection:
                case ProtocolActionKind::PublishParsed:
                    if (action.parsed.acquisitionId.empty()) {
                        action.parsed.acquisitionId = action.commandId.empty() ? service::utils::nextUuid(uuidState_) : action.commandId;
                    }
                    action.parsed.messageId = action.parsed.acquisitionId;
                    for (std::size_t index = action.parsed.rawPacketIds.size(); index < action.parsed.rawPayloads.size(); ++index) {
                        action.parsed.rawPacketIds.push_back(service::utils::nextUuid(uuidState_));
                    }
                    if (!action.acquisitionSummary) {
                        std::size_t rawIndex = 0;
                        for (const auto& raw : action.parsed.rawPayloads) {
                            const auto& rawId = action.parsed.rawPacketIds[rawIndex++];
                            co_await captureDebug(action.parsed.linkId, action.connectionId, "", "RX", raw, action.parsed.occurredAtMs, action.parsed.deviceId, false, rawId, action.kind == ProtocolActionKind::DiscardCollection ? "acquisition_partial" : action.kind == ProtocolActionKind::PublishParsed ? "acquisition_success"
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
                    packets_.parsed(action.parsed);
                    if (!co_await calculateDerived(action.parsed, action.connectionId)) {
                        co_await CollectorTelemetryService::publishParsed(redis_, identity_.channels, action.parsed, identity_.instanceId);
                    }
                    co_await applyActions(action.connectionId, engine_.parsedPublished(action.connectionId, action.publicationToken), false, {}, action.parsed.rawPacketIds.empty() ? std::string{} : action.parsed.rawPacketIds.front(), action.parsed.acquisitionId);
                    break;
                case ProtocolActionKind::CompleteCommand: {
                    co_await CollectorPacketService::completeAcquisition(redis_, identity_.channels, action);
                    co_await finishDebugResponse(action.connectionId, true, {}, action.commandId);
                    const auto* task = taskForCausation(action.commandId);
                    packets_.commandCompleted(action, task, true);
                    co_await finishCommand(action.commandId, true, action.reason);
                    break;
                }
                case ProtocolActionKind::FailCommand: {
                    co_await CollectorPacketService::completeAcquisition(redis_, identity_.channels, action);
                    co_await finishDebugResponse(action.connectionId, false, action.reason, action.commandId);
                    const auto* task = taskForCausation(action.commandId);
                    packets_.commandCompleted(action, task, false);
                    co_await finishCommand(action.commandId, false, action.reason);
                    break;
                }
                case ProtocolActionKind::ScheduleDeadline:
                    scheduleProtocolDeadline(action.connectionId, action.deadlineToken, action.deadlineAfter);
                    break;
                case ProtocolActionKind::CancelDeadline:
                    cancelProtocolDeadline(action.connectionId, action.deadlineToken);
                    break;
            }
        }
        if (disconnected) {
            co_await failPendingForConnection(connectionId, reason);
        }
    }

    ruvia::task<void> restoreDerived(const ProtocolAction& action);

    ruvia::task<bool> calculateDerived(message::ParsedDeviceMessage& parsed, const std::string& connectionId);

    // 到期任务只保存设备、连接与配置版本；派生样本由派生服务按当前快照生成。
    void scheduleDerivedExpiry(std::string deviceId, std::string connectionId, std::uint64_t revision, std::optional<std::int64_t> at);

    ruvia::task<void> expireDerived(std::string deviceId, std::string connectionId, std::uint64_t revision);

    void scheduleProtocolDeadline(std::string connectionId, std::uint64_t protocolToken, std::chrono::milliseconds delay);

    void cancelProtocolDeadline(std::string_view connectionId, std::uint64_t protocolToken);

    static void appendStreamMessages(std::vector<message::StreamMessage>& messages, std::span<const ruvia::redis_stream_entry> entries);

    ruvia::task<void> waitForWork();

    ruvia::task<std::vector<message::StreamMessage>>
    readAvailable(std::string_view stream, std::string_view group, bool& recovering, std::size_t count);

    void cancelProtocolDeadlinesForConnection(std::string_view connectionId, bool cancelDerived = true);

    ruvia::task<void> applySessionRefresh(ProtocolSessionRefresh refresh);

    ruvia::task<void> cleanupConnection(std::string_view connectionId, std::string_view reason);

    ruvia::task<void> failPendingForConnection(std::string_view connectionId, std::string_view reason);

    [[nodiscard]] bool connectionIsLive(std::string_view connectionId, std::uint64_t epoch) const noexcept {
        const auto network = networkConnections_.find(connectionId);
        return network != networkConnections_.end() && network->second.sessionEpoch == epoch;
    }

    ruvia::task<void> eraseRoute(std::string_view deviceId, std::string_view connectionId, std::string_view reason);

    ruvia::task<void> renewConnectionState();

    ruvia::task<void> bindRouteIfConnected(const ProtocolAction& action);

    ruvia::task<void> bindRoute(const ProtocolAction& action, std::uint64_t sessionEpoch);

    ruvia::task<void> finishCommand(std::string_view commandId, bool success, std::string_view reason) {
        const auto* task = commands_.taskForCausation(commandId);
        const auto remote = task ? remoteAddress(task->connectionId) : std::string{};
        co_await commands_.finish(commandId, success, reason, remote);
    }

    ruvia::task<void> failUndeliverable(std::string_view stream, std::string_view entryId, const message::ProtocolTask& task, std::string_view reason) {
        co_await commands_.failUndeliverable(stream, entryId, task, reason, remoteAddress(task.connectionId));
    }

    [[nodiscard]] std::vector<message::StreamField> linkStateFields(const LinkState& state);

    ruvia::task<void> publishLinkEvent(LinkState state);

    ruvia::task<bool> consumeLinkEvent();

    // 入站内存队列上限沿用原入站流容量；超出时关闭该连接，由设备重连。
    static constexpr std::size_t kIngressCapacity = 100000;
    // Redis retains ownership for 15 seconds. Stop local I/O before that bound,
    // even when a slow Redis command delays renewal on this worker.
    static constexpr auto kTargetLeaseValidity = std::chrono::seconds(12);
    static constexpr auto kConfigRecoveryWindow = std::chrono::seconds(60);
    static constexpr auto kFailureDelay = std::chrono::milliseconds(250);
    static constexpr std::size_t kCommandConsumeBatch = 16;
    static constexpr std::size_t kEgressStreamCapacity = 10000;
    static constexpr std::size_t kLinkEventStreamCapacity = 1000;

    // 声明顺序按析构逆序排列：tcp_ / scope_ / engine_ / scheduler_ 先停止销毁，
    // 其回调与协程引用的状态容器及依赖在之后销毁，避免析构期悬空引用。
    const common::WorkerIdentity identity_;
    service::common::UuidV7State uuidState_;
    std::string workerInstanceId_;
    std::string consumer_;
    ruvia::event_loop loop_;
    ruvia::worker_ref workerHandle_;
    std::unique_ptr<ruvia::redis_client> redisClient_;
    ruvia::redis_executor redisBlocking_;
    ruvia::redis_executor redis_;
    CollectorCommandService commands_;
    CollectorDerivedService derived_;
    std::map<std::pair<std::string, std::uint64_t>, DeadlineScheduler::Token> protocolDeadlines_;
    std::map<std::string, std::pair<std::string, DeadlineScheduler::Token>> derivedDeadlines_;
    std::map<std::string, std::set<std::string>, std::less<>> routes_;
    std::map<std::pair<std::string, std::string>, std::uint64_t> routeEpochs_;
    std::map<std::string, ProtocolConnectionInfo, std::less<>> networkConnections_;
    std::map<std::string, LinkState, std::less<>> linkStates_;
    std::map<std::string, std::uint64_t, std::less<>> connectionEpochs_;
    std::map<ClientTargetKey, std::string> targetLeases_;
    std::map<std::string, TargetLeaseDeadline, std::less<>> targetLeaseDeadlines_;
    DeadlineScheduler::Token targetRenewalToken_ = 0;
    std::map<std::string, std::vector<message::StreamMessage>, std::less<>> readyMessages_;
    DeadlineScheduler::Token tickToken_ = 0;
    std::string loadedConfigVersion_;
    std::string desiredConfigVersion_;
    std::optional<std::chrono::steady_clock::time_point> nextOwnershipRefresh_;
    std::chrono::steady_clock::time_point nextStateRefresh_{};
    std::chrono::steady_clock::time_point nextConfigRecovery_{};
    std::map<std::string, ownership::LinkLease, std::less<>> linkLeases_;
    RuntimeSnapshot desiredSnapshot_;
    RuntimeSnapshot loadedSnapshot_;
    std::string loadedSignature_;
    std::map<std::string, std::size_t, std::less<>> linkIndexes_;
    std::map<std::string, std::size_t, std::less<>> deviceIndexes_;
    // 链路本身或其任一设备开启调试的链路。
    std::set<std::string, std::less<>> debugLinks_;
    bool configRecovering_ = true;
    bool needsConfigSnapshot_ = false;
    bool highRecovering_ = true;
    bool normalRecovering_ = true;
    bool controlRecovering_ = true;
    bool linkEventRecovering_ = true;
    bool ingressDraining_ = false;
    std::string renewTargetSha_;
    std::string renewRouteSha_;
    std::string retainSnapshotSha_;
    std::deque<IngressWork> ingressWork_;
    bool stopping_ = false;
    bool shutdownStarted_ = false;
    CollectorPacketService packets_;
    DeadlineScheduler scheduler_;
    ProtocolEngine engine_;
    ruvia::task_scope scope_;
    TcpTransport tcp_;
};

} // namespace service::collector
