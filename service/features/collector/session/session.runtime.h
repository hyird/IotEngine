#pragma once

#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_ref.h>

#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/command/command.processor.h"
#include "service/features/collector/connection/connection_registry.h"
#include "service/features/collector/connection/route_registry.h"
#include "service/features/collector/engine/engine.protocol.h"
#include "service/features/collector/ingress/ingress.runtime.h"
#include "service/features/collector/ownership/ownership.runtime.h"
#include "service/features/collector/packet/packet.processor.h"
#include "service/features/collector/sample/sample.processor.h"
#include "service/features/collector/scheduling/scheduling.runtime.h"
#include "service/features/collector/tcp/tcp.transport.h"

namespace service::collector {

// 每个 Worker 独占一套协议会话及动作分派。网络回调立即更新可路由状态，
// 协议侧则按入队次序推进；配置刷新一次性切换全部相关代次。
class SessionRuntime final {
  public:
    SessionRuntime(ruvia::redis_executor redis, std::shared_ptr<const telemetry::Router> router, common::UuidV7State& uuidState, const common::WorkerIdentity& identity, const std::string& workerInstanceId, const std::string& group, const std::string& consumer, ruvia::worker_ref worker, DeadlineScheduler& scheduler, TcpTransport& tcp, TargetLeaseManager& targets);
    SessionRuntime(const SessionRuntime&) = delete;
    SessionRuntime& operator=(const SessionRuntime&) = delete;

    void connected(ProtocolConnectionInfo info);
    void disconnected(std::string connectionId, std::string reason);
    void received(IngressPacket packet);
    ruvia::task<void> dispatch(const std::string& stream, const message::StreamMessage& message, bool high);
    void initialize(std::shared_ptr<const RuntimeSnapshot> snapshot);
    [[nodiscard]] RuntimeReconcilePlan reconcile(std::shared_ptr<const RuntimeSnapshot> snapshot);
    ruvia::task<void> refresh(const RuntimeReconcilePlan& plan);

    [[nodiscard]] std::shared_ptr<const RuntimeSnapshot> snapshot() const noexcept { return engine_.snapshot(); }

    ruvia::task<void> renewRoutes() { return routes_.renew(); }

    void stop() noexcept;

    [[nodiscard]] ruvia::task<void> join() { co_await lanes_.join(); }

    ruvia::task<void> releaseRoutes() { return routes_.releaseAll(); }

  private:
    struct Confirmation final {
        std::uint64_t token{};
        std::string packetId;
        std::string acquisitionId;
    };

    // 一份物理上报一个回执；须等所有归属方提交，再按记录顺序推进协议状态。
    struct Publication final {
        telemetry::Receipt receipt;
        std::uint64_t sessionEpoch{};
        std::vector<Confirmation> confirmations;
    };

    static ProtocolSessionFactoryRegistry protocols();
    ruvia::task<void> refreshClient(std::string connectionId);
    ruvia::task<void> dispatchTarget(const std::string& stream, const std::string& entryId, const message::ProtocolTask& task, bool high, const std::string& connectionId);
    ruvia::task<void> consumeConnectionEvent(IngressQueue::ConnectionEvent event);
    ruvia::task<void> consumeIngress(IngressPacket packet);
    ruvia::task<void> sendDirect(std::string connectionId, std::uint64_t sessionEpoch, std::vector<std::uint8_t> bytes, std::string commandId, std::string acquisitionId, std::string replyToPacketId);
    ruvia::task<void> completeDirectEgress(bool success, EgressLogContext egressLog);
    ruvia::task<void> captureDebug(std::string_view linkId, std::string_view connectionId, std::uint64_t sessionEpoch, std::string_view address, std::string_view direction, std::span<const std::uint8_t> bytes, std::int64_t timestamp, std::string_view knownDevice = {}, bool deviceOnly = false, std::string_view eventId = {}, std::string_view status = {}, std::string_view reason = {}, const message::PointReport* report = nullptr, std::string_view replyToPacketId = {}, std::string_view acquisitionId = {});
    ruvia::task<void> finishDebugResponse(std::string_view connectionId, std::uint64_t sessionEpoch, bool success, std::string_view reason = {}, std::string_view commandId = {});
    ruvia::task<bool> checkpointMqtt(const std::string& connectionId, std::uint64_t sessionEpoch);
    ruvia::task<void> applyActions(std::string connectionId, std::uint64_t sessionEpoch, std::vector<ProtocolAction> actions);
    void publish(const std::string& connectionId, std::uint64_t sessionEpoch, std::span<message::ParsedDeviceMessage> samples, Publication publication);
    ruvia::task<void> awaitCommits(std::string connectionId);
    ruvia::task<void> acknowledge(std::string connectionId, std::vector<Publication> committed);
    ruvia::task<void> finishCommand(std::string_view commandId, bool success, std::string_view reason);
    ruvia::task<void> failUndeliverable(std::string_view stream, std::string_view entryId, const message::ProtocolTask& task, std::string_view reason);
    ruvia::task<void> failPendingForConnection(std::string_view connectionId, std::string_view reason);
    ruvia::task<void> protocolDue(std::string connectionId, std::uint64_t token);

    ruvia::redis_executor redis_;
    common::UuidV7State& uuidState_;
    const common::WorkerIdentity& identity_;
    std::string group_;
    ruvia::worker_ref worker_;
    ruvia::task_group lanes_;
    TcpTransport& tcp_;
    TargetLeaseManager& targets_;
    ProtocolEngine engine_;
    ConnectionRegistry connections_;
    RouteRegistry routes_;
    CollectorPacketProcessor packets_;
    CollectorCommandProcessor commands_;
    std::shared_ptr<const telemetry::Router> router_;
    CollectorSampleProcessor samples_;
    // 按到达顺序等待提交，等待期间连接继续接收；确认顺序与上报顺序一致。
    std::map<std::string, std::deque<Publication>, std::less<>> publications_;
    ruvia::stop_source commitWaits_;
    IngressQueue ingress_;
    SessionDeadlines deadlines_;
    std::map<std::string, EgressLogContext, std::less<>> debugPendingSends_;
    // 运行中关闭调试仍须终结已经记录的轮次。每连接、每设备至多一个。
    std::map<std::string, std::map<std::string, std::string, std::less<>>, std::less<>> debugPolls_;
    bool stopping_ = false;
};

} // namespace service::collector
