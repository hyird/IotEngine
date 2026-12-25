#pragma once

#include <algorithm>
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

#include "service/common/collector/protocol_task.h"
#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/collector.types.h"
#include "service/features/collector/engine/engine.types.h"

namespace service::collector {

// 接入 Worker 独占协议工厂和会话，不共享可变状态。
class ProtocolSessionFactoryRegistry final {
  public:
    void add(std::unique_ptr<ProtocolSessionFactory> factory);

    [[nodiscard]] const ProtocolSessionFactory* find(std::string_view protocol) const noexcept;

    [[nodiscard]] const ProtocolSessionFactory& require(std::string_view protocol) const;

  private:
    std::map<std::string, std::unique_ptr<ProtocolSessionFactory>, std::less<>> factories_;
};

// Worker-affine protocol engine. It owns every socket's protocol session and is the only layer
// shared by Modbus, S7 and SL651. Scheduling semantics remain inside each concrete session.
class ProtocolEngine final {
  public:
    explicit ProtocolEngine(ProtocolSessionFactoryRegistry registry) : registry_(std::move(registry)) {}

    [[nodiscard]] std::vector<std::uint8_t> packetForLogging(std::string_view protocol, std::span<const std::uint8_t> bytes) const;

    [[nodiscard]] const DeviceDefinition* identifyDebugDevice(
        const RuntimeSnapshot& snapshot,
        const DebugPacketIdentity& packet
    ) const;

    [[nodiscard]] bool expectsResponse(std::string_view protocol, std::string_view causationId) const;

    [[nodiscard]] RuntimeReconcilePlan
    planReconcile(const RuntimeSnapshot& previous, const RuntimeSnapshot& next) const;

    void reload(std::shared_ptr<const RuntimeSnapshot> snapshot);

    void reload(RuntimeSnapshot snapshot);

    void reloadRetainingSessions(std::shared_ptr<const RuntimeSnapshot> snapshot);

    void reloadRetainingSessions(RuntimeSnapshot snapshot);

    [[nodiscard]] std::shared_ptr<const RuntimeSnapshot> snapshot() const noexcept;

    [[nodiscard]] std::optional<ProtocolSessionRefresh> refreshClientSession(std::string_view connectionId);

    [[nodiscard]] std::vector<ProtocolAction> connected(ProtocolConnectionInfo info);

    [[nodiscard]] std::vector<ProtocolAction> consume(const IngressPacket& packet);

    [[nodiscard]] std::vector<ProtocolAction> disconnected(std::string_view connectionId, std::string_view reason);

    [[nodiscard]] bool matchesExecution(const message::ProtocolTask& task, const RuntimeSnapshot& published) const noexcept;

    [[nodiscard]] std::vector<ProtocolAction> execute(std::string_view connectionId, ProtocolCommand command);

    [[nodiscard]] std::vector<ProtocolAction> cancelSend(std::string_view connectionId, std::string_view commandId);

    [[nodiscard]] std::vector<ProtocolAction> deadline(std::string_view connectionId, std::uint64_t token);

    [[nodiscard]] std::vector<ProtocolAction> parsedPublished(std::string_view connectionId, std::uint64_t publicationToken);

    [[nodiscard]] bool contains(std::string_view connectionId) const noexcept;

    [[nodiscard]] ProtocolSession* session(std::string_view connectionId) noexcept {
        const auto it = sessions_.find(connectionId);
        return it == sessions_.end() ? nullptr : it->second.session.get();
    }

  private:
    struct SessionEntry {
        ProtocolConnectionInfo info;
        std::shared_ptr<const RuntimeSnapshot> snapshot;
        std::unique_ptr<ProtocolSession> session;
    };

    [[nodiscard]] bool targetAllowsSessionRefresh(const RuntimeSnapshot& snapshot, const ClientTargetKey& target) const;

    void addChangedDeviceTransport(RuntimeReconcilePlan& plan, const RuntimeSnapshot& snapshot, const DeviceDefinition& device) const;

    void replaceSnapshot(std::shared_ptr<const RuntimeSnapshot> snapshot);

    ProtocolSessionFactoryRegistry registry_;
    std::shared_ptr<const RuntimeSnapshot> snapshot_ = makeRuntimeSnapshot({});
    std::map<std::string, SessionEntry, std::less<>> sessions_;
};

} // namespace service::collector
