#pragma once

#include <algorithm>
#include <map>
#include <memory>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/collector.types.h"
#include "service/features/collector/engine/engine.types.h"

namespace service::collector {

// The registry is owned and accessed by one Collector Worker. It deliberately has no mutex and no
// process-wide singleton; every Worker gets isolated protocol factory objects.
class ProtocolSessionFactoryRegistry final {
  public:
    void add(std::unique_ptr<ProtocolSessionFactory> factory) {
        if (!factory) {
            throw std::invalid_argument("protocol factory is null");
        }
        const std::string name(factory->definition().name);
        if (name.empty()) {
            throw std::invalid_argument("protocol factory name is empty");
        }
        if (!factories_.emplace(name, std::move(factory)).second) {
            throw std::invalid_argument("duplicate protocol factory: " + name);
        }
    }

    [[nodiscard]] const ProtocolSessionFactory* find(std::string_view protocol) const noexcept {
        const auto current = factories_.find(protocol);
        return current == factories_.end() ? nullptr : current->second.get();
    }

    [[nodiscard]] const ProtocolSessionFactory& require(std::string_view protocol) const {
        const auto* factory = find(protocol);
        if (!factory) {
            throw std::runtime_error("protocol factory is not registered: " + std::string(protocol));
        }
        return *factory;
    }

  private:
    std::map<std::string, std::unique_ptr<ProtocolSessionFactory>, std::less<>> factories_;
};

// Worker-affine protocol engine. It owns every socket's protocol session and is the only layer
// shared by Modbus, S7 and SL651. Scheduling semantics remain inside each concrete session.
class ProtocolEngine final {
  public:
    explicit ProtocolEngine(ProtocolSessionFactoryRegistry registry) : registry_(std::move(registry)) {}

    [[nodiscard]] std::vector<std::uint8_t> packetForLogging(std::string_view protocol, std::span<const std::uint8_t> bytes) const {
        const auto* factory = registry_.find(protocol);
        return factory ? factory->packetForLogging(bytes) : std::vector<std::uint8_t>(bytes.begin(), bytes.end());
    }

    [[nodiscard]] const DeviceDefinition* identifyDebugDevice(
        const RuntimeSnapshot& snapshot,
        const DebugPacketIdentity& packet
    ) const {
        const auto* link = snapshot.findLink(packet.linkId);
        if (!link) {
            return nullptr;
        }
        const auto& factory = registry_.require(link->protocol);
        const auto attribution = factory.definition().packetAttribution;
        // 主动上报协议的传输片段不能代替已通过完整帧校验的设备身份。
        if (attribution == PacketAttribution::ParsedFrame && packet.direction == "RX" &&
            !packet.deviceOnly && packet.knownDevice.empty()) {
            return nullptr;
        }
        const DeviceDefinition* selected = nullptr;
        for (const auto& device : snapshot.devices) {
            if (device.linkId != packet.linkId || device.protocol != link->protocol) {
                continue;
            }
            if (!packet.knownDevice.empty() && device.id != packet.knownDevice) {
                continue;
            }
            if (!packet.targetId.empty() && device.targetId != packet.targetId) {
                continue;
            }
            if (attribution == PacketAttribution::Connection && packet.knownDevice.empty() &&
                packet.boundDevices && !packet.boundDevices->empty() &&
                !packet.boundDevices->contains(device.id)) {
                continue;
            }
            if (!factory.packetMatchesDevice(device, packet.direction, packet.bytes)) {
                continue;
            }
            if (selected) {
                return nullptr;
            }
            selected = &device;
        }
        return selected;
    }

    [[nodiscard]] bool expectsResponse(std::string_view protocol, std::string_view causationId) const {
        const auto* factory = registry_.find(protocol);
        return factory && (factory->definition().responseTracking == ResponseTracking::EverySend || !causationId.empty());
    }

    [[nodiscard]] RuntimeReconcilePlan
    planReconcile(const RuntimeSnapshot& previous, const RuntimeSnapshot& next) const {
        std::map<std::string, LinkDefinition, std::less<>> previousLinks;
        std::map<std::string, LinkDefinition, std::less<>> nextLinks;
        std::map<std::string, DeviceDefinition, std::less<>> previousDevices;
        std::map<std::string, DeviceDefinition, std::less<>> nextDevices;

        for (const auto& link : previous.links) {
            previousLinks.insert_or_assign(link.id, link);
        }
        for (auto& [id, link] : previousLinks) {
            link.debugEnabled = false;
        }
        for (const auto& link : next.links) {
            nextLinks.insert_or_assign(link.id, link);
        }
        for (auto& [id, link] : nextLinks) {
            link.debugEnabled = false;
        }
        for (const auto& device : previous.devices) {
            previousDevices.insert_or_assign(device.id, device);
        }
        for (auto& [id, device] : previousDevices) {
            device.debugEnabled = false;
        }
        for (const auto& device : next.devices) {
            nextDevices.insert_or_assign(device.id, device);
        }
        for (auto& [id, device] : nextDevices) {
            device.debugEnabled = false;
        }

        RuntimeReconcilePlan plan;
        for (const auto& [id, link] : previousLinks) {
            const auto current = nextLinks.find(id);
            if (current == nextLinks.end() || current->second != link) {
                plan.affectedLinks.insert(id);
            }
        }
        for (const auto& [id, link] : nextLinks) {
            const auto old = previousLinks.find(id);
            if (old == previousLinks.end() || old->second != link) {
                plan.affectedLinks.insert(id);
            }
        }

        for (const auto& [id, device] : previousDevices) {
            const auto current = nextDevices.find(id);
            if (current == nextDevices.end() || current->second != device) {
                addChangedDeviceTransport(plan, previousLinks, device);
                if (current != nextDevices.end()) {
                    addChangedDeviceTransport(plan, nextLinks, current->second);
                }
            }
        }
        for (const auto& [id, device] : nextDevices) {
            if (!previousDevices.contains(id)) {
                addChangedDeviceTransport(plan, nextLinks, device);
            }
        }
        for (auto current = plan.refreshClientSessions.begin();
             current != plan.refreshClientSessions.end();) {
            if (!targetAllowsSessionRefresh(previous, *current) ||
                !targetAllowsSessionRefresh(next, *current)) {
                plan.restartClientTargets.insert(*current);
                current = plan.refreshClientSessions.erase(current);
            } else {
                ++current;
            }
        }
        return plan;
    }

    void reload(std::shared_ptr<const RuntimeSnapshot> snapshot) {
        replaceSnapshot(std::move(snapshot));
        // Configuration generations are immutable for an established connection. Close/recreate
        // is handled by the link factory; retaining a session across incompatible config would
        // allow stale device routes and command responses.
        sessions_.clear();
    }

    void reload(RuntimeSnapshot snapshot) {
        reload(makeRuntimeSnapshot(std::move(snapshot)));
    }

    void reloadRetainingSessions(std::shared_ptr<const RuntimeSnapshot> snapshot) {
        replaceSnapshot(std::move(snapshot));
        // TcpTransport owns transport reconciliation. Sessions are retained here until either the target
        // emits a real disconnected event or Worker selectively refreshes an eligible Modbus TCP
        // session after rotating its transport epoch.
    }

    void reloadRetainingSessions(RuntimeSnapshot snapshot) {
        reloadRetainingSessions(makeRuntimeSnapshot(std::move(snapshot)));
    }

    [[nodiscard]] std::shared_ptr<const RuntimeSnapshot> snapshot() const noexcept {
        return snapshot_;
    }

    [[nodiscard]] std::vector<ProtocolSessionRefresh>
    refreshClientSessions(const std::set<ClientTargetKey>& targets) {
        std::vector<ProtocolSessionRefresh> refreshed;
        for (auto& [connectionId, entry] : sessions_) {
            if (entry.info.targetId.empty() ||
                !targets.contains({ entry.info.linkId, entry.info.targetId })) {
                continue;
            }

            const auto* link = snapshot_->findLink(entry.info.linkId);
            if (!link || link->mode != "TCP Client" ||
                link->status != "enabled") {
                continue;
            }
            const auto target = std::find_if(
                link->targets.begin(),
                link->targets.end(),
                [&entry](const auto& candidate) {
                    return candidate.id == entry.info.targetId && candidate.status == "enabled";
                }
            );
            // A removed or disabled target is being closed by TcpTransport. Let its real disconnected
            // event retire the protocol session and connection epoch in the normal order.
            if (target == link->targets.end()) {
                continue;
            }

            const auto& factory = registry_.require(link->protocol);
            auto nextSession = factory.createSession(*link, connectionId, entry.info.targetId, snapshot_);
            nextSession->inheritTransportState(*entry.session);
            auto startedActions = nextSession->connected();
            auto retiredActions = entry.session->disconnected("configuration_reloaded");
            entry.session = std::move(nextSession);
            refreshed.push_back({ .connectionId = connectionId, .retiredActions = std::move(retiredActions), .startedActions = std::move(startedActions) });
        }
        return refreshed;
    }

    [[nodiscard]] std::vector<ProtocolAction> connected(ProtocolConnectionInfo info) {
        const auto* link = snapshot_->findLink(info.linkId);
        if (!link) {
            return { { .kind = ProtocolActionKind::Close,
                       .connectionId = info.connectionId,
                       .reason = "link_config_not_found" } };
        }
        const auto& factory = registry_.require(link->protocol);
        auto session =
            factory.createSession(*link, info.connectionId, info.targetId, snapshot_);
        auto actions = session->connected();
        auto connectionId = info.connectionId;
        sessions_.insert_or_assign(std::move(connectionId), SessionEntry{ std::move(info), std::move(session) });
        return actions;
    }

    [[nodiscard]] std::vector<ProtocolAction> consume(const IngressPacket& packet) {
        const auto current = sessions_.find(packet.connectionId);
        if (current == sessions_.end()) {
            return { { .kind = ProtocolActionKind::Close,
                       .connectionId = packet.connectionId,
                       .reason = "protocol_session_not_found" } };
        }
        ProtocolInput input{ .messageId = packet.messageId,
                             .linkId = packet.linkId,
                             .connectionId = packet.connectionId,
                             .remoteAddress = packet.remoteAddress,
                             .receivedAtMs = packet.occurredAtMs,
                             .bytes = packet.payload };
        return current->second.session->consume(input);
    }

    [[nodiscard]] std::vector<ProtocolAction> disconnected(std::string_view connectionId, std::string_view reason) {
        const auto current = sessions_.find(connectionId);
        if (current == sessions_.end()) {
            return {};
        }
        auto actions = current->second.session->disconnected(reason);
        sessions_.erase(current);
        return actions;
    }

    [[nodiscard]] std::vector<ProtocolAction> execute(std::string_view connectionId, ProtocolCommand command) {
        const auto current = sessions_.find(connectionId);
        if (current == sessions_.end()) {
            return { { .kind = ProtocolActionKind::FailCommand,
                       .connectionId = std::string(connectionId),
                       .commandId = std::move(command.id),
                       .reason = "engine_device_offline" } };
        }
        const auto* link = snapshot_->findLink(current->second.info.linkId);
        if (!link || (!command.protocol.empty() && link->protocol != command.protocol)) {
            return { { .kind = ProtocolActionKind::FailCommand,
                       .connectionId = std::string(connectionId),
                       .commandId = std::move(command.id),
                       .reason = "protocol_route_mismatch" } };
        }
        const auto& definition = registry_.require(link->protocol).definition();
        const auto supported = command.kind == "discovery" ? ProtocolCapability::Discovery
                                                           : ProtocolCapability::Commands;
        if (!definition.capabilities.has(supported)) {
            return { { .kind = ProtocolActionKind::FailCommand,
                       .connectionId = std::string(connectionId),
                       .commandId = std::move(command.id),
                       .reason = "protocol_command_not_supported" } };
        }
        const auto capability = current->second.session->commandCapability();
        if (!capability) {
            return { { .kind = ProtocolActionKind::FailCommand,
                       .connectionId = std::string(connectionId),
                       .commandId = std::move(command.id),
                       .reason = "protocol_command_not_supported" } };
        }
        return capability->execute(std::move(command));
    }

    [[nodiscard]] std::vector<ProtocolAction> deadline(std::string_view connectionId, std::uint64_t token) {
        const auto current = sessions_.find(connectionId);
        if (current == sessions_.end()) {
            return {};
        }
        const auto capability = current->second.session->deadlineCapability();
        return capability ? capability->deadline(token) : std::vector<ProtocolAction>{};
    }

    [[nodiscard]] std::vector<ProtocolAction> parsedPublished(std::string_view connectionId, std::uint64_t publicationToken) {
        const auto current = sessions_.find(connectionId);
        return current == sessions_.end() ? std::vector<ProtocolAction>{}
                                          : current->second.session->parsedPublished(publicationToken);
    }

    [[nodiscard]] bool contains(std::string_view connectionId) const noexcept {
        return sessions_.contains(connectionId);
    }

  private:
    struct SessionEntry {
        ProtocolConnectionInfo info;
        std::unique_ptr<ProtocolSession> session;
    };

    [[nodiscard]] bool targetAllowsSessionRefresh(const RuntimeSnapshot& snapshot, const ClientTargetKey& target) const {
        return std::none_of(snapshot.devices.begin(), snapshot.devices.end(), [&target, this](const auto& device) {
            return device.linkId == target.first &&
                device.targetId == target.second &&
                !registry_.require(device.protocol).canRefreshTransport(device);
        });
    }

    void addChangedDeviceTransport(RuntimeReconcilePlan& plan, const std::map<std::string, LinkDefinition, std::less<>>& links, const DeviceDefinition& device) const {
        plan.affectedLinks.insert(device.linkId);
        const auto link = links.find(device.linkId);
        if (link == links.end() || link->second.mode != "TCP Client" || device.targetId.empty()) {
            plan.restartLinks.insert(device.linkId);
            return;
        }
        if (registry_.require(device.protocol).canRefreshTransport(device)) {
            plan.refreshClientSessions.emplace(device.linkId, device.targetId);
        } else {
            plan.restartClientTargets.emplace(device.linkId, device.targetId);
        }
    }

    void replaceSnapshot(std::shared_ptr<const RuntimeSnapshot> snapshot) {
        if (!snapshot) {
            snapshot = makeRuntimeSnapshot({});
        }
        for (const auto& link : snapshot->links) {
            const auto& factory = registry_.require(link.protocol);
            factory.validateLink(link);
        }
        snapshot_ = std::move(snapshot);
    }

    ProtocolSessionFactoryRegistry registry_;
    std::shared_ptr<const RuntimeSnapshot> snapshot_ = makeRuntimeSnapshot({});
    std::map<std::string, SessionEntry, std::less<>> sessions_;
};

} // namespace service::collector
