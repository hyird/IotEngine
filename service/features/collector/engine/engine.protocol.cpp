#include "service/features/collector/engine/engine.protocol.h"

#include <algorithm>

namespace service::collector {
namespace {

// 解析、截止和轮次收尾都可能产生样本。返回给异步运行层前，按该协议会话的版本固定计划。
std::vector<ProtocolAction> prepared(const RuntimeSnapshot& snapshot, std::vector<ProtocolAction> actions) {
    if (!snapshot.plans.empty()) {
        for (auto& action : actions) {
            if (action.kind == ProtocolActionKind::PublishParsed) {
                snapshot.bindPlan(action.parsed);
            }
        }
    }
    return actions;
}

} // namespace

void ProtocolSessionFactoryRegistry::add(std::unique_ptr<ProtocolSessionFactory> factory) {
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

const ProtocolSessionFactory* ProtocolSessionFactoryRegistry::find(std::string_view protocol) const noexcept {
    const auto current = factories_.find(protocol);
    return current == factories_.end() ? nullptr : current->second.get();
}

const ProtocolSessionFactory& ProtocolSessionFactoryRegistry::require(std::string_view protocol) const {
    const auto* factory = find(protocol);
    if (!factory) {
        throw std::runtime_error("protocol factory is not registered: " + std::string(protocol));
    }
    return *factory;
}

std::vector<std::uint8_t> ProtocolEngine::packetForLogging(std::string_view protocol, std::span<const std::uint8_t> bytes) const {
    const auto* factory = registry_.find(protocol);
    return factory ? factory->packetForLogging(bytes) : std::vector<std::uint8_t>(bytes.begin(), bytes.end());
}

const DeviceDefinition* ProtocolEngine::identifyDebugDevice(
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
            packet.boundDevices && !packet.boundDevices->contains(device.id)) {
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

bool ProtocolEngine::expectsResponse(std::string_view protocol, std::string_view causationId) const {
    const auto* factory = registry_.find(protocol);
    return factory && (factory->definition().responseTracking == ResponseTracking::EverySend || !causationId.empty());
}

RuntimeReconcilePlan
ProtocolEngine::planReconcile(const RuntimeSnapshot& previous, const RuntimeSnapshot& next) const {
    // 复用两版只读索引。只有切换调试标记时才需要排除该字段再比较。
    const auto equivalent = [](const auto& before, const auto& after) {
        if (before.debugEnabled == after.debugEnabled) {
            return before == after;
        }
        auto adjusted = before;
        adjusted.debugEnabled = after.debugEnabled;
        return adjusted == after;
    };
    RuntimeReconcilePlan plan;
    for (const auto& link : previous.links) {
        const auto* current = next.findLink(link.id);
        if (!current || !equivalent(link, *current)) {
            plan.affectedLinks.insert(link.id);
        }
    }
    for (const auto& link : next.links) {
        if (!previous.findLink(link.id)) {
            plan.affectedLinks.insert(link.id);
        }
    }
    for (const auto& device : previous.devices) {
        const auto* current = next.findDevice(device.id);
        if (!current || !equivalent(device, *current)) {
            addChangedDeviceTransport(plan, previous, device);
            if (current) {
                addChangedDeviceTransport(plan, next, *current);
            }
        }
    }
    for (const auto& device : next.devices) {
        if (!previous.findDevice(device.id)) {
            addChangedDeviceTransport(plan, next, device);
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

void ProtocolEngine::reload(std::shared_ptr<const RuntimeSnapshot> snapshot) {
    replaceSnapshot(std::move(snapshot));
    // Configuration generations are immutable for an established connection. Close/recreate
    // is handled by the link factory; retaining a session across incompatible config would
    // allow stale device routes and command responses.
    sessions_.clear();
}

void ProtocolEngine::reload(RuntimeSnapshot snapshot) {
    reload(makeRuntimeSnapshot(std::move(snapshot)));
}

void ProtocolEngine::reloadRetainingSessions(std::shared_ptr<const RuntimeSnapshot> snapshot) {
    replaceSnapshot(std::move(snapshot));
    // TcpTransport owns transport reconciliation. Sessions are retained here until either the target
    // emits a real disconnected event or Worker selectively refreshes an eligible Modbus TCP
    // session after rotating its transport epoch.
}

void ProtocolEngine::reloadRetainingSessions(RuntimeSnapshot snapshot) {
    reloadRetainingSessions(makeRuntimeSnapshot(std::move(snapshot)));
}

std::shared_ptr<const RuntimeSnapshot> ProtocolEngine::snapshot() const noexcept {
    return snapshot_;
}

std::optional<ProtocolSessionRefresh> ProtocolEngine::refreshClientSession(std::string_view connectionId) {
    const auto current = sessions_.find(connectionId);
    if (current == sessions_.end()) {
        return std::nullopt;
    }
    auto& entry = current->second;
    const auto* link = snapshot_->findLink(entry.info.linkId);
    if (!link || link->mode != "TCP Client" || link->status != "enabled" ||
        std::ranges::none_of(link->targets, [&entry](const auto& target) {
            return target.id == entry.info.targetId && target.status == "enabled";
        })) {
        return std::nullopt;
    }

    const auto& factory = registry_.require(link->protocol);
    auto next = factory.createSession(*link, current->first, entry.info.targetId, snapshot_);
    next->inheritTransportState(*entry.session);
    auto started = prepared(*snapshot_, next->connected());
    auto retired = prepared(*entry.snapshot, entry.session->disconnected("configuration_reloaded"));
    entry.session = std::move(next);
    entry.snapshot = snapshot_;
    return ProtocolSessionRefresh{ .connectionId = current->first, .retiredActions = std::move(retired), .startedActions = std::move(started) };
}

std::vector<ProtocolAction> ProtocolEngine::connected(ProtocolConnectionInfo info) {
    const auto* link = snapshot_->findLink(info.linkId);
    if (!link) {
        return { { .kind = ProtocolActionKind::Close,
                   .connectionId = info.connectionId,
                   .reason = "link_config_not_found" } };
    }
    const auto& factory = registry_.require(link->protocol);
    auto session =
        factory.createSession(*link, info.connectionId, info.targetId, snapshot_);
    auto actions = prepared(*snapshot_, session->connected());
    auto connectionId = info.connectionId;
    sessions_.insert_or_assign(std::move(connectionId), SessionEntry{ std::move(info), snapshot_, std::move(session) });
    return actions;
}

std::vector<ProtocolAction> ProtocolEngine::consume(const IngressPacket& packet) {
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
    return prepared(*current->second.snapshot, current->second.session->consume(input));
}

std::vector<ProtocolAction> ProtocolEngine::disconnected(std::string_view connectionId, std::string_view reason) {
    const auto current = sessions_.find(connectionId);
    if (current == sessions_.end()) {
        return {};
    }
    auto actions = prepared(*current->second.snapshot, current->second.session->disconnected(reason));
    sessions_.erase(current);
    return actions;
}

bool ProtocolEngine::matchesExecution(const message::ProtocolTask& task, const RuntimeSnapshot& published) const noexcept {
    const auto current = sessions_.find(task.connectionId);
    if (current == sessions_.end() || task.executionVersion.empty()) {
        return false;
    }
    const auto& entry = current->second;
    const auto& active = *entry.snapshot;
    const auto bound = active.deviceIndexes.find(task.deviceId);
    if (bound == active.deviceIndexes.end() || bound->second.executionVersion != task.executionVersion) {
        return false;
    }
    const auto& device = active.devices[bound->second.position];
    if (device.linkId != entry.info.linkId || device.targetId != entry.info.targetId ||
        device.linkId != task.linkId || device.protocol != task.protocol || device.code != task.deviceCode) {
        return false;
    }
    if (&active == &published) {
        return true;
    }
    // 新快照可能已经发布，但所属 Worker 还在排空旧会话。无关目标或调试开关不阻塞本设备。
    const auto latest = published.deviceIndexes.find(task.deviceId);
    if (latest == published.deviceIndexes.end() || latest->second.executionVersion != task.executionVersion) {
        return false;
    }
    const auto* before = active.findLink(device.linkId);
    const auto* after = published.findLink(device.linkId);
    if (!after || after->status != "enabled" || before->mode != after->mode || before->protocol != after->protocol) {
        return false;
    }
    if (before->mode == "TCP Server") {
        return before->ip == after->ip && before->port == after->port;
    }
    const auto oldTarget = std::ranges::find(before->targets, entry.info.targetId, &LinkTargetDefinition::id);
    const auto newTarget = std::ranges::find(after->targets, entry.info.targetId, &LinkTargetDefinition::id);
    return oldTarget != before->targets.end() && newTarget != after->targets.end() &&
        newTarget->status == "enabled" && sameEndpoint(*oldTarget, *newTarget);
}

std::vector<ProtocolAction> ProtocolEngine::execute(std::string_view connectionId, ProtocolCommand command) {
    const auto current = sessions_.find(connectionId);
    if (current == sessions_.end()) {
        return { { .kind = ProtocolActionKind::FailCommand,
                   .connectionId = std::string(connectionId),
                   .commandId = std::move(command.id),
                   .reason = "engine_device_offline" } };
    }
    const auto* link = current->second.snapshot->findLink(current->second.info.linkId);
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
    return prepared(*current->second.snapshot, capability->execute(std::move(command)));
}

std::vector<ProtocolAction> ProtocolEngine::cancelSend(std::string_view connectionId, std::string_view commandId) {
    const auto current = sessions_.find(connectionId);
    if (current == sessions_.end()) {
        return {};
    }
    auto& entry = current->second;
    auto* command = entry.session->commandCapability();
    return command ? prepared(*entry.snapshot, command->cancelSend(commandId)) : std::vector<ProtocolAction>{};
}

std::vector<ProtocolAction> ProtocolEngine::deadline(std::string_view connectionId, std::uint64_t token) {
    const auto current = sessions_.find(connectionId);
    if (current == sessions_.end()) {
        return {};
    }
    const auto capability = current->second.session->deadlineCapability();
    return capability ? prepared(*current->second.snapshot, capability->deadline(token)) : std::vector<ProtocolAction>{};
}

std::vector<ProtocolAction> ProtocolEngine::parsedPublished(std::string_view connectionId, std::uint64_t publicationToken) {
    const auto current = sessions_.find(connectionId);
    return current == sessions_.end() ? std::vector<ProtocolAction>{}
                                      : prepared(*current->second.snapshot, current->second.session->parsedPublished(publicationToken));
}

bool ProtocolEngine::contains(std::string_view connectionId) const noexcept {
    return sessions_.contains(connectionId);
}

bool ProtocolEngine::targetAllowsSessionRefresh(const RuntimeSnapshot& snapshot, const ClientTargetKey& target) const {
    bool allowed = true;
    snapshot.visitDevices(target.first, target.second, [this, &allowed](const DeviceDefinition& device) {
        allowed = allowed && registry_.require(device.protocol).canRefreshTransport(device);
    });
    return allowed;
}

void ProtocolEngine::addChangedDeviceTransport(RuntimeReconcilePlan& plan, const RuntimeSnapshot& snapshot, const DeviceDefinition& device) const {
    plan.affectedLinks.insert(device.linkId);
    const auto* link = snapshot.findLink(device.linkId);
    if (!link || link->mode != "TCP Client") {
        plan.restartLinks.insert(device.linkId);
        return;
    }
    if (device.targetId.empty()) {
        return;
    }
    if (registry_.require(device.protocol).canRefreshTransport(device)) {
        plan.refreshClientSessions.emplace(device.linkId, device.targetId);
    } else {
        plan.restartClientTargets.emplace(device.linkId, device.targetId);
    }
}

void ProtocolEngine::replaceSnapshot(std::shared_ptr<const RuntimeSnapshot> snapshot) {
    if (!snapshot) {
        snapshot = makeRuntimeSnapshot({});
    }
    for (const auto& link : snapshot->links) {
        const auto& factory = registry_.require(link.protocol);
        factory.definition().validateLink(link);
    }
    snapshot_ = std::move(snapshot);
}

} // namespace service::collector
