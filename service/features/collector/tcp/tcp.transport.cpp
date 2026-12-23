#include "service/features/collector/tcp/tcp.transport.h"

#include "service/common/messaging/envelope.h"
#include "service/infra/logging/log.h"

namespace service::collector {

namespace {

constexpr std::size_t kMaxTcpConnections = 4096;
constexpr auto kActivityWindow = std::chrono::milliseconds(100);

} // namespace

auto TcpTransport::reload(const RuntimeSnapshot& snapshot) -> void {
    stopTransports();
    stopped_ = false;
    definitions_.clear();
    for (const auto& link : snapshot.links) {
        definitions_.emplace(link.id, link);
        startDefinition(link);
    }
}

auto TcpTransport::stopLinks(const std::set<std::string, std::less<>>& linkIds) -> void {
    for (auto current = listeners_.begin(); current != listeners_.end();) {
        if (!linkIds.contains(current->first)) {
            ++current;
            continue;
        }
        current->second->stop();
        current = listeners_.erase(current);
    }
    for (auto current = clients_.begin(); current != clients_.end();) {
        if (!linkIds.contains(current->second->link.id)) {
            ++current;
            continue;
        }
        current->second->stop();
        current = clients_.erase(current);
    }
    std::vector<std::string> closing;
    for (const auto& [connectionId, linkId] : connectionLinks_) {
        if (linkIds.contains(linkId)) {
            closing.push_back(connectionId);
        }
    }
    for (const auto& connectionId : closing) {
        close(connectionId, "config_reloaded");
    }
    for (const auto& linkId : linkIds) {
        lastActivity_.erase(linkId);
    }
}

auto TcpTransport::reconcile(const RuntimeSnapshot& snapshot, const RuntimeReconcilePlan& plan) -> void {
    stopped_ = false;
    std::map<std::string, const LinkDefinition*, std::less<>> nextLinks;
    for (const auto& link : snapshot.links) {
        if (plan.affectedLinks.contains(link.id)) {
            nextLinks.emplace(link.id, &link);
        }
    }

    for (const auto& linkId : plan.affectedLinks) {
        const auto old = definitions_.find(linkId);
        const auto next = nextLinks.find(linkId);
        const auto* nextLink = next == nextLinks.end() ? nullptr : next->second;
        const bool incrementalClient =
            !plan.restartLinks.contains(linkId) &&
            old != definitions_.end() && nextLink &&
            old->second.mode == "TCP Client" &&
            nextLink->mode == "TCP Client" &&
            old->second.protocol == nextLink->protocol;

        if (incrementalClient) {
            definitions_.insert_or_assign(linkId, *nextLink);
            reconcileClientTargets(*nextLink, plan.restartClientTargets);
            continue;
        }

        stopLinks({ linkId });
        definitions_.erase(linkId);
        if (nextLink) {
            definitions_.emplace(linkId, *nextLink);
            startDefinition(*nextLink);
        }
    }
}

auto TcpTransport::stop() noexcept -> void {
    if (stopped_) {
        return;
    }
    stopped_ = true;
    stopTransports();
    definitions_.clear();
}

auto TcpTransport::close(std::string_view connectionId, std::string reason) -> void {
    const auto current = connections_.find(connectionId);
    if (current != connections_.end()) {
        auto connection = current->second;
        connection->close(std::move(reason));
    }
}

auto TcpTransport::advanceSessionEpoch(std::string_view connectionId) -> std::uint64_t {
    if (!connections_.contains(connectionId)) {
        return 0;
    }
    const auto current = connectionEpochs_.find(connectionId);
    if (current == connectionEpochs_.end()) {
        return 0;
    }
    current->second = ++sessionEpoch_;
    return current->second;
}

auto TcpTransport::connectionIds(std::string_view linkId) const -> std::vector<std::string> {
    std::vector<std::string> result;
    for (const auto& [connectionId, ownerLinkId] : connectionLinks_) {
        if (ownerLinkId == linkId) {
            result.push_back(connectionId);
        }
    }
    return result;
}

auto TcpTransport::revokeTarget(std::string_view connectionId, std::string reason) -> bool {
    for (const auto& [key, client] : clients_) {
        (void)key;
        if (client->connectionId == connectionId) {
            client->revoke(std::move(reason));
            return true;
        }
    }
    return false;
}

auto TcpTransport::classify(const std::error_code& error) -> Failure {
    if (error == asio::error::eof) {
        return { "remote_closed", "远端已关闭连接", true };
    }
    if (error == asio::error::connection_refused) {
        return { "connection_refused", "目标拒绝连接", true };
    }
    if (error == asio::error::connection_reset) {
        return { "connection_reset", "连接被远端重置", true };
    }
    if (error == asio::error::timed_out) {
        return { "timed_out", "连接超时", true };
    }
    if (error == asio::error::host_unreachable) {
        return { "host_unreachable", "目标主机不可达", true };
    }
    if (error == asio::error::network_unreachable) {
        return { "network_unreachable", "目标网络不可达", true };
    }
    if (error == asio::error::invalid_argument) {
        return { "invalid_address", "目标地址无效", false };
    }
    if (error == asio::error::operation_aborted) {
        return { "local_closed", "本地已关闭连接", false };
    }
    return { "transport_error", "链路传输异常", true };
}

auto TcpTransport::startServer(const LinkDefinition& link) -> void {
    try {
        auto listener = std::make_shared<Listener>(
            ioContext_,
            deadlines_,
            link,
            [this, link](asio::ip::tcp::socket socket, std::string remote) {
                const auto definition = definitions_.find(link.id);
                if (stopped_ || definition == definitions_.end() ||
                    definition->second.mode != "TCP Server" ||
                    definition->second.status != "enabled") {
                    return;
                }
                if (connections_.size() >= kMaxTcpConnections) {
                    LOG_WARN << "[Collector][TCP] Rejecting excess connection from " << remote
                             << ", active_connections=" << connections_.size();
                    std::error_code ignored;
                    socket.close(ignored);
                    return;
                }
                addConnection(definition->second, {}, service::infra::nextUuidV7(uuidState_), std::move(remote), std::move(socket));
            }
        );
        listeners_.emplace(link.id, listener);
        listener->start();
        publish(link.id, "listening");
    } catch (const std::system_error& error) {
        std::string_view reason = "listener_start_failed";
#if defined(_WIN32)
        // Windows has no SO_REUSEPORT equivalent. Every worker still attempts to
        // own its listener, and workers that cannot bind report the platform limit
        // instead of silently becoming idle.
        if (workerCount_ > 1 && error.code() == asio::error::address_in_use) {
            reason = "listener_port_reuse_unavailable";
        }
#endif
        publish(link.id, "error", reason, error.what());
    } catch (const std::exception& error) {
        publish(link.id, "error", "listener_start_failed", error.what());
    }
}

auto TcpTransport::startDefinition(const LinkDefinition& link) -> void {
    if (link.status != "enabled") {
        publish(link.id, "stopped");
        return;
    }
    if (link.mode == "TCP Server") {
        startServer(link);
    } else if (link.mode == "TCP Client") {
        startClients(link);
    } else {
        publish(link.id, "error", "unsupported_link_mode", "不支持的链路模式");
    }
}

auto TcpTransport::startClients(const LinkDefinition& link) -> void {
    bool started = false;
    for (const auto& target : link.targets) {
        if (target.status != "enabled") {
            continue;
        }
        started = true;
        startClient(link, target);
    }
    if (!started) {
        publish(link.id, "idle");
    }
}

auto TcpTransport::reconcileClientTargets(
    const LinkDefinition& link,
    const std::set<ClientTargetKey>& restartClientTargets
) -> void {
    std::map<std::string, LinkTargetDefinition, std::less<>> desired;
    if (link.status == "enabled") {
        for (const auto& target : link.targets) {
            if (target.status != "enabled") {
                continue;
            }
            desired.insert_or_assign(target.id, target);
        }
    }

    for (auto current = clients_.begin(); current != clients_.end();) {
        auto& client = current->second;
        if (client->link.id != link.id) {
            ++current;
            continue;
        }
        const auto target = desired.find(client->target.id);
        const bool forced =
            restartClientTargets.contains({ link.id, client->target.id });
        const bool endpointUnchanged =
            target != desired.end() &&
            target->second.ip == client->target.ip &&
            target->second.port == client->target.port;
        if (forced || !endpointUnchanged) {
            client->stop();
            current = clients_.erase(current);
            continue;
        }

        client->link = link;
        client->target = target->second;
        desired.erase(target);
        ++current;
    }

    for (const auto& [targetId, target] : desired) {
        (void)targetId;
        startClient(link, target);
    }

    bool hasAssignedTarget = false;
    bool hasConnectedTarget = false;
    bool hasFailedTarget = false;
    for (const auto& [key, client] : clients_) {
        (void)key;
        if (client->link.id != link.id) {
            continue;
        }
        hasAssignedTarget = true;
        hasConnectedTarget = hasConnectedTarget || connections_.contains(client->connectionId);
        hasFailedTarget = hasFailedTarget || client->failed;
    }
    if (link.status != "enabled") {
        publish(link.id, "stopped");
    } else if (!hasAssignedTarget) {
        publish(link.id, "idle");
    } else if (hasConnectedTarget) {
        publish(link.id, "connected");
    } else {
        publish(link.id, hasFailedTarget ? "reconnecting" : "connecting");
    }
}

// 只有收到数据才安排一次尾沿发布；同一窗口内持续更新最后活动时间。
// 建连、断开和配置切换均立即发布最新状态，同时撤销旧窗口，避免迟到覆盖。
void TcpTransport::publishActivity(const std::string& linkId, bool server) {
    if (!onState_) {
        return;
    }
    const auto [pending, inserted] = activityUpdates_.try_emplace(linkId);
    if (inserted) {
        pending->second = deadlines_.scheduleAfter(kActivityWindow, [this, linkId, server] {
            activityUpdates_.erase(linkId);
            publish(linkId, server ? "listening" : "connected");
        });
    }
}

auto TcpTransport::addConnection(const LinkDefinition& link, std::string targetId, std::string id, std::string remote, asio::ip::tcp::socket socket) -> void {
    // 小帧握手、轮询和协议确认不能等到对端延迟 ACK 才发出。
    std::error_code optionError;
    socket.set_option(asio::ip::tcp::no_delay(true), optionError);
    if (optionError) {
        LOG_WARN << "[Collector][TCP] TCP_NODELAY: " << optionError.message();
    }
    const auto connectionId = id;
    const auto sessionEpoch = ++sessionEpoch_;
    connectionEpochs_[connectionId] = sessionEpoch;
    auto connection = std::make_shared<Connection>(
        std::move(socket),
        id,
        remote,
        [this, linkId = link.id, targetKey = targetId.empty() ? std::string{} : link.id + ':' + targetId](const std::string& currentId, const std::string& currentRemote, std::vector<std::uint8_t> bytes) {
            auto& activity = lastActivity_[linkId];
            activity = message::utcNowMilliseconds();
            if (!targetKey.empty()) {
                const auto client = clients_.find(targetKey);
                if (client != clients_.end()) {
                    client->second->lastActivityAtMs = activity;
                }
            }
            IngressPacket packet{ .messageId = service::infra::nextUuidV7(uuidState_),
                                  .linkId = linkId,
                                  .connectionId = currentId,
                                  .remoteAddress = currentRemote,
                                  .sessionEpoch = connectionEpochs_.at(currentId),
                                  .occurredAtMs = activity,
                                  .payload = std::move(bytes) };
            publishActivity(linkId, targetKey.empty());
            onPacket_(std::move(packet));
        },
        [this](std::string_view currentId, std::string_view reason) {
            removeConnection(currentId, reason, true);
        }
    );
    connections_.emplace(connectionId, connection);
    connectionLinks_[connectionId] = link.id;
    connectionTargets_[connectionId] = targetId;
    onConnected_({ .connectionId = connectionId, .linkId = link.id, .remoteAddress = remote, .targetId = std::move(targetId), .sessionEpoch = sessionEpoch });
    if (connections_.contains(connectionId)) {
        publish(link.id, link.mode == "TCP Server" ? "listening" : "connected");
        connection->start();
    }
}

auto TcpTransport::removeConnection(std::string_view id, std::string_view reason, bool notifyClient) -> void {
    const auto current = connections_.find(id);
    if (current == connections_.end()) {
        return;
    }
    const auto linkId = connectionLinks_[current->first];
    const auto targetId = connectionTargets_[current->first];
    connections_.erase(current);
    connectionLinks_.erase(std::string(id));
    connectionTargets_.erase(std::string(id));
    onDisconnected_(std::string(id), std::string(reason));
    connectionEpochs_.erase(std::string(id));
    publish(linkId, definitions_[linkId].mode == "TCP Server" ? "listening" : "reconnecting", reason);
    if (notifyClient && !targetId.empty()) {
        const auto client = clients_.find(linkId + ':' + targetId);
        if (client != clients_.end()) {
            if (client->second->attempt && client->second->attempt->token == id) {
                client->second->attempt->cancelled = true;
                if (!client->second->attempt->releaseRequested) {
                    client->second->attempt->releaseRequested = true;
                    if (onTargetRelease_) {
                        onTargetRelease_(linkId, targetId, std::string(id));
                    }
                }
                client->second->attempt.reset();
            }
            client->second->connectionId.clear();
            client->second->failed = true;
            if (!client->second->stopped && client->second->reconnectToken == 0) {
                client->second->reconnectToken = deadlines_.scheduleAfter(
                    std::chrono::seconds(2),
                    [target = client->second] {
                        target->reconnectToken = 0;
                        target->connect();
                    }
                );
            }
        }
    }
}

auto TcpTransport::stopTransports() noexcept -> void {
    for (const auto& [linkId, token] : activityUpdates_) {
        deadlines_.cancel(token);
    }
    activityUpdates_.clear();
    for (auto& [id, listener] : listeners_) {
        (void)id;
        listener->stop();
    }
    listeners_.clear();
    for (auto& [id, client] : clients_) {
        (void)id;
        client->stop();
    }
    clients_.clear();
    while (!connections_.empty()) {
        close(connections_.begin()->first);
    }
    connectionLinks_.clear();
    connectionTargets_.clear();
}

} // namespace service::collector
