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
    for (const auto& link : snapshot.links) {
        startDefinition(link);
    }
}

auto TcpTransport::stopLink(LinkRuntime& runtime) -> void {
    runtime.stopping = true;
    deadlines_.cancel(std::exchange(runtime.activityUpdate, 0));
    if (runtime.listener) {
        runtime.listener->stop();
    }
    for (const auto& [id, client] : runtime.clients) {
        (void)id;
        client->stop();
    }
    while (!runtime.endpoints.empty()) {
        close(runtime.endpoints.begin()->first, "config_reloaded");
    }
}

auto TcpTransport::reconcile(const RuntimeSnapshot& snapshot, const RuntimeReconcilePlan& plan) -> void {
    stopped_ = false;
    for (const auto& linkId : plan.affectedLinks) {
        const auto old = links_.find(linkId);
        const auto* next = snapshot.findLink(linkId);
        if (old != links_.end()) {
            auto& runtime = old->second;
            if (next && !plan.restartLinks.contains(linkId) && runtime.client &&
                next->mode == "TCP Client" && runtime.protocol == next->protocol) {
                reconcileClientTargets(*next, runtime, plan.restartClientTargets);
                continue;
            }
            stopLink(runtime);
            links_.erase(old);
        }
        if (next) {
            startDefinition(*next);
        }
    }
}

auto TcpTransport::stop() noexcept -> void {
    if (!stopped_) {
        stopped_ = true;
        stopTransports();
    }
}

auto TcpTransport::close(std::string_view connectionId, std::string reason) -> void {
    const auto current = connections_.find(connectionId);
    if (current != connections_.end()) {
        auto connection = current->second;
        connection->close(std::move(reason));
    }
}

auto TcpTransport::advanceSessionEpoch(std::string_view connectionId) -> std::uint64_t {
    const auto current = connections_.find(connectionId);
    if (current == connections_.end()) {
        return 0;
    }
    current->second->advanceEpoch(++sessionEpoch_);
    return sessionEpoch_;
}

auto TcpTransport::connectionIds(std::string_view linkId) const -> std::vector<std::string> {
    std::vector<std::string> result;
    if (const auto link = links_.find(linkId); link != links_.end()) {
        result.reserve(link->second.endpoints.size());
        for (const auto& [id, remote] : link->second.endpoints) {
            (void)remote;
            result.emplace_back(id);
        }
    }
    return result;
}

auto TcpTransport::findClient(std::string_view linkId, std::string_view targetId) const -> ClientTarget* {
    const auto link = links_.find(linkId);
    if (link == links_.end()) {
        return nullptr;
    }
    const auto& clients = link->second.clients;
    const auto current = clients.find(targetId);
    return current == clients.end() ? nullptr : current->second.get();
}

auto TcpTransport::connectionId(std::string_view linkId, std::string_view targetId) const -> std::string {
    const auto* client = findClient(linkId, targetId);
    return client ? client->connectionId : std::string{};
}

auto TcpTransport::revokeTarget(const ClientTargetKey& target, std::string_view connectionId, std::string reason) -> bool {
    auto* client = findClient(target.first, target.second);
    if (!client || client->connectionId != connectionId || !client->attempt) {
        return false;
    }
    client->revoke(std::move(reason));
    return true;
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

auto TcpTransport::startServer(const LinkDefinition& link, LinkRuntime& runtime) -> void {
    try {
        runtime.listener = std::make_shared<Listener>(
            ioContext_,
            deadlines_,
            link,
            [this, linkId = link.id](asio::ip::tcp::socket socket, std::string remote) {
                if (connections_.size() >= kMaxTcpConnections) {
                    LOG_WARN << "[Collector][TCP] Rejecting excess connection from " << remote
                             << ", active_connections=" << connections_.size();
                    std::error_code ignored;
                    socket.close(ignored);
                    return;
                }
                addConnection(linkId, {}, service::infra::nextUuidV7(uuidState_), std::move(remote), std::move(socket));
            }
        );
        runtime.listener->start();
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
    auto& runtime = links_.try_emplace(link.id).first->second;
    runtime.protocol = link.protocol;
    runtime.client = link.mode == "TCP Client";
    if (link.status != "enabled") {
        publish(link.id, "stopped");
    } else if (link.mode == "TCP Server") {
        startServer(link, runtime);
    } else if (runtime.client) {
        for (const auto& target : link.targets) {
            if (target.status == "enabled") {
                startClient(link, runtime, target);
            }
        }
        if (runtime.clients.empty()) {
            publish(link.id, "idle");
        }
    } else {
        publish(link.id, "error", "unsupported_link_mode", "不支持的链路模式");
    }
}

void TcpTransport::startClient(const LinkDefinition& link, LinkRuntime& runtime, const LinkTargetDefinition& target) {
    auto client = std::make_shared<ClientTarget>(*this, link, target);
    runtime.clients.emplace(target.id, client);
    client->start();
}

void TcpTransport::reconcileClientTargets(const LinkDefinition& link, LinkRuntime& runtime, const std::set<ClientTargetKey>& restartClientTargets) {
    std::map<std::string_view, const LinkTargetDefinition*, std::less<>> desired;
    if (link.status == "enabled") {
        for (const auto& target : link.targets) {
            if (target.status == "enabled") {
                desired.emplace(target.id, &target);
            }
        }
    }
    bool failed = false;
    for (auto current = runtime.clients.begin(); current != runtime.clients.end();) {
        const auto& client = current->second;
        const auto target = desired.find(current->first);
        if (target == desired.end() || restartClientTargets.contains({ link.id, current->first }) ||
            target->second->ip != client->target.ip || target->second->port != client->target.port ||
            target->second->mqttConfig != client->target.mqttConfig) {
            client->stop();
            current = runtime.clients.erase(current);
            continue;
        }
        failed = failed || client->failed;
        desired.erase(target);
        ++current;
    }
    for (const auto& [id, target] : desired) {
        (void)id;
        startClient(link, runtime, *target);
    }
    if (link.status != "enabled") {
        publish(link.id, "stopped");
    } else if (runtime.clients.empty()) {
        publish(link.id, "idle");
    } else {
        publish(link.id, failed ? "reconnecting" : "connecting");
    }
}

void TcpTransport::publish(const std::string& linkId, std::string state, std::string_view reason, std::string_view error) {
    if (!onState_ || stopped_) {
        return;
    }
    auto& runtime = links_.at(linkId);
    if (runtime.stopping) {
        return;
    }
    deadlines_.cancel(std::exchange(runtime.activityUpdate, 0));
    // 单个目标重连不改变同链路其他目标的连通性。错误保留在对应目标上。
    if (runtime.client && !runtime.endpoints.empty()) {
        state = "connected";
        reason = {};
        error = {};
    }
    LinkState status{ .linkId = linkId,
                      .workerIndex = workerIndex_,
                      .state = std::move(state),
                      .reason = std::string(reason),
                      .error = std::string(error),
                      .lastActivityAtMs = runtime.lastActivityAtMs };
    status.remoteEndpoints.reserve(runtime.endpoints.size());
    for (const auto& [id, remote] : runtime.endpoints) {
        (void)id;
        status.remoteEndpoints.emplace_back(remote);
    }
    status.targets.reserve(runtime.clients.size());
    for (const auto& [id, client] : runtime.clients) {
        status.targets.push_back({ .id = id, .state = client->state, .reason = client->reason, .error = client->error, .lastActivityAtMs = client->lastActivityAtMs });
    }
    onState_(std::move(status));
}

void TcpTransport::addConnection(std::string linkId, std::string targetId, std::string id, std::string remote, asio::ip::tcp::socket socket) {
    // 小帧握手、轮询和协议确认不能等到对端延迟 ACK 才发出。
    std::error_code optionError;
    socket.set_option(asio::ip::tcp::no_delay(true), optionError);
    if (optionError) {
        LOG_WARN << "[Collector][TCP] TCP_NODELAY: " << optionError.message();
    }
    auto connection = std::make_shared<Connection>(*this, std::move(socket), ProtocolConnectionInfo{ .connectionId = std::move(id), .linkId = std::move(linkId), .remoteAddress = std::move(remote), .targetId = std::move(targetId), .sessionEpoch = ++sessionEpoch_ });
    const auto& info = connection->info();
    connections_.emplace(info.connectionId, connection);
    links_.at(info.linkId).endpoints.emplace(info.connectionId, info.remoteAddress);
    onConnected_(info);
    if (connections_.contains(info.connectionId)) {
        publish(info.linkId, info.targetId.empty() ? "listening" : "connected");
        connection->start();
    }
}

void TcpTransport::receive(const ProtocolConnectionInfo& info, std::vector<std::uint8_t> bytes) {
    auto& runtime = links_.at(info.linkId);
    const auto activity = message::utcNowMilliseconds();
    runtime.lastActivityAtMs = activity;
    if (runtime.client) {
        runtime.clients.at(info.targetId)->lastActivityAtMs = activity;
    }
    // 同一窗口只发布最后一次活动。断开、重配或停机会撤销旧窗口。
    if (onState_ && !runtime.activityUpdate) {
        runtime.activityUpdate = deadlines_.scheduleAfter(kActivityWindow, [this, linkId = info.linkId, client = runtime.client] {
            publish(linkId, client ? "connected" : "listening");
        });
    }
    onPacket_({ .messageId = service::infra::nextUuidV7(uuidState_), .linkId = info.linkId, .connectionId = info.connectionId, .remoteAddress = info.remoteAddress, .sessionEpoch = info.sessionEpoch, .occurredAtMs = activity, .payload = std::move(bytes) });
}

void TcpTransport::removeConnection(const ProtocolConnectionInfo& info, std::string_view reason) {
    auto& runtime = links_.at(info.linkId);
    runtime.endpoints.erase(info.connectionId);
    connections_.erase(info.connectionId);
    if (runtime.client) {
        runtime.clients.at(info.targetId)->disconnected(info, reason);
    }
    publish(info.linkId, runtime.client ? "reconnecting" : "listening", reason);
}

auto TcpTransport::stopTransports() noexcept -> void {
    for (auto& [id, runtime] : links_) {
        (void)id;
        stopLink(runtime);
    }
    links_.clear();
}

} // namespace service::collector
