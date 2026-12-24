#include "service/features/collector/tcp/tcp.transport.h"

#include <algorithm>
#include <limits>
#include <mutex>

#include "service/common/messaging/envelope.h"
#include "service/infra/logging/log.h"

namespace service::collector {

namespace {

constexpr std::size_t kMaxTcpConnections = 4096;

} // namespace

bool TcpTargetClaims::claim(const std::string& link, const std::string& target) {
    std::lock_guard lock(mutex_);
    return active_[link].insert(target).second;
}

void TcpTargetClaims::release(const std::string& link, const std::string& target) {
    std::lock_guard lock(mutex_);
    const auto entry = active_.find(link);
    entry->second.erase(target);
    if (entry->second.empty()) {
        active_.erase(entry);
    }
}

auto TcpTransport::reload(const RuntimeSnapshot& snapshot) -> void {
    stopTransports();
    stopped_ = false;
    // 初始化可能串行进行。只限制每个参与方首批认领的数量，不预分配任何目标或迁移已有连接。
    auto allowance = std::numeric_limits<std::size_t>::max();
    if (targets_.participants_ > 1) {
        std::size_t count{};
        for (const auto& link : snapshot.links) {
            if (link.mode == "TCP Client" && link.status == "enabled") {
                count += static_cast<std::size_t>(std::ranges::count(link.targets, "enabled", &LinkTargetDefinition::status));
            }
        }
        allowance = (count + targets_.participants_ - 1) / targets_.participants_;
    }
    for (const auto& link : snapshot.links) {
        allowance -= startDefinition(link, allowance);
    }
}

auto TcpTransport::stopLink(LinkRuntime& runtime) -> void {
    runtime.stopping = true;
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

auto TcpTransport::connectionId(std::string_view linkId, std::string_view targetId) const -> std::string {
    const auto link = links_.find(linkId);
    if (link == links_.end()) {
        return {};
    }
    const auto& clients = link->second.clients;
    const auto current = clients.find(targetId);
    return current == clients.end() ? std::string{} : current->second->connectionId;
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
        if (targets_.participants_ > 1 && error.code() == asio::error::address_in_use) {
            reason = "listener_port_reuse_unavailable";
        }
#endif
        publish(link.id, "error", reason, error.what());
    } catch (const std::exception& error) {
        publish(link.id, "error", "listener_start_failed", error.what());
    }
}

std::size_t TcpTransport::startDefinition(const LinkDefinition& link, std::size_t allowance) {
    auto& runtime = links_.try_emplace(link.id).first->second;
    runtime.protocol = link.protocol;
    runtime.client = link.mode == "TCP Client";
    if (link.status != "enabled") {
        publish(link.id, "stopped");
    } else if (link.mode == "TCP Server") {
        startServer(link, runtime);
    } else if (runtime.client) {
        for (const auto& target : link.targets) {
            if (runtime.clients.size() == allowance) {
                break;
            }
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
    return runtime.clients.size();
}

void TcpTransport::startClient(const LinkDefinition& link, LinkRuntime& runtime, const LinkTargetDefinition& target) {
    if (!targets_.claim(link.id, target.id)) {
        return;
    }
    auto& client = runtime.clients[target.id];
    client = std::make_shared<ClientTarget>(*this, link, target);
    client->connect();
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
            !sameEndpoint(*target->second, client->target)) {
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

void TcpTransport::publish(const std::string& linkId, std::string state, std::string_view reason, std::string_view error, bool disconnected) {
    if (stopped_) {
        return;
    }
    auto& runtime = links_.at(linkId);
    if (runtime.stopping) {
        return;
    }
    // 单个目标重连不改变同链路其他目标的连通性。错误保留在对应目标上。
    if (runtime.client && !runtime.endpoints.empty()) {
        state = "connected";
        reason = {};
        error = {};
    }
    runtime.state = std::move(state);
    runtime.reason = reason;
    runtime.error = error;
    if (!onState_) {
        return;
    }
    if (disconnected) {
        // 断线同步发布最终活动时间，不把旧连接的积压变化留给重连。
        for (auto* pending : { &changed_, &activity_ }) {
            if (pending->links.erase(linkId) && pending->links.empty()) {
                deadlines_.cancel(std::exchange(pending->token, 0));
            }
        }
        onState_(linkId);
    } else {
        queueState(changed_, linkId, std::chrono::milliseconds(5));
    }
}

void TcpTransport::queueState(PendingStates& pending, const std::string& linkId, std::chrono::milliseconds delay) {
    if (!onState_ || !pending.links.insert(linkId).second || pending.token) {
        return;
    }
    pending.token = deadlines_.scheduleAfter(delay, [this, &pending] {
        pending.token = 0;
        auto dirty = std::exchange(pending.links, {});
        for (const auto& id : dirty) {
            if (links_.contains(id)) {
                onState_(id);
            }
        }
    });
}

auto TcpTransport::linkState(std::string_view linkId) const -> std::optional<LinkState> {
    const auto link = links_.find(linkId);
    if (link == links_.end() || link->second.stopping) {
        return std::nullopt;
    }
    const auto& runtime = link->second;
    LinkState status{ .linkId = link->first,
                      .workerIndex = workerIndex_,
                      .state = runtime.state,
                      .reason = runtime.reason,
                      .error = runtime.error,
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
    return status;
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
    // 报文只覆盖本地活动时间。已有状态变化会带出该时间，否则每个 Worker 合并一次。
    if (!changed_.links.contains(info.linkId)) {
        queueState(activity_, info.linkId, std::chrono::seconds(2));
    }
    onPacket_({ .messageId = service::infra::nextUuidV7(uuidState_), .linkId = info.linkId, .connectionId = info.connectionId, .remoteAddress = info.remoteAddress, .sessionEpoch = info.sessionEpoch, .occurredAtMs = activity, .payload = std::move(bytes) });
}

void TcpTransport::removeConnection(const ProtocolConnectionInfo& info, std::string_view reason) {
    auto& runtime = links_.at(info.linkId);
    runtime.endpoints.erase(info.connectionId);
    connections_.erase(info.connectionId);
    if (runtime.client) {
        const auto& client = runtime.clients.at(info.targetId);
        // 配置撤销目标时，重配结束后一次发布最终集合，不发布尚未摘除的旧目标。
        if (client->stopped) {
            return;
        }
        client->disconnected(info, reason);
    }
    publish(info.linkId, runtime.client ? "reconnecting" : "listening", reason, {}, true);
}

auto TcpTransport::stopTransports() noexcept -> void {
    for (auto* pending : { &changed_, &activity_ }) {
        if (pending->token) {
            deadlines_.cancel(std::exchange(pending->token, 0));
        }
        pending->links.clear();
    }
    for (auto& [id, runtime] : links_) {
        (void)id;
        stopLink(runtime);
    }
    links_.clear();
}

} // namespace service::collector
