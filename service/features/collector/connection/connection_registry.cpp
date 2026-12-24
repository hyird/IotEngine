#include "service/features/collector/connection/connection_registry.h"

#include <utility>

namespace service::collector {

void ConnectionRegistry::opened(const ProtocolConnectionInfo& info) {
    auto& connection = connections_[info.connectionId];
    if (connection.session > info.sessionEpoch || (connection.network && connection.network->sessionEpoch > info.sessionEpoch)) {
        return;
    }
    connection.network = info;
}

std::optional<ProtocolConnectionInfo> ConnectionRegistry::closed(std::string_view connectionId) {
    const auto current = connections_.find(connectionId);
    if (current == connections_.end() || !current->second.network) {
        return std::nullopt;
    }
    auto info = std::exchange(current->second.network, std::nullopt);
    if (!current->second.session) {
        connections_.erase(current);
    }
    return info;
}

const ProtocolConnectionInfo* ConnectionRegistry::network(std::string_view connectionId) const noexcept {
    const auto current = connections_.find(connectionId);
    return current != connections_.end() && current->second.network ? &*current->second.network : nullptr;
}

std::string ConnectionRegistry::remoteAddress(std::string_view connectionId) const {
    const auto* info = network(connectionId);
    return info ? info->remoteAddress : std::string{};
}

bool ConnectionRegistry::live(std::string_view connectionId, std::uint64_t epoch) const noexcept {
    const auto current = connections_.find(connectionId);
    return current != connections_.end() && current->second.session == epoch &&
        current->second.network && current->second.network->sessionEpoch == epoch;
}

std::optional<std::uint64_t> ConnectionRegistry::session(std::string_view connectionId) const noexcept {
    const auto current = connections_.find(connectionId);
    return current == connections_.end() ? std::nullopt : current->second.session;
}

bool ConnectionRegistry::activate(const ProtocolConnectionInfo& info) {
    auto& connection = connections_[info.connectionId];
    // EOF 可早于打开事件；但同名 socket 已换代时不能再启动旧协议。
    if (connection.session >= info.sessionEpoch || (connection.network && connection.network->sessionEpoch != info.sessionEpoch)) {
        return false;
    }
    connection.session = info.sessionEpoch;
    return true;
}

std::uint64_t ConnectionRegistry::advance(const std::string& connectionId, std::uint64_t epoch) {
    auto& connection = connections_.at(connectionId);
    connection.session = epoch;
    return std::exchange(connection.network->sessionEpoch, epoch);
}

void ConnectionRegistry::retire(std::string_view connectionId, std::uint64_t epoch) {
    const auto current = connections_.find(connectionId);
    if (current != connections_.end() && current->second.session == epoch) {
        current->second.session.reset();
        if (!current->second.network) {
            connections_.erase(current);
        }
    }
}

} // namespace service::collector
