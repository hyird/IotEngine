#pragma once
#include "client_state_store.h"
#include "platform_vpn_api.h"
#include "wireguard_tunnel.h"
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <string>

namespace iotvpn::service {
enum class ConnectionState {
    LoggedOut,
    Authenticated,
    AuthorizationRequired,
    Connecting,
    Connected,
    Disconnected,
    Retrying,
    Revoked,
    Error,
    Stopped,
};
struct RetryTiming {
    std::chrono::milliseconds baseDelay{std::chrono::seconds(1)};
    std::chrono::milliseconds maxDelay{std::chrono::seconds(30)};
    std::chrono::milliseconds stableWindow{std::chrono::seconds(30)};
};
struct VpnServiceStatus {
    std::string state = "LoggedOut", username, peerId, assignedIpv4, error, lastSyncAt;
    std::vector<std::string> edgeNodeIds, allowedRoutes;
    bool tunnelRunning = false;
    bool vpnEnabled = false;
    Json toJson() const;
};
class VpnConnectionService {
public:
    VpnConnectionService(std::shared_ptr<IClientStateStore>, std::shared_ptr<IPlatformVpnApi>, std::unique_ptr<WireGuardTunnel>, RetryTiming retryTiming = {});
    Json executeCommand(const Json& request, std::stop_token stop = {});
    void run(std::stop_token stop);
    void stop();
    VpnServiceStatus status() const;
    static bool equivalentConfig(const Json& a, const Json& b);
private:
    void cancelActiveWatch() noexcept;
    void invalidateWatch();
    bool shouldWatch() const;
    bool canKeepWatch() const;
    void requireSession() const;
    void requirePeer() const;
    Json authorized(const std::function<Json(std::string_view)>& request, std::stop_token stop);
    void refreshLocked(std::string_view expectedToken, std::stop_token stop);
    void restoreSession(std::stop_token stop);
    Json devicesLocked(std::unique_lock<std::mutex>& lock, std::stop_token stop, bool background);
    void loginLocked(const Json& request, std::stop_token stop);
    void applyLocked(const Json& request, std::stop_token stop);
    void rememberPendingRevocation(std::string_view peerId);
    void clearLocalPeer(std::string_view peerId);
    Json recoverPendingEnrollment(std::stop_token stop, bool release = false);
    void retryPendingRevocations(std::stop_token stop);
    Json disconnectLocked(std::stop_token stop);
    Json logoutLocked(std::stop_token stop);
    void acceptConfig(const Json& config, std::stop_token stop);
    void checkReadiness(std::stop_token stop);
    void cancelReadiness();
    void apiFailure(const PlatformHttpError& error);
    void setStatus(ConnectionState state, std::string error = {}, bool synced = false);
    Json success() const;
    std::shared_ptr<IClientStateStore> store_;
    std::shared_ptr<IPlatformVpnApi> api_;
    std::unique_ptr<WireGuardTunnel> tunnel_;
    RetryTiming retryTiming_;
    Json state_;
    mutable std::mutex gate_, statusGate_, watchGate_;
    std::condition_variable_any changes_;
    std::shared_ptr<std::stop_source> watch_;
    // Protected by gate_. Only a live configuration lease may confirm reachability.
    bool leaseActive_ = false;
    std::optional<std::stop_source> readiness_;
    enum class SessionCheck { None, Pending, Failed };
    SessionCheck sessionCheck_ = SessionCheck::None;
    std::shared_ptr<Json> restoring_;
    std::uint64_t generation_ = 0;
    VpnServiceStatus status_;
};
}
