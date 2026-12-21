#include "vpn_connection_service.h"

#include <algorithm>
#include <chrono>
#include <ctime>
#include <exception>
#include <set>
#include <thread>

#include "../common/product.h"
#include "../common/text.h"
#include "../common/win32.h"
#include "vpn_log.h"

namespace iotvpn::service {
namespace {
std::string value(const Json& object, const char* key) {
    return object.is_object() && object.contains(key) && object[key].is_string() ? object[key].get<std::string>() : std::string{};
}

std::vector<std::string> strings(const Json& object, const char* key) {
    if (!object.is_object() || !object.contains(key) || !object[key].is_array()) {
        return {};
    }
    return object[key].get<std::vector<std::string>>();
}

std::string now() {
    const auto stamp = std::time(nullptr);
    std::tm utc{};
    gmtime_s(&utc, &stamp);
    char output[32]{};
    std::strftime(output, sizeof(output), "%Y-%m-%dT%H:%M:%SZ", &utc);
    return output;
}

Json sessionFromLogin(const Json& data) {
    const Json user = data.value("user", Json::object());
    Json result{ { "serverUrl", PlatformUrl }, { "userId", value(user, "id") }, { "username", value(user, "username") }, { "token", value(data, "token") }, { "refreshToken", value(data, "refresh_token") } };
    for (const auto* key : { "userId", "username", "token", "refreshToken" }) {
        if (value(result, key).empty()) {
            throw std::runtime_error("平台登录响应不完整。");
        }
    }
    for (const auto* key : { "token", "refreshToken" }) {
        const auto text = value(result, key);
        if (text.size() > 16384 || std::any_of(text.begin(), text.end(), [](unsigned char c) {
                return c <= 32 || c >= 127;
            })) {
            throw std::runtime_error("平台令牌格式无效。");
        }
    }
    return result;
}

bool flag(const Json& state, const char* name) {
    return state.contains(name) && state[name].is_boolean() && state[name].get<bool>();
}

// Only an expired access token is renewable. The platform also returns 401
// for invalid/revoked sessions (11006) and missing authorization (11004).
bool canRefresh(const PlatformHttpError& error) {
    return error.isAccessTokenExpired() && error.httpStatus == 401;
}

bool isPlatformOrigin(std::string_view url) {
    std::string normalized(url);
    std::transform(normalized.begin(), normalized.end(), normalized.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    const std::string portSuffix = ":" + std::to_string(PlatformPort);
    return normalized == PlatformUrl || normalized == std::string(PlatformUrl) + "/" ||
        normalized == std::string(PlatformUrl) + portSuffix || normalized == std::string(PlatformUrl) + portSuffix + "/";
}

std::string stateName(ConnectionState state) {
    switch (state) {
        case ConnectionState::LoggedOut:
            return "LoggedOut";
        case ConnectionState::Authenticated:
            return "Authenticated";
        case ConnectionState::AuthorizationRequired:
            return "AuthorizationRequired";
        case ConnectionState::Connecting:
            return "Connecting";
        case ConnectionState::Connected:
            return "Connected";
        case ConnectionState::Disconnected:
            return "Disconnected";
        case ConnectionState::Retrying:
            return "Retrying";
        case ConnectionState::Revoked:
            return "Revoked";
        case ConnectionState::Error:
            return "Error";
        case ConnectionState::Stopped:
            return "Stopped";
    }
    return "Error";
}
} // namespace

Json VpnServiceStatus::toJson() const {
    return { { "state", state }, { "serverUrl", PlatformUrl }, { "username", username }, { "peerId", peerId }, { "assignedIpv4", assignedIpv4 }, { "edgeNodeIds", edgeNodeIds }, { "allowedRoutes", allowedRoutes }, { "lastSyncAt", lastSyncAt.empty() ? Json(nullptr) : Json(lastSyncAt) }, { "error", error }, { "tunnelRunning", tunnelRunning }, { "vpnEnabled", vpnEnabled } };
}

VpnConnectionService::VpnConnectionService(std::shared_ptr<IClientStateStore> store, std::shared_ptr<IPlatformVpnApi> api, std::unique_ptr<WireGuardTunnel> tunnel, RetryTiming retryTiming)
    : store_(std::move(store)), api_(std::move(api)), tunnel_(std::move(tunnel)), retryTiming_(retryTiming) {
    tunnel_->stop(); // No cached authorization may start the tunnel on a new service boot.
    state_ = store_->load();
    if (!state_.is_object()) {
        throw std::runtime_error("本机登录状态无效。");
    }
    if (state_.contains("session") && state_["session"].is_object()) {
        const auto& old = state_["session"];
        if (!isPlatformOrigin(value(old, "serverUrl"))) {
            state_ = Json::object();
            store_->save(state_);
        } else {
            // Validate existing token fields using the same rules as fresh login.
            state_["session"] = sessionFromLogin({ { "token", value(old, "token") }, { "refresh_token", value(old, "refreshToken") }, { "user", { { "id", value(old, "userId") }, { "username", value(old, "username") } } } });
        }
    }
    if (!state_.contains("session") || !state_["session"].is_object()) {
        setStatus(ConnectionState::LoggedOut);
    } else if (flag(state_, "authenticationRequired")) {
        setStatus(ConnectionState::AuthorizationRequired, "登录已失效，请重新登录。");
    } else if (shouldWatch()) {
        setStatus(ConnectionState::Connecting);
    } else {
        sessionCheck_ = SessionCheck::Pending;
        setStatus(ConnectionState::Disconnected);
    }
}

VpnServiceStatus VpnConnectionService::status() const {
    std::lock_guard lock(statusGate_);
    return status_;
}

Json VpnConnectionService::success() const {
    return { { "success", true }, { "status", status().toJson() } };
}

void VpnConnectionService::setStatus(ConnectionState state, std::string error, bool synced) {
    if (state != ConnectionState::Connecting) {
        cancelReadiness();
    }
    auto name = stateName(state);
    auto current = status();
    current.username = value(state_.value("session", Json::object()), "username");
    current.peerId = value(state_, "peerId");
    current.edgeNodeIds = strings(state_, "edgeNodeIds");
    current.vpnEnabled = flag(state_, "connectRequested");
    const auto config = state_.value("lastConfig", Json::object());
    current.assignedIpv4 = value(config, "assignedIpv4");
    current.allowedRoutes = state == ConnectionState::Connected || state == ConnectionState::Connecting ? strings(config, "allowedRoutes") : std::vector<std::string>{};
    if (!current.allowedRoutes.empty() && std::find(current.allowedRoutes.begin(), current.allowedRoutes.end(), VpnHubRoute) == current.allowedRoutes.end()) {
        current.allowedRoutes.insert(current.allowedRoutes.begin(), std::string(VpnHubRoute));
    }
    try {
        current.tunnelRunning = tunnel_->running();
    } catch (...) {
        current.tunnelRunning = false;
    }
    if (state == ConnectionState::Connected && !current.tunnelRunning) {
        name = stateName(ConnectionState::Error);
        error = "本机隧道已停止，请重新连接。";
        current.allowedRoutes.clear();
    }
    if (current.state != name || current.error != error) {
        writeVpnLog(name, error);
    }
    current.state = std::move(name);
    current.error = std::move(error);
    if (synced) {
        current.lastSyncAt = now();
    }
    std::lock_guard lock(statusGate_);
    status_ = std::move(current);
}

void VpnConnectionService::cancelActiveWatch() noexcept {
    std::shared_ptr<std::stop_source> active;
    {
        std::lock_guard lock(watchGate_);
        active = watch_;
    }
    if (active) {
        active->request_stop();
    }
}

void VpnConnectionService::cancelReadiness() {
    if (!readiness_) {
        return;
    }
    readiness_->request_stop();
    readiness_.reset();
}

void VpnConnectionService::invalidateWatch() {
    ++generation_;
    leaseActive_ = false;
    cancelReadiness();
    sessionCheck_ = SessionCheck::None;
    restoring_.reset();
    cancelActiveWatch();
    changes_.notify_all();
}

void VpnConnectionService::requireSession() const {
    if (!state_.contains("session") || !state_["session"].is_object() || flag(state_, "authenticationRequired")) {
        throw PlatformHttpError("请先登录平台。", 401, 11004);
    }
}

void VpnConnectionService::requirePeer() const {
    requireSession();
    if (value(state_, "peerId").empty() || value(state_, "publicKey").empty() || value(state_, "privateKey").empty()) {
        throw std::invalid_argument("请先选择设备并应用。");
    }
}

bool VpnConnectionService::shouldWatch() const {
    return flag(state_, "connectRequested") && !flag(state_, "authenticationRequired") && state_.contains("session") && state_["session"].is_object() && !value(state_, "peerId").empty();
}

void VpnConnectionService::refreshLocked(std::string_view expected, std::stop_token stop) {
    requireSession();
    const auto& previous = state_["session"];
    if (value(previous, "token") != expected) {
        return;
    }
    auto next = sessionFromLogin(api_->refresh(value(previous, "refreshToken"), stop));
    if (stop.stop_requested()) {
        throw std::runtime_error("操作已取消。");
    }
    if (value(next, "userId") != value(previous, "userId")) {
        throw PlatformHttpError("刷新身份与当前账号不一致。", 401, 11006);
    }
    state_["session"] = std::move(next);
    store_->save(state_);
}

Json VpnConnectionService::authorized(const std::function<Json(std::string_view)>& request, std::stop_token stop) {
    requireSession();
    auto token = value(state_["session"], "token");
    try {
        return request(token);
    } catch (const PlatformHttpError& error) {
        if (stop.stop_requested() || !canRefresh(error)) {
            throw;
        }
        refreshLocked(token, stop);
        return request(value(state_["session"], "token"));
    }
}

void VpnConnectionService::restoreSession(std::stop_token stop) {
    std::unique_lock lock(gate_);
    if (stop.stop_requested() || sessionCheck_ != SessionCheck::Pending) {
        return;
    }
    auto check = std::make_shared<std::stop_source>();
    {
        std::lock_guard watchLock(watchGate_);
        watch_ = check;
    }
    std::stop_callback cancel(stop, [check] {
        check->request_stop();
    });
    // Share only an in-flight check. A window opened later must get a fresh
    // device list, not a snapshot from when the service started.
    auto result = std::make_shared<Json>();
    restoring_ = result;
    *result = devicesLocked(lock, check->get_token(), true);
    restoring_.reset();
    {
        std::lock_guard watchLock(watchGate_);
        watch_.reset();
    }
    changes_.notify_all();
}

Json VpnConnectionService::devicesLocked(std::unique_lock<std::mutex>& lock, std::stop_token stop, bool background) {
    const auto failure = [&](std::string_view message) {
        return Json{ { "success", false }, { "message", message }, { "status", status().toJson() } };
    };
    if (!background && restoring_) {
        const auto result = restoring_;
        const auto generation = generation_;
        changes_.wait(lock, stop, [&] {
            return restoring_ != result;
        });
        if (stop.stop_requested() || generation != generation_) {
            return failure("登录状态已更改，请重试。");
        }
        return *result;
    }
    const auto transient = [&](const std::exception& error) {
        if (!stop.stop_requested() && (sessionCheck_ != SessionCheck::None || status_.state == "Authenticated")) {
            sessionCheck_ = SessionCheck::Failed;
            setStatus(ConnectionState::Error, error.what());
        }
        return failure(error.what());
    };
    try {
        auto devices = authorized([&](std::string_view token) {
            if (!background) {
                return api_->devices(token, stop);
            }
            // Mutations can cancel a slow boot request without waiting for I/O.
            // The token is a snapshot; never access state_ until re-locked.
            lock.unlock();
            Json snapshot;
            try {
                snapshot = api_->devices(token, stop);
            } catch (...) {
                lock.lock();
                throw;
            }
            lock.lock();
            return snapshot;
        },
                                  stop);
        if (stop.stop_requested()) {
            return failure("操作已取消。");
        }
        if (sessionCheck_ != SessionCheck::None) {
            sessionCheck_ = SessionCheck::None;
            setStatus(ConnectionState::Authenticated);
        }
        auto result = success();
        result["devices"] = std::move(devices);
        return result;
    } catch (const PlatformHttpError& error) {
        if (stop.stop_requested() || !vpnAuthorizationRequired(error)) {
            return transient(error);
        }
        try {
            apiFailure(error);
        } catch (const std::exception& failureError) {
            return failure(failureError.what());
        }
        return failure(error.what());
    } catch (const std::exception& error) {
        return transient(error);
    }
}

void VpnConnectionService::rememberPendingRevocation(std::string_view peerId) {
    const auto id = canonicalId(peerId);
    auto& pending = state_["pendingRevocations"];
    if (!pending.is_array()) {
        pending = Json::array();
    }
    const auto owner = value(state_.value("session", Json::object()), "userId");
    for (const auto& entry : pending) {
        if (value(entry, "peerId") == id && value(entry, "userId") == owner) {
            return;
        }
    }
    pending.push_back({ { "peerId", id }, { "userId", owner } });
}

void VpnConnectionService::clearLocalPeer(std::string_view peerId) {
    if (peerId.empty() || value(state_, "peerId") != peerId) {
        return;
    }
    state_.erase("peerId");
    state_.erase("publicKey");
    state_.erase("privateKey");
    state_.erase("lastConfig");
}

Json VpnConnectionService::recoverPendingEnrollment(std::stop_token stop, bool release) {
    if (!state_.contains("pendingEnrollment")) {
        return Json();
    }
    if (!state_["pendingEnrollment"].is_object() || state_["pendingEnrollment"].empty()) {
        throw std::runtime_error("待确认的客户端注册信息无效。");
    }
    requireSession();
    const auto owner = value(state_["pendingEnrollment"], "userId"), currentOwner = value(state_["session"], "userId");
    if (owner.empty() || owner != currentOwner) {
        throw std::runtime_error("上一账号的客户端注册尚未确认，请先恢复原账号完成释放。");
    }
    auto body = state_["pendingEnrollment"];
    body.erase("userId");
    const auto publicKey = value(body, "publicKey");
    const auto ids = strings(body, "edgeNodeIds");
    if (publicKey.empty() || ids.empty()) {
        throw std::runtime_error("待确认的客户端注册信息无效。");
    }
    const auto before = state_;
    Json config;
    try {
        config = authorized([&](std::string_view token) {
            return api_->apply(token, {}, body, stop);
        },
                            stop);
    } catch (const PlatformHttpError& error) {
        const bool serverConfirmedMissing = (error.httpStatus == 410 && error.code == 21009) ||
            (error.httpStatus == 400 && error.code == 21001);
        if (!serverConfirmedMissing) {
            throw;
        }
        // The server has already discarded the idempotent enrollment or confirmed
        // the public key was never persisted (e.g. selected edge is invalid). It is
        // safe to remove the marker and generate a fresh key on the next apply.
        state_.erase("pendingEnrollment");
        if (value(state_, "peerId").empty()) {
            state_.erase("publicKey");
            state_.erase("privateKey");
            state_.erase("lastConfig");
        }
        try {
            store_->save(state_);
        } catch (...) {
            const auto session = state_.value("session", Json());
            state_ = before;
            if (!session.is_null()) {
                state_["session"] = session;
            }
            throw;
        }
        return Json();
    }
    const auto peer = canonicalId(value(config, "peerId"));
    if (value(config, "publicKey") != publicKey) {
        throw std::runtime_error("平台返回的待确认客户端密钥不一致。");
    }
    const auto enrollment = state_["pendingEnrollment"];
    state_["peerId"] = peer;
    state_["publicKey"] = publicKey;
    state_["edgeNodeIds"] = ids;
    state_.erase("pendingEnrollment");
    if (release) {
        rememberPendingRevocation(peer);
    }
    try {
        store_->save(state_);
    } catch (...) {
        const auto session = state_.value("session", Json());
        state_ = before;
        if (!session.is_null()) {
            state_["session"] = session;
        }
        state_["pendingEnrollment"] = enrollment;
        throw;
    }
    return config;
}

void VpnConnectionService::retryPendingRevocations(std::stop_token stop) {
    const auto owner = value(state_.value("session", Json::object()), "userId");
    if (owner.empty()) {
        return;
    }
    std::exception_ptr firstFailure;
    if (!state_.contains("pendingRevocations") || !state_["pendingRevocations"].is_array()) {
        return;
    }
    Json remaining = Json::array();
    bool changed = false;
    for (const auto& entry : state_["pendingRevocations"]) {
        const auto peer = value(entry, "peerId"), entryOwner = value(entry, "userId");
        if (peer.empty() || entryOwner.empty()) {
            if (!firstFailure) {
                firstFailure = std::make_exception_ptr(std::runtime_error("待撤销客户端身份无效。"));
            }
            remaining.push_back(entry);
            continue;
        }
        if (entryOwner != owner) {
            remaining.push_back(entry);
            continue;
        }
        try {
            authorized([&](std::string_view token) {
                api_->remove(token, peer, stop);
                return Json();
            },
                       stop);
            clearLocalPeer(peer);
            changed = true;
        } catch (const PlatformHttpError& error) {
            if (vpnPeerUnavailable(error)) {
                clearLocalPeer(peer);
                changed = true;
            } else {
                if (!firstFailure) {
                    firstFailure = std::current_exception();
                }
                remaining.push_back(entry);
            }
        } catch (...) {
            if (!firstFailure) {
                firstFailure = std::current_exception();
            }
            remaining.push_back(entry);
        }
    }
    if (changed) {
        if (remaining.empty()) {
            state_.erase("pendingRevocations");
        } else {
            state_["pendingRevocations"] = std::move(remaining);
        }
        store_->save(state_);
    }
    if (firstFailure) {
        std::rethrow_exception(firstFailure);
    }
}

Json VpnConnectionService::disconnectLocked(std::stop_token stop) {
    const auto selected = state_.value("edgeNodeIds", Json::array());
    const auto peer = value(state_, "peerId");
    state_["connectRequested"] = false;
    tunnel_->stop();
    if (!peer.empty() && state_.contains("session") && state_["session"].is_object()) {
        rememberPendingRevocation(peer);
    }
    // Persist the stopped state and pending identity before any network request. A failed
    // DELETE must leave enough information to retry after a restart or re-login.
    store_->save(state_);
    if (!peer.empty() || state_.contains("pendingEnrollment")) {
        requireSession();
    }
    if (state_.contains("pendingEnrollment")) {
        recoverPendingEnrollment(stop, true);
    }
    retryPendingRevocations(stop);
    state_["edgeNodeIds"] = selected;
    state_["connectRequested"] = false;
    state_.erase("peerId");
    state_.erase("publicKey");
    state_.erase("privateKey");
    state_.erase("lastConfig");
    state_.erase("pendingEnrollment");
    store_->save(state_);
    setStatus(ConnectionState::Disconnected);
    return success();
}

void VpnConnectionService::apiFailure(const PlatformHttpError& error) {
    if (vpnAuthorizationRequired(error) || vpnPeerUnavailable(error)) {
        const auto peer = value(state_, "peerId");
        state_["connectRequested"] = false;
        state_["authenticationRequired"] = vpnAuthorizationRequired(error);
        invalidateWatch();
        tunnel_->stop();
        if (vpnPeerUnavailable(error)) {
            clearLocalPeer(peer);
        } else if (!peer.empty() && state_.contains("session") && state_["session"].is_object()) {
            rememberPendingRevocation(peer);
            clearLocalPeer(peer);
        }
        setStatus(vpnAuthorizationRequired(error) ? ConnectionState::AuthorizationRequired : ConnectionState::Revoked, error.what());
        store_->save(state_);
    } else {
        setStatus(shouldWatch() ? ConnectionState::Retrying : ConnectionState::Error, error.what());
        store_->save(state_);
    }
}

void VpnConnectionService::loginLocked(const Json& request, std::stop_token stop) {
    if (request.contains("serverUrl") && !request["serverUrl"].is_null() && !isPlatformOrigin(value(request, "serverUrl"))) {
        throw std::invalid_argument(std::string("平台地址已固定为 ") + PlatformUrl + "。");
    }
    const auto user = value(request, "username");
    auto password = value(request, "password");
    SecretStringGuard passwordGuard{ password };
    if (user.empty() || password.empty()) {
        throw std::invalid_argument("请输入用户名和密码。");
    }
    auto next = sessionFromLogin(api_->login(user, password, stop));
    const auto nextOwner = value(next, "userId");
    const auto previous = state_.value("session", Json::object());
    const auto previousOwner = value(previous, "userId");
    const auto pending = state_.value("pendingRevocations", Json::array());
    const auto pendingEnrollment = state_.value("pendingEnrollment", Json::object());
    auto hasForeignPending = [&](std::string_view owner) {
        if (state_.contains("pendingEnrollment") && (!pendingEnrollment.is_object() || pendingEnrollment.empty())) {
            return true;
        }
        if (pendingEnrollment.is_object() && !pendingEnrollment.empty()) {
            const auto enrollmentOwner = value(pendingEnrollment, "userId");
            if (enrollmentOwner.empty() || enrollmentOwner != owner) {
                return true;
            }
        }
        if (pending.is_array()) {
            for (const auto& entry : pending) {
                const auto entryOwner = value(entry, "userId");
                if (entryOwner.empty() || entryOwner != owner) {
                    return true;
                }
            }
        } else if (!pending.is_null() && !pending.empty()) {
            return true;
        }
        return false;
    };
    if (hasForeignPending(previousOwner.empty() ? nextOwner : previousOwner)) {
        throw std::runtime_error("上一账号的客户端尚未完成释放，请先恢复原账号完成清理。");
    }
    if (!previousOwner.empty() && previousOwner != nextOwner) {
        tunnel_->stop();
        const auto oldPeer = value(state_, "peerId");
        if (!oldPeer.empty()) {
            rememberPendingRevocation(oldPeer);
        }
        state_["connectRequested"] = false;
        store_->save(state_);
        try {
            if (state_.contains("pendingEnrollment")) {
                recoverPendingEnrollment(stop, true);
            }
            retryPendingRevocations(stop);
        } catch (const PlatformHttpError& error) {
            if (!vpnAuthorizationRequired(error)) {
                state_["connectRequested"] = false;
                store_->save(state_);
                throw std::runtime_error("切换账号前无法撤销旧连接，请恢复原账号权限或在平台撤销后重试。");
            }
            // Previous account is disabled/deleted/revoked; server SSE lease expiry will reclaim its peer.
            state_.erase("pendingEnrollment");
            state_.erase("pendingRevocations");
        } catch (...) {
            state_["connectRequested"] = false;
            store_->save(state_);
            throw std::runtime_error("切换账号前无法撤销旧连接，请恢复原账号权限或在平台撤销后重试。");
        }
        const auto remaining = state_.value("pendingRevocations", Json::array());
        if (state_.contains("pendingEnrollment") || (remaining.is_array() && !remaining.empty()) ||
            (!remaining.is_array() && !remaining.empty())) {
            state_["connectRequested"] = false;
            store_->save(state_);
            throw std::runtime_error("切换账号前无法完成旧连接清理，请恢复原账号权限或在平台撤销后重试。");
        }
        state_ = Json::object();
        state_["session"] = std::move(next);
        state_["authenticationRequired"] = false;
        store_->save(state_);
        setStatus(ConnectionState::Authenticated);
        return;
    }
    state_["session"] = std::move(next);
    state_["authenticationRequired"] = false;
    if (state_.contains("pendingEnrollment") || (pending.is_array() && !pending.empty())) {
        state_["connectRequested"] = false;
    }
    store_->save(state_);
    if (state_.contains("pendingEnrollment") || (pending.is_array() && !pending.empty())) {
        try {
            if (state_.contains("pendingEnrollment")) {
                recoverPendingEnrollment(stop, true);
            }
            retryPendingRevocations(stop);
        } catch (...) {
            state_["connectRequested"] = false;
            store_->save(state_);
            throw std::runtime_error("当前账号仍有待清理的客户端连接，请网络恢复后重试。");
        }
        const auto remaining = state_.value("pendingRevocations", Json::array());
        if (state_.contains("pendingEnrollment") || (remaining.is_array() && !remaining.empty()) ||
            (!remaining.is_array() && !remaining.empty())) {
            state_["connectRequested"] = false;
            store_->save(state_);
            throw std::runtime_error("当前账号仍有待清理的客户端连接，请完成清理后重试。");
        }
    }
    setStatus(flag(state_, "connectRequested") ? ConnectionState::Connecting : ConnectionState::Authenticated);
}

void VpnConnectionService::applyLocked(const Json& request, std::stop_token stop) {
    requireSession();
    if (!request.contains("edgeNodeIds") || !request["edgeNodeIds"].is_array() || request["edgeNodeIds"].size() > 64) {
        throw std::invalid_argument("请选择有效设备，单个客户端最多选择 64 台。");
    }
    std::set<std::string> selected;
    for (const auto& id : request["edgeNodeIds"]) {
        if (!id.is_string()) {
            throw std::invalid_argument("设备编号无效。");
        }
        selected.insert(canonicalId(id.get<std::string>()));
    }
    const std::vector<std::string> ids(selected.begin(), selected.end());
    if (request.contains("vpnEnabled") && !request["vpnEnabled"].is_boolean()) {
        throw std::invalid_argument("VPN 开关状态无效。");
    }
    if (!request.value("vpnEnabled", true)) {
        invalidateWatch();
        state_["edgeNodeIds"] = ids;
        (void)disconnectLocked(stop);
        return;
    }
    // The SSE lease, not the adapter, keeps the selected Edge nodes running.
    // A repeated selection still needs the platform's current authorization,
    // but must not release the lease while PATCH is being processed.
    if (ids.empty() || !canKeepWatch() || ids != status_.edgeNodeIds) {
        invalidateWatch();
    }
    retryPendingRevocations(stop);
    const auto currentOwner = value(state_["session"], "userId");
    if (state_.contains("pendingRevocations") && state_["pendingRevocations"].is_array()) {
        for (const auto& entry : state_["pendingRevocations"]) {
            if (value(entry, "userId") != currentOwner) {
                throw std::runtime_error("上一账号的客户端尚未完成释放，请先恢复原账号完成清理。");
            }
        }
    }
    if (state_.contains("pendingEnrollment") &&
        (!state_["pendingEnrollment"].is_object() || state_["pendingEnrollment"].empty())) {
        throw std::runtime_error("待确认的客户端注册信息无效。");
    }
    if (state_.contains("pendingEnrollment") && value(state_["pendingEnrollment"], "userId") != currentOwner) {
        throw std::runtime_error("上一账号的客户端注册尚未确认，请先恢复原账号完成释放。");
    }
    if (state_.contains("pendingEnrollment")) {
        const auto pendingIds = strings(state_["pendingEnrollment"], "edgeNodeIds");
        if (ids == pendingIds) {
            state_["edgeNodeIds"] = ids;
            state_["connectRequested"] = true;
            store_->save(state_);
            const auto config = recoverPendingEnrollment(stop);
            if (config.is_object()) {
                state_["connectRequested"] = true;
                store_->save(state_);
                acceptConfig(config, stop);
                return;
            }
        }
        // Confirm the previous POST with its original key before changing the
        // selection. The confirmed peer is then revoked before a fresh key is used.
        recoverPendingEnrollment(stop, true);
        retryPendingRevocations(stop);
    }
    auto peer = value(state_, "peerId");
    if (ids.empty()) {
        state_["edgeNodeIds"] = Json::array();
        if (!peer.empty()) {
            (void)disconnectLocked(stop);
            return;
        }
        state_["connectRequested"] = false;
        state_.erase("publicKey");
        state_.erase("privateKey");
        state_.erase("lastConfig");
        tunnel_->stop();
        setStatus(ConnectionState::Disconnected);
        store_->save(state_);
        return;
    }
    Json config;
    if (!peer.empty()) {
        try {
            const Json patchBody{ { "edgeNodeIds", ids } };
            config = authorized([&](std::string_view token) {
                return api_->apply(token, peer, patchBody, stop);
            },
                                stop);
        } catch (const PlatformHttpError& error) {
            if (!vpnPeerUnavailable(error)) {
                throw;
            }
            invalidateWatch();
            clearLocalPeer(peer);
            peer.clear();
            store_->save(state_);
        }
    }
    if (peer.empty()) {
        Json body{ { "edgeNodeIds", ids } };
        if (value(state_, "publicKey").empty() || value(state_, "privateKey").empty()) {
            state_.erase("publicKey");
            state_.erase("privateKey");
            state_.erase("lastConfig");
            auto keys = tunnel_->generateKeys();
            state_["publicKey"] = keys.first;
            state_["privateKey"] = keys.second;
        }
        wchar_t computer[MAX_COMPUTERNAME_LENGTH + 1]{};
        DWORD count = MAX_COMPUTERNAME_LENGTH + 1;
        body["name"] = GetComputerNameW(computer, &count) ? utf8({ computer, count }) : "Windows";
        body["publicKey"] = state_["publicKey"];
        body["userId"] = currentOwner;
        state_["edgeNodeIds"] = ids;
        state_["pendingEnrollment"] = body;
        store_->save(state_);
        auto requestBody = body;
        requestBody.erase("userId");
        try {
            config = authorized([&](std::string_view token) {
                return api_->apply(token, {}, requestBody, stop);
            },
                                stop);
        } catch (const PlatformHttpError& error) {
            if (error.httpStatus >= 400 && error.httpStatus < 500 && error.httpStatus != 408 && error.httpStatus != 429) {
                // Server deterministically rejected this fresh enrollment without creating a peer.
                state_.erase("pendingEnrollment");
                if (value(state_, "peerId").empty()) {
                    state_.erase("publicKey");
                    state_.erase("privateKey");
                    state_.erase("lastConfig");
                }
                try {
                    store_->save(state_);
                } catch (...) {
                }
            }
            throw;
        }
    }
    const auto assignedPeer = canonicalId(value(config, "peerId"));
    if (!peer.empty() && canonicalId(peer) != assignedPeer) {
        tunnel_->stop();
        throw std::runtime_error("平台返回了其他客户端身份。");
    }
    state_["peerId"] = assignedPeer;
    state_["edgeNodeIds"] = ids;
    state_["connectRequested"] = !ids.empty();
    state_.erase("pendingEnrollment");
    if (ids.empty() || strings(config, "allowedRoutes").empty()) {
        tunnel_->stop();
    }
    store_->save(state_);
    acceptConfig(config, stop);
}

Json VpnConnectionService::logoutLocked(std::stop_token stop) {
    state_["connectRequested"] = false;
    tunnel_->stop();
    const auto peer = value(state_, "peerId");
    if (!peer.empty() && state_.contains("session") && state_["session"].is_object()) {
        rememberPendingRevocation(peer);
    }
    store_->save(state_);
    std::string warning;
    try {
        if (state_.contains("pendingEnrollment")) {
            recoverPendingEnrollment(stop, true);
        }
        retryPendingRevocations(stop);
    } catch (...) {
        clearLocalPeer(peer);
        warning = "本机已退出，平台客户端未能撤销，恢复原账号后将继续重试。";
    }
    const auto pending = state_.value("pendingRevocations", Json::array());
    if (state_.contains("session") && state_["session"].is_object()) {
        try {
            authorized([&](std::string_view token) {
                api_->logout(token, stop);
                return Json();
            },
                       stop);
        } catch (...) {
        }
    }
    const bool hasEnrollment = state_.contains("pendingEnrollment");
    const auto enrollment = state_.value("pendingEnrollment", Json::object());
    const auto publicKey = value(state_, "publicKey");
    auto privateKey = value(state_, "privateKey");
    SecretStringGuard privateKeyGuard{ privateKey };
    state_ = Json::object();
    if (!pending.empty()) {
        state_["pendingRevocations"] = pending;
    }
    if (hasEnrollment) {
        state_["pendingEnrollment"] = enrollment;
        if (enrollment.is_object()) {
            state_["edgeNodeIds"] = strings(enrollment, "edgeNodeIds");
        }
        if (!publicKey.empty()) {
            state_["publicKey"] = publicKey;
        }
        if (!privateKey.empty()) {
            state_["privateKey"] = privateKey;
        }
        if (warning.empty()) {
            warning = "本机已退出，平台客户端注册尚未确认，恢复原账号后将继续重试。";
        }
    }
    api_->closeSession();
    store_->save(state_);
    setStatus(ConnectionState::LoggedOut, warning);
    auto result = success();
    if (!warning.empty()) {
        result["message"] = warning;
    }
    return result;
}

bool VpnConnectionService::canKeepWatch() const {
    return shouldWatch() && (leaseActive_ || status_.state == "Connecting");
}

Json VpnConnectionService::executeCommand(const Json& request, std::stop_token stop) {
    const auto command = value(request, "command");
    if (command == "status") {
        return success();
    }
    if (stop.stop_requested()) {
        return { { "success", false }, { "message", "操作已取消。" }, { "status", status().toJson() } };
    }
    const bool endsSession = command == "login" || command == "disconnect" || command == "logout";
    const bool mutates = endsSession || command == "apply" || command == "connect" || command == "sync";
    if (endsSession) {
        cancelActiveWatch();
    }
    std::unique_lock lock(gate_);
    if (endsSession) {
        invalidateWatch();
    }
    try {
        if (stop.stop_requested()) {
            throw std::runtime_error("操作已取消。");
        }
        if (command == "login") {
            loginLocked(request, stop);
        } else if (command == "devices") {
            return devicesLocked(lock, stop, false);
        } else if (command == "apply") {
            applyLocked(request, stop);
        } else if (command == "connect" || command == "sync") {
            requireSession();
            // Retrying a pending DELETE may clear peerId. Decide whether to
            // enroll or fetch configuration only after it has settled.
            retryPendingRevocations(stop);
            if (command == "connect" && request.contains("edgeNodeIds")) {
                applyLocked({ { "edgeNodeIds", request.at("edgeNodeIds") }, { "vpnEnabled", true } }, stop);
            } else if (command == "connect" && value(state_, "peerId").empty()) {
                const auto selected = strings(state_, "edgeNodeIds");
                if (selected.empty()) {
                    throw std::invalid_argument("请先选择设备并应用。");
                }
                applyLocked({ { "edgeNodeIds", selected } }, stop);
            } else {
                const bool keepWatch = canKeepWatch();
                if (!keepWatch) {
                    invalidateWatch();
                }
                requirePeer();
                if (command == "connect" && !keepWatch) {
                    state_["connectRequested"] = true;
                    store_->save(state_);
                    setStatus(ConnectionState::Connecting);
                }
                try {
                    auto config = authorized([&](std::string_view token) {
                        return api_->config(token, value(state_, "peerId"), stop);
                    },
                                             stop);
                    acceptConfig(config, stop);
                } catch (const PlatformHttpError& error) {
                    if (!vpnPeerUnavailable(error) || !flag(state_, "connectRequested")) {
                        throw;
                    }
                    if (keepWatch) {
                        invalidateWatch();
                    }
                    const auto selected = strings(state_, "edgeNodeIds");
                    clearLocalPeer(value(state_, "peerId"));
                    store_->save(state_);
                    if (selected.empty()) {
                        throw;
                    }
                    applyLocked({ { "edgeNodeIds", selected }, { "vpnEnabled", true } }, stop);
                }
            }
        } else if (command == "disconnect") {
            return disconnectLocked(stop);
        } else if (command == "logout") {
            return logoutLocked(stop);
        } else {
            return { { "success", false }, { "message", "不支持的客户端命令。" }, { "status", status().toJson() } };
        }
        if (mutates) {
            changes_.notify_all();
        }
        return success();
    } catch (const PlatformHttpError& error) {
        const bool preserveActiveSession = command == "login" && state_.contains("session") && state_["session"].is_object() && !flag(state_, "authenticationRequired");
        if (!preserveActiveSession) {
            try {
                // A transient foreground error must not discard a live
                // subscription's pending readiness check.
                if (leaseActive_ && !vpnAuthorizationRequired(error) && !vpnPeerUnavailable(error)) {
                    return { { "success", false }, { "message", error.what() }, { "status", status().toJson() } };
                }
                apiFailure(error);
            } catch (const std::exception& failure) {
                setStatus(ConnectionState::Error, failure.what());
            }
        }
        changes_.notify_all();
        return { { "success", false }, { "message", error.what() }, { "status", status().toJson() } };
    } catch (const std::exception& error) {
        if (command == "devices") {
            return { { "success", false }, { "message", error.what() }, { "status", status().toJson() } };
        }
        const bool hasActiveSession = command == "login" && state_.contains("session") && state_["session"].is_object() && !flag(state_, "authenticationRequired");
        if (mutates && !hasActiveSession) {
            invalidateWatch();
            try {
                tunnel_->stop();
            } catch (...) {
            }
        }
        if (!hasActiveSession) {
            setStatus(ConnectionState::Error, error.what());
        }
        changes_.notify_all();
        return { { "success", false }, { "message", error.what() }, { "status", status().toJson() } };
    }
}

bool VpnConnectionService::equivalentConfig(const Json& a, const Json& b) {
    for (const auto* key : { "publicKey", "assignedIpv4", "hubPublicKey", "hubEndpoint", "hubListenPort", "mtu", "persistentKeepalive", "edgeAddresses" }) {
        if (a.value(key, Json()) != b.value(key, Json())) {
            return false;
        }
    }
    const auto normalize = [](std::vector<std::string> routes) {
        if (!routes.empty() && std::find(routes.begin(), routes.end(), VpnHubRoute) == routes.end()) {
            routes.emplace_back(VpnHubRoute);
        }
        std::sort(routes.begin(), routes.end());
        routes.erase(std::unique(routes.begin(), routes.end()), routes.end());
        return routes;
    };
    return normalize(strings(a, "allowedRoutes")) == normalize(strings(b, "allowedRoutes"));
}
void VpnConnectionService::acceptConfig(const Json& config, std::stop_token stop) try {
    if (stop.stop_requested()) {
        throw std::runtime_error("操作已取消。");
    }
    const auto selected = strings(state_, "edgeNodeIds"), edges = strings(config, "edgeNodeIds");
    if (value(config, "peerId") != value(state_, "peerId") || value(config, "publicKey") != value(state_, "publicKey") ||
        std::any_of(edges.begin(), edges.end(), [&](const auto& id) {
            return std::find(selected.begin(), selected.end(), canonicalId(id)) == selected.end();
        })) {
        tunnel_->stop();
        throw std::runtime_error("平台配置与当前客户端身份或设备选择不一致。");
    }
    const auto routes = strings(config, "allowedRoutes");
    if (!flag(state_, "connectRequested") || routes.empty()) {
        tunnel_->stop();
        state_["lastConfig"] = config;
        store_->save(state_);
        setStatus(ConnectionState::Disconnected, routes.empty() && flag(state_, "connectRequested") ? "所选设备暂时没有可用网络。" : "", true);
        return;
    }
    const bool changed = !tunnel_->running() || !state_.contains("lastConfig") || !state_["lastConfig"].is_object() || !equivalentConfig(state_["lastConfig"], config);
    if (changed) {
        auto privateKey = value(state_, "privateKey");
        SecretStringGuard privateKeyGuard{ privateKey };
        tunnel_->apply(config, privateKey);
    }
    state_["lastConfig"] = config;
    store_->save(state_);
    if (!changed && leaseActive_ && status_.state == "Connected") {
        setStatus(ConnectionState::Connected, "", true);
        return;
    }
    setStatus(ConnectionState::Connecting, "", true);
    if (leaseActive_ && (changed || !readiness_)) {
        cancelReadiness();
        readiness_.emplace();
        changes_.notify_all();
    }
} catch (...) {
    // Never leave a tunnel running after rejecting or failing to persist a new configuration.
    tunnel_->stop();
    throw;
}

void VpnConnectionService::checkReadiness(std::stop_token stop) {
    std::unique_lock lock(gate_);
    while (changes_.wait(lock, stop, [this] {
        return leaseActive_ && readiness_.has_value();
    })) {
        if (stop.stop_requested()) {
            return;
        }
        auto attempt = *readiness_;
        std::stop_callback cancel(stop, [&attempt] {
            attempt.request_stop();
        });
        const auto& config = state_.at("lastConfig");
        const auto source = value(config, "assignedIpv4");
        const auto edges = strings(config, "edgeAddresses");
        lock.unlock();
        bool ready = false;
        std::string error;
        try {
            ready = tunnel_->waitForEdges(source, edges, attempt.get_token());
        } catch (const std::exception& failure) {
            error = failure.what();
        }
        lock.lock();
        if (stop.stop_requested()) {
            return;
        }
        if (attempt.stop_requested() || !leaseActive_ || !shouldWatch()) {
            continue;
        }
        if (!ready && error.empty()) {
            error = "未收到全部节点的 VPN 回应，请检查节点网络或 ICMP 设置后手动同步。";
        }
        setStatus(ready ? ConnectionState::Connected : ConnectionState::Error, std::move(error));
    }
}

void VpnConnectionService::run(std::stop_token stop) {
    restoreSession(stop);
    std::jthread readiness([this](std::stop_token token) {
        checkReadiness(token);
    });
    std::stop_callback stopReadiness(stop, [&readiness] {
        readiness.request_stop();
    });
    unsigned failures = 0;
    std::optional<std::uint64_t> retryGeneration;
    while (!stop.stop_requested()) {
        std::shared_ptr<std::stop_source> watch;
        std::string peer, accessToken;
        std::uint64_t generation;
        {
            std::unique_lock lock(gate_);
            changes_.wait(lock, stop, [&] {
                return shouldWatch();
            });
            if (stop.stop_requested()) {
                break;
            }
            watch = std::make_shared<std::stop_source>();
            {
                std::lock_guard watchLock(watchGate_);
                watch_ = watch;
            }
            generation = generation_;
            peer = value(state_, "peerId");
            accessToken = value(state_["session"], "token");
        }
        if (retryGeneration != generation) {
            failures = 0;
            retryGeneration = generation;
        }
        const auto connectedAt = std::chrono::steady_clock::now();
        bool receivedSnapshot = false;
        std::stop_callback cancel(stop, [watch] {
            watch->request_stop();
        });
        bool refreshed = false;
        for (;;) {
            try {
                api_->watchConfig(accessToken, peer, [&](const Json& config) {
                    std::lock_guard lock(gate_);
                    if (generation != generation_ || !shouldWatch() || watch->stop_requested()) {
                        return;
                    }
                    leaseActive_ = true;
                    acceptConfig(config, watch->get_token());
                    receivedSnapshot = true;
                    refreshed = false;
                },
                                  watch->get_token());
                if (!watch->stop_requested()) {
                    throw std::runtime_error("配置订阅已结束，正在重新连接。");
                }
            } catch (const PlatformHttpError& error) {
                std::lock_guard lock(gate_);
                if (generation != generation_ || watch->stop_requested()) {
                    break;
                }
                if (!refreshed && canRefresh(error)) {
                    leaseActive_ = false;
                    setStatus(ConnectionState::Retrying, error.what());
                    // Refresh tokens rotate on use. Serialize with IPC requests
                    // and reuse their replacement if this stream expired later.
                    try {
                        refreshLocked(accessToken, watch->get_token());
                        accessToken = value(state_["session"], "token");
                        refreshed = true;
                        continue;
                    } catch (const PlatformHttpError& refreshError) {
                        if (!watch->stop_requested()) {
                            // A missing refresh endpoint says nothing about the peer.
                            if (vpnAuthorizationRequired(refreshError)) {
                                apiFailure(refreshError);
                            } else {
                                setStatus(ConnectionState::Retrying, refreshError.what());
                            }
                            ++failures;
                        }
                    } catch (const std::exception& failure) {
                        if (!watch->stop_requested()) {
                            setStatus(ConnectionState::Retrying, failure.what());
                            ++failures;
                        }
                    }
                    break;
                }
                try {
                    // Never silently re-enroll in background on peer revocation/unavailability:
                    // stop the tunnel and surface Revoked so administrator revocation takes effect.
                    apiFailure(error);
                } catch (const std::exception& failure) {
                    setStatus(ConnectionState::Retrying, failure.what());
                }
                ++failures;
            } catch (const std::exception& error) {
                std::lock_guard lock(gate_);
                if (generation == generation_ && !watch->stop_requested()) {
                    setStatus(ConnectionState::Retrying, error.what());
                    ++failures;
                }
            }
            break;
        }
        std::unique_lock lock(gate_);
        {
            std::lock_guard watchLock(watchGate_);
            if (watch_ == watch) {
                watch_.reset();
                leaseActive_ = false;
                cancelReadiness();
            }
        }
        if (generation != generation_ || watch->stop_requested() || !shouldWatch()) {
            continue;
        }
        // An initial snapshot followed by an immediate disconnect must not reset the retry limit.
        if (receivedSnapshot && std::chrono::steady_clock::now() - connectedAt >= retryTiming_.stableWindow) {
            failures = 1;
        }
        if (failures >= 9) {
            tunnel_->stop();
            setStatus(ConnectionState::Error, "配置订阅多次重连失败，请手动连接或同步后重试。");
            changes_.wait(lock, stop, [&] {
                return generation_ != generation || !shouldWatch();
            });
            continue;
        }
        const auto delay = std::min(retryTiming_.maxDelay, retryTiming_.baseDelay * (1U << std::min(failures, 5U)));
        changes_.wait_for(lock, stop, delay, [&] {
            return generation_ != generation || !shouldWatch();
        });
    }
}

void VpnConnectionService::stop() {
    cancelActiveWatch();
    std::lock_guard lock(gate_);
    invalidateWatch();
    api_->closeSession();
    tunnel_->stop();
    setStatus(ConnectionState::Stopped);
}
} // namespace iotvpn::service
