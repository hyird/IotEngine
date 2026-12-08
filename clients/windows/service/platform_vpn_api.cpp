#include "platform_vpn_api.h"

#include <cctype>

namespace iotvpn::service {
std::string canonicalId(std::string_view text) {
    if (text.size() != 36) {
        throw std::invalid_argument("客户端或设备编号无效。");
    }
    std::string id(text);
    for (std::size_t i = 0; i < id.size(); ++i) {
        if (i == 8 || i == 13 || i == 18 || i == 23) {
            if (id[i] != '-') {
                throw std::invalid_argument("客户端或设备编号无效。");
            }
        } else if (!std::isxdigit(static_cast<unsigned char>(id[i]))) {
            throw std::invalid_argument("客户端或设备编号无效。");
        }
        id[i] = static_cast<char>(std::tolower(static_cast<unsigned char>(id[i])));
    }
    return id;
}

namespace {
std::string peerPath(std::string_view id) {
    return "/v1/vpn/desktop/peers/" + canonicalId(id);
}
} // namespace

WinHttpPlatformVpnApi::WinHttpPlatformVpnApi(std::wstring host, unsigned short port, bool tls)
    : host_(std::move(host)), port_(port), tls_(tls) {}

WinHttpPlatformVpnApi::~WinHttpPlatformVpnApi() {
    closeSession();
}

void WinHttpPlatformVpnApi::closeSession() noexcept {
    std::stop_source previous;
    {
        std::lock_guard lock(connectionGate_);
        previous = sessionStop_;
        sessionStop_ = std::stop_source{};
    }
    previous.request_stop();
}

std::stop_token WinHttpPlatformVpnApi::sessionToken() {
    std::lock_guard lock(connectionGate_);
    return sessionStop_.get_token();
}

Json WinHttpPlatformVpnApi::request(std::string_view method, std::string_view path, std::string_view token, const Json* body, std::stop_token stop) {
    std::stop_source cancellation;
    std::stop_callback callerCancelled(stop, [&] {
        cancellation.request_stop();
    });
    std::stop_callback sessionClosed(sessionToken(), [&] {
        cancellation.request_stop();
    });
    return requestJson(host_, port_, tls_, method, path, token, body, cancellation.get_token());
}

Json WinHttpPlatformVpnApi::login(std::string_view user, std::string_view password, std::stop_token stop) {
    const Json body{ { "username", user }, { "password", password } };
    return request("POST", "/v1/auth/login", {}, &body, stop);
}

Json WinHttpPlatformVpnApi::refresh(std::string_view token, std::stop_token stop) {
    const Json body{ { "refresh_token", token } };
    return request("POST", "/v1/auth/refresh", {}, &body, stop);
}

void WinHttpPlatformVpnApi::logout(std::string_view token, std::stop_token stop) {
    const Json body = Json::object();
    (void)request("POST", "/v1/auth/logout", token, &body, stop);
}

Json WinHttpPlatformVpnApi::devices(std::string_view token, std::stop_token stop) {
    auto result = request("GET", "/v1/vpn/desktop/devices", token, nullptr, stop);
    if (!result.is_array()) {
        throw std::runtime_error("平台没有返回有效设备列表。");
    }
    return result;
}

Json WinHttpPlatformVpnApi::apply(std::string_view token, std::string_view peer, const Json& body, std::stop_token stop) {
    return request(peer.empty() ? "POST" : "PATCH", peer.empty() ? "/v1/vpn/desktop/peers" : peerPath(peer), token, &body, stop);
}

Json WinHttpPlatformVpnApi::config(std::string_view token, std::string_view peer, std::stop_token stop) {
    auto result = request("GET", peerPath(peer) + "/config", token, nullptr, stop);
    if (!result.is_object()) {
        throw std::runtime_error("平台没有返回有效配置。");
    }
    return result;
}

void WinHttpPlatformVpnApi::remove(std::string_view token, std::string_view peer, std::stop_token stop) {
    request("DELETE", peerPath(peer), token, nullptr, stop);
}

void WinHttpPlatformVpnApi::watchConfig(std::string_view token, std::string_view peer, const std::function<void(const Json&)>& receive, std::stop_token stop) {
    std::stop_source cancellation;
    std::stop_callback callerCancelled(stop, [&] {
        cancellation.request_stop();
    });
    std::stop_callback sessionClosed(sessionToken(), [&] {
        cancellation.request_stop();
    });
    try {
        stream(host_, port_, tls_, peerPath(peer) + "/config/events", token, [&](std::string_view event, std::string_view data) {
            if (cancellation.stop_requested()) {
                return false;
            }
            if (event == "message" || event == "snapshot" || event == "error") {
                receive(platformEnvelope(data, 200, event == "error"));
            }
            return !cancellation.stop_requested();
        },
               cancellation.get_token());
    } catch (...) {
        if (!cancellation.stop_requested()) {
            throw;
        }
    }
}
} // namespace iotvpn::service
