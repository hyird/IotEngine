#pragma once
#include <functional>
#include <mutex>
#include <stop_token>

#include "../common/platform_http.h"
#include "../common/product.h"

namespace iotvpn::service {
inline bool vpnAuthorizationRequired(const PlatformHttpError& error) {
    return error.httpStatus == 401 || error.httpStatus == 403 ||
        error.isTokenExpired() || error.code == 11002 || error.code == 11007 || error.code == 11008;
}

inline bool vpnPeerUnavailable(const PlatformHttpError& error) {
    return !vpnAuthorizationRequired(error) &&
        (error.code == 21004 || error.code == 21009 || error.httpStatus == 404 || error.httpStatus == 410);
}

struct IPlatformVpnApi {
    virtual ~IPlatformVpnApi() = default;
    virtual void closeSession() noexcept = 0;
    virtual Json login(std::string_view user, std::string_view password, std::stop_token stop) = 0;
    virtual Json refresh(std::string_view refreshToken, std::stop_token stop) = 0;

    virtual void logout(std::string_view /*accessToken*/, std::stop_token /*stop*/) {}

    virtual Json devices(std::string_view accessToken, std::stop_token stop) = 0;
    virtual Json apply(std::string_view accessToken, std::string_view peerId, const Json& body, std::stop_token stop) = 0;
    virtual Json config(std::string_view accessToken, std::string_view peerId, std::stop_token stop) = 0;
    virtual void remove(std::string_view accessToken, std::string_view peerId, std::stop_token stop) = 0;
    virtual void watchConfig(std::string_view accessToken, std::string_view peerId, const std::function<void(const Json&)>& onSnapshot, std::stop_token stop) = 0;
};

class WinHttpPlatformVpnApi final : public IPlatformVpnApi {
  public:
    explicit WinHttpPlatformVpnApi(std::wstring host = PlatformHost, unsigned short port = PlatformPort, bool tls = PlatformTls);
    ~WinHttpPlatformVpnApi();
    void closeSession() noexcept override;
    Json login(std::string_view, std::string_view, std::stop_token) override;
    Json refresh(std::string_view, std::stop_token) override;
    void logout(std::string_view, std::stop_token) override;
    Json devices(std::string_view, std::stop_token) override;
    Json apply(std::string_view, std::string_view, const Json&, std::stop_token) override;
    Json config(std::string_view, std::string_view, std::stop_token) override;
    void remove(std::string_view, std::string_view, std::stop_token) override;
    void watchConfig(std::string_view, std::string_view, const std::function<void(const Json&)>&, std::stop_token) override;

  private:
    Json request(std::string_view method, std::string_view path, std::string_view token, const Json* body, std::stop_token stop);
    std::stop_token sessionToken();
    std::mutex connectionGate_;
    std::stop_source sessionStop_;
    std::wstring host_;
    unsigned short port_;
    bool tls_;
};

std::string canonicalId(std::string_view id);
} // namespace iotvpn::service
