#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <stdexcept>
#include <stop_token>

#include "json.h"

namespace iotvpn {
struct PlatformHttpError : std::runtime_error {
    int httpStatus, code;

    PlatformHttpError(std::string message, int status, int apiCode = 0)
        : std::runtime_error(std::move(message)), httpStatus(status), code(apiCode) {}

    // Only an expired access token (11005) can be renewed via /v1/auth/refresh.
    // Missing (11004) and invalid/revoked (11006) sessions are terminal.
    bool isAccessTokenExpired() const { return code == 11005; }

    bool isAuthFailure() const { return httpStatus == 401 || code == 11004 || code == 11005 || code == 11006; }
};

class SseParser {
  public:
    bool feed(std::string_view bytes, const std::function<bool(std::string_view, std::string_view)>& callback);

    const std::string& lastEventId() const noexcept { return lastEventId_; }

    std::optional<std::uint32_t> retryMs() const noexcept { return retryMs_; }

  private:
    std::string line_, data_, event_ = "message", lastEventId_;
    std::optional<std::uint32_t> retryMs_;
};

using SseReceiver = std::function<bool(std::string_view event, std::string_view data)>;
void requirePlatformSuccess(const Json& body, int status, bool errorEvent = false);
Json platformEnvelope(std::string_view body, int status, bool errorEvent = false);
Json requestJson(const std::wstring& host, unsigned short port, bool tls, std::string_view method, std::string_view path, std::string_view token, const Json* body, std::stop_token stop);
void stream(const std::wstring& host, unsigned short port, bool tls, std::string_view path, std::string_view token, const SseReceiver& receive, std::stop_token stop);
} // namespace iotvpn
