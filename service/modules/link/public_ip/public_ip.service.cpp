#include "service/modules/link/public_ip/public_ip.service.h"

#include <algorithm>
#include <cctype>
#include <string_view>
#include <utility>

#include <ruvia/http_client.h>

namespace service::link {

namespace {

std::string parsePublicIp(std::string_view body) {
    auto value = body;
    const auto first = value.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) {
        return {};
    }
    const auto last = value.find_last_not_of(" \t\r\n");
    value = value.substr(first, last - first + 1);
    if (value.size() > 64 ||
        !std::all_of(value.begin(), value.end(), [](const unsigned char character) {
            return std::isxdigit(character) || character == '.' || character == ':';
        })) {
        return {};
    }
    return std::string(value);
}

} // namespace

ruvia::task<std::string> PublicIpService::lookup(service::middleware::RequestContext& c) {
    auto& cache = c.worker_state<PublicIpCache>();
    const auto now = std::chrono::steady_clock::now();
    if (!cache.ip.empty() && now - cache.cachedAt < std::chrono::minutes(5)) {
        co_return cache.ip;
    }
    try {
        auto responseResult = co_await c.http_client("link-public-ip").get("/").set_header("Accept", "text/plain").redirects(0).send();
        if (responseResult && responseResult->status().value() == 200) {
            auto response = std::move(*responseResult);
            auto bodyResult = co_await response.bytes(64U * 1024U);
            if (bodyResult) {
                auto resolved = parsePublicIp(bodyResult->text());
                if (!resolved.empty()) {
                    cache.ip = std::move(resolved);
                    cache.cachedAt = std::chrono::steady_clock::now();
                }
            }
        }
    } catch (const ruvia::http_client_error& error) {
        if (error.code() != ruvia::http_client_errc::not_configured) {
            throw;
        }
    }
    co_return cache.ip;
}

} // namespace service::link
