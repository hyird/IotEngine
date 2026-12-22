#pragma once

#include <asio/ssl.hpp>
#include <chrono>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/features/open_access/access.types.h"

namespace service::access {

struct OutboundTransport;

bool managedWebhookHeader(std::string_view name, bool includeApplicationHeaders);

WebhookUrl parseWebhookUrl(std::string_view value);

class WebhookClient final {
  public:
    explicit WebhookClient(OutboundTransport& transport) : transport_(transport) {}

    [[nodiscard]] ruvia::task<DeliveryResponse> post(const delivery::Target& target, const delivery::Delivery& delivery, ruvia::stop_token stop);
    static asio::ssl::verify_mode tlsVerifyMode(bool skipTlsVerify) noexcept;
    static DeliveryResponse parseResponse(std::string response);
    static std::string request(const WebhookUrl& url, std::string_view body, const std::vector<std::pair<std::string, std::string>>& headers);

  private:
    static std::string hostHeader(const WebhookUrl& url);
    ruvia::task<DeliveryResponse>
    exchangePlain(const WebhookUrl& url, const std::string& request, std::chrono::seconds timeout, const ruvia::stop_token& stop);

    ruvia::task<DeliveryResponse>
    exchangeTls(const WebhookUrl& url, const std::string& request, std::chrono::seconds timeout, bool skipTlsVerify, const ruvia::stop_token& stop);
    OutboundTransport& transport_;
};

} // namespace service::access
