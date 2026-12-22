#pragma once

#include <asio/ssl.hpp>
#include <cstddef>
#include <optional>
#include <span>
#include <string_view>

#include <ruvia/http1_client_response.h>
#include <ruvia/http1_message_body.h>
#include <ruvia/http_io_buffer.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/features/open_access/access.types.h"

namespace service::access {

struct OutboundTransport;

WebhookUrl parseWebhookUrl(std::string_view value);

// One POST exchange. After the request head and original body are written,
// prepareRead() reuses the head buffer for the incremental response parser.
class WebhookExchange final {
  public:
    WebhookExchange(const delivery::Target& target, const delivery::Delivery& delivery);

    [[nodiscard]] std::string_view requestHead() const& noexcept { return buffer_.view(); }

    [[nodiscard]] std::span<char> prepareRead();
    [[nodiscard]] std::optional<DeliveryResponse> commitRead(std::size_t size, bool eof);

    const WebhookUrl url;

  private:
    ruvia::http_io_buffer buffer_;
    ruvia::http1_client_response_parser parser_;
    std::optional<ruvia::http1_body_decoder> decoder_;
    std::optional<ruvia::http_content_coding_field_result> contentCoding_;
    DeliveryResponse response_;
    std::size_t received_{};
    std::size_t bodyBudget_{};
    unsigned informational_{};
};

class WebhookClient final {
  public:
    explicit WebhookClient(OutboundTransport& transport) : transport_(transport) {}

    [[nodiscard]] ruvia::task<DeliveryResponse> post(const delivery::Target& target, const delivery::Delivery& delivery, ruvia::stop_token stop);
    static asio::ssl::verify_mode tlsVerifyMode(bool skipTlsVerify) noexcept;

  private:
    OutboundTransport& transport_;
};

} // namespace service::access
