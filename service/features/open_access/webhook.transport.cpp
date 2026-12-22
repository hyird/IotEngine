#include "service/features/open_access/webhook.transport.h"

#include <algorithm>
#include <array>
#include <asio.hpp>
#include <chrono>
#include <cstdint>
#include <exception>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <variant>
#include <vector>

#include <ruvia/asio_bridge.h>
#include <ruvia/decimal_text.h>
#include <ruvia/http1_client_request.h>
#include <ruvia/http_content_codec.h>
#include <ruvia/http_field_syntax.h>
#include <ruvia/http_uri.h>
#include <ruvia/model_json.h>

#include "service/common/access/webhook.headers.h"
#include "service/common/types/timestamp.h"
#include "service/features/open_access/outbound.transport.h"
#include "service/utils/crypto.h"
#include "service/utils/text.h"

namespace service::access {

namespace {
constexpr std::size_t kMaxResponseBytes = 65536;
constexpr std::size_t kMaxBodyPreview = 8192;
constexpr unsigned kMaxResponseHeads = 8;
constexpr auto kTargetPolicy = ruvia::http_request_target_policy::proxy_preserve_utf8;

ruvia::http1_client_exchange_state preparePost(ruvia::http_io_buffer& buffer, const WebhookUrl& url, const delivery::Target& target, const delivery::Delivery& delivery) {
    const auto custom = ruvia::parse_json<common::WebhookHeaders>(target.headers);
    if (!custom || !common::isWebhookHeaders(*custom) ||
        !common::validWebhookHeaderSyntax("X-IOT-Event", delivery.eventType) ||
        !common::validWebhookHeaderSyntax("X-IOT-Delivery", delivery.id)) {
        throw std::invalid_argument("Webhook header is invalid or reserved");
    }
    const auto timestamp = common::utcTimestampNow();
    std::string signature;
    std::vector<ruvia::http_header_view> fields;
    fields.reserve(custom->size() + 6);
    fields.emplace_back("User-Agent", "iot-engine-webhook/1.0");
    for (const auto& [name, value] : *custom) {
        fields.emplace_back(name.view(), ruvia::http_trim_ows(value.view()));
    }
    fields.emplace_back("X-IOT-Event", delivery.eventType);
    fields.emplace_back("X-IOT-Timestamp", timestamp);
    fields.emplace_back("X-IOT-Delivery", delivery.id);
    if (!target.secret.empty()) {
        signature = "sha256=" + service::utils::hmacSha256Hex(target.secret, delivery.body);
        fields.emplace_back("X-IOT-Signature", signature);
    }
    fields.emplace_back("Content-Type", "application/json");

    const auto literal = url.host.find(':') != std::string::npos ? '[' + url.host + ']' : std::string{};
    const ruvia::http_origin_view origin(url.tls ? ruvia::http_scheme::https : ruvia::http_scheme::http, { .host_ = literal.empty() ? url.host : literal, .port_ = *ruvia::parse_integer<std::uint16_t>(url.port) });
    const ruvia::http_request_head_view request{
        .method_ = "POST",
        .target_ = url.target,
        .headers_ = fields,
        .content_ = ruvia::http_request_content_plan::bytes(delivery.body)
    };
    const ruvia::http1_client_request_wire_policy policy{
        .close_policy_ = ruvia::http1_close_policy::close_after_response,
        .request_target_policy_ = kTargetPolicy
    };
    std::size_t capacity = 1024;
    for (;;) {
        auto prepared = ruvia::prepare_http1_client_request(origin, request, buffer.prepare(capacity), policy);
        if (const auto* small = std::get_if<ruvia::http1_client_request_buffer_too_small>(&prepared)) {
            capacity = small->required_head_bytes();
            continue;
        }
        if (const auto* error = std::get_if<ruvia::http1_client_request_prepare_error>(&prepared)) {
            throw std::invalid_argument(std::string(ruvia::http1_client_request_prepare_error_message(*error)));
        }
        auto& post = std::get<ruvia::prepared_http1_client_request>(prepared);
        buffer.commit(post.head().size());
        return std::move(post).take_exchange_state();
    }
}

// http_client 的缓冲上限不包含 1xx、响应头和分块开销，且 HTTPS 不支持
// skipTlsVerify。使用同一底层 HTTP/1 编解码器，只写一次 POST，不跟随重定向。
template <typename Stream>
ruvia::task<DeliveryResponse> exchange(OutboundConnection& connection, Stream& stream, WebhookExchange& request, const std::string& body) {
    const auto head = request.requestHead();
    const std::array<asio::const_buffer, 2> buffers{ asio::buffer(head.data(), head.size()), asio::buffer(body) };
    const auto written = co_await ruvia::async_asio<std::size_t>([&](auto handler) {
        asio::async_write(stream, buffers, std::move(handler));
    });
    connection.check(written.code());
    for (;;) {
        const auto destination = request.prepareRead();
        const auto read = co_await ruvia::async_asio<std::size_t>([&](auto handler) {
            stream.async_read_some(asio::buffer(destination.data(), destination.size()), std::move(handler));
        });
        const bool eof = read.code() == asio::error::eof || read.code() == asio::ssl::error::stream_truncated;
        connection.check(eof ? std::error_code{} : read.code());
        if (auto response = request.commitRead(read.value(), eof)) {
            connection.check();
            co_return std::move(*response);
        }
    }
}
} // namespace

WebhookUrl parseWebhookUrl(std::string_view value) {
    const auto parsed = ruvia::parse_http_url(value, { .authority_policy_ = ruvia::http_authority_policy::endpoint, .request_target_policy_ = kTargetPolicy });
    if (!parsed || parsed->fragment() || (parsed->scheme() != "http" && parsed->scheme() != "https")) {
        throw std::invalid_argument("Webhook URL is invalid");
    }
    WebhookUrl url;
    url.tls = parsed->scheme() == "https";
    const auto& authority = parsed->authority();
    const auto host = authority.host();
    url.host = authority.host_kind() == ruvia::http_host_kind::ipv6 ? host.substr(1, host.size() - 2) : host;
    url.port = std::to_string(authority.effective_port(url.tls ? 443 : 80).value());
    const auto [path, query] = parsed->target();
    url.target.assign(path).append(query);
    return url;
}

WebhookExchange::WebhookExchange(const delivery::Target& target, const delivery::Delivery& delivery)
    : url(parseWebhookUrl(target.url)), parser_(preparePost(buffer_, url, target, delivery)) {}

std::span<char> WebhookExchange::prepareRead() {
    if (received_ == 0) {
        (void)parser_.complete_request_content();
        buffer_.clear();
    }
    const auto spare = buffer_.prepare_spare();
    const auto remaining = kMaxResponseBytes - received_;
    return spare.empty() ? buffer_.prepare(std::min(std::size_t{ 8192 }, remaining)) : spare.first(std::min(spare.size(), remaining));
}

std::optional<DeliveryResponse> WebhookExchange::commitRead(std::size_t size, bool eof) {
    buffer_.commit(size);
    received_ += size;
    while (!decoder_) {
        const auto step = parser_.parse(buffer_.view());
        if (const auto* error = step.get_if<ruvia::http1_client_response_parse_failure>()) {
            throw std::runtime_error(std::string(ruvia::http1_client_response_parse_error_message(error->error())));
        }
        const auto* parsed = step.get_if<ruvia::http1_parsed_client_response_head>();
        if (!parsed) {
            if (eof || received_ == kMaxResponseBytes) {
                throw std::runtime_error("Webhook returned incomplete HTTP headers");
            }
            return std::nullopt;
        }
        buffer_.consume(step.consumed_bytes());
        const auto& plan = parsed->plan();
        if (plan.informational()) {
            if (++informational_ >= kMaxResponseHeads) {
                throw std::runtime_error("Webhook returned too many informational responses");
            }
            continue;
        }
        const auto& head = parsed->head();
        const auto* framing = plan.framing();
        if (!framing || head.received_status().value() != head.status().value()) {
            throw std::runtime_error("Webhook returned an invalid HTTP status");
        }
        response_.status = head.status().value();
        bodyBudget_ = kMaxResponseBytes - received_ + buffer_.size();
        if (!framing->requires_consumption() || bodyBudget_ == 0) {
            return std::move(response_);
        }
        decoder_.emplace(*framing, ruvia::http1_body_decoder_options{ // 原始字节已由 prepareRead 截断。无压缩时，即使单块声明超过
                                                                      // 总预算也只读取前缀；有传输编码时还须逐层限制解压后大小。
                                                                      .body_limit_ = framing->transfer_codings().empty() ? ruvia::protocol_byte_limit::unlimited() : ruvia::protocol_byte_limit::limited(bodyBudget_),
                                                                      .obs_fold_ = ruvia::http1_trailer_obs_fold::accept,
                                                                      .trailer_message_ = ruvia::http1_trailer_message::response });
        if (plan.discards_content()) {
            decoder_->discard_content();
        } else {
            const auto coding = ruvia::parse_http_content_coding_headers(head.headers());
            if (coding.invalid() || coding.unsupported()) {
                throw std::runtime_error("Webhook returned invalid or unsupported Content-Encoding");
            }
            if (!coding.codings().empty()) {
                contentCoding_.emplace(coding);
            }
        }
    }

    std::array<char, 8192> scratch;
    for (;;) {
        const auto input = buffer_.view();
        const auto step = eof ? decoder_->finish_input(input, scratch) : decoder_->decode(input, scratch);
        buffer_.consume(step.consumed_bytes());
        if (const auto* error = step.get_if<ruvia::http1_body_decode_failure>()) {
            throw std::runtime_error(std::string(ruvia::http1_body_decode_error_message(error->error())));
        }
        if (const auto* output = step.get_if<ruvia::decode_output>()) {
            const auto limit = contentCoding_ ? bodyBudget_ : kMaxBodyPreview;
            response_.body.append(output->text().substr(0, limit - response_.body.size()));
        } else if (step.holds<ruvia::decode_need_input>()) {
            if (received_ < kMaxResponseBytes) {
                return std::nullopt;
            }
            break;
        } else if (step.holds<ruvia::decode_complete>()) {
            break;
        }
    }
    if (contentCoding_) {
        const auto decoded = ruvia::decode_http_content(contentCoding_->codings(), response_.body, { .max_decoded_bytes_ = bodyBudget_, .max_memory_bytes_ = 1024 * 1024 });
        if (!decoded) {
            throw std::runtime_error("Webhook content decoding failed or exceeded the response limit");
        }
        response_.body.assign(*decoded, 0, kMaxBodyPreview);
    }
    return std::move(response_);
}

ruvia::task<DeliveryResponse> WebhookClient::post(const delivery::Target& target, const delivery::Delivery& delivery, ruvia::stop_token stop) {
    DeliveryResponse response;
    try {
        OutboundConnection connection(transport_, std::chrono::seconds(target.timeout), stop, "Webhook request");
        WebhookExchange request(target, delivery);
        co_await connection.connect(request.url.host, request.url.port);
        if (request.url.tls) {
            OutboundConnection::TlsStream stream(connection.socket, transport_.tls);
            co_await connection.handshake(stream, request.url.host, tlsVerifyMode(target.skipTlsVerify));
            response = co_await exchange(connection, stream, request, delivery.body);
        } else {
            response = co_await exchange(connection, connection.socket, request, delivery.body);
        }
        if (response.status < 200 || response.status >= 300) {
            response.error = "HTTP " + std::to_string(response.status) + " " + service::utils::sanitize(response.body, 500);
        }
    } catch (const std::system_error& error) {
        response.error = outboundError(error, "Webhook request");
    } catch (const std::exception& error) {
        response.error = error.what();
    }
    co_return response;
}

asio::ssl::verify_mode WebhookClient::tlsVerifyMode(bool skipTlsVerify) noexcept {
    return skipTlsVerify ? asio::ssl::verify_none : asio::ssl::verify_peer;
}

} // namespace service::access
