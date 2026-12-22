#include "service/features/open_access/webhook.transport.h"

#include <algorithm>
#include <array>
#include <asio.hpp>
#include <cctype>
#include <charconv>
#include <cstdint>
#include <exception>
#include <openssl/ssl.h>
#include <optional>
#include <stdexcept>
#include <system_error>

#include <ruvia/asio_bridge.h>
#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

#include "service/common/types/timestamp.h"
#include "service/features/open_access/outbound.transport.h"
#include "service/utils/crypto.h"
#include "service/utils/json.h"
#include "service/utils/network.h"
#include "service/utils/number.h"
#include "service/utils/text.h"

namespace service::access {

static bool webhookHeaderNameEquals(std::string_view left, std::string_view right) {
    return left.size() == right.size() &&
        std::equal(left.begin(), left.end(), right.begin(), [](char a, char b) {
               return std::tolower(static_cast<unsigned char>(a)) ==
                   std::tolower(static_cast<unsigned char>(b));
           });
}

static bool validWebhookHeaderSyntax(std::string_view name, std::string_view value) {
    if (name.empty()) {
        return false;
    }
    for (const auto ch : name) {
        const auto token = std::isalnum(static_cast<unsigned char>(ch)) || ch == '!' ||
            ch == '#' || ch == '$' || ch == '%' || ch == '&' || ch == '\'' ||
            ch == '*' || ch == '+' || ch == '-' || ch == '.' || ch == '^' ||
            ch == '_' || ch == '`' || ch == '|' || ch == '~';
        if (!token) {
            return false;
        }
    }
    return std::none_of(value.begin(), value.end(), [](char ch) {
        const auto byte = static_cast<unsigned char>(ch);
        return byte < 0x20 || byte == 0x7f;
    });
}

bool managedWebhookHeader(std::string_view name, bool includeApplicationHeaders) {
    static constexpr std::array<std::string_view, 11> transportHeaders{
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "proxy-connection",
        "trailer",
        "te",
        "upgrade",
        "expect",
        "content-type",
        "user-agent"
    };
    if (std::any_of(transportHeaders.begin(), transportHeaders.end(), [&](auto reserved) {
            return webhookHeaderNameEquals(name, reserved);
        })) {
        return true;
    }
    if (!includeApplicationHeaders) {
        return false;
    }
    static constexpr std::array<std::string_view, 4> applicationHeaders{
        "x-iot-event",
        "x-iot-timestamp",
        "x-iot-delivery",
        "x-iot-signature"
    };
    return std::any_of(applicationHeaders.begin(), applicationHeaders.end(), [&](auto reserved) {
        return webhookHeaderNameEquals(name, reserved);
    });
}

static void validateWebhookHeader(std::string_view name, std::string_view value, bool customHeader) {
    if (!validWebhookHeaderSyntax(name, value) || managedWebhookHeader(name, customHeader)) {
        throw std::invalid_argument("Webhook header is invalid or reserved");
    }
}

WebhookUrl parseWebhookUrl(std::string_view value) {
    if (value.find_first_of("\r\n") != std::string_view::npos ||
        value.find('#') != std::string_view::npos) {
        throw std::invalid_argument("Webhook URL contains invalid request characters");
    }
    WebhookUrl result;
    std::string_view defaultPort;
    if (value.starts_with("https://")) {
        result.tls = true;
        value.remove_prefix(8);
        defaultPort = "443";
    } else if (value.starts_with("http://")) {
        value.remove_prefix(7);
        defaultPort = "80";
    } else {
        throw std::invalid_argument("Webhook URL scheme is invalid");
    }
    const auto path = value.find_first_of("/?");
    const auto authority = value.substr(0, path);
    result.target = path == std::string_view::npos ? "/" : std::string(value.substr(path));
    if (result.target.starts_with('?')) {
        result.target.insert(result.target.begin(), '/');
    }
    service::utils::network::HostPort parsed;
    const auto error = service::utils::network::parseAuthority(authority, defaultPort, parsed);
    if (error == service::utils::network::AuthorityError::EmptyAuthority) {
        throw std::invalid_argument("Webhook URL authority is invalid");
    }
    if (error == service::utils::network::AuthorityError::UnclosedIpv6) {
        throw std::invalid_argument("Webhook IPv6 host is invalid");
    }
    if (error == service::utils::network::AuthorityError::InvalidPort) {
        throw std::invalid_argument("Webhook URL port is invalid");
    }
    if (error != service::utils::network::AuthorityError::None) {
        throw std::invalid_argument("Webhook URL host or port is invalid");
    }
    result.host = std::move(parsed.host);
    result.port = std::move(parsed.port);
    return result;
}

namespace {
std::vector<std::pair<std::string, std::string>> parseHeaders(std::string_view json) {
    std::vector<std::pair<std::string, std::string>> result;
    const auto parsedObject = ruvia::json_value::parse(json);
    if (!parsedObject.has_value()) {
        throw std::invalid_argument("invalid webhook headers");
    }
    const auto& object = parsedObject.value();
    if (!object.is_object()) {
        return result;
    }
    (void)object.for_each_field(
        [&](std::string_view name, const ruvia::json_value&) {
            const auto value = object.get<ruvia::model_string>(name).take_value();
            if (value) {
                validateWebhookHeader(name, value->view(), true);
                result.emplace_back(name, value->view());
            }
            return true;
        }
    );
    return result;
}

std::string_view trimHttpWhitespace(std::string_view value) {
    while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) {
        value.remove_prefix(1);
    }
    while (!value.empty() && (value.back() == ' ' || value.back() == '\t')) {
        value.remove_suffix(1);
    }
    return value;
}

bool containsAsciiInsensitive(std::string_view haystack, std::string_view needle) {
    if (needle.empty() || haystack.size() < needle.size()) {
        return false;
    }
    for (std::size_t i = 0; i + needle.size() <= haystack.size(); ++i) {
        if (webhookHeaderNameEquals(haystack.substr(i, needle.size()), needle)) {
            return true;
        }
    }
    return false;
}

std::optional<std::string_view> findHeaderValue(std::string_view headersBlock, std::string_view name) {
    std::size_t lineStart = headersBlock.find("\r\n");
    if (lineStart == std::string_view::npos) {
        return std::nullopt;
    }
    lineStart += 2;
    while (lineStart < headersBlock.size()) {
        const auto lineEnd = headersBlock.find("\r\n", lineStart);
        const auto line = headersBlock.substr(lineStart, lineEnd == std::string_view::npos ? std::string_view::npos : lineEnd - lineStart);
        if (const auto colon = line.find(':'); colon != std::string_view::npos) {
            if (webhookHeaderNameEquals(trimHttpWhitespace(line.substr(0, colon)), name)) {
                return trimHttpWhitespace(line.substr(colon + 1));
            }
        }
        if (lineEnd == std::string_view::npos) {
            break;
        }
        lineStart = lineEnd + 2;
    }
    return std::nullopt;
}

template <typename Stream>
static ruvia::task<bool> readChunkMore(Stream& stream, std::string& response) {
    constexpr std::size_t kMaxResponseBytes = 65536;
    if (response.size() >= kMaxResponseBytes) {
        co_return false;
    }
    std::array<char, 8192> buffer{};
    const auto completion = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
        stream.async_read_some(asio::buffer(buffer), std::forward<decltype(handler)>(handler));
    });
    const auto error = completion.code();
    const auto size = completion.value();
    if (error == asio::error::eof || error == asio::ssl::error::stream_truncated || size == 0) {
        co_return false;
    }
    if (error) {
        throw std::system_error(error);
    }
    response.append(buffer.data(), (std::min)(size, kMaxResponseBytes - response.size()));
    co_return true;
}

template <typename Stream>
static ruvia::task<std::string> readResponse(Stream& stream) {
    constexpr std::size_t kMaxResponseBytes = 65536;
    std::string response;
    std::size_t headerOffset = 0;
    std::size_t headerEnd = std::string::npos;
    std::int64_t finalStatus = 0;

    for (int informational = 0; informational < 8;) {
        headerEnd = response.find("\r\n\r\n", headerOffset);
        if (headerEnd == std::string::npos) {
            if (!co_await readChunkMore(stream, response)) {
                break;
            }
            continue;
        }
        const auto lineEnd = response.find("\r\n", headerOffset);
        if (lineEnd == std::string::npos || lineEnd > headerEnd) {
            break;
        }
        const auto line = std::string_view(response).substr(headerOffset, lineEnd - headerOffset);
        const auto firstSpace = line.find(' ');
        if (firstSpace == std::string_view::npos || firstSpace + 4 > line.size()) {
            break;
        }
        const auto status = service::utils::parseInt64(
            std::optional<std::string_view>(line.substr(firstSpace + 1, 3))
        );
        if (!status) {
            break;
        }
        if (*status >= 100 && *status < 200 && *status != 101) {
            headerOffset = headerEnd + 4;
            headerEnd = std::string::npos;
            ++informational;
            continue;
        }
        finalStatus = *status;
        break;
    }
    if (headerEnd == std::string::npos) {
        co_return response;
    }
    const std::size_t bodyStart = headerEnd + 4;
    if (finalStatus == 204 || finalStatus == 304) {
        response.resize(bodyStart);
        co_return response;
    }
    const auto headersView = std::string_view(response).substr(headerOffset, headerEnd - headerOffset);
    if (const auto transferEncoding = findHeaderValue(headersView, "Transfer-Encoding");
        transferEncoding && containsAsciiInsensitive(*transferEncoding, "chunked")) {
        std::string decodedBody;
        std::size_t cursor = bodyStart;
        const std::size_t maxDecoded = kMaxResponseBytes > bodyStart ? kMaxResponseBytes - bodyStart : 0;
        for (;;) {
            auto lineEnd = response.find("\r\n", cursor);
            while (lineEnd == std::string::npos) {
                if (!co_await readChunkMore(stream, response)) {
                    response.replace(bodyStart, std::string::npos, decodedBody);
                    co_return response;
                }
                lineEnd = response.find("\r\n", cursor);
            }
            auto sizeLine = std::string_view(response).substr(cursor, lineEnd - cursor);
            if (const auto semi = sizeLine.find(';'); semi != std::string_view::npos) {
                sizeLine = sizeLine.substr(0, semi);
            }
            sizeLine = trimHttpWhitespace(sizeLine);
            std::size_t chunkSize = 0;
            const auto [ptr, ec] =
                std::from_chars(sizeLine.data(), sizeLine.data() + sizeLine.size(), chunkSize, 16);
            if (sizeLine.empty() || ec != std::errc{} || ptr != sizeLine.data() + sizeLine.size()) {
                throw std::runtime_error("Webhook returned invalid chunked encoding");
            }
            cursor = lineEnd + 2;
            if (chunkSize == 0) {
                while (response.find("\r\n", cursor) == std::string::npos) {
                    if (!co_await readChunkMore(stream, response)) {
                        break;
                    }
                }
                response.replace(bodyStart, std::string::npos, decodedBody);
                co_return response;
            }
            if (chunkSize > kMaxResponseBytes || cursor > kMaxResponseBytes ||
                chunkSize > kMaxResponseBytes - cursor || kMaxResponseBytes - cursor - chunkSize < 2) {
                while (response.size() < kMaxResponseBytes) {
                    if (!co_await readChunkMore(stream, response)) {
                        break;
                    }
                }
                const auto available = response.size() > cursor ? (std::min)(chunkSize, response.size() - cursor) : 0;
                if (decodedBody.size() < maxDecoded) {
                    decodedBody.append(response, cursor, (std::min)(available, maxDecoded - decodedBody.size()));
                }
                response.replace(bodyStart, std::string::npos, decodedBody);
                co_return response;
            }
            const std::size_t chunkEnd = cursor + chunkSize + 2;
            while (response.size() < chunkEnd) {
                if (!co_await readChunkMore(stream, response)) {
                    const auto available = response.size() > cursor ? (std::min)(chunkSize, response.size() - cursor) : 0;
                    if (decodedBody.size() < maxDecoded) {
                        decodedBody.append(response, cursor, (std::min)(available, maxDecoded - decodedBody.size()));
                    }
                    response.replace(bodyStart, std::string::npos, decodedBody);
                    co_return response;
                }
            }
            if (decodedBody.size() < maxDecoded) {
                decodedBody.append(response, cursor, (std::min)(chunkSize, maxDecoded - decodedBody.size()));
            }
            cursor = chunkEnd;
        }
    }
    if (const auto contentLengthHeader = findHeaderValue(headersView, "Content-Length")) {
        if (const auto contentLength = ruvia::parse_integer<std::size_t>(*contentLengthHeader)) {
            const std::size_t remainingBudget = kMaxResponseBytes > bodyStart ? kMaxResponseBytes - bodyStart : 0;
            const std::size_t targetSize = bodyStart + (std::min)(remainingBudget, *contentLength);
            while (response.size() < targetSize) {
                if (!co_await readChunkMore(stream, response)) {
                    break;
                }
            }
            if (response.size() > targetSize) {
                response.resize(targetSize);
            }
            co_return response;
        }
    }
    while (response.size() < kMaxResponseBytes) {
        if (!co_await readChunkMore(stream, response)) {
            break;
        }
    }
    co_return response;
}
} // namespace

ruvia::task<DeliveryResponse> WebhookClient::post(const delivery::Target& target, const delivery::Delivery& delivery, ruvia::stop_token stop) {
    DeliveryResponse response;
    try {
        auto headers = parseHeaders(target.headers);
        headers.emplace_back("X-IOT-Event", delivery.eventType);
        headers.emplace_back("X-IOT-Timestamp", service::common::utcTimestampNow());
        headers.emplace_back("X-IOT-Delivery", delivery.id);
        if (!target.secret.empty()) {
            headers.emplace_back("X-IOT-Signature", "sha256=" + service::utils::hmacSha256Hex(target.secret, delivery.body));
        }
        const auto parsedUrl = parseWebhookUrl(target.url);
        const auto requestWire = request(parsedUrl, delivery.body, headers);
        const auto timeout = std::chrono::seconds(target.timeout);
        if (parsedUrl.tls) {
            response = co_await exchangeTls(parsedUrl, requestWire, timeout, target.skipTlsVerify, stop);
        } else {
            response = co_await exchangePlain(parsedUrl, requestWire, timeout, stop);
        }
        if (response.status < 200 || response.status >= 300) {
            response.error = "HTTP " + std::to_string(response.status) + " " + service::utils::sanitize(response.body, 500);
        }
    } catch (const std::exception& error) {
        response.error = error.what();
    }
    co_return response;
}

asio::ssl::verify_mode WebhookClient::tlsVerifyMode(bool skipTlsVerify) noexcept {
    return skipTlsVerify ? asio::ssl::verify_none : asio::ssl::verify_peer;
}

std::string WebhookClient::hostHeader(const WebhookUrl& url) {
    const bool defaultPort = (url.tls && url.port == "443") || (!url.tls && url.port == "80");
    const auto host = url.host.find(':') == std::string::npos ? url.host : '[' + url.host + ']';
    return host + (defaultPort ? "" : ":" + url.port);
}

ruvia::task<DeliveryResponse>
WebhookClient::exchangePlain(const WebhookUrl& url, const std::string& request, std::chrono::seconds timeout, const ruvia::stop_token& stop) {
    asio::ip::tcp::socket socket(transport_.executor);
    asio::ip::tcp::resolver resolver(transport_.executor);
    auto cancel = [&resolver, &socket]() noexcept {
        resolver.cancel();
        std::error_code ignored;
        socket.close(ignored);
    };
    OperationGuard guard(transport_.worker, timeout, stop, cancel);
    if (guard.cancelled) {
        throw std::runtime_error("Webhook request was cancelled");
    }
    const auto resolved = co_await ruvia::async_asio<asio::ip::tcp::resolver::results_type>([&](auto&& handler) {
        resolver.async_resolve(url.host, url.port, std::forward<decltype(handler)>(handler));
    });
    checkCompletion(resolved.code(), guard.timedOut, guard.cancelled, "Webhook request");
    const auto connected = co_await ruvia::async_asio<asio::ip::tcp::endpoint>([&](auto&& handler) {
        asio::async_connect(socket, resolved.value(), std::forward<decltype(handler)>(handler));
    });
    checkCompletion(connected.code(), guard.timedOut, guard.cancelled, "Webhook request");
    const auto written = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
        asio::async_write(socket, asio::buffer(request), std::forward<decltype(handler)>(handler));
    });
    checkCompletion(written.code(), guard.timedOut, guard.cancelled, "Webhook request");
    auto response = co_await readResponse(socket);
    if (guard.cancelled) {
        throw std::runtime_error("Webhook request was cancelled");
    }
    if (guard.timedOut) {
        throw std::runtime_error("Webhook request timed out");
    }
    std::error_code ignored;
    socket.close(ignored);
    co_return parseResponse(std::move(response));
}

ruvia::task<DeliveryResponse>
WebhookClient::exchangeTls(const WebhookUrl& url, const std::string& request, std::chrono::seconds timeout, bool skipTlsVerify, const ruvia::stop_token& stop) {
    using Stream = asio::ssl::stream<asio::ip::tcp::socket>;
    Stream stream(transport_.executor, transport_.tls);
    asio::ip::tcp::resolver resolver(transport_.executor);
    if (SSL_set_tlsext_host_name(stream.native_handle(), url.host.c_str()) != 1) {
        throw std::runtime_error("Webhook TLS SNI setup failed");
    }
    stream.set_verify_mode(tlsVerifyMode(skipTlsVerify));
    if (!skipTlsVerify) {
        stream.set_verify_callback(asio::ssl::host_name_verification(url.host));
    }
    auto cancel = [&resolver, &stream]() noexcept {
        resolver.cancel();
        std::error_code ignored;
        stream.next_layer().close(ignored);
    };
    OperationGuard guard(transport_.worker, timeout, stop, cancel);
    if (guard.cancelled) {
        throw std::runtime_error("Webhook request was cancelled");
    }
    const auto resolved = co_await ruvia::async_asio<asio::ip::tcp::resolver::results_type>([&](auto&& handler) {
        resolver.async_resolve(url.host, url.port, std::forward<decltype(handler)>(handler));
    });
    checkCompletion(resolved.code(), guard.timedOut, guard.cancelled, "Webhook request");
    const auto connected = co_await ruvia::async_asio<asio::ip::tcp::endpoint>([&](auto&& handler) {
        asio::async_connect(stream.next_layer(), resolved.value(), std::forward<decltype(handler)>(handler));
    });
    checkCompletion(connected.code(), guard.timedOut, guard.cancelled, "Webhook request");
    const auto handshaked = co_await ruvia::async_asio<void>([&](auto&& handler) {
        stream.async_handshake(asio::ssl::stream_base::client, std::forward<decltype(handler)>(handler));
    });
    checkCompletion(handshaked.code(), guard.timedOut, guard.cancelled, "Webhook request");
    const auto written = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
        asio::async_write(stream, asio::buffer(request), std::forward<decltype(handler)>(handler));
    });
    checkCompletion(written.code(), guard.timedOut, guard.cancelled, "Webhook request");
    auto response = co_await readResponse(stream);
    if (guard.cancelled) {
        throw std::runtime_error("Webhook request was cancelled");
    }
    if (guard.timedOut) {
        throw std::runtime_error("Webhook request timed out");
    }
    std::error_code ignored;
    stream.next_layer().close(ignored);
    co_return parseResponse(std::move(response));
}

std::string WebhookClient::request(const WebhookUrl& url, std::string_view body, const std::vector<std::pair<std::string, std::string>>& headers) {
    std::string result = "POST " + url.target + " HTTP/1.1\r\nHost: " + hostHeader(url) +
        "\r\nUser-Agent: iot-engine-webhook/1.0\r\n";
    for (const auto& [name, value] : headers) {
        validateWebhookHeader(name, value, false);
        result += name + ": " + value + "\r\n";
    }
    result +=
        "Content-Type: application/json\r\nContent-Length: " + std::to_string(body.size()) +
        "\r\nConnection: close\r\n\r\n";
    result.append(body);
    return result;
}

DeliveryResponse WebhookClient::parseResponse(std::string response) {
    std::size_t offset = 0;
    for (int informational = 0; informational < 8; ++informational) {
        const auto body = response.find("\r\n\r\n", offset);
        if (body == std::string::npos) {
            throw std::runtime_error("Webhook returned incomplete HTTP headers");
        }
        const auto lineEnd = response.find("\r\n", offset);
        if (lineEnd == std::string::npos || lineEnd > body) {
            throw std::runtime_error("Webhook returned an invalid HTTP response");
        }
        const auto line = std::string_view(response).substr(offset, lineEnd - offset);
        const auto firstSpace = line.find(' ');
        const auto version = line.substr(0, firstSpace);
        if ((version != "HTTP/1.0" && version != "HTTP/1.1") ||
            firstSpace == std::string_view::npos || firstSpace + 4 > line.size() ||
            (line.size() > firstSpace + 4 && line[firstSpace + 4] != ' ')) {
            throw std::runtime_error("Webhook returned an invalid HTTP status");
        }
        const auto statusText = line.substr(firstSpace + 1, 3);
        if (!std::ranges::all_of(statusText, [](unsigned char character) {
                return std::isdigit(character) != 0;
            })) {
            throw std::runtime_error("Webhook returned an invalid HTTP status");
        }
        const auto status = service::utils::parseInt64(
            std::optional<std::string_view>(statusText)
        );
        if (!status || *status < 100 || *status > 599) {
            throw std::runtime_error("Webhook returned an invalid HTTP status");
        }
        if (*status >= 100 && *status < 200 && *status != 101) {
            offset = body + 4;
            continue;
        }
        DeliveryResponse result;
        result.status = *status;
        result.body = response.substr(body + 4, 8192);
        return result;
    }
    throw std::runtime_error("Webhook returned too many informational responses");
}

} // namespace service::access
