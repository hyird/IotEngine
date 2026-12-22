#include "service/features/access/access.transport.h"

#include <algorithm>

namespace service::access {

bool webhookHeaderNameEquals(std::string_view left, std::string_view right) {
    return left.size() == right.size() &&
        std::equal(left.begin(), left.end(), right.begin(), [](char a, char b) {
               return std::tolower(static_cast<unsigned char>(a)) ==
                   std::tolower(static_cast<unsigned char>(b));
           });
}

bool validWebhookHeaderSyntax(std::string_view name, std::string_view value) {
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

void validateWebhookHeader(std::string_view name, std::string_view value, bool customHeader) {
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

ruvia::task<DeliveryResponse> DeliveryClient::post(
    WebhookUrl url,
    std::string request,
    std::chrono::seconds timeout,
    bool skipTlsVerify,
    ruvia::stop_token stop
) {
    DeliveryResponse response;
    try {
        if (url.tls) {
            response = co_await exchangeTls(url, request, timeout, skipTlsVerify, stop);
        } else {
            response = co_await exchangePlain(url, request, timeout, stop);
        }
    } catch (const std::exception& exception) {
        response.error = exception.what();
    } catch (...) {
        response.error = "unknown outbound HTTP error";
    }
    co_return response;
}

std::string_view DeliveryClient::trimHttpWhitespace(std::string_view value) {
    while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) {
        value.remove_prefix(1);
    }
    while (!value.empty() && (value.back() == ' ' || value.back() == '\t')) {
        value.remove_suffix(1);
    }
    return value;
}

bool DeliveryClient::containsAsciiInsensitive(std::string_view haystack, std::string_view needle) {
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

std::optional<std::string_view> DeliveryClient::findHeaderValue(std::string_view headersBlock, std::string_view name) {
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

asio::ssl::verify_mode DeliveryClient::tlsVerifyMode(bool skipTlsVerify) noexcept {
    return skipTlsVerify ? asio::ssl::verify_none : asio::ssl::verify_peer;
}

std::string DeliveryClient::hostHeader(const WebhookUrl& url) {
    const bool defaultPort = (url.tls && url.port == "443") || (!url.tls && url.port == "80");
    const auto host = url.host.find(':') == std::string::npos ? url.host : '[' + url.host + ']';
    return host + (defaultPort ? "" : ":" + url.port);
}

void DeliveryClient::checkCompletion(const std::error_code& error, bool timedOut, bool cancelled, const char* context) {
    if (!error) {
        return;
    }
    if (cancelled) {
        throw std::runtime_error(std::string(context) + " was cancelled");
    }
    if (timedOut) {
        throw std::runtime_error(std::string(context) + " timed out");
    }
    throw std::system_error(error);
}

ruvia::task<DeliveryResponse>
DeliveryClient::exchangePlain(const WebhookUrl& url, const std::string& request, std::chrono::seconds timeout, const ruvia::stop_token& stop) {
    asio::ip::tcp::socket socket(executor_);
    asio::ip::tcp::resolver resolver(executor_);
    auto cancel = [&resolver, &socket]() noexcept {
        resolver.cancel();
        std::error_code ignored;
        socket.close(ignored);
    };
    OperationGuard guard(worker_, timeout, stop, cancel);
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
DeliveryClient::exchangeTls(const WebhookUrl& url, const std::string& request, std::chrono::seconds timeout, bool skipTlsVerify, const ruvia::stop_token& stop) {
    using Stream = asio::ssl::stream<asio::ip::tcp::socket>;
    Stream stream(executor_, tls_);
    asio::ip::tcp::resolver resolver(executor_);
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
    OperationGuard guard(worker_, timeout, stop, cancel);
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

std::string DeliveryClient::request(const WebhookUrl& url, std::string_view body, const std::vector<std::pair<std::string, std::string>>& headers) {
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

ruvia::task<DeliveryResponse> DeliveryClient::publishMqtt(
    service::utils::mqtt::BrokerAddress address,
    std::string clientId,
    std::string username,
    std::string password,
    std::string topic,
    std::string payload,
    std::chrono::seconds timeout,
    ruvia::stop_token stop
) {
    DeliveryResponse response;
    try {
        const auto connectPacket = service::utils::mqtt::connect(clientId, username, password);
        const auto publishPacket = service::utils::mqtt::publish(topic, payload);
        if (address.tls) {
            using Stream = asio::ssl::stream<asio::ip::tcp::socket>;
            Stream stream(executor_, tls_);
            stream.set_verify_mode(asio::ssl::verify_peer);
            stream.set_verify_callback(asio::ssl::host_name_verification(address.host));
            if (SSL_set_tlsext_host_name(stream.native_handle(), address.host.c_str()) != 1) {
                throw std::runtime_error("MQTT TLS SNI setup failed");
            }
            co_await connectMqtt(stream, address, connectPacket, publishPacket, timeout, stop);
        } else {
            asio::ip::tcp::socket stream(executor_);
            co_await connectMqtt(stream, address, connectPacket, publishPacket, timeout, stop);
        }
    } catch (const std::exception& exception) {
        response.error = exception.what();
    } catch (...) {
        response.error = "unknown MQTT publish failure";
    }
    co_return response;
}

DeliveryResponse DeliveryClient::parseResponse(std::string response) {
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

DeliveryClient::DeliveryClient(const ruvia::worker_ref& worker)
    : worker_(worker), executor_(ruvia::asio_executor(worker)), tls_(asio::ssl::context::tls_client) {
    tls_.set_default_verify_paths();
    tls_.set_verify_mode(asio::ssl::verify_peer);
}

} // namespace service::access
