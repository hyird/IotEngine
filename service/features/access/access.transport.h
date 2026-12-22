#pragma once

#include <algorithm>
#include <array>
#include <asio.hpp>
#include <asio/ssl.hpp>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <memory>
#include <openssl/ssl.h>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <ruvia/asio_bridge.h>
#include <ruvia/decimal_text.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>
#include <ruvia/worker_timer.h>

#include "service/features/access/access.types.h"
#include "service/utils/mqtt.h"
#include "service/utils/network.h"
#include "service/utils/number.h"

namespace service::access {

bool webhookHeaderNameEquals(std::string_view left, std::string_view right);

bool validWebhookHeaderSyntax(std::string_view name, std::string_view value);

bool managedWebhookHeader(std::string_view name, bool includeApplicationHeaders);

void validateWebhookHeader(std::string_view name, std::string_view value, bool customHeader);

WebhookUrl parseWebhookUrl(std::string_view value);

class DeliveryClient final {
  public:
    explicit DeliveryClient(const ruvia::worker_ref& worker);

    ~DeliveryClient() = default;

    DeliveryClient(const DeliveryClient&) = delete;
    DeliveryClient& operator=(const DeliveryClient&) = delete;

    [[nodiscard]] ruvia::task<DeliveryResponse> post(
        WebhookUrl url,
        std::string request,
        std::chrono::seconds timeout,
        bool skipTlsVerify,
        ruvia::stop_token stop = {}
    );

  private:
    static std::string_view trimHttpWhitespace(std::string_view value);

    static bool containsAsciiInsensitive(std::string_view haystack, std::string_view needle);

    static std::optional<std::string_view> findHeaderValue(std::string_view headersBlock, std::string_view name);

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

  public:
    static asio::ssl::verify_mode tlsVerifyMode(bool skipTlsVerify) noexcept;

    static DeliveryResponse parseResponse(std::string response);

  private:
    static std::string hostHeader(const WebhookUrl& url);

    template <typename CancelFn>
    struct OperationGuard final {
        ruvia::worker_timer_registration timer;
        ruvia::stop_registration stopReg;
        bool timedOut{ false };
        bool cancelled{ false };

        OperationGuard(const ruvia::worker_ref& worker, std::chrono::seconds timeout, const ruvia::stop_token& stop, CancelFn cancel) {
            if (stop.stop_requested()) {
                cancelled = true;
                cancel();
                return;
            }
            (void)timer.schedule(worker, ruvia::deadline_after(timeout), [this, cancel](ruvia::worker_timer_status status) noexcept {
                if (status == ruvia::worker_timer_status::expired) {
                    timedOut = true;
                    cancel();
                }
            });
            stop.register_callback(stopReg, [this, cancel]() noexcept {
                cancelled = true;
                cancel();
            });
        }

        ~OperationGuard() {
            stopReg.reset();
            timer.cancel();
        }
    };

    static void checkCompletion(const std::error_code& error, bool timedOut, bool cancelled, const char* context);

    ruvia::task<DeliveryResponse>
    exchangePlain(const WebhookUrl& url, const std::string& request, std::chrono::seconds timeout, const ruvia::stop_token& stop);

    ruvia::task<DeliveryResponse>
    exchangeTls(const WebhookUrl& url, const std::string& request, std::chrono::seconds timeout, bool skipTlsVerify, const ruvia::stop_token& stop);

  public:
    static std::string request(const WebhookUrl& url, std::string_view body, const std::vector<std::pair<std::string, std::string>>& headers);

    [[nodiscard]] ruvia::task<DeliveryResponse> publishMqtt(
        service::utils::mqtt::BrokerAddress address,
        std::string clientId,
        std::string username,
        std::string password,
        std::string topic,
        std::string payload,
        std::chrono::seconds timeout,
        ruvia::stop_token stop = {}
    );

  private:
    template <typename Stream>
    ruvia::task<void> connectMqtt(
        Stream& stream,
        const service::utils::mqtt::BrokerAddress& address,
        const std::string& connectPacket,
        const std::string& publishPacket,
        std::chrono::seconds timeout,
        const ruvia::stop_token& stop
    ) {
        asio::ip::tcp::resolver resolver(executor_);
        auto cancel = [&resolver, &stream]() noexcept {
            resolver.cancel();
            std::error_code ignored;
            stream.lowest_layer().close(ignored);
        };
        OperationGuard guard(worker_, timeout, stop, cancel);
        if (guard.cancelled) {
            throw std::runtime_error("MQTT publish was cancelled");
        }
        const auto resolved = co_await ruvia::async_asio<asio::ip::tcp::resolver::results_type>([&](auto&& handler) {
            resolver.async_resolve(address.host, address.port, std::forward<decltype(handler)>(handler));
        });
        checkCompletion(resolved.code(), guard.timedOut, guard.cancelled, "MQTT publish");
        const auto connected = co_await ruvia::async_asio<asio::ip::tcp::endpoint>([&](auto&& handler) {
            asio::async_connect(stream.lowest_layer(), resolved.value(), std::forward<decltype(handler)>(handler));
        });
        checkCompletion(connected.code(), guard.timedOut, guard.cancelled, "MQTT publish");
        if constexpr (requires { stream.async_handshake(asio::ssl::stream_base::client, [](std::error_code) {
                                 }); }) {
            const auto handshaked = co_await ruvia::async_asio<void>([&](auto&& handler) {
                stream.async_handshake(asio::ssl::stream_base::client, std::forward<decltype(handler)>(handler));
            });
            checkCompletion(handshaked.code(), guard.timedOut, guard.cancelled, "MQTT publish");
        }
        const auto connectWritten = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
            asio::async_write(stream, asio::buffer(connectPacket), std::forward<decltype(handler)>(handler));
        });
        checkCompletion(connectWritten.code(), guard.timedOut, guard.cancelled, "MQTT publish");
        std::array<char, 4> acknowledgement{};
        const auto connackRead = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
            asio::async_read(stream, asio::buffer(acknowledgement), std::forward<decltype(handler)>(handler));
        });
        checkCompletion(connackRead.code(), guard.timedOut, guard.cancelled, "MQTT publish");
        service::utils::mqtt::checkConnack({ acknowledgement.data(), acknowledgement.size() });
        const auto publishWritten = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
            asio::async_write(stream, asio::buffer(publishPacket), std::forward<decltype(handler)>(handler));
        });
        checkCompletion(publishWritten.code(), guard.timedOut, guard.cancelled, "MQTT publish");
        const auto pubackRead = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
            asio::async_read(stream, asio::buffer(acknowledgement), std::forward<decltype(handler)>(handler));
        });
        checkCompletion(pubackRead.code(), guard.timedOut, guard.cancelled, "MQTT publish");
        service::utils::mqtt::checkPuback({ acknowledgement.data(), acknowledgement.size() });
        // PUBACK is the delivery boundary; a failed best-effort DISCONNECT cannot undo it.
        const std::array<char, 2> disconnect{ static_cast<char>(0xe0), 0 };
        (void)co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
            asio::async_write(stream, asio::buffer(disconnect), std::forward<decltype(handler)>(handler));
        });
        std::error_code ignored;
        stream.lowest_layer().close(ignored);
    }

  private:
    ruvia::worker_ref worker_;
    asio::io_context::executor_type executor_;
    asio::ssl::context tls_;
};

} // namespace service::access
