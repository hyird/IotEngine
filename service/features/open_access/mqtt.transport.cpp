#include "service/features/open_access/mqtt.transport.h"

#include <array>
#include <asio.hpp>
#include <asio/ssl.hpp>
#include <chrono>
#include <exception>
#include <openssl/ssl.h>
#include <stdexcept>
#include <system_error>
#include <utility>

#include <ruvia/asio_bridge.h>

#include "service/features/open_access/outbound.transport.h"
#include "service/utils/crypto.h"
#include "service/utils/mqtt.h"

namespace service::access {

namespace {
template <typename Stream>
ruvia::task<void> connectMqtt(OutboundTransport& transport, Stream& stream, const service::utils::mqtt::BrokerAddress& address, const std::string& connectPacket, const std::string& publishPacket, std::chrono::seconds timeout, const ruvia::stop_token& stop) {
    asio::ip::tcp::resolver resolver(transport.executor);
    auto cancel = [&resolver, &stream]() noexcept {
        resolver.cancel();
        std::error_code ignored;
        stream.lowest_layer().close(ignored);
    };
    OperationGuard guard(transport.worker, timeout, stop, cancel);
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
} // namespace

std::string MqttPublisher::topic(std::string_view deviceId) {
    return "iot/" + std::string(deviceId);
}

ruvia::task<DeliveryResponse> MqttPublisher::publish(const delivery::Target& target, const delivery::Delivery& delivery, ruvia::stop_token stop) {
    DeliveryResponse response;
    try {
        const auto address = service::utils::mqtt::parseBroker(target.url);
        const auto clientId = "iot-" + service::utils::sha256Hex(target.id + delivery.id).substr(0, 19);
        const auto& credentials = target.mqtt.value();
        const auto connectPacket = service::utils::mqtt::connect(clientId, credentials.username, credentials.password);
        const auto publishPacket = service::utils::mqtt::publish(topic(delivery.deviceId), delivery.body);
        const auto timeout = std::chrono::seconds(target.timeout);
        if (address.tls) {
            using Stream = asio::ssl::stream<asio::ip::tcp::socket>;
            Stream stream(transport_.executor, transport_.tls);
            stream.set_verify_mode(asio::ssl::verify_peer);
            stream.set_verify_callback(asio::ssl::host_name_verification(address.host));
            if (SSL_set_tlsext_host_name(stream.native_handle(), address.host.c_str()) != 1) {
                throw std::runtime_error("MQTT TLS SNI setup failed");
            }
            co_await connectMqtt(transport_, stream, address, connectPacket, publishPacket, timeout, stop);
        } else {
            asio::ip::tcp::socket stream(transport_.executor);
            co_await connectMqtt(transport_, stream, address, connectPacket, publishPacket, timeout, stop);
        }
    } catch (const std::exception& error) {
        response.error = error.what();
    }
    co_return response;
}

} // namespace service::access
