#include "service/features/open_access/mqtt.transport.h"

#include <array>
#include <asio.hpp>
#include <asio/ssl.hpp>
#include <chrono>
#include <exception>
#include <system_error>
#include <utility>

#include <ruvia/asio_bridge.h>

#include "service/features/open_access/outbound.transport.h"
#include "service/utils/crypto.h"
#include "service/utils/mqtt.h"

namespace service::access {

namespace {
template <typename Stream>
ruvia::task<void> publishMqtt(OutboundConnection& connection, Stream& stream, const std::string& connectPacket, const std::string& publishPacket) {
    const auto connectWritten = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
        asio::async_write(stream, asio::buffer(connectPacket), std::forward<decltype(handler)>(handler));
    });
    connection.check(connectWritten.code());
    std::array<char, 4> acknowledgement{};
    const auto connackRead = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
        asio::async_read(stream, asio::buffer(acknowledgement), std::forward<decltype(handler)>(handler));
    });
    connection.check(connackRead.code());
    service::utils::mqtt::checkConnack({ acknowledgement.data(), acknowledgement.size() });
    const auto publishWritten = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
        asio::async_write(stream, asio::buffer(publishPacket), std::forward<decltype(handler)>(handler));
    });
    connection.check(publishWritten.code());
    const auto pubackRead = co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
        asio::async_read(stream, asio::buffer(acknowledgement), std::forward<decltype(handler)>(handler));
    });
    connection.check(pubackRead.code());
    service::utils::mqtt::checkPuback({ acknowledgement.data(), acknowledgement.size() });
    // PUBACK is the delivery boundary; a failed best-effort DISCONNECT cannot undo it.
    const std::array<char, 2> disconnect{ static_cast<char>(0xe0), 0 };
    (void)co_await ruvia::async_asio<std::size_t>([&](auto&& handler) {
        asio::async_write(stream, asio::buffer(disconnect), std::forward<decltype(handler)>(handler));
    });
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
        OutboundConnection connection(transport_, std::chrono::seconds(target.timeout), stop, "MQTT publish");
        co_await connection.connect(address.host, address.port);
        if (address.tls) {
            OutboundConnection::TlsStream stream(connection.socket, transport_.tls);
            co_await connection.handshake(stream, address.host, asio::ssl::verify_peer);
            co_await publishMqtt(connection, stream, connectPacket, publishPacket);
        } else {
            co_await publishMqtt(connection, connection.socket, connectPacket, publishPacket);
        }
    } catch (const std::system_error& error) {
        response.error = outboundError(error, "MQTT publish");
    } catch (const std::exception& error) {
        response.error = error.what();
    }
    co_return response;
}

} // namespace service::access
