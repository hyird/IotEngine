#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/access/access.message.h"
#include "service/common/access/webhook.headers.h"
#include "service/common/configuration/configuration.message.h"
#include "service/common/types/timestamp.h"
#include "service/features/open_access/delivery_payload.h"
#include "service/features/open_access/delivery_store.h"
#include "service/features/open_access/device_event_queue.h"
#include "service/features/open_access/webhook.transport.h"
#include "service/infra/security/password.h"
#include "service/modules/open_access/key/key.service.h"
#include "service/modules/open_access/open_access.types.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/crypto.h"

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void testOrderedDispatch() {
    using service::message::StreamMessage;
    std::vector<StreamMessage> messages{
        { "1-0", { { "device_id", "a" }, { "event_type", "device.alert.triggered" } } },
        { "2-0", { { "device_id", "b" }, { "event_type", "device.alert.triggered" } } },
        { "3-0", { { "device_id", "a" }, { "event_type", "device.data.reported" } } },
        { "4-0", { { "device_id", "b" }, { "event_type", "device.command.updated" } } }
    };
    service::access::delivery::DeviceEventQueue queue;
    for (auto& message : messages) {
        queue.push(message);
    }
    require(queue.devices(true) == std::vector<std::string_view>{ "a" }, "realtime event behind another event was not preloaded");
    const auto first = queue.heads();
    require(first.size() == 2, "same-device deliveries were started concurrently");
    for (const auto* head : first) {
        require(head->id == "1-0" || head->id == "2-0", "a later event overtook its predecessor");
        // Device a failed before its result was committed. Device b has a durable retry.
        queue.finish(*head, head->id == "2-0");
    }
    const auto next = queue.heads();
    require(next.size() == 1 && next.front()->id == "4-0", "a blocked lane advanced or stopped an independent device");
    queue.finish(*next.front(), true);
    require(queue.heads().empty(), "a blocked event was released before stream recovery");
}

void testWebhookEnvelope() {
    namespace delivery = service::access::delivery;
    delivery::Delivery event;
    event.id = "delivery-1";
    event.deviceId = "device-1";
    event.deviceCode = "dev";
    event.occurredAt = "1970-01-01T00:00:00Z";
    delivery::DeviceCatalog catalog;
    catalog.name = "a\n\"b";
    delivery::RealtimeBatch realtime;
    realtime.emplace(event.deviceId, ruvia::json_value::parse(R"({"device":{"id":"device-1"},"points":[]})").value());
    event.eventType = "device.data.reported";
    require(delivery::webhookEnvelope(event, catalog, "", realtime) == R"({"event":"device.data.reported","time":"1970-01-01T00:00:00Z","deliveryId":"delivery-1","data":{"device":{"id":"device-1"},"points":[]}})", "Webhook envelope contract changed");

    const auto data = [&](std::string_view raw) {
        const auto envelope = ruvia::json_value::parse(delivery::webhookEnvelope(event, catalog, raw, realtime)).value();
        return envelope.get<ruvia::json_value>("data").take_value().value().take_string();
    };
    event.eventType = "device.alert.triggered";
    require(data(R"({"dev\u0069ce":{"id":"spoofed"},"status":"online","details":{ "value":1.20e+3, "text":"\u0061" }})") == R"({"device":{"id":"device-1","code":"dev","name":"a\n\"b"},"status":"online","details":{ "value":1.20e+3, "text":"\u0061" }})", "webhook lost trusted device identity or raw field values");
    require(data(R"({"status":true,"statu\u0073":false})") == R"({"device":{"id":"device-1","code":"dev","name":"a\n\"b"}})", "duplicate event fields must not resolve to one occurrence");
    event.eventType = "device.image.reported";
    require(data(R"({"values":{"camera":{"type":"JPEG","name":"Camera","value":"data:image/jpeg;base64,AQ=="}}})") == R"({"device":{"id":"device-1","code":"dev","name":"a\n\"b"},"image":{"id":"camera","name":"Camera","data":"data:image/jpeg;base64,AQ==","time":"1970-01-01T00:00:00Z"}})", "webhook image payload contract changed");
    require(data("invalid") == R"({"device":{"id":"device-1","code":"dev","name":"a\n\"b"}})", "malformed image event fallback changed");
    require(data(R"({"values":{"not-an-image":{"value":5},"camera":{"value":"data:image/png;base64,AQ=="}}})") == R"({"device":{"id":"device-1","code":"dev","name":"a\n\"b"},"image":{"id":"camera","name":"image","data":"data:image/png;base64,AQ==","time":"1970-01-01T00:00:00Z"}})", "image detection lost the first data URL or exposed a different point");
    require(data(R"({"values":{"missing":{"type":"JPEG"},"cleared":{"type":"JPEG","value":null}}})") == R"({"device":{"id":"device-1","code":"dev","name":"a\n\"b"},"image":{"id":"cleared","name":"image","data":null,"time":"1970-01-01T00:00:00Z"}})", "image event confused a missing field with an explicit null");
    event.eventType = "device.command.updated";
    require(data(R"({"commandId":"c","status":"done","actualValues":[ null,1.0 ]})") == R"({"device":{"id":"device-1","code":"dev","name":"a\n\"b"},"command":{"id":"c","status":"done","reason":null,"elements":[],"actual_values":[ null,1.0 ]}})", "command event lost nulls, fallback arrays, or actual_values");
    require(data(R"({"commandId":"c","elements":[{"elementId":"switch","value":"001"}],"actualValues":null})") == R"({"device":{"id":"device-1","code":"dev","name":"a\n\"b"},"command":{"id":"c","status":null,"reason":null,"elements":[{"elementId":"switch","value":"001"}],"actual_values":null}})", "command payload changed element spelling or replaced explicit null with a default");
}

int main() {
    try {
        // PBKDF2-HMAC-SHA256("password", "salt", 1, 32); legacy rows may use mixed-case hex.
        constexpr std::string_view legacy = "pbkdf2_sha256$1$73616C74$120FB6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b";
        require(service::infra::comparePassword("password", legacy), "legacy PBKDF2 digest was rejected");
        require(!service::infra::comparePassword("wrong", legacy), "incorrect password was accepted");
        require(!service::infra::comparePassword("password", "pbkdf2_sha256$1$7Z$12"), "malformed legacy salt was accepted");
        testOrderedDispatch();
        using service::access::delivery::retryDelay;
        require(retryDelay(1) == std::chrono::seconds(1) && retryDelay(2) == std::chrono::seconds(2) && retryDelay(11) == std::chrono::seconds(1024) && retryDelay(12) == std::chrono::minutes(30) && retryDelay(2147483647) == std::chrono::minutes(30), "delivery backoff did not double and saturate at 30 minutes");
        testWebhookEnvelope();
        require(service::utils::sha256Hex("abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", "SHA-256 contract changed");
        require(service::utils::hmacSha256Hex("key", "The quick brown fox jumps over the lazy dog") == "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8", "HMAC-SHA256 contract changed");
        require(service::common::utcTimestampFromMilliseconds(0) == "1970-01-01T00:00:00Z", "UTC timestamp contract changed");
        require(service::common::utcTimestampFromMilliseconds(999) == "1970-01-01T00:00:00Z", "UTC timestamp must use seconds precision");
        require(service::common::utcTimestampFromMilliseconds(-1) == "1969-12-31T23:59:59Z", "UTC timestamp must floor negative milliseconds");
        require(service::common::utcTimestamp(std::chrono::system_clock::time_point{} - std::chrono::system_clock::duration{ 1 }) == "1969-12-31T23:59:59Z", "UTC timestamp must floor a tick before the epoch");
        require(service::common::utcTimestampFromMilliseconds(-62167219200000LL) == "0000-01-01T00:00:00Z", "first RFC 3339 millisecond must not wrap");
        require(service::common::utcTimestampFromMilliseconds(253402300799999LL) == "9999-12-31T23:59:59Z", "last RFC 3339 millisecond must not wrap");
        require(service::common::utcTimestampFromMilliseconds(std::numeric_limits<std::int64_t>::min()).empty(), "minimum int64 milliseconds must not wrap");
        require(service::common::utcTimestampFromMilliseconds(std::numeric_limits<std::int64_t>::max()).empty(), "maximum int64 milliseconds must not wrap");
        require(service::auth::AuthTokenService::duration("15m", std::chrono::seconds(1)) == std::chrono::minutes(15), "JWT duration suffix parsing changed");
        require(service::auth::AuthTokenService::duration("", std::chrono::hours(1)) == std::chrono::hours(1), "empty JWT duration must use fallback");
        bool invalidDurationRejected = false;
        try {
            (void)service::auth::AuthTokenService::duration("1x", std::chrono::hours(1));
        } catch (const std::invalid_argument&) {
            invalidDurationRejected = true;
        }
        require(invalidDurationRejected, "JWT duration accepted trailing non-duration bytes");
        const auto now = service::common::utcTimestampNow();
        require(now.size() == 20 && now[4] == '-' && now[7] == '-' && now[10] == 'T' && now[13] == ':' && now[16] == ':' && now[19] == 'Z', "current timestamp must use the RFC 3339 wire format");
        const auto key = service::open_access::AccessKeyService::issue().key;
        require(key.starts_with("ak_") && key.size() == 51, "AccessKey format contract changed");
        require(service::open_access::supportedScope("device:command") && !service::open_access::supportedScope("device:admin"), "scope allowlist contract changed");
        require(service::message::supportedEvent("device.data.reported") && !service::message::supportedEvent("device.deleted"), "event allowlist contract changed");
        const auto dataPublication = service::message::access::stream::eventPublicationKey(
            "019fd9f6-4be5-7272-a194-9e571bce848d",
            "device.data.reported"
        );
        require(dataPublication == "iot:open-access:event:published:device.data.reported:"
                                   "019fd9f6-4be5-7272-a194-9e571bce848d",
                "open-access publication idempotency key changed");
        require(dataPublication != service::message::access::stream::eventPublicationKey("019fd9f6-4be5-7272-a194-9e571bce848d", "device.command.updated"), "different event types incorrectly share an idempotency key");
        require(service::message::access::stream::event() == "iot:channel:open-access:event" && service::message::access::stream::deliveryResult() == "iot:channel:open-access:delivery-result" && service::message::access::stream::sessionChanges() == "iot:channel:open-access:session-change", "shared access streams changed");
        require(service::message::access::stream::catalogChanges(0) != service::message::access::stream::catalogChanges(1), "webhook workers share a catalog refresh Stream");
        require(service::message::access::stream::catalogChanges(0) != service::message::access::stream::sessionChanges(), "local catalog refresh and shared session work must use distinct streams");
        require(service::message::configuration::runtimeChangesStream() != service::message::access::stream::catalogChanges(0), "independent config consumers must not XDEL from a shared Stream");
        const auto encodedSession = service::message::access::session::encode(
            "019fd9f6-4be5-7272-a194-9e571bce848d",
            "production key",
            "enabled",
            "4102444800000",
            R"(["device:realtime","device:history"])",
            R"(["019fd9f6-4be5-7272-a194-9e571bce848e"])"
        );
        const auto decodedSession = service::message::access::session::decode(encodedSession);
        require(decodedSession.id == "019fd9f6-4be5-7272-a194-9e571bce848d" && decodedSession.name == "production key" && decodedSession.status == "enabled" && decodedSession.expiresAtMs == 4102444800000LL && decodedSession.scopes.contains("device:realtime") && decodedSession.scopes.contains("device:history") && decodedSession.deviceIds.contains("019fd9f6-4be5-7272-a194-9e571bce848e"), "projected AccessKey session round-trip changed");
        require(!service::message::access::session::expired(decodedSession, 4102444799999LL) && service::message::access::session::expired(decodedSession, 4102444800000LL), "projected AccessKey expiration boundary changed");
        bool invalidSessionExpirationRejected = false;
        try {
            (void)service::message::access::session::decode(service::message::access::session::encode("019fd9f6-4be5-7272-a194-9e571bce848d", "production key", "enabled", "4102444800000x", R"(["device:realtime"])", R"([])"));
        } catch (const std::runtime_error&) {
            invalidSessionExpirationRejected = true;
        }
        require(invalidSessionExpirationRejected, "projected AccessKey session accepted a non-decimal expiration");
        const auto queryOnlyUrl = service::access::parseWebhookUrl(
            "https://example.test?token=delivery"
        );
        require(queryOnlyUrl.target == "/?token=delivery", "query-only webhook URL produced an invalid HTTP request target");
        service::access::delivery::Target webhook;
        webhook.url = "https://[2001:db8::1]:8443/callback";
        webhook.headers = R"({"X-Trace":"delivery"})";
        webhook.secret = "signing-key";
        service::access::delivery::Delivery event;
        event.id = "delivery-1";
        event.eventType = "device.data.reported";
        event.body = R"({"value":42})";
        const service::access::WebhookExchange request(webhook, event);
        const auto head = request.requestHead();
        require(head.starts_with("POST /callback HTTP/1.1\r\nHost: [2001:db8::1]:8443\r\n"), "IPv6 webhook request produced an invalid Host header");
        require(head.find("\r\nContent-Length: 12\r\n") != std::string_view::npos && head.find("\r\nConnection: close\r\n") != std::string_view::npos && head.find("\r\nX-Trace: delivery\r\n") != std::string_view::npos && head.find("\r\nX-IOT-Signature: sha256=" + service::utils::hmacSha256Hex(webhook.secret, event.body) + "\r\n") != std::string_view::npos, "webhook POST framing or signature changed");
        for (const auto headers : { R"({"X-Trace":"safe\r\nX-Injected: yes"})", R"({"Content-Length":"0"})", R"({"x-iot-signature":"spoofed"})", R"({"X-Trace":"1","x-trace":"2"})" }) {
            webhook.headers = headers;
            bool rejected = false;
            try {
                (void)service::access::WebhookExchange(webhook, event);
            } catch (const std::invalid_argument&) {
                rejected = true;
            }
            require(rejected, "unsafe stored webhook header reached the HTTP wire request");
        }
        require(service::common::managedWebhookHeader("Transfer-Encoding", true) && service::common::managedWebhookHeader("X-IOT-Signature", true), "custom webhook headers could override transport or signature metadata");
        require(service::access::WebhookClient::tlsVerifyMode(false) == asio::ssl::verify_peer && service::access::WebhookClient::tlsVerifyMode(true) == asio::ssl::verify_none, "webhook TLS verification opt-out policy changed");
        bool unsafeUrlRejected = false;
        try {
            (void)service::access::parseWebhookUrl("https://example.test/callback\r\nX-Injected: yes");
        } catch (const std::invalid_argument&) {
            unsafeUrlRejected = true;
        }
        require(unsafeUrlRejected, "stored webhook URL reached the HTTP request line with CRLF");
        webhook.headers = "{}";
        const auto parseResponse = [&](std::string_view wire, std::size_t fragment = 8192) {
            service::access::WebhookExchange exchange(webhook, event);
            for (;;) {
                const auto destination = exchange.prepareRead();
                const auto size = wire.copy(destination.data(), std::min(fragment, destination.size()));
                wire.remove_prefix(size);
                if (auto result = exchange.commitRead(size, size == 0)) {
                    return std::move(*result);
                }
                require(size != 0, "webhook requested more input after EOF");
            }
        };
        for (const auto response : { "NOT-HTTP 200 OK\r\n\r\n",
                                     "HTTP/1.1 2000 Invalid\r\n\r\n",
                                     "HTTP/1.1 200 OK\r\n",
                                     "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok",
                                     "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 2\r\n\r\nok",
                                     "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nokXX0\r\n\r\n" }) {
            bool rejected = false;
            try {
                (void)parseResponse(response);
            } catch (const std::runtime_error&) {
                rejected = true;
            }
            require(rejected, "malformed webhook response was accepted as HTTP success");
        }
        const auto informational = parseResponse(
            "HTTP/1.1 103 Early Hints\r\nLink: </schema>; rel=preload\r\n\r\n"
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
        );
        require(informational.status == 200 && informational.body == "ok", "webhook client treated an informational response as the final result");
        const auto chunked = parseResponse(
            "HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 503 Unavailable\r\nTransfer-Encoding: chunked\r\n\r\n"
            "2;x=y\r\nno\r\n3\r\nway\r\n0\r\nX-Trace: received\r\n\r\n",
            1
        );
        require(chunked.status == 503 && chunked.body == "noway", "fragmented webhook chunks or trailers leaked into the response");
        const auto compressed = parseResponse(
            std::string("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 25\r\n\r\n") +
                std::string("\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xcb\x48\xcd\xc9\xc9\x07\x00\x86\xa6\x10\x36\x05\x00\x00\x00", 25),
            3
        );
        require(compressed.body == "hello", "webhook content coding was not decoded");
        std::string hints;
        for (int i = 0; i < 7; ++i) {
            hints += "HTTP/1.1 103 Early Hints\r\n\r\n";
        }
        require(parseResponse(hints + "HTTP/1.1 204 No Content\r\n\r\n").status == 204, "valid interim webhook responses rejected");
        bool tooMany = false;
        try {
            (void)parseResponse(hints + "HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 200 OK\r\n\r\n");
        } catch (const std::runtime_error&) {
            tooMany = true;
        }
        require(tooMany, "excessive informational responses bypassed the webhook limit");
        const auto large = parseResponse("HTTP/1.1 200 OK\r\nContent-Length: 100000\r\n\r\n" + std::string(65536, 'x'));
        require(large.body == std::string(8192, 'x'), "webhook response did not stop at its wire or preview limit");
        std::cout << "open access tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "open access test failed: " << error.what() << '\n';
        return 1;
    }
}
