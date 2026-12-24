#include <chrono>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/app.h>
#include <ruvia/controller.h>
#include <ruvia/http_client.h>
#include <ruvia/web_worker.h>

#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/debug/debug.service.h"

#include "tests/fixtures/network/port_reservation.fixture.h"

namespace test::debug_event {
namespace debug = service::edge_node::debug;

void require(bool condition, const char* reason) {
    if (!condition) {
        throw std::runtime_error(reason);
    }
}

RUVIA_MODEL(EchoBody, RUVIA_REQUIRED_FIELD(value, ruvia::model_string, RUVIA_MIN_BYTES(2, "short")));

std::string echoRequest(std::string_view id, std::string_view value, std::string_view event = "echo.read") {
    EchoBody body;
    body.set<"value">(value);
    debug::RequestEnvelope envelope;
    envelope.set<"id">(id).set<"event">(event).set<"data">(ruvia::json_value(body));
    return ruvia::to_json(envelope);
}

void requireRejected(std::string_view wire) {
    try {
        (void)debug::Request::parse(wire);
    } catch (const debug::EventError& error) {
        require(error.code == 10002, "malformed envelope did not produce a protocol error");
        return;
    }
    throw std::runtime_error("invalid debug request accepted");
}

class EventProbe final {
  public:
    RUVIA_CONTROLLER_GROUP("/probe")
    RUVIA_ROUTES_BEGIN(EventProbe)
    RUVIA_GET_WS("/events", probe, debug::routeConfig());

    RUVIA_ROUTES_END
    void registerEvents(service::edge_node::debug::EventRegistry<service::edge_node::debug::EventContext>& registry) {
        registry.add("echo.read", this, &service::edge_node::debug::invokeEvent<EventProbe, &EventProbe::echo, EchoBody>);
    }

  private:
    ruvia::task<service::edge_node::debug::EventResult> echo(service::edge_node::debug::EventContext& c, const EchoBody& body) {
        require(c.connection.worker().is_current(), "event migrated to another worker");
        require(c.request.event == "echo.read", "event identity changed");
        auto& workerUuidState = c.connection.worker_state<service::common::UuidV7State>();
        require(&c.worker_state<service::common::UuidV7State>() == &workerUuidState, "debug event did not borrow its accepting worker's UUID state");
        const auto firstId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
        service::middleware::RequestContext nextRequest(c.connection, "another-actor");
        require(&nextRequest.worker_state<service::common::UuidV7State>() == &workerUuidState, "request scope replaced worker UUID state");
        require(firstId < service::infra::nextUuidV7(nextRequest.worker_state<service::common::UuidV7State>()), "UUID order was reset between request scopes");
        co_return debug::EventResult{ ruvia::json_value::parse(ruvia::to_json(body.get<"value">())).value() };
    }

    ruvia::task<void> probe(ruvia::upgraded_context& c, ruvia::websocket& socket) {
        service::edge_node::debug::SessionIdentity identity{
            service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>())
        };
        service::edge_node::debug::ConnectionResources resources;
        std::any state;
        service::edge_node::debug::EventRegistry<service::edge_node::debug::EventContext> registry;
        registerEvents(registry);
        bool duplicate = false;
        try {
            registerEvents(registry);
        } catch (const std::logic_error&) {
            duplicate = true;
        }
        require(duplicate, "duplicate event accepted");
        registry.seal();
        require(registry.policy("echo.read").authenticated, "events must require authentication by default");
        bool sealed = false;
        try {
            registerEvents(registry);
        } catch (const std::logic_error&) {
            sealed = true;
        }
        require(sealed, "registration changed after sealing");
        while (auto message = co_await socket.read()) {
            const auto request = service::edge_node::debug::Request::parse(message->text());
            service::edge_node::debug::EventContext context(c, identity, request, c.stop_token(), resources, state);
            std::string response;
            try {
                auto result = co_await registry.invoke(context);
                debug::ReplyEnvelope envelope;
                envelope.set<"id">(request.id).set<"data">(std::move(result.data));
                response = ruvia::to_json(envelope);
            } catch (const service::edge_node::debug::EventError& error) {
                response = ruvia::to_json(error.code);
            }
            co_await socket.text(std::move(response));
        }
    }
};

ruvia::task<void> exerciseEvents(ruvia::web_worker_context& worker, const std::string& id) {
    auto peer = co_await worker.http_client("probe").websocket("/probe/events").connect();
    require(peer.has_value(), "debug event WebSocket upgrade failed");
    for (const auto value : { "typed", "é", "escape\"\\\n" }) {
        co_await peer->text(echoRequest(id, value));
        const auto reply = co_await peer->read({ .timeout_ = std::chrono::seconds(5) });
        require(reply && reply->is_text(), "missing typed event reply");
        const auto envelope = ruvia::parse_json<debug::ReplyEnvelope>(reply->text());
        require(envelope && envelope->get<"id">().view() == id && envelope->get<"data">(), "missing reply identity or data");
        const auto echoed = envelope->get<"data">()->get<ruvia::model_string>();
        require(echoed && echoed->view() == value, "event payload was quoted twice or changed");
    }
    co_await peer->text(echoRequest(id, "x"));
    const auto invalid = co_await peer->read({ .timeout_ = std::chrono::seconds(5) });
    require(invalid && invalid->is_text() && invalid->text() == "10001", "event body validation did not run");

    auto boundary = echoRequest(id, "limit");
    boundary.resize(64U * 1024U, ' ');
    co_await peer->text(boundary);
    const auto accepted = co_await peer->read({ .timeout_ = std::chrono::seconds(5) });
    require(accepted && accepted->is_text() && accepted->text().find("limit") != std::string_view::npos, "64 KiB debug request rejected");
    boundary.push_back(' ');
    co_await peer->text(std::move(boundary));
    const auto oversized = co_await peer->read({ .timeout_ = std::chrono::seconds(5) });
    require(!oversized && peer->peer_close_code() == ruvia::websocket_close_code(1009), "oversized debug request did not close with 1009");
}
} // namespace test::debug_event

int main() {
    using namespace test::debug_event;
    service::common::UuidV7State uuidState;
    try {
        service::common::UuidV7State future{ .timestamp = 0xabcdef012345ULL };
        future.sequence.back() = 0xff;
        require(service::infra::nextUuidV7(future) == "abcdef01-2345-7000-8000-000000000100", "clock rollback did not preserve UUIDv7 timestamp and carry");
        future.sequence.fill(0xff);
        future.sequence[0] = 0x0f;
        future.sequence[2] = 0x3f;
        const auto rollover = service::infra::nextUuidV7(future);
        require(rollover.starts_with("abcdef01-2346-7") && rollover.find_first_of("89ab", 19) == 19, "UUIDv7 sequence exhaustion did not advance timestamp with RFC variant");

        std::array<std::uint8_t, 16> octets{};
        require(service::common::uuidBytes("ABCDEF01-2345-6789-ABCD-EF0123456789", octets), "uppercase UUID did not decode");
        const auto wireId = ruvia::as_chars(std::as_bytes(std::span{ octets }));
        require(service::common::uuidText(wireId) == "abcdef01-2345-6789-abcd-ef0123456789", "wire UUID did not format canonically");
        require(!service::common::uuidBytes("abcdef01_2345-6789-abcd-ef0123456789", octets) && service::common::uuidText(wireId.substr(1)).empty(), "invalid UUID accepted at wire boundary");
        const auto id = service::infra::nextUuidV7(uuidState);
        auto wire = echoRequest(id, "typed");
        const auto parsed = debug::Request::parse(wire);
        wire.assign(wire.size(), 'x');
        require(parsed.id == id && parsed.event == "echo.read" && parsed.data.view() == R"({"value":"typed"})", "request borrowed a reused frame");
        const auto lexical = debug::Request::parse(R"({"id":"00000000-0000-7000-8000-000000000001","event":"echo.read","d\u0061ta":{"value":[1e3,{"x":"a\"},b"}]}})");
        require(lexical.data.view() == R"({"value":[1e3,{"x":"a\"},b"}]})", "raw JSON or escaped field name changed");
        const auto nullData = debug::Request::parse(R"({"id":"00000000-0000-7000-8000-000000000001","event":"echo.read","data":null})");
        require(nullData.data.is_null(), "explicit null data was lost");
        const auto duplicate = debug::Request::parse(R"({"id":"00000000-0000-7000-8000-000000000001","event":"echo.read","data":{"value":"a1","v\u0061lue":"b2"}})");
        const auto repeated = duplicate.data.get<ruvia::json_value>("value");
        require(repeated.status() == ruvia::unique_lookup_status::repeated && !repeated.value(), "duplicate field resolved to a value");
        require(!ruvia::from_json<EchoBody>(duplicate.data), "duplicate body field was accepted");
        for (const auto bad : {
                 "{}",
                 "[]",
                 "{",
                 R"({"id":"1","event":"echo.read","data":{}})",
                 R"({"id":"00000000-0000-7000-8000-000000000001","event":"echo.read"})",
                 R"({"id":"00000000-0000-7000-8000-000000000001","event":"echo.read","data":{},"id":"00000000-0000-7000-8000-000000000001"})",
                 R"({"id":"00000000-0000-7000-8000-000000000001","event":"echo.read","data":null,"d\u0061ta":{}})",
                 R"({"id":"00000000-0000-7000-8000-000000000001","event":"echo.read","data":{},"method":"GET"})",
                 R"({"id":"00000000-0000-7000-8000-000000000001","event":"echo.read","data":{},"unknown":null})" }) {
            requireRejected(bad);
        }
        for (const auto name : { "", "Echo.read", "echo-read", "echo/read", "echo.read\n" }) {
            requireRejected(echoRequest(id, "typed", name));
        }
        requireRejected(echoRequest(id, "typed", std::string(129, 'a')));
        require(debug::Request::parse(echoRequest(id, "typed", std::string(128, 'a'))).event.size() == 128, "event name boundary rejected");
        const auto port = test::reservePort(asio::ip::address_v4::loopback(), true);
        const auto url = "http://127.0.0.1:" + std::to_string(port);
        auto& app = ruvia::app();
        std::exception_ptr failure;
        app.disable_blocking_pool()
            .append_listener({ .address_ = "127.0.0.1", .service_ = ruvia::http_service{ .port_ = port } })
            .set_workers({ .worker_count_ = 1 })
            .install(ruvia::use_http_client({ .alias_ = "probe", .base_url_ = url, .request_timeout_ = std::chrono::seconds(5) }))
            .use_worker_state<service::common::UuidV7State>()
            .add_start_hook([&app, &failure, id] {
                const auto result = app.worker_for("probe").post([&app, &failure, id](ruvia::web_worker_context& worker) -> ruvia::task<void> {
                    try {
                        co_await exerciseEvents(worker, id);
                    } catch (...) {
                        failure = std::current_exception();
                    }
                    app.request_stop();
                });
                require(result.accepted(), "debug WebSocket client job rejected");
            });
        app.run();
        if (failure) {
            std::rethrow_exception(failure);
        }
        std::cout << "Debug request parsing, typed dispatch, validation and worker ownership passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
