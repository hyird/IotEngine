#include <chrono>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>

#include <ruvia/app.h>
#include <ruvia/controller.h>
#include <ruvia/http_client.h>
#include <ruvia/web_worker.h>

#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/debug/debug.service.h"
#include "service/utils/json.h"

#include "tests/fixtures/network/port_reservation.fixture.h"

namespace test::debug_event {
void require(bool condition, const char* reason) {
    if (!condition) {
        throw std::runtime_error(reason);
    }
}

RUVIA_MODEL(EchoBody, RUVIA_REQUIRED_FIELD(value, ruvia::model_string, RUVIA_MIN_BYTES(2, "short")));

class EventProbe final {
  public:
    RUVIA_CONTROLLER_GROUP("/probe")
    RUVIA_ROUTES_BEGIN(EventProbe)
    RUVIA_GET_WS("/events", probe, {});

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
        co_return service::edge_node::debug::EventResult{ service::utils::jsonQuoted(body.get<"value">().view()) };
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
                response = (co_await registry.invoke(context)).data;
            } catch (const service::edge_node::debug::EventError& error) {
                response = std::to_string(error.code);
            }
            co_await socket.text(std::move(response));
        }
    }
};

ruvia::task<void> exerciseEvents(ruvia::web_worker_context& worker, const std::string& id) {
    auto peer = co_await worker.http_client("probe").websocket("/probe/events").connect();
    require(peer.has_value(), "debug event WebSocket upgrade failed");
    for (const auto& [value, expected] : { std::pair{ "typed", "\"typed\"" }, std::pair{ "é", "\"é\"" }, std::pair{ "x", "10001" } }) {
        co_await peer->text("{\"id\":\"" + id + "\",\"event\":\"echo.read\",\"data\":{\"value\":\"" + value + "\"}}");
        const auto reply = co_await peer->read({ .timeout_ = std::chrono::seconds(5) });
        require(reply && reply->is_text() && reply->text() == expected, "typed event dispatch or UTF-8 byte validation failed");
    }
    co_await peer->close({ .code_ = ruvia::websocket_close_status::normal_closure });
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
        const auto wire = "{\"id\":\"" + id + "\",\"event\":\"echo.read\",\"data\":{\"value\":\"typed\"}}";
        const auto parsed = service::edge_node::debug::Request::parse(wire);
        require(parsed.id == id && parsed.data == "{\"value\":\"typed\"}", "request ownership failed");
        const auto lexical = "{\"id\":\"" + id + "\",\"event\":\"echo.read\",\"d\\u0061ta\":{\"value\":[1e3,{\"x\":\"a\\\"},b\"}]}}";
        require(service::edge_node::debug::Request::parse(lexical).data == "{\"value\":[1e3,{\"x\":\"a\\\"},b\"}]}", "raw JSON or escaped field name changed");
        for (const auto extra : { ",\"id\":\"other\"}", ",\"method\":\"GET\"}", ",\"unknown\":null}" }) {
            auto malformed = wire.substr(0, wire.size() - 1) + extra;
            bool rejected = false;
            try {
                (void)service::edge_node::debug::Request::parse(malformed);
            } catch (const service::edge_node::debug::EventError&) {
                rejected = true;
            }
            require(rejected, "duplicate or unknown envelope field accepted");
        }
        const auto duplicates = ruvia::json_value::parse(R"({"x":1,"x":{"nested":["comma,brace}",2]}})").value();
        const auto duplicate = duplicates.get<ruvia::json_value>("x");
        require(duplicate.status() == ruvia::unique_lookup_status::repeated && !duplicate.value(), "duplicate field must not resolve to a value");
        for (const auto bad : { "{}", "[]", "{\"id\":\"1\",\"event\":\"echo.read\",\"data\":{}}" }) {
            bool rejected = false;
            try {
                (void)service::edge_node::debug::Request::parse(bad);
            } catch (const service::edge_node::debug::EventError&) {
                rejected = true;
            }
            require(rejected, "invalid request accepted");
        }
        const auto port = test::reservePort(asio::ip::address_v4::loopback(), true);
        const auto url = "http://127.0.0.1:" + std::to_string(port);
        auto& app = ruvia::app();
        std::exception_ptr failure;
        app.disable_blocking_pool()
            .append_listener({ .address_ = "127.0.0.1", .http_ = port })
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
