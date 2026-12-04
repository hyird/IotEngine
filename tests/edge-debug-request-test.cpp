#include <ruvia/controller.h>
#include <iostream>
#include <ruvia/test_app.h>

#include "service/modules/edge_node/edge_node.controller.h"
#include "service/utils/uuid.h"

namespace {
void require(bool condition, const char* reason) {
    if (!condition) {
        throw std::runtime_error(reason);
    }
}

RUVIA_MODEL(EchoBody, RUVIA_REQUIRED_FIELD(value, ruvia::string, RUVIA_MIN_BYTES(2, "short")));

class EventProbe final {
  public:
    RUVIA_CONTROLLER_GROUP("/probe")
    RUVIA_ROUTES_BEGIN(EventProbe)
    RUVIA_POST("/", probe);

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
        const auto firstId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
        service::middleware::RequestContext nextRequest(c.connection, "another-actor");
        require(&nextRequest.worker_state<service::common::UuidV7State>() == &workerUuidState, "request scope replaced worker UUID state");
        require(firstId < service::utils::nextUuid(nextRequest.worker_state<service::common::UuidV7State>()), "UUID order was reset between request scopes");
        co_return service::edge_node::debug::EventResult{ service::utils::jsonQuoted(body.get<"value">().view()) };
    }

    ruvia::task<ruvia::http_response> probe(ruvia::context& c) {
        const auto wire = co_await c.request().body_text();
        auto request = service::edge_node::debug::Request::parse(wire);
        service::edge_node::debug::SessionIdentity identity{
            service::utils::nextUuid(c.worker_state<service::common::UuidV7State>())
        };
        service::edge_node::debug::ConnectionResources resources;
        std::any state;
        service::edge_node::debug::EventContext context(c, identity, request, c.stop_token(), resources, state);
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
        try {
            const auto result = co_await registry.invoke(context);
            co_return c.text(std::string_view(result.data));
        } catch (const service::edge_node::debug::EventError& error) {
            co_return c.text(error.what(), { .status_ = ruvia::http_status::bad_request });
        }
    }
};
} // namespace

int main() {
    service::common::UuidV7State uuidState;
    try {
        service::common::UuidV7State future{ .timestamp = 0xabcdef012345ULL };
        future.sequence.back() = 0xff;
        require(service::utils::nextUuid(future) == "abcdef01-2345-7000-8000-000000000100", "clock rollback did not preserve UUIDv7 timestamp and carry");
        future.sequence.fill(0xff);
        future.sequence[0] = 0x0f;
        future.sequence[2] = 0x3f;
        const auto rollover = service::utils::nextUuid(future);
        require(rollover.starts_with("abcdef01-2346-7") && rollover.find_first_of("89ab", 19) == 19, "UUIDv7 sequence exhaustion did not advance timestamp with RFC variant");

        std::array<std::uint8_t, 16> octets{};
        require(service::common::uuidBytes("ABCDEF01-2345-6789-ABCD-EF0123456789", octets), "uppercase UUID did not decode");
        const auto wireId = ruvia::as_chars(std::as_bytes(std::span{ octets }));
        require(service::common::uuidText(wireId) == "abcdef01-2345-6789-abcd-ef0123456789", "wire UUID did not format canonically");
        require(!service::common::uuidBytes("abcdef01_2345-6789-abcd-ef0123456789", octets) && service::common::uuidText(wireId.substr(1)).empty(), "invalid UUID accepted at wire boundary");
        const auto id = service::utils::nextUuid(uuidState);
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
        const auto duplicates = ruvia::json_value::parse(R"({"x":1,"x":{"nested":["comma,brace}",2]}})").take_value();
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
        ruvia::test_app app;
        app.controllers<EventProbe>();
        app.use_worker_state<service::common::UuidV7State>(
            [] {
                return service::common::UuidV7State{};
            }
        );
        const auto good = app.dispatch(ruvia::test_request::post("/probe").json(wire));
        require(good.status().value() == 200 && good.body() == "\"typed\"", "typed event invocation failed");
        const auto multibyte = "{\"id\":\"" + id + "\",\"event\":\"echo.read\",\"data\":{\"value\":\"é\"}}";
        const auto boundary = app.dispatch(ruvia::test_request::post("/probe").json(multibyte));
        require(boundary.status().value() == 200 && boundary.body() == "\"é\"", "minimum length must count UTF-8 bytes");
        const auto invalid = "{\"id\":\"" + id + "\",\"event\":\"echo.read\",\"data\":{\"value\":\"x\"}}";
        require(app.dispatch(ruvia::test_request::post("/probe").json(invalid)).status().value() == 400, "validator did not run");
        std::cout << "Debug request parsing, typed dispatch, validation and worker ownership passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
