#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/live/live.message.h"
#include "service/features/collector/connection/route_registry.h"
#include "service/features/collector/engine/engine.protocol.h"
#include "service/features/collector/state/state.processor.h"

namespace {
void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void verifyRouteLifetime() {
    using namespace service::collector;
    Directory directory(1);
    const auto port = directory.port();
    std::vector<std::string> changed;
    directory.setNotify([&](std::string_view topic, std::string_view id) {
        require(topic == service::message::live::topic::kDeviceState, "wrong device change topic");
        changed.push_back(std::string(id) + (port.connected(id) ? "+" : "-"));
    });
    std::string closed;
    directory.registerWorker(0, {}, [&](std::string_view id) {
        closed = id;
    });
    const service::common::WorkerIdentity identity{ "process", 0, 1, service::message::RedisChannelScope{ 0 } };
    ConnectionRegistry sockets;
    RouteRegistry routes(directory, identity, sockets);
    const ProtocolConnectionInfo first{ .connectionId = "first", .linkId = "link", .sessionEpoch = 42 };
    sockets.opened(first);
    require(sockets.activate(first), "could not start first session");
    ProtocolAction retained{ .kind = ProtocolActionKind::BindDevice, .connectionId = first.connectionId, .deviceId = "a", .deviceCode = "A" };
    const ProtocolAction removed{ .kind = ProtocolActionKind::BindDevice, .connectionId = first.connectionId, .deviceId = "b", .deviceCode = "B" };
    require(routes.bind(retained, 42) && routes.bind(removed, 42), "initial bind failed");
    const auto retired = sockets.advance(first.connectionId, 43);
    routes.refresh({ .connectionId = first.connectionId, .startedActions = { retained }, .retiredEpoch = retired, .sessionEpoch = 43 });
    retained.deviceCode = "new";
    require(routes.bind(retained, 43) && !routes.bind(removed, 42), "refresh admitted a retired generation");
    routes.disconnect(first.connectionId, 42);
    const auto route = port.route("a");
    require(route && route->sessionEpoch == 43 && !port.route("b") && closed.empty(), "refresh lost its socket or removed the wrong route");
    require(routes.index().deviceCodes(first.connectionId, 43) == "new", "packet matching retained the old device code");
    require(changed == std::vector<std::string>{ "a+", "b+", "b-" }, "session rotation caused a false disconnect or missed a removal");

    const ProtocolConnectionInfo second{ .connectionId = "second", .linkId = "link", .sessionEpoch = 44 };
    sockets.opened(second);
    retained.connectionId = second.connectionId;
    require(sockets.activate(second) && routes.bind(retained, 44) && closed == first.connectionId, "local re-registration did not close the old connection");
    routes.disconnect(first.connectionId, 43);
    require(port.connected("a"), "late EOF disconnected the replacement");
    (void)sockets.closed(second.connectionId);
    routes.offline(second.connectionId, 44);
    require(!port.connected("a") && !routes.bind(retained, 44), "closed socket still accepted commands or registrations");
    require(routes.index().deviceCodes(second.connectionId, 44) == "new", "EOF dropped the queued packet identity");
    routes.disconnect(second.connectionId, 44);
    require(!routes.index().bindings(second.connectionId, 44), "drained socket retained packet bindings");
    require(changed == std::vector<std::string>{ "a+", "b+", "b-", "a+", "a-" }, "route changes were lost or published twice");
}

void verifyLinkAggregation() {
    using namespace service::collector;
    Directory directory(2);
    const auto port = directory.port();
    std::size_t changes{};
    directory.setNotify([&](std::string_view topic, std::string_view id) {
        require(topic == service::message::live::topic::kLink && id == "link", "link notification escaped its scope");
        ++changes;
    });
    for (std::size_t index = 0; index < 2; ++index) {
        directory.registerWorker(index, {}, [](std::string_view) {
            throw std::runtime_error("link update closed a socket");
        });
    }
    LinkState first{ .linkId = "link", .workerIndex = 0, .state = "connected", .remoteEndpoints = { "[::1]:5000" }, .targets = { { .id = "one", .state = "connected", .lastActivityAtMs = 123 } }, .lastActivityAtMs = 123 };
    LinkState second{ .linkId = "link", .workerIndex = 1, .state = "connected", .remoteEndpoints = { "127.0.0.1:502" }, .targets = { { .id = "two", .state = "connected", .lastActivityAtMs = 456 } }, .lastActivityAtMs = 456 };
    directory.update(second);
    directory.update(first);
    directory.update(first);
    const auto connected = port.link("link");
    require(changes == 2 && connected.clients == std::vector<std::string>{ "[::1]:5000", "127.0.0.1:502" }, "duplicate state notification or wrong endpoint order");
    require(connected.status.lastActivityAtMs == 456 && connected.targets.at("one").lastActivityAtMs == 123 && connected.targets.at("two").lastActivityAtMs == 456, "link aggregation mixed target activity");
    const std::string binaryError("a\0b", 3);
    directory.update({ .linkId = "link", .workerIndex = 1, .state = "error", .reason = "invalid_address", .targets = { { .id = "two", .state = "error", .error = binaryError } } });
    const auto partial = port.link("link");
    require(partial.status.state == "connected" && partial.status.reason.empty() && partial.clients == first.remoteEndpoints && partial.targets.at("two").error == binaryError, "target failure leaked into a healthy sibling or lost its error");
    directory.update({ .linkId = "link", .workerIndex = 0, .state = "reconnecting", .reason = "connection_refused" });
    const auto failed = port.link("link");
    require(failed.status.state == "reconnecting" && failed.status.reason == "connection_refused" && failed.clients.empty() && !failed.targets.contains("one"), "failed snapshot retained obsolete clients or targets");
    directory.eraseLink(0, "link");
    require(port.link("link").status.state == "error", "removing a worker snapshot erased another worker");
    directory.unregisterWorker(1);
    directory.update(second);
    const auto stopped = port.link("link");
    require(stopped.status.state == "stopped" && stopped.targets.empty() && stopped.clients.empty(), "a late update revived a stopped Worker");
}

class TestProtocolSession final : public service::collector::ProtocolSession {
  public:
    [[nodiscard]] std::vector<service::collector::ProtocolAction> connected() override { return {}; }

    [[nodiscard]] std::vector<service::collector::ProtocolAction> consume(const service::collector::ProtocolInput&) override { return {}; }

    [[nodiscard]] std::vector<service::collector::ProtocolAction> disconnected(std::string_view) override { return {}; }
};

class TestProtocolFactory final : public service::collector::ProtocolSessionFactory {
  public:
    static inline constexpr service::collector::ProtocolDefinition kDefinition{
        "Modbus",
        service::collector::ProtocolCapabilities(static_cast<std::uint32_t>(service::collector::ProtocolCapability::TcpServer)),
        service::collector::CommandLayout::WritableElements,
        service::collector::CommandTransport::Raw,
        service::collector::ResponseTracking::CommandsOnly,
        service::collector::PacketAttribution::Connection
    };

    [[nodiscard]] const service::collector::ProtocolDefinition& definition() const noexcept override {
        return kDefinition;
    }

  protected:
    [[nodiscard]] std::unique_ptr<service::collector::ProtocolSession>
    createDeviceSession(const service::collector::LinkDefinition&, std::string_view, std::string_view, const std::shared_ptr<const service::collector::RuntimeSnapshot>&, std::vector<const service::collector::DeviceDefinition*>) const override {
        return std::make_unique<TestProtocolSession>();
    }
};

void verifyImmutableRuntimeSnapshotAndPrepareCommit() {
    service::collector::RuntimeSnapshot initial;
    service::collector::LinkDefinition link;
    link.id = "link-1";
    link.name = "Main";
    link.mode = "TCP Server";
    link.protocol = "Modbus";
    link.ip = "0.0.0.0";
    link.port = 502;
    link.status = "enabled";
    link.debugEnabled = false;
    initial.links.push_back(std::move(link));
    service::collector::DeviceDefinition device;
    device.id = "dev-1";
    device.linkId = "link-1";
    device.protocol = "Modbus";
    device.debugEnabled = true;
    initial.devices.push_back(std::move(device));
    initial.realtimeDevices.push_back({ .id = "dev-1", .code = "D1", .name = "Device 1" });

    const auto indexed = service::collector::makeRuntimeSnapshot(initial);
    require(indexed->findLink("link-1") != nullptr && indexed->findLink("missing") == nullptr, "indexed snapshot failed link lookup");
    require(indexed->findDevice("dev-1") != nullptr && indexed->findDevice("missing") == nullptr, "indexed snapshot failed device lookup");
    require(indexed->findRealtimeDevice("dev-1") != nullptr && indexed->findRealtimeDevice("missing") == nullptr, "indexed snapshot failed realtime device lookup");
    require(indexed->isDebugLink("link-1"), "indexed snapshot lost device-inherited debug link state");

    service::collector::ProtocolSessionFactoryRegistry registry;
    registry.add(std::make_unique<TestProtocolFactory>());
    service::collector::ProtocolEngine engine(std::move(registry));
    engine.reload(indexed);
    const auto connectActions = engine.connected({ .connectionId = "conn-1", .linkId = "link-1" });
    require(connectActions.empty() && engine.contains("conn-1"), "valid snapshot connection failed");

    service::collector::RuntimeSnapshot invalid;
    invalid.links.push_back({ .id = "link-bad", .name = "Invalid", .mode = "TCP Client", .protocol = "Modbus", .status = "enabled" });
    bool rejected = false;
    try {
        engine.reload(std::move(invalid));
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    require(rejected, "invalid runtime snapshot was accepted");
    require(engine.snapshot() == indexed && engine.contains("conn-1"), "failed Prepare-Commit reload corrupted active snapshot or sessions");
}
} // namespace

int main() {
    try {
        verifyRouteLifetime();
        verifyLinkAggregation();
        verifyImmutableRuntimeSnapshotAndPrepareCommit();
        std::cout << "collector state mapping tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
