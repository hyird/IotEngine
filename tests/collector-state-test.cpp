#include <iostream>
#include <map>
#include <stdexcept>
#include <string>

#include <ruvia/event_loop.h>

#include "service/common/message_envelope.h"
#include "service/features/collector/collector.service.h"
#include "service/features/collector/engine/engine.runtime.h"

#include "tests/redis_reply.fixture.h"

namespace {
void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

struct TransmissionRedis {
    const ruvia::redis_value success = test::redisString("OK");
    const ruvia::redis_value failure = test::redisError("injected transmission failure");
    mutable std::vector<std::string> arguments;
    enum class Reply { Success,
                       Duplicate,
                       Error } reply = Reply::Success;

    ruvia::task<ruvia::redis_value> command(std::span<const std::string_view> values) const {
        arguments.assign(values.begin(), values.end());
        if (reply == Reply::Duplicate) {
            co_return ruvia::redis_value{};
        }
        if (reply == Reply::Error) {
            co_return failure;
        }
        co_return success;
    }
};

ruvia::task<void> verifyTransmissionReservation(TransmissionRedis redis) {
    using service::collector::CollectorCommandService;
    using service::collector::TransmissionReservation;
    service::message::ProtocolTask task;
    task.messageId = "command-a";
    task.createdAtMs = 100000;
    require(co_await CollectorCommandService::reserveTransmission(redis, task, 160000) == TransmissionReservation::Expired && redis.arguments.empty(), "expired command reserved transmission");
    require(co_await CollectorCommandService::reserveTransmission(redis, task, 159999) == TransmissionReservation::Reserved, "command just before its deadline was rejected");
    require(redis.arguments == std::vector<std::string>{ "SET", "iot:v2:command:sent:command-a", "1", "NX", "EX", "86400" }, "transmission reservation changed atomicity, key or retention");
    redis.reply = TransmissionRedis::Reply::Duplicate;
    require(co_await CollectorCommandService::reserveTransmission(redis, task, 159999) == TransmissionReservation::Duplicate, "duplicate transmission was accepted");
    redis.reply = TransmissionRedis::Reply::Error;
    bool rejected = false;
    try {
        (void)co_await CollectorCommandService::reserveTransmission(redis, task, 159999);
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    require(rejected, "Redis failure allowed transmission");
}

// Redis HSET applies repeated field names in argument order.
std::map<std::string, std::string> hash(const std::vector<service::message::StreamField>& fields) {
    std::map<std::string, std::string> result;
    for (const auto& field : fields) {
        result.insert_or_assign(field.name, field.value);
    }
    return result;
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
        ruvia::event_loop_pool pool({ .loop_count_ = 1 });
        pool.start();
        pool.loop(0).submit(verifyTransmissionReservation(TransmissionRedis{})).take_value().take_value();
        pool.request_stop();
        pool.join();
        const service::message::StreamMessage event{
            "100-0",
            { { "message_id", "source-id" }, { "created_at_ms", "10" }, { "link_id", "link-a" }, { "state", "ready" }, { "remote_address", "[::1]:5000" }, { "updated_at_ms", "11" }, { "vendor_field", std::string("a\0b", 3) } }
        };
        const auto snapshot = service::collector::CollectorLinkRecord::fromEvent(event, 1700000000000);
        const auto stored = hash(snapshot.fields);
        require(!stored.contains("message_id") && !stored.contains("created_at_ms"), "link snapshot leaked message metadata");
        require(stored.at("updated_at_ms") == "1700000000000", "source event timestamp overrode snapshot time");
        require(stored.at("remote_address") == "[::1]:5000" && stored.at("vendor_field") == std::string("a\0b", 3), "link snapshot lost dynamic or binary field content");
        require(event.get("updated_at_ms") == "11", "mapping modified the source event");
        const service::collector::CollectorWorkerRecord worker{ 3, "version-a", "applied", 1700000000000, "worker-incarnation-a" };
        const auto workerHash = hash(worker.fields());
        require(workerHash.size() == 5 && workerHash.at("worker_id") == "3" && workerHash.at("version") == "version-a" && workerHash.at("state") == "applied" && workerHash.at("applied_at_ms") == "1700000000000" && workerHash.at("worker_instance_id") == "worker-incarnation-a", "worker snapshot changed the stored field contract");
        constexpr std::string_view instance = "01970000-1234-7000-8000-000000000123";
        constexpr std::string_view restarted = "01970000-1234-7000-8000-000000000124";
        require(service::collector::CollectorLinkRecord::key("link-a", 2, instance) != service::collector::CollectorLinkRecord::key("link-a", 3, instance), "link snapshots collide between workers");
        require(service::collector::CollectorLinkRecord::key("link-a", 2, instance) == "iot:runtime:link:link-a:worker:01970000-1234-7000-8000-000000000123:2", "link snapshot persisted key changed");
        require(service::collector::CollectorWorkerRecord::key(2, instance) == "iot:runtime:collector:01970000-1234-7000-8000-000000000123:2", "worker snapshot persisted key changed");
        require(service::collector::CollectorLinkRecord::key("link-a", 2, instance) != service::collector::CollectorLinkRecord::key("link-a", 2, restarted) && service::collector::CollectorWorkerRecord::key(2, instance) != service::collector::CollectorWorkerRecord::key(2, restarted), "collector snapshots collide between process incarnations");
        verifyImmutableRuntimeSnapshotAndPrepareCommit();
        std::cout << "collector state mapping tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
