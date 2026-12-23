#include <array>
#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <iostream>
#include <map>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/task_group.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/worker_pool.h>
#include <ruvia/worker_timer.h>

#include "service/common/collector/collector.message.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/collector/mqtt/session_store.processor.h"
#include "service/features/collector/ownership/ownership.processor.h"
#include "service/features/collector/sample/sample.processor.h"
#include "service/features/collector/state/state.entity.h"
#include "service/features/collector/state/state.processor.h"
#include "service/features/ingest/journal.processor.h"
#include "service/features/live/live.processor.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/infra/redis/consumer_notifications.h"
#include "service/infra/redis/partition_log.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/wake.h"
#include "service/modules/device/device.entity.h"

#include "tests/fixtures/redis/redis_server.fixture.h"

namespace {
using service::collector::CollectorStateProcessor;
inline constexpr std::string_view kInstanceId = "collector-route-test";
inline const service::message::RedisChannelScope kChannels{ 0 };

ruvia::task<ruvia::redis_value> command(const ruvia::redis_executor& redis, std::initializer_list<std::string_view> arguments) {
    co_return co_await redis.command(std::span(arguments.begin(), arguments.size()));
}

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

std::int64_t integer(const ruvia::redis_value& reply) {
    require(reply.kind() == ruvia::redis_value::kind_type::integer, "Redis integer reply expected");
    return reply.integer();
}

ruvia::task<std::string> field(const ruvia::redis_executor& redis, std::string_view key, std::string_view name) {
    const auto reply = co_await command(redis, { "HGET", key, name });
    if (reply.kind() == ruvia::redis_value::kind_type::null) {
        co_return std::string{};
    }
    require(reply.is_string(), "Redis hash reply expected");
    co_return std::string(reply.string());
}

ruvia::task<void> subscribe(ruvia::redis_subscription& subscription, std::string_view channel) {
    const std::string_view channels[]{ channel };
    co_await subscription.subscribe(channels);
    const auto event = co_await subscription.read();
    const auto* confirmation = event ? event->confirmation() : nullptr;
    require(confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed && confirmation->name() == channel && confirmation->subscription_count() == 1, "device state subscription was not confirmed before the transition");
}

ruvia::task<void> expectMessage(ruvia::redis_subscription& subscription, std::string_view channel, std::string_view ids) {
    const auto event = co_await subscription.read();
    const auto* message = event ? event->message() : nullptr;
    require(message && message->channel() == channel && message->payload() == ids, "device state notification channel or affected ids differ");
}

// Redis orders the marker after all preceding transitions on the same channel.
ruvia::task<void> expectQuiet(const ruvia::redis_executor& redis, ruvia::redis_subscription& subscription, std::string_view channel) {
    constexpr std::string_view marker = "test:transition-complete";
    require(co_await redis.publish(channel, marker) == 1, "dedicated state subscriber is missing");
    co_await expectMessage(subscription, channel, marker);
}

ruvia::task<std::pair<std::string, std::string>> readConnection(
    const ruvia::redis_executor& redis,
    std::string_view device
) {
    const auto runtime = service::message::telemetry::runtimeKey(device);
    const auto route = service::message::collector::connectionKey(device);
    const std::string_view keys[]{ runtime, route };
    const auto prefix = service::message::collector::presenceChannel(kChannels, {});
    const std::string_view args[]{ service::message::collector::kLinkOwnerPrefix, prefix };
    const auto reply = co_await redis.eval(service::device::entities::kDeviceConnectionStateScript, keys, args);
    require(reply.kind() == ruvia::redis_value::kind_type::array && reply.array().size() == 4, "connection state reply contract changed");
    require(reply.array()[0].is_string() && reply.array()[1].is_string(), "connection state fields are not strings");
    co_return std::pair{ std::string(reply.array()[0].string()), std::string(reply.array()[1].string()) };
}

ruvia::task<void> seedRoute(const ruvia::redis_executor& redis, std::string_view device, std::string_view connection, std::string_view instance = "healthy-remote") {
    const auto route = service::message::collector::connectionKey(device);
    const auto owner = std::string(service::message::collector::kLinkOwnerPrefix) + "read-link";
    (void)co_await command(redis, { "HSET", route, "connection_id", connection, "instance_id", instance, "worker_id", "3", "worker_instance_id", "remote-worker-incarnation", "session_epoch", "11", "link_id", "read-link" });
    (void)co_await command(redis, { "PEXPIRE", route, "3000" });
    (void)co_await command(redis, { "SET", owner, instance, "PX", "5000" });
}

ruvia::task<void> verifyMqttRecovery(const ruvia::redis_executor& redis) {
    using namespace service::collector;
    mqtt::SessionOwner owner{ "link", "broker", "worker-a", "client-a" };
    require(co_await ownership::retainTarget(redis, owner.linkId, owner.targetId, owner.token), "MQTT target not acquired");
    require((co_await mqtt::loadSession(redis, owner)).empty(), "unexpected MQTT journal");
    mqtt::SessionChanges initial{ true, { { "binding", "link:broker" }, { "r7", "pending" } } };
    co_await mqtt::commitSession(redis, owner, std::move(initial));
    co_await ownership::releaseTarget(redis, owner.linkId, owner.targetId, owner.token);
    auto replacement = owner;
    replacement.token = "worker-b";
    require(co_await ownership::retainTarget(redis, owner.linkId, owner.targetId, replacement.token), "MQTT handover failed");
    bool rejected = false;
    try {
        co_await mqtt::commitSession(redis, owner, { .reset = true });
    } catch (const ruvia::redis_error&) {
        rejected = true;
    }
    require(rejected && (co_await mqtt::loadSession(redis, replacement)).at("r7") == "pending", "stale worker erased pending MQTT delivery");
    mqtt::SessionChanges completed{ false, { { "r7", "" } } };
    co_await mqtt::commitSession(redis, replacement, std::move(completed));
    require(!(co_await mqtt::loadSession(redis, replacement)).contains("r7"), "completed MQTT delivery stayed in flight");
}

ruvia::task<void> verifySamplePublication(const ruvia::redis_executor& redis, const ruvia::worker_ref& worker) {
    using namespace service::collector;
    using service::message::telemetry::kJournal;

    service::common::UuidV7State uuid;
    const service::common::WorkerIdentity identity{ "instance", 0, 1, kChannels };
    co_await service::telemetry::initializeJournal(redis, kChannels);
    ruvia::task_group scope(worker);
    std::vector<std::pair<std::string, std::uint64_t>> failed;
    CollectorDerivedProcessor collector(redis, uuid, identity, worker, scope, [&](const auto& input, std::uint64_t epoch, std::string_view) {
        failed.emplace_back(input.acquisitionId, epoch);
    });
    service::message::ParsedDeviceMessage sample{ .acquisitionId = "replay", .messageId = "replay", .deviceId = "sensor", .protocol = "MQTT", .valuesJson = R"({"values":{}})" };
    (void)co_await collector.append(sample, true);
    (void)co_await collector.append(sample, true);
    require((co_await field(redis, service::message::telemetry::kJournal, "entries")) == "1", "replayed MQTT sample entered telemetry twice");
    const auto poll = [](std::string id) {
        ProtocolAction action;
        action.acquisitionSummary = true;
        action.parsed = { .acquisitionId = id, .messageId = id, .deviceId = "sensor", .protocol = "Modbus", .connectionId = "gateway", .source = "query", .valuesJson = R"({"values":{"a":{"value":12}}})" };
        return action;
    };

    auto dependent = poll("command");
    dependent.commandId = "command";
    require(!collector.trySubmitPoll(dependent, 1), "control response bypassed persistence");
    dependent.commandId.clear();
    dependent.publicationToken = 1;
    require(!collector.trySubmitPoll(dependent, 1), "ACK-dependent response bypassed persistence");
    dependent.publicationToken = 0;
    dependent.acquisitionSummary = false;
    require(!collector.trySubmitPoll(dependent, 1), "non-poll sample bypassed persistence");
    RuntimeSnapshot configured;
    auto& sensor = configured.devices.emplace_back();
    sensor.id = "sensor";
    sensor.calculationConfig = R"({"registers":[{"id":"a"}],"derivedPoints":[{"id":"double","kind":"expression","valueType":"number","expression":"p * 2","inputs":[{"alias":"p","pointId":"a"}]}]})";
    collector.reload(configured);
    dependent.acquisitionSummary = true;
    const bool deferredDerived = collector.trySubmitPoll(dependent, 1);
    co_await collector.flushPolls();
    require(!deferredDerived, "poll bypassed the configured derived state transition");
    collector.reload({});

    // 不让出 Worker，Redis 回执不可能先到。多个样本可连续推进，但必须在有界窗口处停下。
    auto initial = poll("poll-0");
    auto replacement = poll("replacement");
    std::size_t accepted = collector.trySubmitPoll(initial, 1) ? 1 : 0;
    const bool crossedEpoch = collector.trySubmitPoll(replacement, 2);
    auto next = poll("poll-1");
    while (accepted < 1024 && collector.trySubmitPoll(next, 1)) {
        next = poll("poll-" + std::to_string(++accepted));
    }
    const bool retained = next.parsed.acquisitionId == "poll-" + std::to_string(accepted);
    (void)co_await collector.append(next.parsed, false);
    require(!crossedEpoch && replacement.parsed.acquisitionId == "replacement", "an old poll window absorbed a new session epoch");
    require(accepted >= 2 && accepted < 1024 && retained, "poll window blocked the first successor, failed to apply backpressure or consumed a rejected sample");

    const std::string_view keys[]{ kJournal };
    const std::string_view args[]{ "claim", "history", "poll-reader", "256", "8" };
    const auto reply = co_await redis.eval_script(service::infra::redis::partitionScript(), keys, args);
    require(reply.is_array() && reply.array().size() == 3, "poll history was not available after the ordered barrier");
    const auto& entries = reply.array()[2].array()[1].array();
    require(entries.size() == accepted + 2, "a poll was lost or duplicated across the window boundary");
    for (std::size_t index = 0; index <= accepted; ++index) {
        const auto id = "poll-" + std::to_string(index);
        const auto record = entries[index + 1].array()[1].array()[1].string();
        const std::array marker{ service::message::StreamField{ "acquisition_id", id } };
        require(record.find(service::infra::redis::packFields(marker)) != std::string_view::npos, "poll journal order changed across a batch boundary");
    }

    (void)co_await command(redis, { "RENAME", kJournal, "saved-poll-journal" });
    (void)co_await redis.set(kJournal, "wrong-type");
    auto first = poll("failed-1");
    auto second = poll("failed-2");
    const bool admitted = collector.trySubmitPoll(first, 7) && collector.trySubmitPoll(second, 7);
    co_await collector.flushPolls();
    (void)co_await command(redis, { "RENAME", "saved-poll-journal", kJournal });
    require(admitted && failed == std::vector<std::pair<std::string, std::uint64_t>>{ { "failed-1", 7 }, { "failed-2", 7 } }, "failed Redis batch did not report every original acquisition and epoch");
    auto recovered = poll("recovered");
    const bool resumed = collector.trySubmitPoll(recovered, 8);
    co_await collector.flushPolls("gateway");
    co_await scope.join();
    require(resumed && failed.size() == 2 && (co_await field(redis, kJournal, "entries")) == std::to_string(accepted + 3), "drain or publication failure stranded the replacement session");
}

ruvia::task<void> verifyReadLease(const ruvia::redis_executor& redis, const ruvia::worker_ref& worker) {
    constexpr std::string_view device = "read-lease-device";
    const auto runtime = service::message::telemetry::runtimeKey(device);
    const auto route = service::message::collector::connectionKey(device);
    (void)co_await command(redis, { "HSET", runtime, "last_report_at_ms", "1700000000123" });
    auto state = co_await readConnection(redis, device);
    require(state.first.empty() && state.second == "1700000000123", "unconnected device reported a connection or lost its report");
    (void)co_await command(redis, { "HSET", runtime, "state", "offline", "state_reason", "data_stale" });
    {
        const std::string_view keys[]{ runtime, route };
        const auto prefix = service::message::collector::presenceChannel(kChannels, {});
        const std::string_view args[]{ service::message::collector::kLinkOwnerPrefix, prefix };
        const auto reply = co_await redis.eval(service::device::entities::kDeviceConnectionStateScript, keys, args);
        require(reply.kind() == ruvia::redis_value::kind_type::array && reply.array().size() == 4 && reply.array()[2].string() == "offline" && reply.array()[3].string() == "data_stale", "connection state omitted the server-computed runtime state");
    }
    co_await seedRoute(redis, device, "remote-connection");
    state = co_await readConnection(redis, device);
    require(state.first.empty() && state.second == "1700000000123", "dead process retained a route or lost its report");
    auto remote = redis.subscription();
    co_await subscribe(remote, service::message::collector::presenceChannel(kChannels, "healthy-remote"));
    const auto before = integer(co_await command(redis, { "PTTL", route }));
    state = co_await readConnection(redis, device);
    const auto after = integer(co_await command(redis, { "PTTL", route }));
    require(state.first == "remote-connection" && state.second == "1700000000123", "healthy remote process route was rejected");
    require(before > 0 && after > 0 && after <= before, "reading connection state renewed its lease");
    for (const auto identity : { "connection_id", "instance_id", "worker_id", "worker_instance_id", "session_epoch", "link_id" }) {
        co_await seedRoute(redis, device, "remote-connection");
        (void)co_await command(redis, { "HDEL", route, identity });
        state = co_await readConnection(redis, device);
        require(state.first.empty() && state.second == "1700000000123", "incomplete connection identity was accepted");
    }
    for (const auto& [identity, value] : {
             std::pair<std::string_view, std::string_view>{ "worker_id", "worker-three" },
             { "worker_id", "-1" },
             { "session_epoch", "0" },
             { "session_epoch", "epoch-eleven" } }) {
        co_await seedRoute(redis, device, "remote-connection");
        (void)co_await command(redis, { "HSET", route, identity, value });
        require((co_await readConnection(redis, device)).first.empty(), "malformed worker or session identity was accepted");
    }
    co_await seedRoute(redis, device, "remote-connection");
    (void)co_await command(redis, { "PERSIST", route });
    require((co_await readConnection(redis, device)).first.empty(), "permanent route hash was accepted as a live connection");
    co_await seedRoute(redis, device, "remote-connection");
    const auto owner = std::string(service::message::collector::kLinkOwnerPrefix) + "read-link";
    (void)co_await command(redis, { "SET", owner, "replacement-instance", "PX", "5000" });
    require((co_await readConnection(redis, device)).first.empty(), "link ownership replacement kept an old connection live");
    co_await seedRoute(redis, device, "remote-connection");
    (void)co_await command(redis, { "PEXPIRE", route, "1" });
    (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(40));
    state = co_await readConnection(redis, device);
    require(state.first.empty() && state.second == "1700000000123", "expired connection route survived or telemetry report disappeared");
    require(integer(co_await command(redis, { "PTTL", runtime })) == -1, "connection expiry expired the permanent telemetry runtime");
}

ruvia::task<void> verifyRouteIdentity(const ruvia::redis_executor& redis) {
    constexpr std::string_view device = "route-identity-device";
    constexpr std::string_view link = "route-identity-link";
    const auto route = service::message::collector::connectionKey(device);
    const auto runtime = service::message::telemetry::runtimeKey(device);
    const auto latest = service::message::telemetry::latestKey(device);
    const auto owner = service::message::collector::linkOwnerKey(link);
    constexpr auto instance = kInstanceId;
    const auto channel = service::message::live::channel(kChannels, service::message::live::topic::kDeviceState);
    auto subscription = redis.subscription();
    co_await subscribe(subscription, channel);
    (void)co_await command(redis, { "SET", owner, instance, "PX", "60000" });
    (void)co_await command(redis, { "HSET", route, "worker_id", "7", "instance_id", "retired-instance", "connection_id", "retired-connection", "link_id", link });
    (void)co_await command(redis, { "HSET", runtime, "last_report_at_ms", "1700000000456", "online_until_ms", "1700001000456", "state", "online" });
    (void)co_await command(redis, { "HSET", latest, "pressure", "{\"value\":42}", "_state", "retained-telemetry-state" });
    service::collector::ProtocolAction action;
    action.deviceId = device;
    action.deviceCode = "ROUTE-TEST";
    action.connectionId = "connection-a";
    const auto previous = co_await CollectorStateProcessor::bindRoute(redis, kChannels, action, 11, 3, "worker-a", std::string(link), kInstanceId);
    co_await expectMessage(subscription, channel, device);
    require(previous.connectionId == "retired-connection" && previous.workerId == "7" && previous.instanceId == "retired-instance", "binding lost the previous route owner");
    require((co_await readConnection(redis, device)).first == "connection-a", "bound connection is not visible");
    const auto ttl = integer(co_await command(redis, { "PTTL", route }));
    require(ttl > 0 && ttl <= service::message::collector::kConnectionTtlMilliseconds, "connection route did not receive its bounded lease");
    require((co_await field(redis, runtime, "last_report_at_ms")) == "1700000000456" && (co_await field(redis, latest, "pressure")) == "{\"value\":42}", "binding lost telemetry");
    (void)co_await command(redis, { "PEXPIRE", route, "500" });
    require(co_await CollectorStateProcessor::renewRoute(redis, device, "connection-a", 11, 3, "worker-a", kInstanceId), "current connection could not renew its lease");
    require(integer(co_await command(redis, { "PTTL", route })) > 10000, "successful renewal did not restore the route TTL");
    (void)co_await CollectorStateProcessor::bindRoute(redis, kChannels, action, 12, 3, "worker-b", std::string(link), kInstanceId);
    co_await expectQuiet(redis, subscription, channel);
    for (const auto& [epoch, workerIndex, incarnation] : {
             std::tuple<std::uint64_t, std::size_t, std::string_view>{ 11, 3, "worker-b" },
             { 12, 4, "worker-b" },
             { 12, 3, "worker-a" } }) {
        require(!(co_await CollectorStateProcessor::renewRoute(redis, device, "connection-a", epoch, workerIndex, incarnation, kInstanceId)), "stale identity renewed a replacement connection");
        co_await CollectorStateProcessor::markDeviceOffline(redis, kChannels, device, "connection-a", epoch, workerIndex, incarnation, "late_disconnect", kInstanceId);
    }
    require(!(co_await CollectorStateProcessor::renewRoute(redis, device, "old-connection", 12, 3, "worker-b", kInstanceId)), "old connection renewed a replacement connection");
    co_await CollectorStateProcessor::markDeviceOffline(redis, kChannels, device, "old-connection", 12, 3, "worker-b", "late_disconnect", kInstanceId);
    const std::string_view keys[]{ route, service::message::collector::kConnectionDeadlinesKey };
    const std::string_view arguments[]{ "retired-instance", "3", "worker-b", "connection-a", "12", "15000", service::message::collector::kLinkOwnerPrefix, device };
    require(integer(co_await redis.eval(service::collector::CollectorDeviceRouteRecord::renewScript, keys, arguments)) == 0, "foreign process renewed a live route");
    const std::string_view eraseKeys[]{ route, runtime, channel, service::message::collector::kConnectionDeadlinesKey };
    const std::string_view eraseArguments[]{ "retired-instance", "3", "worker-b", "connection-a", "12", "late_disconnect", "1700000001000", device };
    require(integer(co_await redis.eval(service::collector::CollectorDeviceRouteRecord::eraseScript, eraseKeys, eraseArguments)) == 0, "foreign process erased a live route");
    bool staleBindRejected = false;
    try {
        (void)co_await CollectorStateProcessor::bindRoute(redis, kChannels, action, 11, 3, "worker-b", std::string(link), kInstanceId);
    } catch (const std::runtime_error&) {
        staleBindRejected = true;
    }
    require((co_await field(redis, route, "session_epoch")) == "12" && (co_await field(redis, route, "worker_instance_id")) == "worker-b" && staleBindRejected, "late bind or cleanup replaced the new epoch");
    co_await expectQuiet(redis, subscription, channel);
    (void)co_await command(redis, { "SET", owner, "replacement-process", "PX", "60000" });
    require(!(co_await CollectorStateProcessor::renewRoute(redis, device, "connection-a", 12, 3, "worker-b", kInstanceId)), "lost link owner continued to renew the route");
    bool rejected = false;
    try {
        (void)co_await CollectorStateProcessor::bindRoute(redis, kChannels, action, 13, 3, "worker-b", std::string(link), kInstanceId);
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    require(rejected && (co_await field(redis, route, "session_epoch")) == "12", "lost link owner bound a route");
    (void)co_await command(redis, { "SET", owner, instance, "PX", "60000" });
    co_await CollectorStateProcessor::markDeviceOffline(redis, kChannels, device, "connection-a", 12, 3, "worker-b", "connection_closed", kInstanceId);
    co_await expectMessage(subscription, channel, device);
    require(integer(co_await command(redis, { "EXISTS", route })) == 0 && (co_await readConnection(redis, device)).first.empty(), "disconnect did not erase its owned route");
    require((co_await command(redis, { "ZSCORE", service::message::collector::kConnectionDeadlinesKey, device })).kind() == ruvia::redis_value::kind_type::null, "disconnect left a scheduled connection deadline");
    co_await expectQuiet(redis, subscription, channel);
    co_await CollectorStateProcessor::markDeviceOffline(redis, kChannels, device, "connection-a", 12, 3, "worker-b", "duplicate_disconnect", kInstanceId);
    co_await expectQuiet(redis, subscription, channel);
    require(!(co_await CollectorStateProcessor::renewRoute(redis, device, "connection-a", 12, 3, "worker-b", kInstanceId)), "disconnected connection was revived by renewal");
    require((co_await field(redis, runtime, "last_report_at_ms")) == "1700000000456" && (co_await field(redis, latest, "pressure")) == "{\"value\":42}" && (co_await field(redis, latest, "_state")) == "retained-telemetry-state", "disconnect altered the latest telemetry");
}

struct PeerExpiryState final {
    ruvia::stop_source done;
    std::exception_ptr failure;
};

ruvia::task<void> expireOnWorker(ruvia::event_loop_ref loop, std::uint16_t port, std::shared_ptr<PeerExpiryState> state) {
    try {
        ruvia::redis_config configuration;
        configuration.port_ = port;
        configuration.pool_size_per_worker_ = 1;
        configuration.tls_.mode_ = ruvia::client_tls_mode::disabled;
        ruvia::redis_client client(loop, configuration);
        co_await client.connect();
        {
            const auto redis = client.executor();
            co_await service::telemetry::latest::expireConnections(redis, kChannels);
        }
        co_await client.shutdown();
    } catch (...) {
        state->failure = std::current_exception();
    }
    (void)state->done.request_stop();
}

ruvia::task<void> verifyExpiryAndSnapshots(const ruvia::redis_executor& redis, const ruvia::worker_ref& worker, ruvia::event_loop_ref peer, std::uint16_t port) {
    constexpr std::string_view device = "natural-expiry-device";
    constexpr std::string_view link = "natural-expiry-link";
    constexpr std::size_t index = 9;
    const auto route = service::message::collector::connectionKey(device);
    const auto runtime = service::message::telemetry::runtimeKey(device);
    const auto latest = service::message::telemetry::latestKey(device);
    const auto owner = service::message::collector::linkOwnerKey(link);
    const auto channel = service::message::live::channel(kChannels, service::message::live::topic::kDeviceState);
    auto subscription = redis.subscription();
    co_await subscribe(subscription, channel);
    const auto workerKey = service::collector::CollectorWorkerRecord::key(index, kInstanceId);
    const auto linkKey = service::collector::CollectorLinkRecord::key(link, index, kInstanceId);
    (void)co_await command(redis, { "SET", owner, kInstanceId, "PX", "60000" });
    (void)co_await command(redis, { "HSET", runtime, "last_report_at_ms", "1700000000999" });
    (void)co_await command(redis, { "HSET", latest, "level", "{\"value\":73}" });
    service::collector::ProtocolAction action;
    action.deviceId = device;
    action.connectionId = "natural-expiry-connection";
    (void)co_await CollectorStateProcessor::bindRoute(redis, kChannels, action, 1, index, "diagnostic-worker", std::string(link), kInstanceId);
    co_await expectMessage(subscription, channel, device);
    service::message::StreamMessage event{ "1-0", { { "link_id", std::string(link) }, { "worker_instance_id", "diagnostic-worker" }, { "state", "connected" }, { "remote_address", "127.0.0.1:1234" } } };
    co_await CollectorStateProcessor::storeLinkEvent(redis, event, index, kInstanceId);
    co_await CollectorStateProcessor::publishWorker(redis, index, "diagnostic-worker", "version-a", kInstanceId);
    require(integer(co_await command(redis, { "PTTL", workerKey })) > 0 && integer(co_await command(redis, { "PTTL", linkKey })) > 0, "collector diagnostics have no bounded lifetime");
    const auto appliedAt = co_await field(redis, workerKey, "applied_at_ms");
    (void)co_await command(redis, { "PEXPIRE", workerKey, "500" });
    co_await CollectorStateProcessor::renewWorkerSnapshot(redis, index, "old-diagnostic-worker", "version-b", kInstanceId);
    require(integer(co_await command(redis, { "PTTL", workerKey })) <= 500 && (co_await field(redis, workerKey, "applied_at_ms")) == appliedAt && (co_await field(redis, workerKey, "version")) == "version-a", "foreign incarnation renewed or replaced current worker metadata");
    co_await CollectorStateProcessor::renewWorkerSnapshot(redis, index, "diagnostic-worker", "version-b", kInstanceId);
    require(integer(co_await command(redis, { "PTTL", workerKey })) > 10000 && (co_await field(redis, workerKey, "applied_at_ms")) == appliedAt && (co_await field(redis, workerKey, "version")) == "version-a", "worker heartbeat changed the applied timestamp or configuration metadata");
    (void)co_await command(redis, { "DEL", workerKey });
    (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(10));
    co_await CollectorStateProcessor::renewWorkerSnapshot(redis, index, "diagnostic-worker", "version-a", kInstanceId);
    require(integer(co_await command(redis, { "PTTL", workerKey })) > 10000 && (co_await field(redis, workerKey, "worker_instance_id")) == "diagnostic-worker" && (co_await field(redis, workerKey, "applied_at_ms")) != appliedAt, "alive worker did not recreate an absent diagnostic snapshot");
    co_await CollectorStateProcessor::eraseWorker(redis, index, "old-diagnostic-worker", kInstanceId);
    co_await CollectorStateProcessor::eraseLink(redis, link, index, "old-diagnostic-worker", kInstanceId);
    require(integer(co_await command(redis, { "EXISTS", workerKey, linkKey })) == 2, "late worker cleanup erased another incarnation's diagnostics");
    const auto linkUpdatedAt = co_await field(redis, linkKey, "updated_at_ms");
    co_await expectQuiet(redis, subscription, channel);
    (void)co_await command(redis, { "PEXPIRE", linkKey, "500" });
    service::message::StreamMessage foreignEvent{ "2-0", { { "link_id", std::string(link) }, { "worker_instance_id", "old-diagnostic-worker" }, { "state", "incorrect-state" }, { "remote_address", "127.0.0.1:9999" } } };
    co_await CollectorStateProcessor::retainLinkSnapshot(redis, foreignEvent, index, kInstanceId);
    require(integer(co_await command(redis, { "PTTL", linkKey })) <= 500 && (co_await field(redis, linkKey, "state")) == "connected" && (co_await field(redis, linkKey, "updated_at_ms")) == linkUpdatedAt, "late worker renewed or replaced another incarnation's link snapshot");
    service::message::StreamMessage sameWorkerOtherFields{ "3-0", { { "link_id", std::string(link) }, { "worker_instance_id", "diagnostic-worker" }, { "state", "incorrect-state" }, { "remote_address", "127.0.0.1:9999" } } };
    co_await CollectorStateProcessor::retainLinkSnapshot(redis, sameWorkerOtherFields, index, kInstanceId);
    require(integer(co_await command(redis, { "PTTL", linkKey })) > 10000 && (co_await field(redis, linkKey, "state")) == "connected" && (co_await field(redis, linkKey, "remote_address")) == "127.0.0.1:1234" && (co_await field(redis, linkKey, "updated_at_ms")) == linkUpdatedAt, "link heartbeat changed state, metadata or the state event timestamp");
    (void)co_await command(redis, { "DEL", linkKey });
    (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(10));
    co_await CollectorStateProcessor::retainLinkSnapshot(redis, event, index, kInstanceId);
    require(integer(co_await command(redis, { "PTTL", linkKey })) > 10000 && (co_await field(redis, linkKey, "state")) == "connected" && (co_await field(redis, linkKey, "remote_address")) == "127.0.0.1:1234" && (co_await field(redis, linkKey, "worker_instance_id")) == "diagnostic-worker" && (co_await field(redis, linkKey, "updated_at_ms")) != linkUpdatedAt, "quiet link did not rebuild an absent snapshot from its actual worker state");
    co_await expectQuiet(redis, subscription, channel);
    (void)co_await command(redis, { "ZADD", service::message::collector::kConnectionDeadlinesKey, "0", device });
    co_await service::telemetry::latest::expireConnections(redis, kChannels);
    co_await expectQuiet(redis, subscription, channel);
    require((co_await readConnection(redis, device)).first == "natural-expiry-connection", "an old deadline disconnected a renewed route");
    require((co_await service::telemetry::latest::nextDeadline(redis)).has_value(), "connection expiry was not scheduled in the freshness actor");
    std::cout << "waiting for the actual 15 second Redis lease expiry\n";
    (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(service::message::collector::kConnectionTtlMilliseconds + 100));
    require(integer(co_await command(redis, { "EXISTS", route, workerKey, linkKey })) == 0, "abnormal worker exit retained a route or diagnostic snapshot beyond its lease");
    auto peerState = std::make_shared<PeerExpiryState>();
    auto concurrentExpiry = peer.submit(expireOnWorker(peer, port, peerState)).take_value();
    co_await service::telemetry::latest::expireConnections(redis, kChannels);
    service::infra::WakeLatch peerWait(worker);
    (void)co_await peerWait.wait({ .stop_token_ = peerState->done.token() });
    if (peerState->failure) {
        std::rethrow_exception(peerState->failure);
    }
    co_await expectMessage(subscription, channel, device);
    co_await expectQuiet(redis, subscription, channel);
    co_await service::telemetry::latest::expireConnections(redis, kChannels);
    co_await expectQuiet(redis, subscription, channel);
    require((co_await readConnection(redis, device)).first.empty() && (co_await field(redis, runtime, "last_report_at_ms")) == "1700000000999" && (co_await field(redis, latest, "level")) == "{\"value\":73}" && integer(co_await command(redis, { "PTTL", runtime })) == -1 && integer(co_await command(redis, { "PTTL", latest })) == -1, "natural connection expiry removed permanent telemetry");
    (void)co_await CollectorStateProcessor::bindRoute(redis, kChannels, action, 2, index, "diagnostic-worker", std::string(link), kInstanceId);
    co_await expectMessage(subscription, channel, device);
    co_await service::telemetry::latest::eraseDevice(redis, kChannels, device);
    require(integer(co_await command(redis, { "EXISTS", route, runtime, latest })) == 0 && (co_await command(redis, { "ZSCORE", service::message::collector::kConnectionDeadlinesKey, device })).kind() == ruvia::redis_value::kind_type::null, "device deletion retained its connection lease or deadline");
    co_await CollectorStateProcessor::storeLinkEvent(redis, event, index, kInstanceId);
    co_await CollectorStateProcessor::publishWorker(redis, index, "diagnostic-worker", "version-a", kInstanceId);
    co_await CollectorStateProcessor::eraseWorker(redis, index, "diagnostic-worker", kInstanceId);
    require(integer(co_await command(redis, { "EXISTS", workerKey, linkKey })) == 0, "normal worker stop retained its own diagnostics");
    co_await expectQuiet(redis, subscription, channel);
}

ruvia::task<void> verifyConsumerRecovery(const ruvia::redis_executor& redis, const ruvia::worker_ref& worker) {
    using namespace service::infra::redis;
    const std::vector<std::string> streams{ "consumer-recovery-test" };
    const ruvia::redis_stream_read_view reads[]{ { .stream_ = streams.front(), .id_ = ">" } };
    constexpr std::string_view group = "consumer-test-group";
    co_await ensureGroup(redis, streams.front(), group);
    require(integer(co_await redis.command("PTTL", streams.front())) == -1, "persistent consumer group unexpectedly acquired stream expiry");
    ruvia::stop_source stop;
    co_await service::infra::withConsumerNotifications(redis, kChannels, worker, {}, streams, group, stop.token(), [&](service::infra::WakeLatch& notifications) -> ruvia::task<void> {
        const auto first = co_await redis.command("XADD", streams.front(), "*", "value", "pending");
        require(first.is_string(), "cannot seed pending stream entry");
        const auto owned = co_await redis.xread_group(group, "old-owner", reads, { .count_ = 1 });
        require(owned && owned->size() == 1 && owned->front().entries().size() == 1, "initial consumer did not own entry");
        const auto ownedId = owned->front().entries().front().id();
        (void)co_await redis.command("XCLAIM", streams.front(), group, "old-owner", "0", ownedId, "IDLE", "60001", "JUSTID");
        const auto fresh = co_await redis.xread_group(group, "new-owner", reads, { .count_ = 1 });
        require(!fresh, "reading new entries implicitly claimed a pending entry");

        bool recovering = true;
        auto claimed = co_await consumeGroup(redis, kChannels, streams, group, "new-owner", recovering, notifications, stop.token(), std::chrono::steady_clock::now(), 1);
        require(claimed.size() == 1 && claimed.front().messages.front().id == ownedId, "explicit consumer recovery lost pending work");
        co_await acknowledgeAndDeleteMany(redis, kChannels, streams.front(), group, claimed.front().messages);

        (void)co_await redis.command("XADD", streams.front(), "*", "value", "new");
        recovering = true;
        auto newEntries = co_await consumeGroup(redis, kChannels, streams, group, "new-owner", recovering, notifications, stop.token(), std::chrono::steady_clock::now(), 1);
        require(newEntries.size() == 1 && newEntries.front().messages.front().get("value") == "new", "an empty pending claim hid newly published work");
        co_await acknowledgeAndDeleteMany(redis, kChannels, streams.front(), group, newEntries.front().messages);

        const auto deleted = co_await redis.command("XADD", streams.front(), "*", "value", "deleted");
        require(deleted.is_string(), "cannot seed a deleted pending entry");
        const auto deletedId = deleted.string();
        const auto delivered = co_await redis.xread_group(group, "new-owner", reads, { .count_ = 1 });
        require(delivered && delivered->size() == 1 && delivered->front().entries().size() == 1 && delivered->front().entries().front().id() == deletedId, "cannot make the deleted entry pending");
        (void)co_await redis.command("XDEL", streams.front(), deletedId);
        const ruvia::redis_stream_read_view pendingReads[]{ { .stream_ = streams.front(), .id_ = "0" } };
        const auto deletedPending = co_await redis.xread_group(group, "new-owner", pendingReads, { .count_ = 1 });
        require(deletedPending && deletedPending->size() == 1 && deletedPending->front().entries().size() == 1 && deletedPending->front().entries().front().id() == deletedId && deletedPending->front().entries().front().fields().empty(), "pending read discarded the deleted entry's ID");
        require(integer(co_await redis.command("XACK", streams.front(), group, deletedId)) == 1, "cannot acknowledge the deleted pending entry");
        const auto emptyPending = co_await redis.xread_group(group, "new-owner", pendingReads, { .count_ = 1 });
        require(emptyPending && emptyPending->size() == 1 && emptyPending->front().entries().empty(), "drained pending read returned work");

        (void)co_await redis.command("XGROUP", "DESTROY", streams.front(), group);
        (void)co_await redis.command("XADD", streams.front(), "*", "value", "restored");
        recovering = true;
        auto restored = co_await consumeGroup(redis, kChannels, streams, group, "new-owner", recovering, notifications, stop.token(), std::chrono::steady_clock::now(), 1);
        require(restored.size() == 1 && restored.front().messages.front().get("value") == "restored", "deleted consumer group was not recreated and retried");
        co_await acknowledgeAndDeleteMany(redis, kChannels, streams.front(), group, restored.front().messages);

        (void)co_await redis.command("ACL", "SETUSER", "default", "-xreadgroup");
        bool aclRejected = false;
        std::exception_ptr aclFailure;
        try {
            recovering = true;
            (void)co_await consumeGroup(redis, kChannels, streams, group, "new-owner", recovering, notifications, stop.token(), std::chrono::steady_clock::now(), 1);
        } catch (const ruvia::redis_error& error) {
            aclRejected = error.code() == ruvia::backend_error_code::command_failed;
        } catch (...) {
            aclFailure = std::current_exception();
        }
        (void)co_await redis.command("ACL", "SETUSER", "default", "+xreadgroup");
        if (aclFailure) {
            std::rethrow_exception(aclFailure);
        }
        require(aclRejected, "consumer recovery swallowed an ACL-denied read");

        (void)co_await redis.command("DEL", streams.front());
        (void)co_await redis.set(streams.front(), "wrong-type");
        recovering = true;
        bool rejected = false;
        try {
            (void)co_await consumeGroup(redis, kChannels, streams, group, "new-owner", recovering, notifications, stop.token(), std::chrono::steady_clock::now(), 1);
        } catch (const ruvia::redis_error& error) {
            rejected = error.code() == ruvia::backend_error_code::command_failed;
        }
        require(rejected, "consumer recovery swallowed a wrong-type command failure");
        (void)co_await redis.del(streams.front());
        co_await ensureGroup(redis, streams.front(), group);

        // The owner stops after claiming the last item. No later input or polling
        // wakes its peer: the atomic pending deadline alone must recover the item.
        const std::vector<service::message::StreamField> crashFields{ { "value", "owner-crashed" } };
        (void)co_await appendStreamEntry(redis, kChannels, streams.front(), crashFields);
        bool crashedRecovery = false;
        const auto abandoned = co_await consumeGroup(redis, kChannels, streams, group, "crashed-owner", crashedRecovery, notifications, stop.token(), std::chrono::steady_clock::now(), 1, std::chrono::milliseconds(80));
        require(abandoned.size() == 1, "crashing consumer did not acquire the last entry");
        bool peerRecovery = false;
        const auto claimStarted = std::chrono::steady_clock::now();
        const auto recovered = co_await consumeGroup(redis, kChannels, streams, group, "surviving-peer", peerRecovery, notifications, stop.token(), ruvia::deadline_after(std::chrono::seconds(2)), 1, std::chrono::milliseconds(80));
        require(recovered.size() == 1 && recovered.front().messages.front().id == abandoned.front().messages.front().id && std::chrono::steady_clock::now() - claimStarted < std::chrono::seconds(2), "owner crash without new input stranded durable pending work");
        co_await acknowledgeAndDeleteMany(redis, kChannels, streams.front(), group, recovered.front().messages);
        require(integer(co_await redis.command("ZCARD", service::message::consumer::deadlineKey(streams.front(), group))) == 0, "acknowledging a recovered entry left a pending deadline");

        // Eight independent consumers must not occupy the bounded blocking command
        // pool. Their healthy Pub/Sub readers stay open while local deadlines fire.
        std::vector<bool> completed(8, false);
        auto idlePeer = [&](std::size_t index) -> ruvia::task<void> {
            ruvia::stop_source peerStop;
            const auto name = "idle-peer-" + std::to_string(index);
            co_await service::infra::withConsumerNotifications(redis, kChannels, worker, {}, streams, group, peerStop.token(), [&](service::infra::WakeLatch& peerNotifications) -> ruvia::task<void> {
                bool replay = true;
                const auto empty = co_await consumeGroup(redis, kChannels, streams, group, name, replay, peerNotifications, peerStop.token(), ruvia::deadline_after(std::chrono::milliseconds(20)));
                require(empty.empty(), "idle peer consumed an already acknowledged item");
                completed[index] = true;
            });
        };
        ruvia::task_group peers(worker);
        const auto peersStarted = std::chrono::steady_clock::now();
        for (std::size_t index = 0; index < completed.size(); ++index) {
            peers.spawn(idlePeer(index));
        }
        co_await peers.join();
        for (const auto done : completed) {
            require(done, "a consumer stalled behind the blocking command pool");
        }
        require(std::chrono::steady_clock::now() - peersStarted < std::chrono::seconds(2), "idle consumers serialized behind blocked Redis connections");

        const std::vector<std::string> expiringStreams{ "consumer-expiry-repair-test" };
        constexpr auto streamTtl = std::chrono::seconds(60);
        co_await ensureGroup(redis, expiringStreams.front(), group, streamTtl);
        const auto initialTtl = integer(co_await redis.command("PTTL", expiringStreams.front()));
        require(initialTtl > 0 && initialTtl <= 60000, "initial consumer group creation did not atomically set stream expiry");
        (void)co_await redis.persist(expiringStreams.front());
        co_await ensureGroup(redis, expiringStreams.front(), group, streamTtl);
        require(integer(co_await redis.command("PTTL", expiringStreams.front())) > 0, "existing consumer group renewal did not restore stream expiry");
        co_await service::infra::withConsumerNotifications(redis, kChannels, worker, {}, expiringStreams, group, stop.token(), [&](service::infra::WakeLatch& expiryNotifications) -> ruvia::task<void> {
            (void)co_await redis.del(expiringStreams.front());
            bool repair = true;
            const auto empty = co_await consumeGroup(redis, kChannels, expiringStreams, group, "expiring-owner", repair, expiryNotifications, stop.token(), std::chrono::steady_clock::now(), 32, std::chrono::minutes(1), false, streamTtl);
            require(empty.empty(), "repaired empty stream returned unexpected work");
            const auto ttl = integer(co_await redis.command("PTTL", expiringStreams.front()));
            require(ttl > 0 && ttl <= 60000, "missing-group repair recreated an immortal consumer stream");
        });

        const std::vector<std::string> backlogStreams{ "consumer-large-pending-test" };
        co_await ensureGroup(redis, backlogStreams.front(), group);
        constexpr std::string_view kSeedLargePendingScript = R"lua(
    for index = 1, 300 do redis.call('XADD', KEYS[1], '*', 'value', tostring(index)) end
    return 300
    )lua";
        const std::string_view backlogKeys[]{ backlogStreams.front() };
        (void)co_await redis.eval(kSeedLargePendingScript, backlogKeys);
        const ruvia::redis_stream_read_view backlogReads[]{ { .stream_ = backlogStreams.front(), .id_ = ">" } };
        const auto legacy = co_await redis.xread_group(group, "dead-legacy-owner", backlogReads, { .count_ = 300 });
        require(legacy && legacy->size() == 1 && legacy->front().entries().size() == 300, "legacy owner did not acquire the multi-page pending backlog");
        co_await service::infra::withConsumerNotifications(redis, kChannels, worker, {}, backlogStreams, group, stop.token(), [&](service::infra::WakeLatch& backlogNotifications) -> ruvia::task<void> {
            bool bootstrap = true;
            std::size_t recoveredCount = 0;
            while (recoveredCount < 300) {
                const auto pending = co_await consumeGroup(redis, kChannels, backlogStreams, group, "backlog-peer", bootstrap, backlogNotifications, stop.token(), ruvia::deadline_after(std::chrono::seconds(2)), 32, std::chrono::milliseconds(0));
                require(!pending.empty(), "pending tail was stranded without a later input wake");
                if (recoveredCount == 0) {
                    require(integer(co_await redis.command("ZCARD", service::message::consumer::deadlineKey(backlogStreams.front(), group))) == 300, "pending bootstrap registered only the first claim batch or XPENDING page");
                }
                for (const auto& batch : pending) {
                    recoveredCount += batch.messages.size();
                    co_await acknowledgeAndDeleteMany(redis, kChannels, batch.stream, group, batch.messages);
                }
            }
            const auto pendingSummary = co_await redis.command("XPENDING", backlogStreams.front(), group);
            require(recoveredCount == 300 && pendingSummary.array()[0].integer() == 0, "multi-page pending recovery duplicated or abandoned entries");
        });

        ruvia::task_group cancellation(worker);
        auto cancelRead = [&]() -> ruvia::task<void> {
            (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(20));
            stop.request_stop();
        };
        cancellation.spawn(cancelRead());
        recovering = false;
        const auto started = std::chrono::steady_clock::now();
        try {
            const auto cancelled = co_await consumeGroup(redis, kChannels, streams, group, "new-owner", recovering, notifications, stop.token());
            require(cancelled.empty(), "cancelled empty read returned unexpected work");
        } catch (const ruvia::redis_error& error) {
            require(error.code() == ruvia::backend_error_code::cancelled, "cancellation was reported as an unrelated Redis failure");
        }
        co_await cancellation.join();
        require(stop.token().stop_requested() && std::chrono::steady_clock::now() - started < std::chrono::seconds(2), "consumer cancellation waited for the pending recovery timer");
    });
}

ruvia::task<void> verifyOwnershipDeadlines(const ruvia::redis_executor& redis, const ruvia::worker_ref& worker) {
    using namespace service::collector;
    RuntimeSnapshot desired;
    desired.links.push_back({ .id = "ownership-owned", .protocol = "Modbus" });
    desired.links.push_back({ .id = "ownership-foreign", .protocol = "Modbus" });
    desired.devices.push_back({ .id = "owned-device", .linkId = "ownership-owned" });
    desired.devices.push_back({ .id = "foreign-device", .linkId = "ownership-foreign" });
    const auto ownedKey = service::message::collector::linkOwnerKey("ownership-owned");
    const auto foreignKey = service::message::collector::linkOwnerKey("ownership-foreign");
    (void)co_await command(redis, { "SET", foreignKey, "retiring-process", "PX", "1000" });
    std::map<std::string, ownership::LinkLease, std::less<>> leases;
    const auto initial = co_await ownership::retain(redis, desired, kInstanceId, leases);
    require(initial.snapshot.links.size() == 1 && initial.snapshot.devices.size() == 1 && initial.snapshot.devices.front().id == "owned-device" && initial.ownershipChanged, "link ownership did not filter the foreign link and its devices");
    require(initial.nextLeaseWait && initial.nextLeaseWait->count() > 0 && *initial.nextLeaseWait <= std::chrono::milliseconds(1000), "foreign link takeover was not scheduled at its actual Redis deadline");
    const auto foreignDeadline = leases.at("ownership-foreign").nextAttempt;
    (void)co_await command(redis, { "PEXPIRE", ownedKey, "9000" });
    const auto unchanged = co_await ownership::retain(redis, desired, kInstanceId, leases);
    require(!unchanged.ownershipChanged && leases.at("ownership-foreign").nextAttempt == foreignDeadline && integer(co_await command(redis, { "PTTL", ownedKey })) <= 9000, "a pre-deadline ownership check renewed or re-probed an unrelated link");
    (void)co_await ruvia::sleep_for(worker, *initial.nextLeaseWait + std::chrono::milliseconds(40));
    const auto acquired = co_await ownership::retain(redis, desired, kInstanceId, leases);
    require(acquired.snapshot.links.size() == 2 && acquired.snapshot.devices.size() == 2 && acquired.ownershipChanged && acquired.nextLeaseWait && *acquired.nextLeaseWait <= std::chrono::seconds(5), "the expired foreign process link was not acquired on its actual deadline");
    const auto newOwner = co_await command(redis, { "GET", foreignKey });
    require(newOwner.string() == kInstanceId, "takeover did not persist the new process owner");
    const auto removed = co_await ownership::retain(redis, RuntimeSnapshot{}, kInstanceId, leases);
    require(removed.snapshot.links.empty() && !removed.nextLeaseWait && leases.empty() && removed.ownershipChanged, "an empty configuration retained an ownership wake deadline");
    (void)co_await command(redis, { "DEL", ownedKey, foreignKey });

    RuntimeSnapshot persistent;
    persistent.links.push_back({ .id = "ownership-foreign", .protocol = "Modbus" });
    (void)co_await command(redis, { "SET", foreignKey, "permanent-owner" });
    const auto permanent = co_await ownership::retain(redis, persistent, kInstanceId, leases);
    require(permanent.snapshot.links.empty() && !permanent.nextLeaseWait, "a foreign non-expiring lease produced a negative or busy-loop deadline");
    (void)co_await command(redis, { "DEL", foreignKey });
    leases.clear();
    (void)co_await command(redis, { "HSET", foreignKey, "invalid", "type" });
    bool rejected = false;
    try {
        (void)co_await ownership::retain(redis, persistent, kInstanceId, leases);
    } catch (const std::exception&) {
        rejected = true;
    }
    require(rejected, "an invalid ownership storage type was silently accepted");
    (void)co_await command(redis, { "DEL", foreignKey });
    const auto retried = co_await ownership::retain(redis, persistent, kInstanceId, leases);
    require(retried.snapshot.links.size() == 1 && retried.nextLeaseWait, "failed ownership acquisition poisoned the next recovery attempt");
    (void)co_await command(redis, { "DEL", foreignKey });
}

ruvia::task<void> subscribeSharedChannels(ruvia::redis_subscription& subscription, const std::array<std::string, 3>& channels) {
    const std::array<std::string_view, 3> names{ channels[0], channels[1], channels[2] };
    co_await subscription.subscribe(names);
    for (std::size_t index = 0; index < names.size(); ++index) {
        const auto event = co_await subscription.read();
        const auto* confirmation = event ? event->confirmation() : nullptr;
        require(confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed && confirmation->name() == names[index] && confirmation->subscription_count() == static_cast<std::int64_t>(index + 1), "shared notification subscription was not confirmed");
    }
}

ruvia::task<void> verifyDatabaseNotifications(ruvia::event_loop_ref loop, const ruvia::redis_config& configuration, const ruvia::redis_executor& redis) {
    auto otherConfiguration = configuration;
    otherConfiguration.database_ = 1;
    ruvia::redis_client sameDatabase(loop, configuration);
    ruvia::redis_client otherDatabase(loop, otherConfiguration);
    std::exception_ptr failure;
    try {
        co_await sameDatabase.connect();
        co_await otherDatabase.connect();
        const auto same = sameDatabase.executor();
        const auto other = otherDatabase.executor();
        const service::message::RedisChannelScope localScope{ configuration.database_ };
        const service::message::RedisChannelScope otherScope{ otherConfiguration.database_ };
        const std::array<std::string, 1> streams{ "database-scope-input" };
        const auto& stream = streams.front();
        constexpr std::string_view group{ "database-scope-group" };
        const auto topic = service::message::live::topic::kDeviceRealtime;
        const std::array<std::string, 3> channels{
            service::message::live::channel(localScope, topic),
            service::message::consumer::inputChannel(localScope, stream),
            service::message::consumer::deadlineChannel(localScope, stream, group)
        };
        const std::array<std::string, 3> foreignChannels{
            service::message::live::channel(otherScope, topic),
            service::message::consumer::inputChannel(otherScope, stream),
            service::message::consumer::deadlineChannel(otherScope, stream, group)
        };
        auto first = redis.subscription();
        auto peer = same.subscription();
        auto foreign = other.subscription();
        co_await subscribeSharedChannels(first, channels);
        co_await subscribeSharedChannels(peer, channels);
        co_await subscribeSharedChannels(foreign, foreignChannels);
        const std::array<std::string, 1> ids{ "shared-device-id" };
        co_await service::live::publish(redis, localScope, topic, ids);
        (void)co_await redis.publish(foreignChannels[0], "live-barrier");
        co_await expectMessage(foreign, foreignChannels[0], "live-barrier");
        co_await expectMessage(first, channels[0], ids[0]);
        co_await expectMessage(peer, channels[0], ids[0]);

        const std::vector<service::message::StreamField> fields{ { "value", "owned-value" } };
        const auto id = co_await service::infra::redis::appendStreamEntry(redis, localScope, stream, fields);
        (void)co_await redis.publish(foreignChannels[1], "input-barrier");
        co_await expectMessage(foreign, foreignChannels[1], "input-barrier");
        co_await expectMessage(first, channels[1], id);
        co_await expectMessage(peer, channels[1], id);
        require(integer(co_await other.command("XLEN", stream)) == 0, "a foreign database acquired another database's durable input");
        co_await service::infra::redis::ensureGroup(redis, stream, group);
        ruvia::stop_source stop;
        co_await service::infra::withConsumerNotifications(redis, localScope, loop.worker(), {}, streams, group, stop.token(), [&](service::infra::WakeLatch& notifications) -> ruvia::task<void> {
            bool recovering = true;
            const auto batches = co_await service::infra::redis::consumeGroup(redis, localScope, streams, group, "scope-owner", recovering, notifications, stop.token(), std::chrono::steady_clock::now());
            require(batches.size() == 1 && batches.front().messages.size() == 1 && batches.front().messages.front().id == id && batches.front().messages.front().get("value") == "owned-value", "scoped consumer lost its owned durable input");
            co_await service::infra::redis::acknowledgeAndDeleteMany(redis, localScope, stream, group, batches.front().messages);
        });
        (void)co_await redis.publish(foreignChannels[2], "deadline-barrier");
        co_await expectMessage(foreign, foreignChannels[2], "deadline-barrier");
        for (std::size_t count = 0; count < 2; ++count) {
            const auto firstEvent = co_await first.read();
            const auto* firstMessage = firstEvent ? firstEvent->message() : nullptr;
            require(firstMessage && firstMessage->channel() == channels[2], "claim or ACK failed to notify its own database");
            const auto peerEvent = co_await peer.read();
            const auto* peerMessage = peerEvent ? peerEvent->message() : nullptr;
            require(peerMessage && peerMessage->channel() == channels[2], "same-database peer missed claim or ACK notification");
        }
        const auto pending = service::message::consumer::deadlineKey(stream, group);
        require(integer(co_await redis.command("XLEN", stream)) == 0 && integer(co_await redis.command("ZCARD", pending)) == 0, "scoped ACK retained delivered data or its recovery deadline");
    } catch (...) {
        failure = std::current_exception();
    }
    for (auto* client : { &sameDatabase, &otherDatabase }) {
        try {
            co_await client->shutdown();
        } catch (...) {
            if (!failure) {
                failure = std::current_exception();
            }
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

ruvia::task<void> verifyRoutes(ruvia::event_loop_ref loop, ruvia::event_loop_ref peer, std::uint16_t port) {
    ruvia::redis_config configuration;
    configuration.host_ = "127.0.0.1";
    configuration.port_ = port;
    configuration.tls_.mode_ = ruvia::client_tls_mode::disabled;
    configuration.pool_size_per_worker_ = 1;
    configuration.command_timeout_ = std::chrono::seconds(3);
    ruvia::redis_client client(loop, configuration);
    co_await client.connect();
    std::exception_ptr error;
    {
        const auto redis = client.executor();
        const auto worker = loop.worker();
        try {
            co_await verifyConsumerRecovery(redis, worker);
            co_await verifyDatabaseNotifications(loop, configuration, redis);
            co_await verifyReadLease(redis, worker);
            co_await verifyMqttRecovery(redis);
            co_await verifySamplePublication(redis, worker);
            auto presence = redis.subscription();
            co_await subscribe(presence, service::message::collector::presenceChannel(kChannels, kInstanceId));
            co_await verifyRouteIdentity(redis);
            co_await verifyOwnershipDeadlines(redis, worker);
            co_await verifyExpiryAndSnapshots(redis, worker, peer, port);
        } catch (...) {
            error = std::current_exception();
        }
    }
    co_await client.shutdown();
    if (error) {
        std::rethrow_exception(error);
    }
}
} // namespace

int main() {
    if (std::string_view(IOT_TEST_REDIS_SERVER).empty()) {
        std::cout << "collector route Redis integration skipped: redis-server is not installed\n";
        return 77;
    }
    try {
        test::RedisServer redis(IOT_TEST_REDIS_SERVER, IOT_TEST_BUILD_DIRECTORY);
        ruvia::worker_pool pool({ .loop_count_ = 2 });
        pool.start();
        pool.loop(0).submit(verifyRoutes(pool.loop(0), pool.loop(1), redis.port())).take_value().take_value();
        pool.request_stop();
        pool.join();
        std::cout << "collector connection lease Redis integration passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "collector route Redis integration failed: " << error.what() << '\n';
        return 1;
    }
}
