#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/worker_pool.h>

#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/ingest/telemetry.protocol.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/infra/redis/commands.h"

#include "tests/fixtures/redis/redis_server.fixture.h"

// Executes the telemetry latest Lua scripts against a real Redis: realtime
// changes are published once per batch with the ids of the touched devices
// only, and a flushed script cache is recovered transparently.
namespace {
inline const service::message::RedisChannelScope kChannels{ 0 };

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

ruvia::task<void> expectMessage(ruvia::redis_subscription& subscription, std::string_view channel, std::string_view ids) {
    const auto event = co_await subscription.read();
    const auto* message = event ? event->message() : nullptr;
    require(message, "live PubSub message expected");
    require(message->channel() == channel && message->payload() == ids, "live PubSub channel or affected device ids differ");
}

// A same-channel marker is ordered after all preceding transitions by Redis.
// Seeing it next proves that a no-op did not emit an extra business message.
ruvia::task<void> expectQuiet(const ruvia::redis_executor& redis, ruvia::redis_subscription& subscription, std::string_view channel) {
    constexpr std::string_view marker = "test:transition-complete";
    require(co_await redis.publish(channel, marker) == 1, "dedicated subscriber is missing");
    co_await expectMessage(subscription, channel, marker);
}

ruvia::task<std::string> field(const ruvia::redis_executor& redis, std::string_view key, std::string_view name) {
    co_return (co_await redis.hget(key, name)).value_or(std::string{});
}

service::message::ParsedDeviceMessage report(std::string deviceId, std::int64_t observedAtMs) {
    service::message::ParsedDeviceMessage message;
    message.deviceId = std::move(deviceId);
    message.deviceCode = "code-" + message.deviceId;
    message.protocol = "Modbus";
    message.observedAtMs = observedAtMs;
    message.onlineWindowMs = 300000;
    message.valuesJson = R"({"values":{"pressure":{"value":42,"name":"Pressure","dataType":"FLOAT"}}})";
    return message;
}

ruvia::task<void> verifyMixedScriptCache(const ruvia::redis_executor& redis) {
    const ruvia::redis_script script{ "return redis.call('INCRBY', KEYS[1], ARGV[1])" };
    (void)co_await redis.command("SCRIPT", "FLUSH");
    const auto replies = co_await service::infra::redis::evalShaPipeline(
        redis,
        script,
        "recover mixed script cache",
        4,
        [&script](auto& pipeline, std::string_view sha, std::size_t index) {
            const std::string_view keys[]{ "mixed:counter" };
            const auto delta = std::to_string(index + 1);
            const std::string_view args[]{ delta };
            // The first two slots miss. EVAL populates the cache before the final EVALSHA.
            if (index == 2) {
                pipeline.eval(script.body(), keys, args);
            } else {
                pipeline.eval_sha(sha, keys, args);
            }
        }
    );
    require(replies.size() == 4 && replies[0].integer() == 8 && replies[1].integer() == 10 && replies[2].integer() == 3 && replies[3].integer() == 7, "script recovery duplicated a completed write or reordered reply slots");
    require((co_await redis.get("mixed:counter")) == "10", "script cache recovery replayed a completed increment");

    // A command failure after a write is not proof that the script didn't run.
    const ruvia::redis_script failAfterWrite{ "redis.call('INCR', KEYS[1]); return redis.error_reply('NOSCRIPTED validation failed')" };
    bool rejected = false;
    try {
        (void)co_await service::infra::redis::evalShaPipeline(redis, failAfterWrite, "script failure", 1, [](auto& batch, std::string_view sha, std::size_t) {
            const std::string_view keys[]{ "failed:counter" };
            batch.eval_sha(sha, keys);
        });
    } catch (const ruvia::redis_error& error) {
        rejected = error.code() == ruvia::backend_error_code::command_failed;
    }
    require(rejected && (co_await redis.get("failed:counter")) == "1", "Redis script failure was retried or lost");
}

ruvia::task<void> verifyLatest(const ruvia::redis_executor& redis) {
    namespace latest = service::telemetry::latest;
    const auto channel = service::message::live::channel(kChannels, service::message::live::topic::kDeviceRealtime);
    auto subscription = redis.subscription();
    const std::string_view channels[]{ channel };
    co_await subscription.subscribe(channels);
    const auto confirmed = co_await subscription.read();
    const auto* confirmation = confirmed ? confirmed->confirmation() : nullptr;
    require(confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed && confirmation->name() == channel && confirmation->subscription_count() == 1, "realtime subscription was not confirmed before device transitions");

    const auto now = service::message::utcNowMilliseconds();
    co_await latest::initializeDevice(redis, kChannels, "device-a", "code-device-a");
    co_await expectMessage(subscription, channel, "device-a");
    require((co_await field(redis, service::message::telemetry::runtimeKey("device-a"), "state")) == "offline" && (co_await field(redis, service::message::telemetry::latestKey("device-a"), "_device_id")) == "device-a", "initialization published before persisting the device projection");
    const auto initial = ruvia::json_value::parse(co_await field(redis, service::message::telemetry::latestKey("device-a"), "_state")).value();
    const auto reportAt = initial.get<ruvia::json_value>("lastReportAt").take_value();
    const auto until = initial.get<ruvia::json_value>("onlineUntil").take_value();
    require(reportAt && reportAt->is_null() && until && until->is_null() && initial.get<std::int64_t>("updatedAt").take_value().has_value(), "new device must have nullable report deadlines and a numeric update time");
    co_await latest::initializeDevice(redis, kChannels, "device-b", "code-device-b");
    co_await expectMessage(subscription, channel, "device-b");
    require((co_await field(redis, service::message::telemetry::runtimeKey("device-b"), "device_code")) == "code-device-b", "initialization did not persist the second device");
    co_await expectQuiet(redis, subscription, channel);

    // device-c has no runtime projection, so the batch must leave it untouched.
    co_await latest::update(redis, kChannels, { report("device-a", now), report("device-a", now + 1), report("device-c", now) });
    co_await expectMessage(subscription, channel, "device-a");
    require((co_await field(redis, service::message::telemetry::runtimeKey("device-a"), "state")) == "online" && (co_await field(redis, service::message::telemetry::runtimeKey("device-a"), "last_report_at_ms")) == std::to_string(now + 1) && !(co_await field(redis, service::message::telemetry::latestKey("device-a"), "pressure")).empty(), "update notification did not expose committed latest telemetry");
    require(!(co_await redis.exists(service::message::telemetry::runtimeKey("device-c"))) && !(co_await redis.exists(service::message::telemetry::latestKey("device-c"))), "unconfigured device acquired a realtime projection");
    co_await expectQuiet(redis, subscription, channel);

    // A stale report touches nothing and publishes nothing.
    const auto pressure = co_await field(redis, service::message::telemetry::latestKey("device-a"), "pressure");
    co_await latest::update(redis, kChannels, { report("device-a", now - 600000) });
    co_await expectQuiet(redis, subscription, channel);
    require((co_await field(redis, service::message::telemetry::latestKey("device-a"), "pressure")) == pressure && (co_await field(redis, service::message::telemetry::runtimeKey("device-a"), "last_report_at_ms")) == std::to_string(now + 1), "older report changed persisted telemetry");

    // The cached SHA survives a flushed script cache: NOSCRIPT reloads and retries once.
    (void)co_await redis.command("SCRIPT", "FLUSH");
    co_await latest::update(redis, kChannels, { report("device-b", now + 2) });
    co_await expectMessage(subscription, channel, "device-b");
    require((co_await field(redis, service::message::telemetry::runtimeKey("device-b"), "last_report_at_ms")) == std::to_string(now + 2), "script-cache recovery did not persist the report");
    co_await expectQuiet(redis, subscription, channel);

    co_await latest::update(redis, kChannels, { report("device-b", now + 4), report("device-a", now + 3), report("device-a", now + 3) });
    co_await expectMessage(subscription, channel, "device-a,device-b");
    require((co_await field(redis, service::message::telemetry::runtimeKey("device-a"), "last_report_at_ms")) == std::to_string(now + 3) && (co_await field(redis, service::message::telemetry::runtimeKey("device-b"), "last_report_at_ms")) == std::to_string(now + 4), "multi-device batch notification did not expose every persisted report");
    co_await expectQuiet(redis, subscription, channel);

    // Lua cjson numbers are doubles: derived value_text must retain uint64 and
    // FLOAT32 quantization, while generic wire SIGNED/UNSIGNED must not replace
    // the configured physical output width.
    (void)co_await redis.hset(service::message::telemetry::latestKey("device-a"), "wide", R"({"dataType":"UINT64","access":"ro"})");
    auto typed = report("device-a", now + 5);
    typed.source = "derived";
    typed.valuesJson = R"({"values":{"wide":{"value":18446744073709549568,"value_text":"18446744073709549568","dataType":"UNSIGNED","derived":true,"quality":"good"},"float":{"value":0.10000000149011612,"value_text":"0.10000000149011612","dataType":"FLOAT32","derived":true,"quality":"good"}}})";
    co_await latest::update(redis, kChannels, { typed });
    co_await expectMessage(subscription, channel, "device-a");
    const auto wideText = co_await field(redis, service::message::telemetry::latestKey("device-a"), "wide");
    const auto wide = ruvia::json_value::parse(wideText).value();
    require(wide.get<ruvia::model_string>("value").take_value()->view() == "18446744073709549568" && wide.get<ruvia::model_string>("dataType").take_value()->view() == "UINT64", "derived latest value lost integer precision or configured width");
    const auto floatText = co_await field(redis, service::message::telemetry::latestKey("device-a"), "float");
    const auto floatValue = ruvia::json_value::parse(floatText).value();
    require(floatValue.get<ruvia::model_string>("value").take_value()->view() == "0.10000000149011612", "FLOAT32 latest text was rounded a second time");
    co_await expectQuiet(redis, subscription, channel);

    // Successive derived outputs can share one observation time; consumers may
    // apply them out of order. The later publication sequence must stay latest.
    auto complete = report("device-a", now + 6);
    complete.source = "derived";
    complete.sequence = service::telemetry::contract::streamSequence("1700000000000-10");
    complete.valuesJson = R"({"values":{"sum":{"value":16,"value_text":"16","derived":true,"quality":"good"}}})";
    auto partial = complete;
    partial.sequence = service::telemetry::contract::streamSequence("1700000000000-9");
    partial.valuesJson = R"({"values":{"sum":{"value":null,"derived":true,"quality":"missing"}}})";
    co_await latest::update(redis, kChannels, { complete });
    co_await expectMessage(subscription, channel, "device-a");
    co_await latest::update(redis, kChannels, { partial });
    co_await expectMessage(subscription, channel, "device-a");
    const auto sum = ruvia::json_value::parse(co_await field(redis, service::message::telemetry::latestKey("device-a"), "sum")).value();
    require(sum.get<ruvia::model_string>("value").take_value()->view() == "16" && sum.get<ruvia::model_string>("quality").take_value()->view() == "good", "an earlier publication at the same observation time replaced the latest derived value");
    auto replacement = complete;
    replacement.sequence = service::telemetry::contract::streamSequence("1700000000001-0");
    replacement.valuesJson = R"({"values":{"sum":{"value":17,"value_text":"17","derived":true,"quality":"good"}}})";
    co_await latest::update(redis, kChannels, { replacement });
    co_await expectMessage(subscription, channel, "device-a");
    const auto replaced = ruvia::json_value::parse(co_await field(redis, service::message::telemetry::latestKey("device-a"), "sum")).value();
    require(replaced.get<ruvia::model_string>("value").take_value()->view() == "17", "a later publication at the same observation time did not replace the latest value");

    // 普通采集点没有派生 value_text，仍须按原始数字文本写入，目录之外的点不应出现。
    const auto latestKey = service::message::telemetry::latestKey("device-a");
    (void)co_await redis.hset(latestKey, "_element_ids", R"({"counter":true,"level":true,"switch":true})", "switch", R"({"visible":false,"dataType":"BOOL","access":"rw","sort":4})");
    auto raw = report("device-a", now + 7);
    raw.valuesJson = R"({"values":{"counter":{"value":18446744073709551615},"level":{"value":1.230000000000000123e-20},"switch":{"value":false,"visible":true},"removed":{"value":2}}})";
    co_await latest::update(redis, kChannels, { raw });
    co_await expectMessage(subscription, channel, "device-a");
    const auto counter = ruvia::parse_json<service::message::telemetry::LatestPoint>(co_await field(redis, latestKey, "counter")).value();
    const auto level = ruvia::parse_json<service::message::telemetry::LatestPoint>(co_await field(redis, latestKey, "level")).value();
    const auto flag = ruvia::parse_json<service::message::telemetry::LatestPoint>(co_await field(redis, latestKey, "switch")).value();
    require(counter.get<"value">()->view() == R"("18446744073709551615")" && level.get<"value">()->view() == R"("1.230000000000000123e-20")", "non-derived values lost their original digits");
    require(flag.get<"value">()->view() == R"("0")" && flag.get<"visible">() == false && flag.get<"access">()->view() == "rw" && flag.get<"sort">() == 4, "a report overrode configured visibility, access or BOOL type");
    require(!(co_await redis.hget(latestKey, "removed")), "report restored an unconfigured point");

    // Repeated partial reports must merge in order, even when an older
    // observation contributes only a point absent from a newer report.
    const auto runtimeKey = service::message::telemetry::runtimeKey("device-a");
    (void)co_await redis.command("PEXPIRE", latestKey, "60000");
    (void)co_await redis.command("PEXPIRE", runtimeKey, "60000");
    auto next = report("device-a", now + 10);
    next.valuesJson = R"({"values":{"counter":{"value":77,"name":"A","unit":"m"},"switch":{"value":true}}})";
    auto older = report("device-a", now + 9);
    older.valuesJson = R"({"values":{"counter":{"value":33},"level":{"value":55}}})";
    auto newest = report("device-a", now + 11);
    newest.valuesJson = R"({"values":{"counter":{"value":88},"switch":{"value":"false"}}})";
    co_await latest::update(redis, kChannels, { next, older, newest });
    co_await expectMessage(subscription, channel, "device-a");
    const auto merged = ruvia::parse_json<service::message::telemetry::LatestPoint>(co_await field(redis, latestKey, "counter")).value();
    require(merged.get<"value">()->view() == R"("88")" && merged.get<"name">()->view() == "A" && merged.get<"unit">()->view() == "m", "partial update lost earlier metadata");
    const auto late = ruvia::parse_json<service::message::telemetry::LatestPoint>(co_await field(redis, latestKey, "level")).value();
    require(late.get<"value">()->view() == R"("55")" && late.get<"observedAt">() == now + 9 && (co_await field(redis, runtimeKey, "last_report_at_ms")) == std::to_string(now + 11), "late point missing or device freshness regressed");
    require((co_await redis.command<std::int64_t>("PTTL", latestKey)) > 0 && (co_await redis.command<std::int64_t>("PTTL", runtimeKey)) > 0, "projection replaced hash TTLs");

    // Revoke a previously active field and change another one's metadata.
    (void)co_await redis.hset(latestKey, "_element_ids", R"({"level":true,"switch":true})", "switch", R"({"visible":false,"access":"ro","dataType":"BOOL","sort":7})");
    const auto before = co_await field(redis, latestKey, "counter");
    auto refreshed = report("device-a", now + 12);
    refreshed.valuesJson = R"({"values":{"counter":{"value":99},"switch":{"value":true,"visible":true},"level":{"value":"a\"b","unit":"cm","name":"quoted \"name\""}}})";
    co_await latest::update(redis, kChannels, { refreshed, newest });
    co_await expectMessage(subscription, channel, "device-a");
    const auto changed = ruvia::parse_json<service::message::telemetry::LatestPoint>(co_await field(redis, latestKey, "switch")).value();
    require(changed.get<"access">()->view() == "ro" && changed.get<"visible">() == false && changed.get<"value">()->view() == R"("1")" && changed.get<"sort">() == 7, "report restored revoked access or stale BOOL metadata");
    require((co_await field(redis, latestKey, "counter")) == before, "removed field was updated after revocation");
    auto escaped = report("device-a", now + 13);
    escaped.valuesJson = R"({"values":{"level":{"value":"new"}}})";
    co_await latest::update(redis, kChannels, { escaped });
    co_await expectMessage(subscription, channel, "device-a");
    const auto text = ruvia::parse_json<service::message::telemetry::LatestPoint>(co_await field(redis, latestKey, "level")).value();
    require(text.get<"name">()->view() == "quoted \"name\"" && text.get<"unit">()->view() == "cm" && text.get<"value">()->view() == R"("new")", "escaped metadata was dropped on the next observation");

    // A wide report and following partial reports exceed one script. A single
    // publication must cover all slices and both ends of the ordered input.
    auto wideReport = report("device-b", now + 20);
    wideReport.valuesJson = R"({"values":{)";
    for (int i = 0; i != 300; ++i) {
        if (i) {
            wideReport.valuesJson += ',';
        }
        wideReport.valuesJson += "\"p" + std::to_string(i) + "\":{\"value\":" + std::to_string(i) + "}";
    }
    wideReport.valuesJson += "}}";
    std::vector<service::message::ParsedDeviceMessage> reports;
    reports.push_back(std::move(wideReport));
    for (int i = 0; i != 40; ++i) {
        auto item = report("device-b", now + 19);
        item.valuesJson = R"({"values":{"p0":{"value":-1},"other":{"value":)" + std::to_string(i) + "}}}";
        item.sequence = service::telemetry::contract::streamSequence("1700000000010-" + std::to_string(i));
        reports.push_back(std::move(item));
    }
    reports.push_back(report("device-a", now + 21));
    co_await latest::update(redis, kChannels, reports);
    co_await expectMessage(subscription, channel, "device-a,device-b");
    co_await expectQuiet(redis, subscription, channel);
    const auto bKey = service::message::telemetry::latestKey("device-b");
    for (const auto& [name, expected] : std::vector<std::pair<std::string, std::string>>{ { "p0", "0" }, { "p299", "299" }, { "other", "39" } }) {
        const auto point = ruvia::parse_json<service::message::telemetry::LatestPoint>(co_await field(redis, bKey, name)).value();
        require(service::message::telemetry::latestPointText(point) == expected, "wide or out-of-order report lost a field");
    }

    auto large = report("device-b", now + 22);
    const std::string data(36000, 'x');
    large.valuesJson = R"({"values":{"first":{"value":")" + data + R"("},"second":{"value":")" + data + R"("},"_element_ids":{"value":"bad"}}})";
    co_await latest::update(redis, kChannels, { large });
    co_await expectMessage(subscription, channel, "device-b");
    for (const auto* id : { "first", "second" }) {
        const auto point = ruvia::parse_json<service::message::telemetry::LatestPoint>(co_await field(redis, bKey, id)).value();
        require(service::message::telemetry::latestPointText(point) == data, "large point was truncated in the latest projection");
    }
    require(!(co_await redis.hget(bKey, "_element_ids")), "a data field replaced the projection directory");

    // A wrong key type anywhere in a script must fail before its first write.
    const auto bRuntime = service::message::telemetry::runtimeKey("device-b");
    const auto saved = co_await field(redis, bRuntime, "last_report_at_ms");
    (void)co_await redis.hset(service::message::telemetry::runtimeKey("device-c"), "device_id", "device-c");
    (void)co_await redis.set(service::message::telemetry::latestKey("device-c"), "wrong-type");
    bool failed = false;
    try {
        co_await latest::update(redis, kChannels, { report("device-b", now + 50), report("device-c", now + 51) });
    } catch (const ruvia::redis_error& error) {
        failed = error.code() == ruvia::backend_error_code::command_failed;
    }
    require(failed && (co_await field(redis, bRuntime, "last_report_at_ms")) == saved, "invalid latest hash partially committed a batch");
    co_await expectQuiet(redis, subscription, channel);

    // Due online deadline: claim, mark stale and publish the expired id once.
    (void)co_await redis.hset(service::message::telemetry::runtimeKey("device-a"), "online_until_ms", "1");
    (void)co_await redis.zadd(latest::onlineDeadlinesKey(), 1.0, "device-a");
    co_await latest::expireStale(redis, kChannels);
    co_await expectMessage(subscription, channel, "device-a");
    require((co_await field(redis, service::message::telemetry::runtimeKey("device-a"), "state")) == "offline" && (co_await field(redis, service::message::telemetry::runtimeKey("device-a"), "state_reason")) == "data_stale", "expiry notification preceded persisted stale state");
    co_await latest::expireStale(redis, kChannels);
    co_await expectQuiet(redis, subscription, channel);

    // A renewed deadline is re-armed instead of expired.
    (void)co_await redis.zadd(latest::onlineDeadlinesKey(), 1.0, "device-b");
    co_await latest::expireStale(redis, kChannels);
    co_await expectQuiet(redis, subscription, channel);
    require((co_await field(redis, service::message::telemetry::runtimeKey("device-b"), "state")) == "online", "renewed device was incorrectly marked stale");

    co_await latest::eraseDevice(redis, kChannels, "device-b");
    co_await expectMessage(subscription, channel, "device-b");
    require(!(co_await redis.exists(service::message::telemetry::runtimeKey("device-b"))) && !(co_await redis.exists(service::message::telemetry::latestKey("device-b"))) && !(co_await redis.zscore(latest::onlineDeadlinesKey(), "device-b")), "erase notification preceded removal of persisted device state");
    co_await expectQuiet(redis, subscription, channel);
}

ruvia::task<void> run(ruvia::event_loop_ref loop, std::uint16_t port) {
    ruvia::redis_config configuration;
    configuration.host_ = "127.0.0.1";
    configuration.port_ = port;
    configuration.tls_.mode_ = ruvia::client_tls_mode::disabled;
    configuration.pool_size_per_worker_ = 1;
    configuration.command_timeout_ = std::chrono::seconds(3);
    ruvia::redis_client client(loop, configuration);
    co_await client.connect();
    std::exception_ptr error;
    try {
        co_await verifyMixedScriptCache(client.executor());
        co_await verifyLatest(client.executor());
    } catch (...) {
        error = std::current_exception();
    }
    co_await client.shutdown();
    if (error) {
        std::rethrow_exception(error);
    }
}

} // namespace

int main() {
    if (std::string_view(IOT_TEST_REDIS_SERVER).empty()) {
        std::cout << "telemetry latest Redis test skipped: redis-server is not installed\n";
        return 77;
    }
    try {
        test::RedisServer redis(IOT_TEST_REDIS_SERVER, IOT_TEST_BUILD_DIRECTORY);
        ruvia::worker_pool pool({ .loop_count_ = 1 });
        pool.start();
        pool.loop(0).submit(run(pool.loop(0), redis.port())).take_value().take_value();
        pool.request_stop();
        pool.join();
        std::cout << "telemetry latest tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "telemetry latest test failed: " << error.what() << '\n';
        return 1;
    }
}
