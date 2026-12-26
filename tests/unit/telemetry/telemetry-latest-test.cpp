#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/worker_pool.h>

#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/features/telemetry/state/state.processor.h"
#include "service/features/telemetry_flow/fanout.processor.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/wake.h"

#include "tests/fixtures/redis/redis_server.fixture.h"
#include "tests/fixtures/telemetry/frame.fixture.h"

namespace {
namespace latest = service::telemetry::latest;
namespace telemetry = service::message::telemetry;

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

service::telemetry::FramePtr frame(test::Decoder& decode, std::string deviceId, std::int64_t at, std::string_view values, std::int64_t received, bool derived) {
    auto input = test::sample("00000000-0000-7000-8000-000000000001", at, std::string(values));
    input.deviceId = std::move(deviceId);
    input.occurredAtMs = received;
    input.source = derived ? "derived" : "edge";
    return decode(input);
}

latest::LiveDelta report(test::Decoder& decode, std::string deviceId, std::int64_t at, std::string_view values, std::int64_t received = 0, bool derived = false) {
    return { frame(decode, std::move(deviceId), at, values, received, derived), derived ? 0 : at, derived ? 0 : at + 200 };
}

latest::persistence::LiveDirectory directory(std::string_view id, std::string_view protocol, std::string_view config) {
    latest::persistence::LiveDirectory row;
    row.set<"id">(id).set<"protocol">(protocol).set<"config">(config);
    return row;
}

std::string display(const telemetry::LiveDevice& device, std::string_view id) {
    const auto* point = device.find(id);
    require(point != nullptr, "configured point missing");
    return telemetry::latestPointText(*point).take_string();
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

void verifyLiveView() {
    latest::LiveView view;
    test::Decoder decode;
    const auto row = directory("a", "Modbus", R"({
        "registers":[{"id":"wide","name":"New name","dataType":"UINT64","unit":"m","group":"flow","decimals":"3"},
                     {"id":"flag","dataType":"BOOL","writable":true,"digits":true},{"id":"empty","decimals":2.0,"writable":"TrUe"}],
        "derivedPoints":[{"id":"sum","dataType":"UINT64","writable":true}],
        "pointOrder":["flag","sum","wide"],"pointVisibility":{"flag":false}})");
    service::telemetry::DeviceState state;
    (void)state.observe(frame(decode, "a", 100, R"({"values":{
        "wide":{"value":18446744073709551615,"name":"old","unit":"cm"},"removed":{"value":9},"flag":{"value":false,"visible":true}}})",
                              100,
                              false),
                        { .onlineWindowMs = 200 });
    (void)state.observe(frame(decode, "a", 150, R"({"values":{"sum":{"value":null,"derived":true,"quality":"missing","dataType":"UNSIGNED"}}})", 150, true), { .onlineWindowMs = 200 });
    const auto http = view.restore(row, &state, view.generation(), 120);
    require(!view.cached("a") && !view.nextDeadline(), "one-time read retained an unsubscribed device");
    require(http->points.size() == 4 && http->points[0].id == "flag" && http->points[1].id == "sum" && http->points[2].id == "wide" && http->points[3].id == "empty" && !http->find("removed"), "directory order or removal changed");
    const auto& wide = http->points[2];
    require(wide.name() == "New name" && wide.unit() == "m" && wide.group == "flow" && wide.decimals == 3 && wide.reading.frame->layout->source == "edge", "stale checkpoint overwrote configuration or lost provenance");
    require(display(*http, "wide") == "18446744073709551615" && display(*http, "flag") == "0", "checkpoint rounded a UINT64 or changed BOOL display");
    require(!http->points[0].visible() && http->points[0].writable && !http->points[1].writable && http->points[1].dataType() == "UINT64", "sample widened permissions or changed a derived type");
    require(http->points[0].decimals == -1 && http->points[3].decimals == -1 && http->points[3].writable, "invalid precision or legacy writable text changed directory semantics");
    require(static_cast<bool>(http->points[1].reading) && !http->points[3].reading && display(*http, "empty") == "-" && display(*http, "sum") == "-", "explicit null was not distinguished from an absent reading");

    int wakes = 0;
    view.setWake([&] {
        ++wakes;
    });
    auto page = view.subscribe();
    auto detail = view.subscribe();
    const std::string_view all[]{ "a", "b" };
    const std::string_view one[]{ "a" };
    page->updateVisible(all);
    detail->updateVisible(one);
    require(view.subscribed("a") && view.subscribed("b"), "first snapshot missed a requested device");
    const auto first = view.restore(row, &state, view.generation(), 120);
    require(view.nextDeadline() == 300 && wakes == 1, "initial online deadline not scheduled");
    const latest::LiveDelta batch[]{
        report(decode, "a", 140, R"({"values":{"wide":{"value":123},"removed":{"value":1}}})"),
        report(decode, "a", 110, R"({"values":{"wide":{"value":1},"flag":{"value":true,"visible":true}}})"),
        report(decode, "a", 150, R"({"values":{"sum":{"value":18446744073709549568,"dataType":"UNSIGNED","derived":true}}})", 161, true),
        report(decode, "a", 150, R"({"values":{"sum":{"value":null,"quality":"missing","derived":true}}})", 160, true),
        report(decode, "unknown", 500, R"({"values":{}})")
    };
    view.update(batch, view.generation());
    const auto current = view.cached("a");
    require(display(*first, "wide") == "18446744073709551615" && display(*current, "wide") == "123" && !current->find("removed"), "delta overwrote a reader's snapshot or resurrected a deleted point");
    require(display(*current, "sum") == "18446744073709549568" && current->find("sum")->dataType() == "UINT64", "same-time derived update lost ordering or precision");
    require(display(*current, "flag") == "1" && !current->find("flag")->visible() && current->lastReportAtMs == 140 && !view.cached("unknown"), "partial report lost a point or derived calculation advanced freshness");
    require(view.expire(300).empty() && view.nextDeadline() == 340, "previous deadline expired a renewed subscription");
    require(view.expire(340) == std::vector<std::string>{ "a" } && view.expire(341).empty() && !view.cached("a")->online(340) && display(*view.cached("a"), "wide") == "123", "expiry was duplicated or cleared the last reading");
    const latest::LiveDelta activity[]{ report(decode, "a", 400, R"({"values":{}})") };
    view.update(activity, view.generation());
    require(view.nextDeadline() == 600 && view.cached("a")->online(450), "empty activity failed to rearm online status");
    const auto other = directory("b", "Modbus", R"({"registers":[]})");
    (void)view.restore(other, nullptr, view.generation(), 450);
    const latest::LiveDelta unaffected[]{ report(decode, "b", 410, R"({"values":{}})") };
    view.update(unaffected, view.generation());
    const auto started = view.generation();
    const std::vector<std::string> changed{ "a" };
    view.invalidate(changed);
    require(!view.cached("a") && view.cached("b") && view.nextDeadline() == 610, "targeted invalidation dropped another device or retained a stale timer");
    require(view.expire(610) == std::vector<std::string>{ "b" } && !view.nextDeadline(), "unrelated online timer was lost or fired twice");
    (void)view.restore(row, &state, started, 150);
    require(!view.cached("a"), "an in-flight checkpoint repopulated an invalidated entry");
    const auto recovering = view.generation();
    const latest::LiveDelta pending[]{
        report(decode, "a", 510, R"({"values":{"wide":{"value":0.10000000149011612},"removed":{"value":8}}})", 510),
        report(decode, "a", 509, R"({"values":{"wide":{"value":8},"sum":{"value":999}}})", 511)
    };
    view.update(pending, recovering);
    const auto rebuilt = view.restore(row, &state, recovering, 550);
    require(display(*rebuilt, "wide") == "0.10000000149011612" && display(*rebuilt, "sum") == "999" && !rebuilt->find("removed") && view.nextDeadline() == 710, "racing partial deltas were lost or restored points outside the checkpoint directory");
    view.invalidate();
    require(!view.cached("a") && !view.nextDeadline() && view.subscribed("a"), "reconnect kept stale data or discarded active readers");
    const auto replacement = directory("a", "MQTT", R"({"points":[]})");
    const auto recovered = view.restore(replacement, nullptr, view.generation(), 450);
    require(recovered->points.empty() && !recovered->online(450), "empty replacement catalog recovered removed values");
    page->updateVisible({}, &changed);
    require(view.subscribed("a") && view.subscribed("b"), "one viewer's revocation interrupted another reader");
    detail.reset();
    require(!view.cached("a") && !view.subscribed("a"), "last reader did not release its device");
    page.reset();
    require(!view.subscribed("b"), "stream closure retained its scope");
}

void verifyLiveInterests() {
    auto hub = std::make_shared<service::live::LiveHub>();
    hub->configureChannels("auth");
    const service::telemetry::LiveEndpoint endpoint{ {}, hub, hub->trackSubscribers("realtime"), hub->trackSubscribers("history") };
    latest::LiveView view;
    view.setInterests(endpoint.devices);
    int deadlineWakes = 0;
    view.setWake([&] {
        ++deadlineWakes;
    });
    test::Decoder decode;
    service::telemetry::Changes batch{
        { report(decode, "a", 100, R"({"values":{"x":{"value":1}}})"),
          report(decode, "b", 101, R"({"values":{"x":{"value":2}}})"),
          report(decode, "a", 102, R"({"values":{"x":{"value":3}}})") },
        "a,b",
        "b"
    };
    auto history = hub->subscribe({ "history" }, {}, {}, {});
    const auto onlyHistory = endpoint.audience(batch);
    require(onlyHistory.history && !onlyHistory.realtime && !onlyHistory.generation, "history reader requested realtime frames");
    require(endpoint.audience({ {}, "*", {} }).empty(), "realtime-only commit woke history reader");
    auto realtime = hub->subscribe({ "realtime" }, "user", "session", {});
    const auto both = endpoint.audience(batch);
    require(both.realtime && both.history && !both.generation, "SSE before visible-device registration lost a topic or requested frames");
    history.reset();
    require(endpoint.audience(batch).realtime && endpoint.audience({ {}, {}, "*" }).empty(), "realtime-only reader requested history");
    auto page = view.subscribe();
    auto detail = view.subscribe();
    const std::string_view a[]{ "a" };
    const std::string_view all[]{ "a", "b" };
    const std::string_view unrelated[]{ "c" };
    page->updateVisible(unrelated);
    require(!deadlineWakes, "registering readers without online deadlines woke maintenance");
    const auto none = endpoint.devices->filterDeltas(batch.deltas);
    require(none && none->empty() && endpoint.audience(batch).realtime, "unrelated frames should be dropped without suppressing SSE IDs");
    page->updateVisible(a);
    detail->updateVisible(a);
    const auto initial = endpoint.audience(batch);
    const auto selected = endpoint.devices->filterDeltas(batch.deltas);
    require(initial.generation && selected && selected->size() == 2 && selected->front().frame == batch.deltas.front().frame && selected->back().frame == batch.deltas.back().frame, "selection lost report order or included an unrelated device");
    view.update(*selected, initial.generation);
    const auto row = directory("a", "Modbus", R"({"registers":[{"id":"x"}]})");
    require(display(*view.restore(row, nullptr, initial.generation, 150), "x") == "3", "selection lost a concurrent delta before the first snapshot");
    require(deadlineWakes == 1 && view.nextDeadline() == 302, "first subscribed snapshot failed to wake online expiry");
    page->updateVisible(all);
    require(!endpoint.devices->filterDeltas(batch.deltas), "a fully visible batch was not shared");
    const std::vector<std::string> checked{ "a" };
    page->updateVisible({}, &checked);
    require(!endpoint.devices->filterDeltas(batch.deltas), "partial revocation dropped a shared interest");
    detail.reset();
    const auto remaining = endpoint.devices->filterDeltas(batch.deltas);
    require(remaining && remaining->size() == 1 && remaining->front().frame == batch.deltas[1].frame, "last release kept stale frames or lost unrelated visibility");
    page->updateVisible(a);
    view.update(*selected, initial.generation);
    require(display(*view.restore(row, nullptr, view.generation(), 150), "x") == "-", "queued frames crossed a subscription lifetime");
    const auto queued = endpoint.audience(batch);
    view.invalidate();
    view.update(*selected, queued.generation);
    require(display(*view.restore(row, nullptr, view.generation(), 150), "x") == "-", "reconnect allowed stale frames to refill a discarded snapshot");
    view.update(*selected, endpoint.audience(batch).generation);
    require(display(*view.cached("a"), "x") == "3", "invalidation dropped the active device subscription");
    auto delivery = view.subscribe();
    delivery->include(a);
    delivery->include(unrelated);
    page.reset();
    realtime.reset();
    const auto recheck = endpoint.audience({ {}, "a", {} });
    require(recheck.generation && !recheck.realtime && !recheck.history, "lost commit reply left a delivery-only view stale");
    require(endpoint.audience({ {}, {}, "a" }).empty(), "history repair invalidated a realtime-only view");
    realtime = hub->subscribe({ "realtime" }, "user", "session", {});
    auto sameTime = report(decode, "a", 102, R"({"values":{"x":{"value":4}}})", 150);
    sameTime.reportId = ruvia::uuid{ "00000000-0000-7000-8000-000000000002" };
    view.requireReport("a", *sameTime.reportId);
    require(!view.cached("a"), "delivery raced ahead of its frame and reused an earlier value at the same timestamp");
    view.update(std::span(&sameTime, 1), endpoint.audience(batch).generation);
    const auto snapshot = view.restore(row, nullptr, view.generation(), 150);
    view.requireReport("a", *sameTime.reportId);
    require(view.cached("a") == snapshot && display(*snapshot, "x") == "4", "delivery failed to reuse the applied report");
    delivery->updateVisible({});
    require(!view.subscribed("a") && !view.subscribed("c"), "delivery kept subscriptions across a target change");
    require(!endpoint.audience(batch).generation && endpoint.audience(batch).realtime, "unregistered realtime reader lost its ID notifications");
    hub->dispatch("auth", "session:session");
    require(realtime->revoked() && !endpoint.wanted(), "revoked connection kept a telemetry interest");
    realtime.reset();
    require(!endpoint.wanted(), "revoked subscriber released a topic twice");
}

ruvia::task<void> verifyOverflow(ruvia::worker_ref worker, ruvia::worker_ref peer) {
    auto hub = std::make_shared<service::live::LiveHub>();
    const auto realtime = hub->subscribe({ "realtime" }, {}, {}, {});
    const auto history = hub->subscribe({ "history" }, {}, {}, {});
    latest::LiveView view;
    const auto subscription = view.subscribe();
    const std::string_view ids[]{ "a" };
    subscription->updateVisible(ids);
    const auto row = directory("a", "Modbus", R"({"registers":[{"id":"x"}]})");
    const auto generation = view.generation();
    (void)view.restore(row, nullptr, generation, 100);

    const auto wake = std::make_shared<service::infra::WakeLatch>(worker);
    const auto overflow = std::make_shared<service::telemetry::LiveEndpoint::Overflow>();
    overflow->bind(worker, wake);
    // 本轮返回前普通队列无法消费。失效唤醒不能再依赖同一个队列。
    const auto post = [&] {
        return worker.post([hub] {
            hub->notifySubscribers("other", "a");
        });
    };
    require(post().accepted() && post().accepted() && post() == ruvia::post_status::queue_full, "failed to fill the target Worker queue");
    overflow->signal({ false, true, 0 });
    overflow->signal({ false, false, generation });
    overflow->signal({ false, true, 0 });
    require((co_await wake->wait({ .timeout_ = std::chrono::seconds(2) })) == ruvia::wait_status::value, "full Worker lost the invalidation wake");
    overflow->flush(view, *hub, "realtime", "history");
    require(!view.cached("a") && view.subscribed("a"), "dropped deltas left a stale snapshot or discarded the reader");
    const auto refresh = realtime->drain();
    const auto reload = history->drain();
    require(refresh.size() == 1 && refresh.front().second.empty() && reload.size() == 1 && reload.front().second.empty(), "overflow failed to merge topic-wide refreshes");

    test::Decoder decode;
    const latest::LiveDelta old[]{ report(decode, "a", 100, R"({"values":{"x":{"value":1}}})") };
    view.update(old, generation);
    const auto restored = view.restore(row, nullptr, view.generation(), 100);
    require(display(*restored, "x") == "-", "pre-overflow frames crossed an invalidation");
    const auto posted = peer.post([overflow] {
        overflow->signal({ false, true, 0 });
    });
    require(posted.accepted(), "peer rejected a history refresh");
    require((co_await wake->wait({ .timeout_ = std::chrono::seconds(2) })) == ruvia::wait_status::value && worker.is_current(), "second overflow failed to wake the owning Worker");
    overflow->flush(view, *hub, "realtime", "history");
    require(view.cached("a") == restored && realtime->drain().empty() && history->drain().size() == 1, "history-only overflow discarded the realtime view");
}

void verifyQueueFull() {
    ruvia::worker_pool pool({ .loop_count_ = 2, .queue_capacity_ = 2 });
    pool.start();
    const auto target = pool.loop(0);
    const auto peer = pool.loop(1);
    target.submit(verifyOverflow(target.worker(), peer.worker())).take_value().take_value();
    pool.request_stop();
    pool.join();
}

void verifyProtocols() {
    latest::LiveView view;
    auto row = directory("sl", "SL651", R"({"pointOrder":["write","read"],"funcs":[
        {"id":"read","dir":"UP","elements":[{"id":"shared","name":"old"},{"id":"read"}]},
        {"id":"write","dir":"DOWN","elements":[{"id":"shared","name":"new","encode":"BCD","digits":2},{"id":"photo","encode":"JPEG"}],"responseElements":[{"id":"response"}]}]})");
    row.set<"io_config">(R"({"points":[{"id":"unbound"},{"id":"analog","unit":"mA"},{"id":"switch"}],"derivedPoints":[{"id":"local","valueType":"boolean"}]})")
        .set<"bindings">(R"({"switch":"DO","analog":"AI"})")
        .set<"derived_config">(R"({"derivedPoints":[{"id":"cross"}]})");
    const auto device = view.restore(row, nullptr, view.generation(), 0);
    require(device->points.size() == 8 && device->points.front().name() == "new" && device->points.front().decimals == 2 && device->points.front().writable && device->points[3].id == "read", "SL651 reused ID or function order changed");
    require(!device->find("photo")->writable && !device->find("response")->writable && !device->find("unbound"), "media, response or unbound IO exposed control access");
    require(device->find("analog")->dataType() == "DOUBLE" && device->find("switch")->writable && device->find("local")->dataType() == "BOOL" && device->points.back().id == "cross", "bound IO, local or cross-source derived metadata lost");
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
    try {
        verifyLiveView();
        verifyLiveInterests();
        verifyQueueFull();
        verifyProtocols();
        if (std::string_view(IOT_TEST_REDIS_SERVER).empty()) {
            std::cout << "Live View tests passed; Redis script test skipped: redis-server is not installed\n";
            return 77;
        }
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
