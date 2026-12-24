#include <chrono>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_pool.h>

#include "service/features/collector/mqtt/mqtt.entity.h"
#include "service/features/collector/mqtt/session_store.processor.h"

#include "tests/fixtures/redis/redis_server.fixture.h"

namespace {
using namespace service::collector::mqtt;

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

ruvia::task<void> expectRejected(SessionWriter& writer, SessionIdentity identity, SessionChanges changes) {
    try {
        co_await writer.commit(identity, std::move(changes));
    } catch (const ruvia::redis_error&) {
        co_return;
    }
    throw std::runtime_error("stale or reassigned MQTT session updated the journal");
}

ruvia::task<void> verifyRecovery(const ruvia::redis_executor& redis) {
    SessionWriter writer(redis);
    const SessionIdentity first{ "client-a", "link:broker", "conn-a" };
    require((co_await loadSession(redis, first)).empty(), "unexpected MQTT journal");
    SessionChanges initial{ true, { { "binding", std::string(first.binding) }, { "r7", "pending" }, { "r8", "pending" } } };
    co_await writer.commit(first, std::move(initial));

    const SessionIdentity replacement{ first.brokerIdentity, first.binding, "conn-b" };
    require((co_await loadSession(redis, replacement)).at("r7") == "pending", "reconnect lost pending MQTT delivery");
    co_await writer.commit(first, {});
    const SessionIdentity peer{ "client-b", "link:second", "conn-c" };
    require((co_await loadSession(redis, peer)).empty(), "another broker inherited MQTT deliveries");
    const SessionIdentity other{ "client-c", "link:third", "conn-d" };
    require((co_await loadSession(redis, other)).empty(), "another client inherited MQTT deliveries");

    // 三条连接在首个请求挂起期间提交。中间的旧连接失败不能阻断前后两个会话。
    ruvia::task_group writes(redis.worker());
    SessionChanges topics{ .reset = true };
    for (unsigned i = 0; i < 600; ++i) {
        topics.fields.emplace("t:device/" + std::to_string(i), "1");
    }
    writes.spawn(writer.commit(peer, std::move(topics)));
    writes.spawn(writer.commit(replacement, { false, { { "r7", "" }, { "s22", "1" } } }));
    writes.spawn(expectRejected(writer, first, { .reset = true }));
    writes.spawn(writer.commit(other, { true, { { "r3", "third-publish" } } }));
    co_await writes.join();
    const auto remaining = co_await loadSession(redis, replacement);
    require(!remaining.contains("r7") && remaining.at("r8") == "pending" && remaining.at("s22") == "1", "MQTT acknowledgement or stale clear damaged the active journal");
    require((co_await loadSession(redis, other)).at("r3") == "third-publish", "stale connection prevented an independent MQTT commit");
    const auto subscriptions = co_await loadSession(redis, peer);
    require(subscriptions.size() == 601 && subscriptions.at("t:device/599") == "1", "large subscription checkpoint was truncated");

    SessionChanges unsubscribe;
    for (const auto& [field, value] : subscriptions) {
        if (field.starts_with("t:")) {
            unsubscribe.fields[field] = {};
        }
    }
    co_await writer.commit(peer, std::move(unsubscribe));
    const auto cleared = co_await loadSession(redis, peer);
    require(cleared.size() == 1 && cleared.at("binding") == peer.binding, "retired MQTT topics survived an unsubscribe checkpoint");
    const auto key = sessionKey(peer.brokerIdentity);
    (void)co_await redis.command("EXPIRE", key, "60");
    SessionChanges renew{ false, { { "binding", std::string(peer.binding) } } };
    co_await writer.commit(peer, std::move(renew));
    require((co_await redis.command("TTL", key)).integer() > 7 * 86400, "keepalive did not extend the journal beyond the broker queue lifetime");

    const SessionIdentity changed{ first.brokerIdentity, "other:broker", "conn-e" };
    const auto prior = co_await loadSession(redis, changed);
    require(prior.size() == 1 && prior.at("binding") == first.binding, "another binding inherited MQTT deliveries");
    SessionChanges overwrite{ true, { { "binding", std::string(changed.binding) } } };
    co_await expectRejected(writer, changed, std::move(overwrite));
    co_await writer.commit(changed, { .reset = true });
    require((co_await loadSession(redis, changed)).empty(), "clean CONNECT retained the old MQTT session");
}

ruvia::task<void> verifySession(ruvia::event_loop_ref loop, std::uint16_t port) {
    ruvia::redis_config configuration;
    configuration.host_ = "127.0.0.1";
    configuration.port_ = port;
    configuration.tls_.mode_ = ruvia::client_tls_mode::disabled;
    configuration.pool_size_per_worker_ = 1;
    configuration.command_timeout_ = std::chrono::seconds(3);
    ruvia::redis_client client(loop, configuration);
    co_await client.connect();
    std::exception_ptr failure;
    try {
        const auto redis = client.executor();
        co_await verifyRecovery(redis);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await client.shutdown();
    if (failure) {
        std::rethrow_exception(failure);
    }
}
} // namespace

int main() {
    if (std::string_view(IOT_TEST_REDIS_SERVER).empty()) {
        std::cout << "MQTT journal test skipped: redis-server is not installed\n";
        return 77;
    }
    try {
        test::RedisServer redis(IOT_TEST_REDIS_SERVER, IOT_TEST_BUILD_DIRECTORY);
        ruvia::worker_pool pool({ .loop_count_ = 1 });
        pool.start();
        pool.loop(0).submit(verifySession(pool.loop(0), redis.port())).take_value().take_value();
        pool.request_stop();
        pool.join();
        std::cout << "MQTT journal recovery passed\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
