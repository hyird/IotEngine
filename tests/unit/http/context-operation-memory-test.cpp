#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <memory_resource>
#include <span>
#include <string>
#include <thread>

#include <ruvia/app.h>
#include <ruvia/controller.h>
#include <ruvia/db_client.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_query.h>
#include <ruvia/event_loop_ref.h>
#include <ruvia/http_client.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/worker_pool.h>

#include "service/middleware/request_context.h"

#include "tests/fixtures/database/database.fixture.h"
#include "tests/fixtures/redis/redis_reply.fixture.h"

namespace {

RUVIA_MODEL(OperationMemoryResult, RUVIA_REQUIRED_FIELD(value, ruvia::model_string));

void check(bool condition, const char* message) {
    if (!condition) {
        std::fprintf(stderr, "%s\n", message);
        std::abort();
    }
}

bool adjacent(const void* first, const void* second) {
    const auto left = reinterpret_cast<std::uintptr_t>(first);
    const auto right = reinterpret_cast<std::uintptr_t>(second);
    return left + 1 == right || right + 1 == left;
}

ruvia::task<void> coldOperationsUseClientStorage(ruvia::event_loop_ref loop, std::uint16_t databasePort, std::uint16_t redisPort) {
    std::array<std::byte, 64 * 1024> buffer{};
    std::pmr::monotonic_buffer_resource request(buffer.data(), buffer.size());

    ruvia::db_config databaseConfig;
    databaseConfig.driver_ = ruvia::db_driver::postgresql;
    databaseConfig.tls_.mode_ = ruvia::client_tls_mode::disabled;
    databaseConfig.port_ = databasePort;
    databaseConfig.connect_timeout_ = std::chrono::seconds(2);
    databaseConfig.command_timeout_ = std::chrono::seconds(2);
    ruvia::db_client database(loop, databaseConfig);
    ruvia::redis_config redisConfig;
    redisConfig.tls_.mode_ = ruvia::client_tls_mode::disabled;
    redisConfig.port_ = redisPort;
    redisConfig.pool_size_per_worker_ = 1;
    ruvia::redis_client redis(loop, redisConfig);
    co_await database.connect();
    co_await redis.connect();
    {
        const auto databaseHandle = database.executor();
        const auto redisHandle = redis.executor();
        for (int index = 0; index != 2000; ++index) {
            const auto* before = request.allocate(1, 1);
            {
                auto operation = databaseHandle.query("SELECT ?", std::string(2048, char('a' + index % 26)));
                (void)operation;
            }
            {
                auto operation = redisHandle.command("SET", "key", std::string(2048, char('a' + index % 26)));
                (void)operation;
            }
            const auto* after = request.allocate(1, 1);
            check(adjacent(before, after), "long lived operation advanced request arena");
        }
        const auto* before = request.allocate(1, 1);
        (void)request.allocate(2048, 1);
        const auto* after = request.allocate(1, 1);
        check(!adjacent(before, after), "arena probe missed an injected request allocation");
        const auto retained = co_await databaseHandle.query("SELECT $1", std::string(2048, 'r'));
        check(retained.front().at("value").as<std::string_view>() == std::string(2048, 'r'), "retained DB result changed");
        for (int index = 0; index != 100; ++index) {
            const auto transient = co_await databaseHandle.query("SELECT $1", std::string(2048, 'x'));
            check(transient.front()[0].as<std::string_view>()->size() == 2048, "DB result value mismatch");
            check(retained.front().at("value").as<std::string_view>() == std::string(2048, 'r'), "later DB query invalidated a retained result");
        }
        for (const bool query : { true, false }) {
            bool rejected = false;
            try {
                if (query) {
                    (void)co_await databaseHandle.query("SELECT fixture_failure");
                } else {
                    (void)co_await databaseHandle.execute("SELECT fixture_failure");
                }
            } catch (const ruvia::db_error& error) {
                rejected = error.code() == ruvia::backend_error_code::command_failed;
            }
            check(rejected, "PostgreSQL statement failure lost its original error");
            const auto recovered = co_await databaseHandle.query("SELECT $1", std::string(2048, 'r'));
            check(recovered.front().at("value").as<std::string_view>() == std::string(2048, 'r'), "PostgreSQL statement failure left its connection unusable");
        }
    }
    co_await redis.shutdown();
    co_await database.shutdown();
}

ruvia::db_statement ownedStatement(char fill) {
    ruvia::db_query query;
    query.select(ruvia::db_expr::value(std::string(2048, fill)));
    return query.compile(ruvia::db_driver::postgresql, ruvia::db_parameter_mode::literal);
}

void resultsRetainOwnedInputs() {
    const auto retainedStatement = ownedStatement('r');
    const auto expected = std::string(retainedStatement.sql());
    check(expected.find(std::string(2048, 'r')) != std::string::npos, "compiled DB result lost owned input");
    for (int index = 0; index != 100; ++index) {
        const auto transient = ownedStatement(char('a' + index % 26));
        check(!transient.sql().empty(), "DB statement result is empty");
        check(retainedStatement.sql() == expected, "retained DB result changed");
    }
    const auto retainedReply = test::redisString("retained");
    for (int index = 0; index != 100; ++index) {
        const auto transient = test::redisString(std::string(2048, char('a' + index % 26)));
        check(transient.string().size() == 2048, "Redis result value mismatch");
        check(retainedReply.string() == "retained", "retained Redis result changed");
    }
    auto copiedReply = retainedReply;
    copiedReply = test::redisString("replacement");
    check(copiedReply.string() == "replacement" && retainedReply.string() == "retained", "Redis result copy did not retain independent storage");
}

class OperationMemoryController final {
  public:
    RUVIA_CONTROLLER_GROUP("/operation-memory")
    RUVIA_ROUTES_BEGIN(OperationMemoryController)
    RUVIA_GET("", probe);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> probe(ruvia::buffered_context& connection) {
        std::array<std::byte, 64 * 1024> buffer{};
        std::pmr::monotonic_buffer_resource arena(buffer.data(), buffer.size());
        for (int index = 0; index != 2000; ++index) {
            const auto* before = arena.allocate(1, 1);
            {
                auto operation = ruvia::db(connection).query("SELECT ?", std::string(2048, 'd'));
                (void)operation;
            }
            {
                auto operation = ruvia::redis(connection).command("SET", "key", std::string(2048, 'r'));
                (void)operation;
            }
            {
                service::middleware::RequestContext request(connection, "memory-test");
                check(request.userId == "memory-test", "request context lost its actor");
            }
            const auto* after = arena.allocate(1, 1);
            check(adjacent(before, after), "operation storage advanced the HTTP request arena");
        }
        const auto* before = arena.allocate(1, 1);
        (void)arena.allocate(2048, 1);
        const auto* after = arena.allocate(1, 1);
        check(!adjacent(before, after), "HTTP arena probe missed an injected request allocation");
        service::middleware::RequestContext request(connection, "memory-test");
        OperationMemoryResult result;
        result.set<"value">("operation storage released");
        co_return connection.json(result);
    }
};

ruvia::task<void> verifyHttpRequest(ruvia::event_loop_ref loop, std::uint16_t port) {
    const auto baseUrl = "http://127.0.0.1:" + std::to_string(port);
    ruvia::http_client client(loop, { .base_url_ = baseUrl, .request_timeout_ = std::chrono::seconds(5) });
    {
        const auto http = client.executor();
        auto responseResult = co_await http.get("/operation-memory").send();
        check(responseResult.has_value(), "operation-memory HTTP request failed");
        auto response = std::move(*responseResult);
        auto bodyResult = co_await response.bytes();
        check(bodyResult.has_value(), "operation-memory HTTP response read failed");
        const auto& body = *bodyResult;
        check(response.status() == ruvia::http_status::ok && body.text() == R"({"value":"operation storage released"})", "serialized result did not survive operation storage release");
    }
    co_await client.shutdown();
}

void requestStorageSurvives() {
    test::PostgreSqlReplyServer database;
    test::RedisReplyServer redis("+PONG\r\n");
    ruvia::db_config databaseConfig;
    databaseConfig.driver_ = ruvia::db_driver::postgresql;
    databaseConfig.port_ = database.port();
    databaseConfig.tls_.mode_ = ruvia::client_tls_mode::disabled;
    ruvia::redis_config redisConfig;
    redisConfig.port_ = redis.port();
    redisConfig.pool_size_per_worker_ = 1;
    redisConfig.tls_.mode_ = ruvia::client_tls_mode::disabled;
    asio::io_context io;
    asio::ip::tcp::acceptor reservation(io, { asio::ip::address_v4::loopback(), 0 });
    const auto port = reservation.local_endpoint().port();
    reservation.close();
    auto& app = ruvia::app();
    std::promise<void> ready;
    auto started = ready.get_future();
    app.append_listener({ .address_ = "127.0.0.1", .service_ = ruvia::http_service{ .port_ = port } })
        .set_workers({ .worker_count_ = 1, .process_signal_handlers_ = ruvia::process_signal_handler_policy::external_owner })
        .install(ruvia::use_db(databaseConfig))
        .install(ruvia::use_redis(redisConfig))
        .add_start_hook([&] {
            ready.set_value();
        });
    std::exception_ptr serverError;
    std::thread serving([&] {
        try {
            app.run();
        } catch (...) {
            serverError = std::current_exception();
            try {
                ready.set_exception(serverError);
            } catch (...) {
            }
        }
    });
    try {
        if (started.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
            throw std::runtime_error("operation memory app startup timed out");
        }
        started.get();
        ruvia::worker_pool clients({ .loop_count_ = 1 });
        clients.start();
        clients.loop(0).submit(verifyHttpRequest(clients.loop(0), port)).take_value().take_value();
        clients.request_stop();
        clients.join();
    } catch (...) {
        app.request_stop();
        serving.join();
        throw;
    }
    app.request_stop();
    serving.join();
    if (serverError) {
        std::rethrow_exception(serverError);
    }
}

} // namespace

int main() {
    try {
        ruvia::worker_pool pool({ .loop_count_ = 1 });
        test::PostgreSqlReplyServer database;
        test::RedisReplyServer redis("+PONG\r\n");
        pool.start();
        pool.loop(0).submit(coldOperationsUseClientStorage(pool.loop(0), database.port(), redis.port())).take_value().take_value();
        pool.request_stop();
        pool.join();
        resultsRetainOwnedInputs();
        requestStorageSurvives();
        return 0;
    } catch (const std::exception& error) {
        std::fprintf(stderr, "%s\n", error.what());
        return 1;
    }
}
