#include <app.h>
#include <array>
#include <controller.h>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <db_executor.h>
#include <db_query.h>
#include <event_loop.h>
#include <future>
#include <http_client.h>
#include <memory_resource>
#include <model_value.h>
#include <redis_executor.h>
#include <span>
#include <string>
#include <thread>

#include "service/middleware/request_context.h"

#include "tests/database.fixture.h"
#include "tests/redis_reply.fixture.h"

namespace {

RUVIA_MODEL(OperationMemoryResult, RUVIA_REQUIRED_FIELD(value, ruvia::string));

void check(bool condition, const char* message) {
    if (!condition) {
        std::fprintf(stderr, "%s\n", message);
        std::abort();
    }
}

class CountingResource final : public std::pmr::memory_resource {
  public:
    std::size_t live() const noexcept { return live_; }

  private:
    void* do_allocate(std::size_t bytes, std::size_t alignment) override {
        auto* value = std::pmr::new_delete_resource()->allocate(bytes, alignment);
        ++live_;
        return value;
    }

    void do_deallocate(void* pointer, std::size_t bytes, std::size_t alignment) override {
        --live_;
        std::pmr::new_delete_resource()->deallocate(pointer, bytes, alignment);
    }

    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }

    std::size_t live_{};
};

bool adjacent(const void* first, const void* second) {
    const auto left = reinterpret_cast<std::uintptr_t>(first);
    const auto right = reinterpret_cast<std::uintptr_t>(second);
    return left + 1 == right || right + 1 == left;
}

ruvia::task<void> coldOperationsUseClientStorage(ruvia::event_loop loop, std::uint16_t databasePort, std::uint16_t redisPort) {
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
        const auto databaseHandle = database.db();
        const auto redisHandle = redis.redis();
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
        check(retained.front()["value"].value() == std::string(2048, 'r'), "retained DB result changed");
        for (int index = 0; index != 100; ++index) {
            const auto transient = co_await databaseHandle.query("SELECT $1", std::string(2048, 'x'));
            check(transient.front()[0].value()->size() == 2048, "DB result value mismatch");
            check(retained.front()["value"].value() == std::string(2048, 'r'), "later DB query invalidated a retained result");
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
            check(recovered.front()["value"].value() == std::string(2048, 'r'), "PostgreSQL statement failure left its connection unusable");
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
    ruvia::task<ruvia::http_response> probe(ruvia::context& connection) {
        std::array<std::byte, 64 * 1024> buffer{};
        std::pmr::monotonic_buffer_resource arena(buffer.data(), buffer.size());
        CountingResource operationStorage;
        for (int index = 0; index != 2000; ++index) {
            const auto* before = arena.allocate(1, 1);
            {
                auto operation = connection.db().query("SELECT ?", std::string(2048, 'd'));
                (void)operation;
            }
            {
                auto operation = connection.redis().command("SET", "key", std::string(2048, 'r'));
                (void)operation;
            }
            {
                service::middleware::RequestContext request(connection, "memory-test");
                check(request.pool() == std::pmr::get_default_resource(), "operation storage does not use the public default allocator");
                check(request.arena() != &arena, "operation storage reused the enclosing arena");
                std::pmr::string temporary(std::string(2048, 't'), &operationStorage);
                check(operationStorage.live() != 0, "operation storage probe did not allocate");
                std::pmr::string scoped(temporary, request.arena());
                check(scoped.size() == 2048, "operation arena lost its temporary value");
            }
            check(operationStorage.live() == 0, "HTTP operation storage was not reclaimed");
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

ruvia::task<void> verifyHttpRequest(ruvia::event_loop loop, std::uint16_t port) {
    const auto baseUrl = "http://127.0.0.1:" + std::to_string(port);
    ruvia::http_client client(loop, { .base_url_ = baseUrl, .request_timeout_ = std::chrono::seconds(5) });
    {
        const auto http = client.client();
        auto response = co_await http.get("/operation-memory").send();
        const auto body = co_await response.bytes();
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
    app.listen({ .address_ = "127.0.0.1", .http_ = port }).workers({ .worker_count_ = 1, .process_signal_handlers_ = ruvia::process_signal_handler_policy::external_owner }).db({ .config_ = databaseConfig }).redis({ .config_ = redisConfig }).on_start([&] {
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
        ruvia::event_loop_pool clients({ .loop_count_ = 1 });
        clients.start();
        clients.loop(0).start(verifyHttpRequest(clients.loop(0), port)).get();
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
        ruvia::event_loop_pool pool({ .loop_count_ = 1 });
        test::PostgreSqlReplyServer database;
        test::RedisReplyServer redis("+PONG\r\n");
        pool.start();
        pool.loop(0).start(coldOperationsUseClientStorage(pool.loop(0), database.port(), redis.port())).get();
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
