#pragma once

#include <asio.hpp>
#include <chrono>
#include <cstdint>
#include <istream>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/worker_pool.h>

namespace test {

// Decode controlled RESP replies through the public client; the returned
// value owns its storage independently of the client and event loop.
class RedisReplyServer final {
  public:
    explicit RedisReplyServer(std::string reply)
        : acceptor_(io_, { asio::ip::address_v4::loopback(), 0 }),
          port_(acceptor_.local_endpoint().port()),
          reply_(std::move(reply)), thread_([this] {
              serve();
          }) {}

    ~RedisReplyServer() {
        asio::error_code error;
        asio::ip::tcp::socket wake(io_);
        wake.connect({ asio::ip::address_v4::loopback(), port_ }, error);
        wake.close(error);
        thread_.join();
    }

    std::uint16_t port() const noexcept { return port_; }

  private:
    void serve() noexcept {
        try {
            asio::ip::tcp::socket socket(io_);
            acceptor_.accept(socket);
            asio::streambuf buffer;
            std::istream input(&buffer);
            const auto line = [&] {
                asio::read_until(socket, buffer, "\r\n");
                std::string value;
                std::getline(input, value);
                value.pop_back();
                return value;
            };
            for (;;) {
                const auto array = line();
                if (array.empty() || array.front() != '*') {
                    return;
                }
                const auto count = std::stoul(array.substr(1));
                std::string command;
                for (std::size_t index = 0; index < count; ++index) {
                    const auto bulk = line();
                    const auto size = std::stoul(bulk.substr(1));
                    if (buffer.size() < size + 2) {
                        asio::read(socket, buffer, asio::transfer_exactly(size + 2 - buffer.size()));
                    }
                    std::string value(size, '\0');
                    input.read(value.data(), static_cast<std::streamsize>(size));
                    input.ignore(2);
                    if (index == 0) {
                        command = std::move(value);
                    }
                }
                const std::string_view response = command == "PING"
                    ? std::string_view{ "+PONG\r\n" }
                    : std::string_view{ reply_ };
                asio::write(socket, asio::buffer(response));
            }
        } catch (...) {
            // EOF ends the fixture. Other wire failures reach the client task.
        }
    }

    asio::io_context io_;
    asio::ip::tcp::acceptor acceptor_;
    std::uint16_t port_;
    std::string reply_;
    std::thread thread_;
};

inline ruvia::task<ruvia::redis_value> readRedisReply(
    ruvia::event_loop_ref loop,
    std::uint16_t port
) {
    ruvia::redis_config config;
    config.port_ = port;
    config.tls_.mode_ = ruvia::client_tls_mode::disabled;
    config.pool_size_per_worker_ = 1;
    config.connect_timeout_ = std::chrono::seconds(2);
    config.command_timeout_ = std::chrono::seconds(2);
    ruvia::redis_client client(loop, config);
    co_await client.connect();
    const auto redis = client.executor();
    auto value = co_await redis.command("FIXTURE");
    co_await client.shutdown();
    co_return value;
}

// Decode on the test thread before submitting a task; workers cannot block on root tasks.
inline ruvia::redis_value redisReply(std::string encoded) {
    RedisReplyServer server(std::move(encoded));
    ruvia::worker_pool pool({ .loop_count_ = 1 });
    pool.start();
    auto result = pool.loop(0).submit(readRedisReply(pool.loop(0), server.port())).take_value().take_value();
    pool.request_stop();
    pool.join();
    return result;
}

inline ruvia::redis_value redisString(std::string_view value) {
    return redisReply("$" + std::to_string(value.size()) + "\r\n" + std::string(value) + "\r\n");
}

inline ruvia::redis_value redisError(std::string_view value) {
    return redisReply("-" + std::string(value) + "\r\n");
}

inline ruvia::redis_value redisInteger(std::int64_t value) {
    return redisReply(":" + std::to_string(value) + "\r\n");
}
} // namespace test
