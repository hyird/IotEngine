#include <array>
#include <asio/ip/tcp.hpp>
#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

#include <ruvia/app.h>
#include <ruvia/controller.h>
#include <ruvia/event_loop_ref.h>
#include <ruvia/http_client.h>
#include <ruvia/worker_pool.h>

#include "service/middleware/request_context.h"
#include "service/modules/link/public_ip/public_ip.service.h"

using namespace std::chrono_literals;

namespace {
void require(bool value, const char* message) {
    if (!value) {
        throw std::runtime_error(message);
    }
}

class Origin final {
  public:
    Origin() : acceptor_(io_, { asio::ip::address_v4::loopback(), 0 }) {
        acceptor_.non_blocking(true);
        thread_ = std::jthread([this](std::stop_token stop) {
            run(stop);
        });
    }

    ~Origin() { thread_.request_stop(); }

    std::uint16_t port() const { return acceptor_.local_endpoint().port(); }

    std::atomic_int scenario{ 0 };
    std::atomic_int requests{ 0 };
    std::atomic_bool failed{ false };

  private:
    bool send(asio::ip::tcp::socket& socket, std::string_view bytes, std::stop_token stop) {
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (!bytes.empty() && !stop.stop_requested() && std::chrono::steady_clock::now() < deadline) {
            std::error_code error;
            const auto size = socket.write_some(asio::buffer(bytes.data(), bytes.size()), error);
            if (error == asio::error::would_block || error == asio::error::try_again) {
                std::this_thread::sleep_for(2ms);
                continue;
            }
            if (error) {
                return false;
            }
            bytes.remove_prefix(size);
        }
        return bytes.empty();
    }

    void run(std::stop_token stop) {
        try {
            while (!stop.stop_requested()) {
                asio::ip::tcp::socket socket(io_);
                std::error_code error;
                acceptor_.accept(socket, error);
                if (error == asio::error::would_block || error == asio::error::try_again) {
                    std::this_thread::sleep_for(2ms);
                    continue;
                }
                if (error) {
                    throw std::system_error(error);
                }
                socket.non_blocking(true);
                std::string request;
                std::array<char, 4096> buffer{};
                const auto deadline = std::chrono::steady_clock::now() + 5s;
                while (request.find("\r\n\r\n") == std::string::npos && !stop.stop_requested()) {
                    require(std::chrono::steady_clock::now() < deadline, "origin request timed out");
                    const auto size = socket.read_some(asio::buffer(buffer), error);
                    if (error == asio::error::would_block || error == asio::error::try_again) {
                        std::this_thread::sleep_for(2ms);
                        continue;
                    }
                    if (error) {
                        throw std::system_error(error);
                    }
                    request.append(buffer.data(), size);
                    require(request.size() < 65536, "origin request exceeded limit");
                }
                ++requests;
                const bool redirected = request.starts_with("GET /redirected HTTP/1.1\r\n");
                require(request.starts_with("GET / HTTP/1.1\r\n") || (scenario.load() == 7 && redirected), "public IP request target changed");
                require(request.find("text/plain") != std::string::npos, "missing text Accept header");
                const int selected = scenario.load();
                if (selected == 7) {
                    const std::string body = "203.0.113.9";
                    const std::string head = redirected
                        ? "HTTP/1.1 200 OK\r\n"
                        : "HTTP/1.1 302 Found\r\nLocation: /redirected\r\n";
                    (void)send(socket, head + "Connection: close\r\nContent-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body, stop);
                    continue;
                }
                if (selected == 5) {
                    continue;
                }
                if (selected == 4) {
                    (void)send(socket, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\nB\r\n2001:db8::1\r\n0\r\n\r\n", stop);
                    continue;
                }
                const std::string body = selected == 0 ? "  203.0.113.7\r\n" : selected == 1 ? "203.0.113.8"
                    : selected == 2                                                          ? "<html>error</html>"
                    : selected == 3                                                          ? " \r\n"
                    : selected == 8                                                          ? "999.10.0.1"
                    : selected == 9                                                          ? "dead:beef"
                    : selected == 10                                                         ? "fe80::1%0"
                                                                                             : std::string(65537, 'a');
                const auto status = selected == 1 ? "503 Unavailable" : "200 OK";
                (void)send(socket, std::string("HTTP/1.1 ") + status + "\r\nConnection: close\r\nContent-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body, stop);
            }
        } catch (...) {
            failed.store(true);
        }
    }

    asio::io_context io_;
    asio::ip::tcp::acceptor acceptor_;
    std::jthread thread_;
};

} // namespace

class PublicIpTestController final {
  public:
    RUVIA_CONTROLLER_GROUP("/test")
    RUVIA_ROUTES_BEGIN(PublicIpTestController)
    RUVIA_GET("/ip", ip);
    RUVIA_ROUTES_END
  private:
    ruvia::task<ruvia::http_response> ip(ruvia::buffered_context& context) {
        const auto owner = std::this_thread::get_id();
        service::middleware::RequestContext request(context, "public-ip-test");
        require(request.worker().is_current(), "public IP request started outside its Worker");
        context.worker_state<service::link::PublicIpCache>() = {};
        const auto first = co_await service::link::PublicIpService::lookup(request);
        if (!first.empty()) {
            require(co_await service::link::PublicIpService::lookup(request) == first, "cached IP changed");
        }
        require(owner == std::this_thread::get_id() && request.worker().is_current(), "public IP query left its Worker");
        co_return context.text(std::string_view(first));
    }
};

ruvia::task<void> verifyPublicIp(ruvia::event_loop_ref loop, std::uint16_t port, Origin* origin) {
    const auto baseUrl = "http://127.0.0.1:" + std::to_string(port);
    ruvia::http_client client(loop, { .base_url_ = baseUrl, .request_timeout_ = 5s });
    {
        const auto http = client.executor();
        if (!origin) {
            auto response = co_await http.get("/test/ip").send();
            require(response && response->status().value() == 200, "disabled public IP lookup must succeed");
            auto body = co_await response->bytes();
            require(body && body->text().empty(), "disabled public IP lookup must return an empty address");
        }
        for (int scenario = 0; origin && scenario != 11; ++scenario) {
            origin->scenario = scenario;
            const auto before = origin->requests.load();
            auto responseResult = co_await http.get("/test/ip").send();
            require(responseResult.has_value(), "public IP handler request failed");
            auto response = std::move(*responseResult);
            require(response.status().value() == 200, "public IP handler failed");
            auto bodyResult = co_await response.bytes();
            require(bodyResult.has_value(), "public IP handler response read failed");
            const auto& body = *bodyResult;
            const std::string_view expected = scenario == 0 ? "203.0.113.7" : scenario == 4 ? "2001:db8::1"
                                                                                            : "";
            require(body.text() == expected, "public IP response validation failed");
            require(origin->requests.load() == before + 1, "public IP query repeated upstream or followed a redirect");
        }
    }
    co_await client.shutdown();
}

int main(int argc, char** argv) {
    auto& app = ruvia::app();
    std::thread serving;
    std::exception_ptr serverError;
    try {
        std::optional<Origin> origin;
        if (argc == 1) {
            origin.emplace();
        } else {
            require(argc == 2 && std::string_view(argv[1]) == "--disabled", "unexpected test option");
        }
        asio::io_context reserveIo;
        asio::ip::tcp::acceptor reservation(reserveIo, { asio::ip::address_v4::loopback(), 0 });
        const auto port = reservation.local_endpoint().port();
        reservation.close();
        std::promise<void> ready;
        auto started = ready.get_future();
        app.disable_blocking_pool()
            .use_worker_state<service::link::PublicIpCache>()
            .append_listener({ .address_ = "127.0.0.1", .service_ = ruvia::http_service{ .port_ = port } })
            .set_workers({ .worker_count_ = 2, .process_signal_handlers_ = ruvia::process_signal_handler_policy::external_owner });
        if (origin) {
            const auto upstreamUrl = "http://127.0.0.1:" + std::to_string(origin->port());
            app.install(ruvia::use_http_client({ .alias_ = "link-public-ip", .base_url_ = upstreamUrl, .request_timeout_ = 2s, .max_response_bytes_ = 64U * 1024U, .user_agent_ = "curl/8.0" }));
        }
        app.add_start_hook([&] {
            ready.set_value();
        });
        serving = std::thread([&] {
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
        require(started.wait_for(10s) == std::future_status::ready, "test app startup timed out");
        started.get();
        ruvia::worker_pool pool({ .loop_count_ = 1 });
        pool.start();
        pool.loop(0).submit(verifyPublicIp(pool.loop(0), port, origin ? &*origin : nullptr)).take_value().take_value();
        pool.request_stop();
        pool.join();
        require(!origin || !origin->failed.load(), "local HTTP origin failed");
        app.request_stop();
        serving.join();
        if (serverError) {
            std::rethrow_exception(serverError);
        }
        std::cout << "public IP HTTP validation, cache and Worker tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        app.request_stop();
        if (serving.joinable()) {
            serving.join();
        }
        std::cerr << error.what() << '\n';
        return 1;
    }
}
