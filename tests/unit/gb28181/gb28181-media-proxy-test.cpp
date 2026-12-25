#include <algorithm>
#include <array>
#include <asio/ip/tcp.hpp>
#include <atomic>
#include <cctype>
#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

#include <ruvia/app.h>
#include <ruvia/controller.h>
#include <ruvia/event_loop_ref.h>
#include <ruvia/http_client.h>
#include <ruvia/worker_pool.h>

#include "service/modules/gb28181/gb28181.service.h"

using namespace std::chrono_literals;
using service::gb28181::MediaProxyService;

namespace {
constexpr std::string_view kOffer = "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=media-proxy-test\r\n";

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

    std::atomic_bool cancelled{ false };
    std::atomic_bool failed{ false };
    std::atomic_int redirectRequests{ 0 };

  private:
    static std::string_view header(std::string_view request, std::string_view name) {
        auto start = request.find("\r\n") + 2;
        for (;;) {
            const auto end = request.find("\r\n", start);
            if (end == std::string_view::npos || end == start) {
                return {};
            }
            const auto line = request.substr(start, end - start);
            const auto colon = line.find(':');
            if (colon == name.size() && std::equal(name.begin(), name.end(), line.begin(), [](unsigned char left, unsigned char right) {
                    return std::tolower(left) == std::tolower(right);
                })) {
                auto value = line.substr(colon + 1);
                while (value.starts_with(' ')) {
                    value.remove_prefix(1);
                }
                return value;
            }
            start = end + 2;
        }
    }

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
                while (!stop.stop_requested()) {
                    const auto headEnd = request.find("\r\n\r\n");
                    if (headEnd != std::string::npos) {
                        const auto length = header(request, "Content-Length");
                        const auto bodySize = length.empty() ? 0U : std::stoul(std::string(length));
                        if (request.size() >= headEnd + 4 + bodySize) {
                            break;
                        }
                    }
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
                if (stop.stop_requested()) {
                    break;
                }
                if (request.starts_with("GET /rtp/playlist.m3u8?token=test&key%26id=%2B%2F%25%20%3D&token=~ HTTP/1.1\r\n")) {
                    const std::string body = "#EXTM3U\nsegment.ts\n";
                    (void)send(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apple.mpegurl\r\nCache-Control: no-cache\r\nConnection: close\r\nContent-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body, stop);
                } else if (request.starts_with("GET /rtp/unchanged.ts HTTP/1.1\r\n")) {
                    (void)send(socket, "HTTP/1.1 304 Not Modified\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n", stop);
                } else if (request.find("/rtp/large.live.flv") != std::string::npos) {
                    const std::string body(3U * 1024U * 1024U, 'm');
                    require(send(socket, "HTTP/1.1 200 OK\r\nContent-Type: video/x-flv\r\nConnection: close\r\nContent-Length: " + std::to_string(body.size()) + "\r\n\r\n", stop), "large response head failed");
                    require(send(socket, body, stop), "large response failed");
                } else if (request.starts_with("POST /index/api/webrtc?app=rtp&stream=test HTTP/1.1\r\n")) {
                    require(header(request, "Content-Type") == "application/sdp", "WebRTC request content type was lost");
                    require(header(request, "Accept") == "application/json", "WebRTC request Accept was lost");
                    require(std::string_view(request).substr(request.find("\r\n\r\n") + 4) == kOffer, "WebRTC POST body was changed");
                    const std::string body = R"({"code":0,"sdp":"answer"})";
                    (void)send(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body, stop);
                } else if (request.starts_with("GET /rtp/segment.ts HTTP/1.1\r\n")) {
                    require(header(request, "Range") == "bytes=2-5", "media Range request was lost");
                    const std::string body("a\0bc", 4);
                    (void)send(socket, "HTTP/1.1 206 Partial Content\r\nContent-Type: video/mp2t\r\nContent-Range: bytes 2-5/10\r\nAccept-Ranges: bytes\r\nConnection: close\r\nContent-Length: 4\r\n\r\n" + body, stop);
                } else if (request.starts_with("GET /rtp/redirect.live.flv HTTP/1.1\r\n")) {
                    ++redirectRequests;
                    (void)send(socket, "HTTP/1.1 302 Found\r\nLocation: /rtp/redirected.live.flv\r\nContent-Type: text/plain\r\nConnection: close\r\nContent-Length: 5\r\n\r\nmoved", stop);
                } else if (request.starts_with("GET /rtp/redirected.live.flv HTTP/1.1\r\n")) {
                    ++redirectRequests;
                    (void)send(socket, "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 8\r\n\r\nfollowed", stop);
                } else if (request.find("/rtp/cancel.live.flv") != std::string::npos) {
                    (void)send(socket, "HTTP/1.1 200 OK\r\nContent-Type: video/x-flv\r\nConnection: close\r\n\r\n", stop);
                    const std::string body(32U * 1024U, 'c');
                    while (!stop.stop_requested()) {
                        if (!send(socket, body, stop)) {
                            cancelled.store(true);
                            break;
                        }
                        std::this_thread::sleep_for(2ms);
                    }
                } else {
                    throw std::runtime_error("unexpected media proxy target");
                }
            }
        } catch (...) {
            failed.store(true);
        }
    }

    asio::io_context io_;
    asio::ip::tcp::acceptor acceptor_;
    std::jthread thread_;
};

void verifyTargets() {
    require(MediaProxyService::allowedTarget("GET", "/rtp/stream.live.flv"), "media proxy rejected an HTTP-FLV target");
    require(MediaProxyService::allowedTarget("POST", "/index/api/webrtc"), "media proxy rejected WebRTC signaling");
    require(!MediaProxyService::allowedTarget("GET", "/index/api/getServerConfig"), "media proxy exposed an internal ZLM API");
    require(!MediaProxyService::allowedTarget("POST", "/rtp/stream.live.flv"), "media proxy accepted a media POST");
    require(!MediaProxyService::allowedTarget("GET", "/rtp/../index/api/getServerConfig"), "media proxy accepted a traversal target");
    require(!MediaProxyService::allowedTarget("GET", "/rtp/%2e%2e/index/api/getServerConfig") && !MediaProxyService::allowedTarget("GET", "/rtp/..\\index\\api\\getServerConfig"), "media proxy accepted an encoded traversal target");
    require(MediaProxyService::rewriteHlsPlaylist("#EXTM3U\nsegment-1.ts\nsegment-2.ts?part=1\n", "token=x&expires=1") == "#EXTM3U\nsegment-1.ts?token=x&expires=1\nsegment-2.ts?part=1&token=x&expires=1\n", "HLS proxy did not preserve playback authorization on child requests");
    require(MediaProxyService::rewriteHlsPlaylist("#EXTM3U\r\nsegment.ts\r\n", "token=x") == "#EXTM3U\r\nsegment.ts?token=x\r\n", "HLS proxy broke CRLF playlists");
    require(MediaProxyService::rewriteHlsPlaylist("#EXTM3U\nsegment.ts\n", "") == "#EXTM3U\nsegment.ts\n", "HLS proxy rewrote a playlist without a play token");
}

// Drive forwarding against a local origin independently of SDK readiness.
class TestMediaProxyController final {
  public:
    RUVIA_CONTROLLER_GROUP("/media")
    RUVIA_ROUTES_BEGIN(TestMediaProxyController)
    RUVIA_GET("/*", proxy);
    RUVIA_POST("/index/api/webrtc", proxy);
    RUVIA_ROUTES_END

  private:
    ruvia::task<void> proxy(ruvia::stream_context& c) {
        const auto owner = std::this_thread::get_id();
        require(c.worker().is_current(), "media forwarding started outside its Worker");
        if (auto forwarded = co_await MediaProxyService::forward(c); !forwarded) {
            c.respond(service::common::errorResponse(c, forwarded.error()));
        }
        require(owner == std::this_thread::get_id() && c.worker().is_current(), "media forwarding left its Worker");
    }
};

ruvia::task<void> verifyProxy(ruvia::event_loop_ref loop, std::uint16_t port, Origin& origin) {
    const auto baseUrl = "http://127.0.0.1:" + std::to_string(port);
    ruvia::http_client client(loop, { .base_url_ = baseUrl, .request_timeout_ = 5s, .max_response_bytes_ = 4U * 1024U * 1024U });
    {
        const auto http = client.executor();
        {
            auto responseResult = co_await http.get("/media/rtp/playlist.m3u8?token=test&key%26id=%2b%2f%25%20%3d&token=%7e").send();
            require(responseResult.has_value(), "HLS proxy request failed");
            auto response = std::move(*responseResult);
            require(response.status().value() == 200, "HLS proxy status failed");
            require(response.header("Cache-Control") == "no-cache", "media response headers were lost");
            auto bodyResult = co_await response.bytes();
            require(bodyResult.has_value(), "HLS proxy response read failed");
            const auto& body = *bodyResult;
            require(body.text() == "#EXTM3U\nsegment.ts?token=test&key%26id=%2B%2F%25%20%3D&token=~\n", "HLS child URL did not retain encoded authorization fields");
        }
        {
            auto responseResult = co_await http.get("/media/rtp/unchanged.ts").send();
            require(responseResult && responseResult->status().value() == 304 && responseResult->header("ETag") == "\"v1\"", "bodyless media response lost its status or validator");
            auto body = co_await responseResult->bytes();
            require(body && body->empty(), "bodyless media response was not completed by head commit");
        }
        {
            auto responseResult = co_await http.get("/media/rtp/large.live.flv").send();
            require(responseResult.has_value(), "large media request failed");
            auto response = std::move(*responseResult);
            auto bodyResult = co_await response.bytes(4U * 1024U * 1024U);
            require(bodyResult.has_value(), "large media response read failed");
            const auto& body = *bodyResult;
            require(body.size() == 3U * 1024U * 1024U && body.bytes().front() == std::byte{ 'm' } && body.bytes().back() == std::byte{ 'm' }, "media stream was truncated at the proxy buffering limit");
        }
        {
            auto responseResult = co_await http.post("/media/index/api/webrtc?app=rtp&stream=test").set_header("Content-Type", "application/sdp").set_header("Accept", "application/json").body(kOffer).send();
            require(responseResult.has_value(), "WebRTC request failed");
            auto response = std::move(*responseResult);
            require(response.status().value() == 200 && response.header("Content-Type") == "application/json", "WebRTC response metadata was lost");
            auto bodyResult = co_await response.bytes();
            require(bodyResult.has_value(), "WebRTC response read failed");
            const auto& body = *bodyResult;
            require(body.text() == R"({"code":0,"sdp":"answer"})", "WebRTC response body was changed");
        }
        {
            auto responseResult = co_await http.get("/media/rtp/segment.ts").set_header("Range", "bytes=2-5").send();
            require(responseResult.has_value(), "media range request failed");
            auto response = std::move(*responseResult);
            require(response.status().value() == 206, "media partial response status was lost");
            require(response.header("Content-Range") == "bytes 2-5/10" && response.header("Accept-Ranges") == "bytes", "media partial response headers were lost");
            auto bodyResult = co_await response.bytes();
            require(bodyResult.has_value(), "media partial response read failed");
            const auto& body = *bodyResult;
            require(body.text() == std::string_view("a\0bc", 4), "media partial response binary body was changed");
        }
        {
            auto responseResult = co_await http.get("/media/rtp/redirect.live.flv").redirects(0).send();
            require(responseResult.has_value(), "media redirect request failed");
            auto response = std::move(*responseResult);
            require(response.status().value() == 302, "media proxy followed an upstream redirect");
            require(response.header("Location") == "/rtp/redirected.live.flv", "media redirect Location was lost");
            auto bodyResult = co_await response.bytes();
            require(bodyResult.has_value(), "media redirect response read failed");
            const auto& body = *bodyResult;
            require(body.text() == "moved" && origin.redirectRequests.load() == 1, "media redirect body changed or upstream was followed");
        }
        {
            auto responseResult = co_await http.get("/media/rtp/cancel.live.flv").send();
            require(responseResult.has_value(), "cancellable media request failed");
            auto response = std::move(*responseResult);
            auto chunk = co_await response.body().read();
            require(chunk.has_value() && chunk->has_value(), "cancellable media stream did not start");
        }
    }
    co_await client.shutdown();
}
} // namespace

int main() {
    auto& app = ruvia::app();
    std::thread serving;
    std::exception_ptr serverError;
    try {
        verifyTargets();
        Origin origin;
        asio::io_context reserveIo;
        asio::ip::tcp::acceptor reservation(reserveIo, { asio::ip::address_v4::loopback(), 0 });
        const auto port = reservation.local_endpoint().port();
        reservation.close();
        std::promise<void> ready;
        auto started = ready.get_future();
        const auto upstreamUrl = "http://127.0.0.1:" + std::to_string(origin.port());
        app.disable_blocking_pool().append_listener({ .address_ = "127.0.0.1", .service_ = ruvia::http_service{ .port_ = port } }).set_workers({ .worker_count_ = 2, .process_signal_handlers_ = ruvia::process_signal_handler_policy::external_owner }).install(ruvia::use_http_client({ .alias_ = "gb-media", .base_url_ = upstreamUrl, .connection_limits_ = { .max_open_ = 2, .max_idle_http1_ = 2 }, .request_timeout_ = std::nullopt, .max_response_bytes_ = 2U * 1024U * 1024U })).add_start_hook([&] {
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
        require(started.wait_for(10s) == std::future_status::ready, "media proxy app startup timed out");
        started.get();
        ruvia::worker_pool clientPool({ .loop_count_ = 1 });
        clientPool.start();
        clientPool.loop(0).submit(verifyProxy(clientPool.loop(0), port, origin)).take_value().take_value();
        clientPool.request_stop();
        clientPool.join();
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (!origin.cancelled.load() && !origin.failed.load() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(5ms);
        }
        require(origin.cancelled.load() && !origin.failed.load(), "client disconnect did not close the media upstream");
        app.request_stop();
        serving.join();
        if (serverError) {
            std::rethrow_exception(serverError);
        }
        std::cout << "media proxy HLS, POST, Range, redirect, long stream, Worker and cancellation tests passed\n";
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
