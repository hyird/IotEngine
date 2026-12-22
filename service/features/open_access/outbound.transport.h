#pragma once

#include <asio.hpp>
#include <asio/ssl.hpp>
#include <chrono>
#include <openssl/ssl.h>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#include <ruvia/asio_bridge.h>
#include <ruvia/asio_ip_endpoint.h>
#include <ruvia/operation_abort.h>
#include <ruvia/worker_ref.h>

#include "service/utils/network.h"

namespace service::access {

// 两种传输复用当前 Worker 的执行器和 TLS 信任库，不创建额外线程或连接池。
struct OutboundTransport final {
    OutboundTransport(const ruvia::worker_ref& owner, bool allowPrivate)
        : worker(owner), executor(ruvia::asio_executor(owner)), tls(asio::ssl::context::tls_client), allowPrivateOutbound(allowPrivate) {
        tls.set_default_verify_paths();
        tls.set_verify_mode(asio::ssl::verify_peer);
    }

    ruvia::worker_ref worker;
    asio::io_context::executor_type executor;
    asio::ssl::context tls;
    bool allowPrivateOutbound;
    ruvia::operation_abort_source aborts;
};

// 一次投递只设一个截止时间，覆盖 DNS、逐地址连接、TLS 和全部收发。
class OutboundConnection final {
  public:
    using TlsStream = asio::ssl::stream<asio::ip::tcp::socket&>;

    OutboundConnection(OutboundTransport& transport, std::chrono::seconds timeout, const ruvia::stop_token& stop, const char* operation)
        : socket(transport.executor), transport_(transport), resolver_(transport.executor),
          deadline_(ruvia::deadline_after(timeout)), stop_(stop), operation_(operation),
          guard_(ruvia::operation_abort_guard::bind<&OutboundConnection::cancel>(transport.aborts, transport.worker, { .timeout_ = deadline_.timeout(), .stop_token_ = stop }, *this, operation)) {}

    void check(std::error_code error = {}) const {
        guard_.throw_if_interrupted();
        // 完成通知可能先入队，却在超时或跨线程停止之后才恢复。
        if (stop_.stop_requested()) {
            ruvia::operation_abort_guard::throw_cause(ruvia::operation_abort_cause::cancelled, operation_);
        }
        if (deadline_.expired()) {
            ruvia::operation_abort_guard::throw_cause(ruvia::operation_abort_cause::timed_out, operation_);
        }
        if (error) {
            throw std::system_error(error);
        }
    }

    ruvia::task<void> connect(const std::string& host, const std::string& port) {
        check();
        const auto resolved = co_await ruvia::async_asio<asio::ip::tcp::resolver::results_type>(transport_.worker, [&](auto handler) {
            resolver_.async_resolve(host, port, std::move(handler));
        });
        check(resolved.code());
        // 直接过滤将传给 connect 的数值端点，不能检查域名后再解析一次。
        const auto allowed = [this](const std::error_code&, const asio::ip::tcp::endpoint& endpoint) noexcept {
            return !guard_.interrupted() && service::utils::network::isAllowedOutboundAddress(ruvia::to_ip_address(endpoint.address()), transport_.allowPrivateOutbound);
        };
        const auto connected = co_await ruvia::async_asio<asio::ip::tcp::endpoint>(transport_.worker, [&](auto handler) {
            asio::async_connect(socket, resolved.value(), allowed, std::move(handler));
        });
        check();
        if (connected.code() == asio::error::not_found) {
            throw std::runtime_error("Outbound address forbidden by SSRF policy");
        }
        if (connected.failed()) {
            throw std::system_error(connected.code());
        }
    }

    ruvia::task<void> handshake(TlsStream& stream, const std::string& host, asio::ssl::verify_mode mode) {
        stream.set_verify_mode(mode);
        if (mode == asio::ssl::verify_peer) {
            stream.set_verify_callback(asio::ssl::host_name_verification(host));
        }
        if (SSL_set_tlsext_host_name(stream.native_handle(), host.c_str()) != 1) {
            throw std::runtime_error(std::string(operation_) + " TLS SNI setup failed");
        }
        const auto handshake = co_await ruvia::async_asio(transport_.worker, [&](auto handler) {
            stream.async_handshake(asio::ssl::stream_base::client, std::move(handler));
        });
        check(handshake.code());
    }

    asio::ip::tcp::socket socket;

  private:
    void cancel() noexcept {
        resolver_.cancel();
        ruvia::close_socket(socket);
    }

    OutboundTransport& transport_;
    asio::ip::tcp::resolver resolver_;
    ruvia::operation_deadline deadline_;
    const ruvia::stop_token& stop_;
    const char* operation_;
    ruvia::operation_abort_guard guard_;
};

inline std::string outboundError(const std::system_error& error, const char* operation) {
    if (error.code() == std::errc::operation_canceled) {
        return std::string(operation) + " was cancelled";
    }
    if (error.code() == std::errc::timed_out) {
        return std::string(operation) + " timed out";
    }
    return error.what();
}

} // namespace service::access
