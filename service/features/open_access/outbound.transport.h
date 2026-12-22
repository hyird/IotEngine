#pragma once

#include <asio.hpp>
#include <asio/ssl.hpp>
#include <chrono>
#include <stdexcept>
#include <string>
#include <system_error>

#include <ruvia/asio_bridge.h>
#include <ruvia/stop_token.h>
#include <ruvia/worker_ref.h>
#include <ruvia/worker_timer.h>

namespace service::access {

// 两种传输复用当前 Worker 的执行器和 TLS 信任库，不创建额外线程或连接池。
struct OutboundTransport final {
    explicit OutboundTransport(const ruvia::worker_ref& owner)
        : worker(owner), executor(ruvia::asio_executor(owner)), tls(asio::ssl::context::tls_client) {
        tls.set_default_verify_paths();
        tls.set_verify_mode(asio::ssl::verify_peer);
    }

    ruvia::worker_ref worker;
    asio::io_context::executor_type executor;
    asio::ssl::context tls;
};

template <typename CancelFn>
struct OperationGuard final {
    ruvia::worker_timer_registration timer;
    ruvia::stop_registration stopReg;
    bool timedOut{ false };
    bool cancelled{ false };

    OperationGuard(const ruvia::worker_ref& worker, std::chrono::seconds timeout, const ruvia::stop_token& stop, CancelFn cancel) {
        if (stop.stop_requested()) {
            cancelled = true;
            cancel();
            return;
        }
        const bool armed = timer.schedule(worker, ruvia::deadline_after(timeout), [this, cancel](ruvia::worker_timer_status status) noexcept {
            timedOut = status == ruvia::worker_timer_status::expired;
            cancelled = !timedOut;
            cancel();
        });
        if (!armed) {
            cancelled = true;
            cancel();
            return;
        }
        // request_stop 可从生命周期线程发起。只传递带代次的定时器句柄；
        // 取消与超时都由 Worker 回调关闭连接，析构时可撤回尚未处理的通知。
        if (stop.stoppable()) {
            stop.register_callback(stopReg, [handle = timer.cancellation()]() noexcept {
                handle.cancel();
            });
        }
    }

    ~OperationGuard() {
        stopReg.reset();
        timer.cancel();
    }
};

inline void checkCompletion(const std::error_code& error, bool timedOut, bool cancelled, const char* context) {
    if (cancelled) {
        throw std::runtime_error(std::string(context) + " was cancelled");
    }
    if (timedOut) {
        throw std::runtime_error(std::string(context) + " timed out");
    }
    if (error) {
        throw std::system_error(error);
    }
}

} // namespace service::access
