#include "service/features/messaging/outbox/outbox.transport.h"

#include <algorithm>
#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#include <ruvia/asio_bridge.h>
#include <ruvia/blocking_pool.h>
#include <ruvia/operation_abort.h>
#include <ruvia/operation_options.h>
#include <ruvia/worker_timer.h>

#ifdef _WIN32
#include <asio/windows/object_handle.hpp>
#else
#include <asio/posix/stream_descriptor.hpp>
#endif
#include <libpq-fe.h>

#include "service/features/messaging/outbox/outbox.entity.h"
#include "service/infra/logging/log.h"

namespace service::messaging::outbox {
namespace {

using Connection = std::unique_ptr<PGconn, decltype(&PQfinish)>;
using Result = std::unique_ptr<PGresult, decltype(&PQclear)>;
enum class Interest { Read,
                      Write };

// PQconnectPoll can replace even a numerically identical descriptor. Borrow it
// for one poll step, then keep one watch for the entire established session.
class SocketWatch final {
  public:
    SocketWatch(const ruvia::worker_ref& worker, PGconn* connection)
        : worker_(worker), watch_(ruvia::asio_executor(worker)) {
        const auto descriptor = PQsocket(connection);
        if (descriptor < 0) {
            throw std::runtime_error("PostgreSQL socket unavailable");
        }
#ifdef _WIN32
        // Never transfer libpq's SOCKET to IOCP or close it from Asio.
        socket_ = static_cast<SOCKET>(descriptor);
        const auto event = WSACreateEvent();
        if (event == WSA_INVALID_EVENT) {
            throw std::system_error(WSAGetLastError(), std::system_category());
        }
        std::error_code error;
        watch_.assign(event, error);
        if (error) {
            WSACloseEvent(event);
            throw std::system_error(error);
        }
#else
        watch_.assign(descriptor);
#endif
    }

    SocketWatch(const SocketWatch&) = delete;
    SocketWatch& operator=(const SocketWatch&) = delete;

    ~SocketWatch() {
#ifdef _WIN32
        WSAEventSelect(socket_, nullptr, 0);
#else
        (void)watch_.release(); // PQfinish alone owns the socket.
#endif
    }

    ruvia::task<void> wait(Interest interest, const ruvia::stop_token& stop, ruvia::operation_deadline deadline = {}) {
        const auto guard = ruvia::operation_abort_guard::bind<&SocketWatch::cancel>(
            aborts_,
            worker_,
            { .timeout_ = deadline.timeout(), .stop_token_ = stop },
            *this,
            "PostgreSQL socket wait"
        );
        // An already requested stop can be delivered inline while arming.
        guard.throw_if_interrupted();
#ifdef _WIN32
        const bool writing = interest == Interest::Write;
        const auto event = watch_.native_handle();
        const long events = FD_CLOSE | (writing ? FD_WRITE | FD_CONNECT : FD_READ);
        if (!WSAResetEvent(event) || WSAEventSelect(socket_, event, events) == SOCKET_ERROR) {
            throw std::system_error(WSAGetLastError(), std::system_category());
        }
        // FD_CONNECT/FD_WRITE may have happened before registration. Check
        // current readiness once after arming, never on a periodic timer.
        fd_set ready{};
        FD_SET(socket_, &ready);
        fd_set failed = ready;
        const timeval immediate{};
        const int count = ::select(0, writing ? nullptr : &ready, writing ? &ready : nullptr, &failed, &immediate);
        if (count == SOCKET_ERROR) {
            throw std::system_error(WSAGetLastError(), std::system_category());
        }
        // Even an already-ready socket completes through the worker queue so a
        // burst of notifications cannot starve renewal or cancellation.
        if (count != 0 && !WSASetEvent(event)) {
            throw std::system_error(WSAGetLastError(), std::system_category());
        }
        const auto completion = co_await ruvia::async_asio(worker_, [this](auto handler) {
            watch_.async_wait(std::move(handler));
        });
#else
        const auto completion = co_await ruvia::async_asio(worker_, [this, interest](auto handler) {
            watch_.async_wait(interest == Interest::Write ? watch_.wait_write : watch_.wait_read, std::move(handler));
        });
#endif
        guard.throw_if_interrupted();
        if (completion.failed()) {
            throw std::system_error(completion.code(), "PostgreSQL socket wait");
        }
        // Readiness may be queued before the deadline callback but resume late.
        if (deadline.expired()) {
            ruvia::operation_abort_guard::throw_cause(ruvia::operation_abort_cause::timed_out, "PostgreSQL socket wait");
        }
        if (stop.stop_requested()) {
            ruvia::operation_abort_guard::throw_cause(ruvia::operation_abort_cause::cancelled, "PostgreSQL socket wait");
        }
    }

  private:
    void cancel() noexcept {
        std::error_code error;
        watch_.cancel(error);
    }

    const ruvia::worker_ref& worker_;
    ruvia::operation_abort_source aborts_;
#ifdef _WIN32
    asio::windows::object_handle watch_;
    SOCKET socket_{};
#else
    asio::posix::stream_descriptor watch_;
#endif
};

Connection startConnection(const ruvia::db_config& database) {
    const auto port = std::to_string(database.port_.value_or(5432).value());
    const char* keys[]{ "host", "port", "dbname", "user", "password", "sslmode", "application_name", "keepalives", "keepalives_idle", "keepalives_interval", "keepalives_count", nullptr };
    const char* values[]{ database.host_.c_str(), port.c_str(), database.database_.c_str(), database.username_.c_str(), database.password_.c_str(), database.tls_.mode_ == ruvia::client_tls_mode::disabled ? "disable" : "verify-full", "iot-outbox-listener", "1", "30", "10", "3", nullptr };
    // No conninfo expansion or interpolation. Never log libpq errors containing
    // connection parameters. TCP keepalives detect a silently lost idle peer.
    Connection connection(PQconnectStartParams(keys, values, 0), &PQfinish);
    if (!connection || PQstatus(connection.get()) == CONNECTION_BAD) {
        throw std::runtime_error("PostgreSQL connection start failed");
    }
    return connection;
}

ruvia::task<Connection> connectListener(const ruvia::worker_ref& worker, const ruvia::db_config& database, const ruvia::stop_token& stop) {
    const ruvia::operation_deadline deadline(database.connect_timeout_);
    const ruvia::operation_options options{ .timeout_ = deadline.timeout(), .stop_token_ = stop };
    // DNS, credential files and authentication are native libpq startup work.
    // Move sole ownership into each joined offload; never leave a late socket
    // behind when the lease ends. Only readiness waits run on the Worker.
    auto start = [database] {
        return startConnection(database);
    };
    auto started = co_await ruvia::run_blocking_joined(worker, std::move(start), options);
    auto connection = std::move(started).take_value();
    auto status = PGRES_POLLING_WRITING;
    while (status != PGRES_POLLING_OK) {
        if (status != PGRES_POLLING_READING && status != PGRES_POLLING_WRITING) {
            throw std::runtime_error("PostgreSQL connection handshake failed");
        }
        {
            SocketWatch socket(worker, connection.get());
            co_await socket.wait(status == PGRES_POLLING_WRITING ? Interest::Write : Interest::Read, stop, deadline);
        }
        auto poll = [handle = std::move(connection)]() mutable {
            const auto next = PQconnectPoll(handle.get());
            return std::pair{ std::move(handle), next };
        };
        auto polled = co_await ruvia::run_blocking_joined(worker, std::move(poll), options);
        auto next = std::move(polled).take_value();
        connection = std::move(next.first);
        status = next.second;
    }
    if (PQsetnonblocking(connection.get(), 1) != 0) {
        throw std::runtime_error("PostgreSQL nonblocking mode unavailable");
    }
    co_return connection;
}

void consume(PGconn* connection) {
    if (!PQconsumeInput(connection)) {
        throw std::runtime_error("PostgreSQL listener disconnected");
    }
}

ruvia::task<void> subscribe(PGconn* connection, SocketWatch& socket, const ruvia::stop_token& stop, ruvia::operation_deadline deadline) {
    if (!PQsendQuery(connection, kListenOutbox)) {
        throw std::runtime_error("PostgreSQL LISTEN send failed");
    }
    while (const auto pending = PQflush(connection)) {
        if (pending < 0) {
            throw std::runtime_error("PostgreSQL LISTEN flush failed");
        }
        co_await socket.wait(Interest::Write, stop, deadline);
    }
    bool confirmed = false;
    for (;;) {
        while (PQisBusy(connection)) {
            co_await socket.wait(Interest::Read, stop, deadline);
            consume(connection);
        }
        const Result result(PQgetResult(connection), &PQclear);
        if (!result) {
            break;
        }
        if (PQresultStatus(result.get()) != PGRES_COMMAND_OK) {
            throw std::runtime_error("PostgreSQL LISTEN rejected");
        }
        confirmed = true;
    }
    if (!confirmed || PQtransactionStatus(connection) != PQTRANS_IDLE) {
        throw std::runtime_error("PostgreSQL LISTEN not committed");
    }
}

} // namespace

ruvia::task<void> listenForOutboxChanges(
    const ruvia::worker_ref& worker,
    const ruvia::db_config& database,
    ruvia::stop_token stop,
    std::function<void()> wake
) {
    constexpr auto initialDelay = std::chrono::milliseconds(500);
    auto retry = initialDelay;
    while (!stop.stop_requested()) {
        try {
            const auto connection = co_await connectListener(worker, database, stop);
            SocketWatch socket(worker, connection.get());
            co_await subscribe(connection.get(), socket, stop, ruvia::operation_deadline(database.command_timeout_));
            retry = initialDelay;
            // Listen first, then recover the durable snapshot. Include notifications
            // already buffered alongside ReadyForQuery in this same wake.
            bool changed = true;
            while (!stop.stop_requested()) {
                while (auto* message = PQnotifies(connection.get())) {
                    PQfreemem(message);
                    changed = true;
                }
                if (changed) {
                    wake();
                    changed = false;
                }
                co_await socket.wait(Interest::Read, stop);
                consume(connection.get());
            }
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                co_return;
            }
            LOG_WARN << "outbox listener: " << error.what() << "; retry in " << retry.count() << " ms";
        }
        if (co_await ruvia::sleep_for(worker, retry, stop) != ruvia::sleep_status::elapsed) {
            co_return;
        }
        retry = (std::min)(retry * 2, std::chrono::milliseconds(30000));
    }
}

} // namespace service::messaging::outbox
