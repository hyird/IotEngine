#pragma once

#include <array>
#include <asio.hpp>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <ruvia/move_only_function.h>

#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"

#if defined(SO_REUSEPORT) && !defined(_WIN32)
#include <sys/socket.h>
#endif
#include "service/features/collector/collector.types.h"
#include "service/features/collector/engine/engine.types.h"
#include "service/features/collector/tcp/tcp.types.h"

namespace service::collector {

class TcpTransport final {
  public:
    using ConnectedHandler = std::function<void(ProtocolConnectionInfo)>;
    using PacketHandler = std::function<void(IngressPacket)>;
    using DisconnectedHandler = std::function<void(std::string, std::string)>;
    // 在所属 Worker 上合并同一链路的变化，回调中读取当前状态。
    using StateHandler = std::function<void(const std::string&)>;
    enum class WriteResult { Sent,
                             Failed,
                             QueueFull };
    using WriteHandler = std::function<void(WriteResult)>;
    using WriteAdmission = ruvia::move_only_function<bool(const ProtocolConnectionInfo&)>;

    TcpTransport(service::common::UuidV7State& uuidState, asio::io_context& ioContext, TcpDeadlineCallbacks deadlines, std::size_t workerIndex, TcpTargetClaims& targets, ConnectedHandler onConnected, PacketHandler onPacket, DisconnectedHandler onDisconnected, StateHandler onState)
        : uuidState_(uuidState), ioContext_(ioContext), deadlines_(std::move(deadlines)), workerIndex_(workerIndex),
          targets_(targets), onConnected_(std::move(onConnected)),
          onPacket_(std::move(onPacket)), onDisconnected_(std::move(onDisconnected)),
          onState_(std::move(onState)) {}

    TcpTransport(const TcpTransport&) = delete;
    TcpTransport& operator=(const TcpTransport&) = delete;

    ~TcpTransport() { stop(); }

    void reload(const RuntimeSnapshot& snapshot);

    void reconcile(const RuntimeSnapshot& snapshot, const RuntimeReconcilePlan& plan);

    void stop() noexcept;

    void close(std::string_view connectionId, std::string reason = "local_closed");

    [[nodiscard]] std::uint64_t advanceSessionEpoch(std::string_view connectionId);

    void send(std::string_view connectionId, std::vector<std::uint8_t> bytes, WriteHandler onDone = {}, WriteAdmission admit = {}) {
        const auto current = connections_.find(connectionId);
        if (current == connections_.end()) {
            if (onDone) {
                onDone(WriteResult::Failed);
            }
            return;
        }
        // 发送失败回调可以同步关闭并摘掉该连接。
        auto connection = current->second;
        connection->send(std::move(bytes), std::move(onDone), std::move(admit));
    }

    [[nodiscard]] std::optional<LinkState> linkState(std::string_view linkId) const;

    [[nodiscard]] std::vector<std::string> connectionIds(std::string_view linkId) const;

    [[nodiscard]] std::string connectionId(std::string_view linkId, std::string_view targetId) const;

  private:
    struct Failure {
        std::string_view reason;
        std::string_view message;
        bool retry = true;
    };

    static Failure classify(const std::error_code& error);

    class Connection final : public std::enable_shared_from_this<Connection> {
      public:
        Connection(TcpTransport& owner, asio::ip::tcp::socket socket, ProtocolConnectionInfo info)
            : owner_(owner), socket_(std::move(socket)), info_(std::move(info)) {}

        [[nodiscard]] const ProtocolConnectionInfo& info() const& noexcept { return info_; }

        void advanceEpoch(std::uint64_t epoch) noexcept { info_.sessionEpoch = epoch; }

        void start() {
            if (!closed_) {
                read();
            }
        }

        void close(std::string reason) { finish(std::move(reason)); }

        void send(std::vector<std::uint8_t> bytes, WriteHandler handler, WriteAdmission admit) {
            constexpr std::size_t kMaxWriteQueueSize = 512;
            if (closed_ || writes_.size() >= kMaxWriteQueueSize) {
                if (handler) {
                    handler(closed_ ? WriteResult::Failed : WriteResult::QueueFull);
                }
                // 命令未进入 socket，可由准入方单独撤销。协议握手、确认等帧则
                // 不能静默丢弃，维持原有的过载断开策略。
                if (!closed_ && !admit) {
                    finish("write_queue_overflow");
                }
                return;
            }
            writes_.push_back({ std::move(bytes), std::move(handler), std::move(admit), info_.sessionEpoch });
            if (!writing_) {
                writeNext();
            }
        }

      private:
        struct PendingWrite {
            std::vector<std::uint8_t> bytes;
            WriteHandler handler;
            WriteAdmission admit;
            std::uint64_t epoch;
        };

        void read() {
            socket_.async_read_some(asio::buffer(readBuffer_), [self = shared_from_this()](const std::error_code& error, std::size_t size) {
                if (self->closed_) {
                    return;
                }
                if (size != 0) {
                    std::vector<std::uint8_t> bytes(
                        self->readBuffer_.begin(),
                        self->readBuffer_.begin() + static_cast<std::ptrdiff_t>(size)
                    );
                    self->owner_.receive(self->info_, std::move(bytes));
                }
                if (error) {
                    self->finish(std::string(classify(error).reason));
                } else if (!self->closed_) {
                    self->read();
                }
            });
        }

        void writeNext() {
            writing_ = true;
            // 入队不等于已发送。前一帧写完后，旧代次及已失去归属的命令不能再进 socket。
            while (!closed_ && !writes_.empty()) {
                auto& next = writes_.front();
                auto admit = std::move(next.admit);
                if (next.epoch == info_.sessionEpoch && (!admit || admit(info_))) {
                    break;
                }
                auto handler = std::move(next.handler);
                writes_.pop_front();
                if (handler) {
                    handler(WriteResult::Failed);
                }
            }
            if (closed_ || writes_.empty()) {
                writing_ = false;
                return;
            }
            asio::async_write(socket_, asio::buffer(writes_.front().bytes), [self = shared_from_this()](const std::error_code& error, std::size_t) {
                if (self->closed_) {
                    return;
                }
                auto handler = std::move(self->writes_.front().handler);
                self->writes_.pop_front();
                self->writing_ = false;
                if (handler) {
                    handler(error ? WriteResult::Failed : WriteResult::Sent);
                }
                if (self->closed_) {
                    return;
                }
                if (error) {
                    self->finish(std::string(classify(error).reason));
                    return;
                }
                if (!self->writing_) {
                    self->writeNext();
                }
            });
        }

        void finish(std::string reason) {
            if (closed_) {
                return;
            }
            closed_ = true;
            std::error_code ignored;
            socket_.cancel(ignored);
            socket_.shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
            socket_.close(ignored);
            // 写回调可能同步停掉链路。先摘索引，按发送顺序完成回调后才通知会话断开。
            owner_.removeConnection(info_, reason);
            // Asio 仍借用首项缓冲区，其迟到回调只检查 closed_。
            for (auto& pending : writes_) {
                if (auto handler = std::move(pending.handler)) {
                    handler(WriteResult::Failed);
                }
            }
            while (writes_.size() > (writing_ ? 1U : 0U)) {
                writes_.pop_back();
            }
            owner_.onDisconnected_(info_.connectionId, std::move(reason));
        }

        TcpTransport& owner_;
        asio::ip::tcp::socket socket_;
        ProtocolConnectionInfo info_;
        std::array<std::uint8_t, 16384> readBuffer_{};
        std::deque<PendingWrite> writes_;
        bool writing_ = false;
        bool closed_ = false;
    };

    class Listener final : public std::enable_shared_from_this<Listener> {
      public:
        using AcceptHandler = std::function<void(asio::ip::tcp::socket, std::string)>;

        Listener(asio::io_context& ioContext, const TcpDeadlineCallbacks& deadlines, const LinkDefinition& link, AcceptHandler onAccept)
            : acceptor_(ioContext), deadlines_(deadlines), onAccept_(std::move(onAccept)) {
            const auto bindIp = link.ip.empty() ? std::string_view("0.0.0.0") : std::string_view(link.ip);
            const auto address = asio::ip::make_address(bindIp);
            const asio::ip::tcp::endpoint endpoint(address, link.port);
            acceptor_.open(endpoint.protocol());
            acceptor_.set_option(asio::socket_base::reuse_address(true));
#if defined(SO_REUSEPORT) && !defined(_WIN32)
            const int enabled = 1;
            if (::setsockopt(acceptor_.native_handle(), SOL_SOCKET, SO_REUSEPORT, &enabled, sizeof(enabled)) != 0) {
                throw std::system_error(errno, std::generic_category(), "SO_REUSEPORT");
            }
#endif
            acceptor_.bind(endpoint);
            acceptor_.listen(asio::socket_base::max_listen_connections);
        }

        void start() { accept(); }

        void stop() noexcept {
            std::error_code ignored;
            if (retryToken_ != 0) {
                deadlines_.cancel(std::exchange(retryToken_, 0));
            }
            acceptor_.cancel(ignored);
            acceptor_.close(ignored);
        }

      private:
        void accept() {
            acceptor_.async_accept([self = shared_from_this()](const std::error_code& error, asio::ip::tcp::socket socket) {
                if (!self->acceptor_.is_open()) {
                    return;
                }
                if (!error) {
                    std::string remote;
                    std::error_code endpointError;
                    const auto endpoint = socket.remote_endpoint(endpointError);
                    if (!endpointError) {
                        remote = endpoint.address().to_string() + ':' +
                            std::to_string(endpoint.port());
                    }
                    self->onAccept_(std::move(socket), std::move(remote));
                    if (self->acceptor_.is_open()) {
                        self->accept();
                    }
                    return;
                }
                if (error == asio::error::operation_aborted) {
                    return;
                }
                self->retryToken_ = self->deadlines_.scheduleAfter(std::chrono::milliseconds(50), [self] {
                    self->retryToken_ = 0;
                    if (self->acceptor_.is_open()) {
                        self->accept();
                    }
                });
            });
        }

        asio::ip::tcp::acceptor acceptor_;
        const TcpDeadlineCallbacks& deadlines_;
        TcpDeadlineCallbacks::Token retryToken_ = 0;
        AcceptHandler onAccept_;
    };

    struct ClientTarget : std::enable_shared_from_this<ClientTarget> {
        TcpTransport& owner;
        std::string linkId;
        bool mqtt;
        LinkTargetDefinition target;
        TcpDeadlineCallbacks::Token deadline = 0;
        std::string connectionId;
        // 每次拨号借用独立的 socket；关闭后迟到的解析和连接回调不再匹配。
        std::shared_ptr<asio::ip::tcp::socket> connecting;
        std::optional<asio::ip::tcp::resolver> resolver;
        bool stopped = false;
        bool failed = false;
        std::string state = "connecting";
        std::string reason;
        std::string error;
        std::int64_t lastActivityAtMs = 0;

        ClientTarget(TcpTransport& ownerValue, const LinkDefinition& link, const LinkTargetDefinition& targetValue)
            : owner(ownerValue), linkId(link.id), mqtt(link.protocol == "MQTT"), target(targetValue) {}

        [[nodiscard]] std::string endpoint() const {
            return target.ip + ':' + std::to_string(target.port);
        }

        void stop() {
            if (std::exchange(stopped, true)) {
                return;
            }
            cancelConnect();
            if (!connectionId.empty()) {
                owner.close(std::exchange(connectionId, {}), "local_closed");
            }
            owner.targets_.release(linkId, target.id);
        }

        void connect() {
            if (stopped || connecting || !connectionId.empty()) {
                return;
            }
            const auto self = shared_from_this();
            state = failed ? "reconnecting" : "connecting";
            reason.clear();
            error.clear();
            owner.publish(linkId, state);
            if (stopped) {
                return;
            }
            std::error_code addressError;
            const auto address = asio::ip::make_address(target.ip, addressError);
            if (addressError && !mqtt) {
                fail(addressError);
                return;
            }

            const auto socket = std::make_shared<asio::ip::tcp::socket>(owner.ioContext_);
            connecting = socket;
            deadline = owner.deadlines_.scheduleAfter(std::chrono::seconds(10), [self, socket] {
                if (self->connecting == socket) {
                    self->deadline = 0;
                    self->fail(asio::error::timed_out);
                }
            });
            if (!addressError) {
                socket->async_connect({ address, target.port }, [self, socket](const std::error_code& error) {
                    self->connected(socket, error);
                });
                return;
            }
            resolver.emplace(owner.ioContext_);
            resolver->async_resolve(target.ip, std::to_string(target.port), [self, socket](const std::error_code& error, asio::ip::tcp::resolver::results_type endpoints) {
                if (self->connecting != socket) {
                    return;
                }
                self->resolver.reset();
                if (error) {
                    self->fail(error);
                    return;
                }
                asio::async_connect(*socket, endpoints, [self, socket](const std::error_code& error, const auto&) {
                    self->connected(socket, error);
                });
            });
        }

        void disconnected(const ProtocolConnectionInfo& info, std::string_view cause) {
            if (stopped || connectionId != info.connectionId) {
                return;
            }
            connectionId.clear();
            failed = true;
            state = "reconnecting";
            reason = cause;
            error.clear();
            scheduleReconnect();
        }

      private:
        void connected(const std::shared_ptr<asio::ip::tcp::socket>& socket, const std::error_code& error) {
            if (connecting != socket) {
                return;
            }
            if (error) {
                fail(error);
                return;
            }
            cancelDeadline();
            connecting.reset();
            state = "connected";
            failed = false;
            connectionId = service::infra::nextUuidV7(owner.uuidState_);
            owner.addConnection(linkId, target.id, connectionId, endpoint(), std::move(*socket));
        }

        void cancelDeadline() noexcept {
            if (deadline != 0) {
                owner.deadlines_.cancel(std::exchange(deadline, 0));
            }
        }

        void cancelConnect() noexcept {
            cancelDeadline();
            resolver.reset();
            if (connecting) {
                std::error_code ignored;
                connecting->close(ignored);
                connecting.reset();
            }
        }

        void fail(const std::error_code& cause) {
            cancelConnect();
            const auto failure = classify(cause);
            failed = true;
            state = failure.retry ? "reconnecting" : "error";
            reason = failure.reason;
            error = failure.message;
            owner.publish(linkId, state, reason, error);
            if (failure.retry) {
                scheduleReconnect();
            }
        }

        void scheduleReconnect() {
            if (stopped || deadline != 0) {
                return;
            }
            deadline = owner.deadlines_.scheduleAfter(std::chrono::seconds(2), [self = shared_from_this()] {
                self->deadline = 0;
                self->connect();
            });
        }
    };

    struct LinkRuntime {
        std::string protocol;
        bool client = false;
        bool stopping = false;
        std::shared_ptr<Listener> listener;
        std::map<std::string, std::shared_ptr<ClientTarget>, std::less<>> clients;
        // 借用存活 Connection 的不可变 ID、地址；摘除连接前先删索引。
        std::map<std::string_view, std::string_view, std::less<>> endpoints;
        std::string state;
        std::string reason;
        std::string error;
        std::int64_t lastActivityAtMs = 0;
    };

    void startServer(const LinkDefinition& link, LinkRuntime& runtime);
    std::size_t startDefinition(const LinkDefinition& link, std::size_t allowance = std::numeric_limits<std::size_t>::max());
    void startClient(const LinkDefinition& link, LinkRuntime& runtime, const LinkTargetDefinition& target);
    void reconcileClientTargets(const LinkDefinition& link, LinkRuntime& runtime, const std::set<ClientTargetKey>& restartClientTargets);
    void addConnection(std::string linkId, std::string targetId, std::string id, std::string remote, asio::ip::tcp::socket socket);
    void receive(const ProtocolConnectionInfo& info, std::vector<std::uint8_t> bytes);
    void removeConnection(const ProtocolConnectionInfo& info, std::string_view reason);
    void publish(const std::string& linkId, std::string state, std::string_view reason = {}, std::string_view error = {}, bool disconnected = false);

    struct PendingStates {
        TcpDeadlineCallbacks::Token token{};
        std::set<std::string, std::less<>> links;
    };

    void queueState(PendingStates& pending, const std::string& linkId, std::chrono::milliseconds delay);
    void stopLink(LinkRuntime& runtime);
    void stopTransports() noexcept;

    service::common::UuidV7State& uuidState_;
    asio::io_context& ioContext_;
    TcpDeadlineCallbacks deadlines_;
    std::size_t workerIndex_ = 0;
    TcpTargetClaims& targets_;
    ConnectedHandler onConnected_;
    PacketHandler onPacket_;
    DisconnectedHandler onDisconnected_;
    StateHandler onState_;
    PendingStates changed_;
    PendingStates activity_;
    std::map<std::string, LinkRuntime, std::less<>> links_;
    std::map<std::string, std::shared_ptr<Connection>, std::less<>> connections_;
    std::uint64_t sessionEpoch_ = 0;
    bool stopped_ = true;
};

} // namespace service::collector
