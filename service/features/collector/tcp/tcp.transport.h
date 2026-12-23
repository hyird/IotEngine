#pragma once

#include <array>
#include <asio.hpp>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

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
    using StateHandler = std::function<void(LinkState)>;
    using WriteHandler = std::function<void(bool)>;
    using TargetClaimHandler =
        std::function<void(std::string, std::string, std::string, std::function<void(bool)>)>;
    using TargetReleaseHandler = std::function<void(std::string, std::string, std::string)>;

    TcpTransport(service::common::UuidV7State& uuidState, asio::io_context& ioContext, TcpDeadlineCallbacks deadlines, std::size_t workerIndex, std::size_t workerCount, ConnectedHandler onConnected, PacketHandler onPacket, DisconnectedHandler onDisconnected, StateHandler onState, TargetClaimHandler onTargetClaim = {}, TargetReleaseHandler onTargetRelease = {})
        : uuidState_(uuidState), ioContext_(ioContext), deadlines_(std::move(deadlines)), workerIndex_(workerIndex),
          workerCount_(workerCount), onConnected_(std::move(onConnected)),
          onPacket_(std::move(onPacket)), onDisconnected_(std::move(onDisconnected)),
          onState_(std::move(onState)), onTargetClaim_(std::move(onTargetClaim)),
          onTargetRelease_(std::move(onTargetRelease)) {}

    TcpTransport(const TcpTransport&) = delete;
    TcpTransport& operator=(const TcpTransport&) = delete;

    ~TcpTransport() { stop(); }

    void reload(const RuntimeSnapshot& snapshot);

    void stopLinks(const std::set<std::string, std::less<>>& linkIds);

    void reconcile(const RuntimeSnapshot& snapshot, const RuntimeReconcilePlan& plan);

    void stop() noexcept;

    void close(std::string_view connectionId, std::string reason = "local_closed");

    [[nodiscard]] std::uint64_t advanceSessionEpoch(std::string_view connectionId);

    void send(std::string_view connectionId, std::vector<std::uint8_t> bytes, WriteHandler onDone = {}) {
        const auto current = connections_.find(connectionId);
        if (current == connections_.end()) {
            if (onDone) {
                onDone(false);
            }
            return;
        }
        current->second->send(std::move(bytes), std::move(onDone));
    }

    [[nodiscard]] std::vector<std::string> connectionIds(std::string_view linkId) const;

    [[nodiscard]] std::string connectionId(std::string_view linkId, std::string_view targetId) const {
        const auto current = clients_.find(std::string(linkId) + ':' + std::string(targetId));
        return current == clients_.end() ? std::string{} : current->second->connectionId;
    }

    // Revoke only the exact target connection generation identified by
    // connectionId.  The token is also used while a lease claim is pending,
    // so lease loss cannot leave a physical socket connected or allow a late
    // callback from this generation to affect a replacement.
    bool revokeTarget(std::string_view connectionId, std::string reason = "target_ownership_lost");

  private:
    struct Failure {
        std::string_view reason;
        std::string_view message;
        bool retry = true;
    };

    static Failure classify(const std::error_code& error);

    class Connection final : public std::enable_shared_from_this<Connection> {
      public:
        using BytesHandler =
            std::function<void(const std::string&, const std::string&, std::vector<std::uint8_t>)>;
        using CloseHandler = std::function<void(std::string_view, std::string_view)>;

        Connection(asio::ip::tcp::socket socket, std::string id, std::string remote, BytesHandler onBytes, CloseHandler onClose)
            : socket_(std::move(socket)), id_(std::move(id)), remote_(std::move(remote)),
              onBytes_(std::move(onBytes)), onClose_(std::move(onClose)) {}

        [[nodiscard]] const std::string& id() const noexcept { return id_; }

        [[nodiscard]] const std::string& remote() const noexcept { return remote_; }

        void start() {
            if (!closed_) {
                read();
            }
        }

        void close(std::string reason) { finish(std::move(reason)); }

        void send(std::vector<std::uint8_t> bytes, WriteHandler handler) {
            constexpr std::size_t kMaxWriteQueueSize = 512;
            if (closed_ || writes_.size() >= kMaxWriteQueueSize) {
                if (handler) {
                    handler(false);
                }
                if (!closed_ && writes_.size() >= kMaxWriteQueueSize) {
                    finish("write_queue_overflow");
                }
                return;
            }
            writes_.push_back({ std::move(bytes), std::move(handler) });
            if (!writing_) {
                writeNext();
            }
        }

      private:
        struct PendingWrite {
            std::vector<std::uint8_t> bytes;
            WriteHandler handler;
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
                    self->onBytes_(self->id_, self->remote_, std::move(bytes));
                }
                if (error) {
                    self->finish(std::string(classify(error).reason));
                } else if (!self->closed_) {
                    self->read();
                }
            });
        }

        void writeNext() {
            if (closed_ || writes_.empty()) {
                writing_ = false;
                return;
            }
            writing_ = true;
            asio::async_write(socket_, asio::buffer(writes_.front().bytes), [self = shared_from_this()](const std::error_code& error, std::size_t) {
                if (self->closed_) {
                    return;
                }
                auto handler = std::move(self->writes_.front().handler);
                self->writes_.pop_front();
                self->writing_ = false;
                if (handler) {
                    handler(!error);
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
            // 先按发送顺序完成所有回调，再通知断开。Asio 仍借用首项缓冲区，
            // 但其迟到的完成回调不能再访问已经停机的会话。
            for (auto& pending : writes_) {
                if (auto handler = std::move(pending.handler)) {
                    handler(false);
                }
            }
            while (writes_.size() > (writing_ ? 1U : 0U)) {
                writes_.pop_back();
            }
            onClose_(id_, reason);
        }

        asio::ip::tcp::socket socket_;
        std::string id_;
        std::string remote_;
        BytesHandler onBytes_;
        CloseHandler onClose_;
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
        struct Attempt final {
            std::string token;
            std::shared_ptr<asio::ip::tcp::socket> socket;
            std::shared_ptr<asio::ip::tcp::resolver> resolver;
            TcpDeadlineCallbacks::Token connectToken = 0;
            bool claimResponseReceived = false;
            bool leaseHeld = false;
            bool releaseRequested = false;
            bool cancelled = false;
        };

        TcpTransport& owner;
        LinkDefinition link;
        LinkTargetDefinition target;
        TcpDeadlineCallbacks::Token reconnectToken = 0;
        std::chrono::seconds ownedBackoff{ 2 };
        std::string connectionId;
        std::shared_ptr<Attempt> attempt;
        bool stopped = false;
        bool failed = false;
        std::string state = "connecting";
        std::string reason;
        std::string error;
        std::int64_t lastActivityAtMs = 0;

        ClientTarget(TcpTransport& ownerValue, LinkDefinition linkValue, LinkTargetDefinition targetValue)
            : owner(ownerValue), link(std::move(linkValue)), target(std::move(targetValue)) {}

        [[nodiscard]] std::string key() const { return link.id + ':' + target.id; }

        [[nodiscard]] std::string endpoint() const {
            return target.ip + ':' + std::to_string(target.port);
        }

        void start() { connect(); }

        void stop() {
            stopped = true;
            if (reconnectToken != 0) {
                owner.deadlines_.cancel(reconnectToken);
                reconnectToken = 0;
            }
            const auto currentAttempt = attempt;
            if (currentAttempt) {
                currentAttempt->cancelled = true;
                closeSocket(currentAttempt);
                release(currentAttempt);
            }
            const auto activeConnection = std::exchange(connectionId, {});
            if (!activeConnection.empty()) {
                owner.close(activeConnection, "local_closed");
            }
            attempt.reset();
        }

        void connect() {
            if (stopped || attempt || !connectionId.empty()) {
                return;
            }
            state = failed ? "reconnecting" : "connecting";
            reason.clear();
            error.clear();
            owner.publish(link.id, failed ? "reconnecting" : "connecting");
            std::error_code addressError;
            const auto address = asio::ip::make_address(target.ip, addressError);
            if (addressError && link.protocol != "MQTT") {
                fail(addressError);
                return;
            }

            // Claim the target before opening a physical socket. Two Collector
            // Workers may race here, but only the lease owner is allowed to
            // reach the device and become its active connection.
            const auto currentAttempt = std::make_shared<Attempt>();
            currentAttempt->token = service::infra::nextUuidV7(owner.uuidState_);
            attempt = currentAttempt;
            connectionId = currentAttempt->token;
            const auto claimCompleted = [self = shared_from_this(), currentAttempt](bool claimed) {
                self->onClaimCompleted(currentAttempt, claimed);
            };
            if (owner.onTargetClaim_) {
                owner.onTargetClaim_(link.id, target.id, currentAttempt->token, std::move(claimCompleted));
            } else {
                claimCompleted(true);
            }
        }

        void onClaimCompleted(const std::shared_ptr<Attempt>& currentAttempt, bool claimed) {
            if (currentAttempt->claimResponseReceived) {
                return;
            }
            currentAttempt->claimResponseReceived = true;
            currentAttempt->leaseHeld = claimed;
            const bool current = attempt == currentAttempt && connectionId == currentAttempt->token;
            if (!current) {
                if (claimed) {
                    release(currentAttempt, true);
                }
                return;
            }
            if (stopped || currentAttempt->cancelled) {
                if (claimed) {
                    release(currentAttempt, true);
                }
                clearAttempt(currentAttempt);
                return;
            }
            if (!claimed) {
                clearAttempt(currentAttempt);
                failed = true;
                state = "reconnecting";
                reason = "target_owned";
                error = "目标已由其他 Collector Worker 持有";
                owner.publish(link.id, "reconnecting", reason, error);
                const auto wait = ownedBackoff;
                ownedBackoff = std::min(std::chrono::seconds(15), ownedBackoff * 2);
                scheduleReconnect(wait);
                return;
            }
            ownedBackoff = std::chrono::seconds(2);

            state = "connecting";
            reason.clear();
            error.clear();
            currentAttempt->socket = std::make_shared<asio::ip::tcp::socket>(owner.ioContext_);
            currentAttempt->connectToken = owner.deadlines_.scheduleAfter(std::chrono::seconds(10), [self = shared_from_this(), currentAttempt] {
                currentAttempt->connectToken = 0;
                if (self->attempt == currentAttempt && !self->stopped && !currentAttempt->cancelled) {
                    self->fail(currentAttempt, asio::error::timed_out);
                }
            });
            std::error_code addressError;
            const auto address = asio::ip::make_address(target.ip, addressError);
            if (addressError && link.protocol != "MQTT") {
                fail(currentAttempt, addressError);
                return;
            }
            const auto connected = [self = shared_from_this(), currentAttempt](const std::error_code& connectError) {
                self->cancelConnectTimeout(*currentAttempt);
                if (self->attempt != currentAttempt || self->connectionId != currentAttempt->token) {
                    self->closeSocket(currentAttempt);
                    if (currentAttempt->leaseHeld) {
                        self->release(currentAttempt);
                    }
                    return;
                }
                if (connectError) {
                    self->fail(currentAttempt, connectError);
                    return;
                }
                if (self->stopped || currentAttempt->cancelled) {
                    self->closeSocket(currentAttempt);
                    self->release(currentAttempt);
                    self->clearAttempt(currentAttempt);
                    return;
                }
                self->state = "connected";
                self->reason.clear();
                self->error.clear();
                auto socket = std::move(*currentAttempt->socket);
                currentAttempt->socket.reset();
                self->owner.addConnection(self->link, self->target.id, currentAttempt->token, self->endpoint(), std::move(socket));
            };
            if (!addressError) {
                currentAttempt->socket->async_connect({ address, target.port }, connected);
            } else {
                currentAttempt->resolver = std::make_shared<asio::ip::tcp::resolver>(owner.ioContext_);
                currentAttempt->resolver->async_resolve(target.ip, std::to_string(target.port), [self = shared_from_this(), currentAttempt, connected](const std::error_code& error, asio::ip::tcp::resolver::results_type endpoints) {
                    if (self->attempt != currentAttempt || self->stopped || currentAttempt->cancelled) {
                        return;
                    }
                    if (error) {
                        self->fail(currentAttempt, error);
                        return;
                    }
                    asio::async_connect(*currentAttempt->socket, endpoints, [connected](const std::error_code& error, const auto&) {
                        connected(error);
                    });
                });
            }
        }

        void fail(const std::error_code& error) {
            fail({}, error);
        }

        void fail(const std::shared_ptr<Attempt>& currentAttempt, const std::error_code& error) {
            if (stopped || (currentAttempt && (attempt != currentAttempt || connectionId != currentAttempt->token))) {
                return;
            }
            closeSocket(currentAttempt);
            if (currentAttempt) {
                release(currentAttempt);
                clearAttempt(currentAttempt);
            }
            const auto failure = classify(error);
            failed = true;
            state = failure.retry ? "reconnecting" : "error";
            reason = failure.reason;
            this->error = failure.message;
            owner.publish(link.id, failure.retry ? "reconnecting" : "error", failure.reason, failure.message);
            if (!failure.retry) {
                return;
            }
            scheduleReconnect();
        }

        void revoke(std::string reason) {
            if (stopped || !attempt) {
                return;
            }
            const auto currentAttempt = attempt;
            currentAttempt->cancelled = true;
            release(currentAttempt);
            const bool physicalConnection = owner.connections_.contains(currentAttempt->token);
            if (physicalConnection) {
                owner.close(currentAttempt->token, std::move(reason));
                return;
            }
            closeSocket(currentAttempt);
            clearAttempt(currentAttempt);
            failed = true;
            state = "reconnecting";
            this->reason = std::move(reason);
            error.clear();
            owner.publish(link.id, "reconnecting", this->reason);
            scheduleReconnect();
        }

      private:
        void cancelConnectTimeout(Attempt& currentAttempt) noexcept {
            if (currentAttempt.connectToken != 0) {
                owner.deadlines_.cancel(std::exchange(currentAttempt.connectToken, 0));
            }
        }

        void closeSocket(const std::shared_ptr<Attempt>& currentAttempt) noexcept {
            if (!currentAttempt) {
                return;
            }
            cancelConnectTimeout(*currentAttempt);
            if (currentAttempt->resolver) {
                currentAttempt->resolver->cancel();
            }
            if (!currentAttempt->socket) {
                return;
            }
            std::error_code ignored;
            currentAttempt->socket->cancel(ignored);
            currentAttempt->socket->close(ignored);
        }

        void release(const std::shared_ptr<Attempt>& currentAttempt, bool force = false) {
            if (!currentAttempt || (!force && currentAttempt->releaseRequested)) {
                return;
            }
            currentAttempt->releaseRequested = true;
            if (owner.onTargetRelease_) {
                owner.onTargetRelease_(link.id, target.id, currentAttempt->token);
            }
        }

        void clearAttempt(const std::shared_ptr<Attempt>& currentAttempt) {
            if (attempt != currentAttempt) {
                return;
            }
            attempt.reset();
            connectionId.clear();
        }

        void scheduleReconnect(std::chrono::seconds delay = std::chrono::seconds(2)) {
            if (stopped || reconnectToken != 0) {
                return;
            }
            reconnectToken = owner.deadlines_.scheduleAfter(delay, [self = shared_from_this()] {
                self->reconnectToken = 0;
                self->connect();
            });
        }
    };

    void startServer(const LinkDefinition& link);

    void startDefinition(const LinkDefinition& link);

    void startClients(const LinkDefinition& link);

    void startClient(const LinkDefinition& link, const LinkTargetDefinition& target) {
        auto client = std::make_shared<ClientTarget>(*this, link, target);
        clients_.insert_or_assign(client->key(), client);
        client->start();
    }

    void reconcileClientTargets(
        const LinkDefinition& link,
        const std::set<ClientTargetKey>& restartClientTargets
    );

    void addConnection(const LinkDefinition& link, std::string targetId, std::string id, std::string remote, asio::ip::tcp::socket socket);

    void removeConnection(std::string_view id, std::string_view reason, bool notifyClient);

    void publishActivity(const std::string& linkId, bool server);

    void publish(std::string_view linkId, std::string state, std::string_view reason = {}, std::string_view error = {}) {
        if (!onState_ || stopped_) {
            return;
        }
        if (const auto pending = activityUpdates_.find(linkId); pending != activityUpdates_.end()) {
            deadlines_.cancel(pending->second);
            activityUpdates_.erase(pending);
        }
        LinkState status{ .linkId = std::string(linkId),
                          .workerIndex = workerIndex_,
                          .state = std::move(state),
                          .reason = std::string(reason),
                          .error = std::string(error),
                          .lastActivityAtMs = lastActivity_[std::string(linkId)] };
        for (const auto& [id, connection] : connections_) {
            const auto owner = connectionLinks_.find(id);
            if (owner != connectionLinks_.end() && owner->second == linkId) {
                status.remoteEndpoints.push_back(connection->remote());
            }
        }
        for (const auto& [key, client] : clients_) {
            (void)key;
            if (client->link.id != linkId) {
                continue;
            }
            status.targets.push_back({ .id = client->target.id, .state = client->state, .reason = client->reason, .error = client->error, .lastActivityAtMs = client->lastActivityAtMs });
        }
        onState_(std::move(status));
    }

    void stopTransports() noexcept;

    service::common::UuidV7State& uuidState_;
    asio::io_context& ioContext_;
    TcpDeadlineCallbacks deadlines_;
    std::size_t workerIndex_ = 0;
    std::size_t workerCount_ = 1;
    ConnectedHandler onConnected_;
    PacketHandler onPacket_;
    DisconnectedHandler onDisconnected_;
    StateHandler onState_;
    TargetClaimHandler onTargetClaim_;
    TargetReleaseHandler onTargetRelease_;
    std::map<std::string, LinkDefinition, std::less<>> definitions_;
    std::map<std::string, std::shared_ptr<Listener>, std::less<>> listeners_;
    std::map<std::string, std::shared_ptr<ClientTarget>, std::less<>> clients_;
    std::map<std::string, std::shared_ptr<Connection>, std::less<>> connections_;
    std::map<std::string, std::string, std::less<>> connectionLinks_;
    std::map<std::string, std::string, std::less<>> connectionTargets_;
    std::map<std::string, std::uint64_t, std::less<>> connectionEpochs_;
    std::map<std::string, std::int64_t, std::less<>> lastActivity_;
    std::map<std::string, TcpDeadlineCallbacks::Token, std::less<>> activityUpdates_;
    std::uint64_t sessionEpoch_ = 0;
    bool stopped_ = true;
};

} // namespace service::collector
