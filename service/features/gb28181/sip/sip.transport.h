#pragma once

#include <array>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>
#include <atomic>
#include <chrono>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include <ruvia/event_loop_ref.h>
#include <ruvia/http_io_buffer.h>
#include <ruvia/worker_timer.h>

#include "service/common/types/uuid.h"
#include "service/features/gb28181/device/device.protocol.h"
#include "service/features/gb28181/gb28181.config.h"
#include "service/features/gb28181/media/media.transport.h"
#include "service/features/gb28181/sip/sip.protocol.h"
#include "service/features/gb28181/sip/sip.types.h"
#include "service/infra/worker/completion.h"
#include "service/infra/worker/uuid_v7.h"

#ifdef GetMessage
#undef GetMessage
#endif

namespace service::gb28181::sip {

class SipServer : public std::enable_shared_from_this<SipServer> {
  public:
    using ViewerCountObserver =
        std::function<void(const std::string& streamId, unsigned int viewerCount)>;

    using OwnsRegistration = std::function<bool(const std::string&, std::uint64_t)>;

    SipServer(service::common::UuidV7State& uuidState, SipConfig sipConfig, MediaConfig mediaConfig, device::DeviceRegistry& deviceRegistry, std::shared_ptr<media::ZlmSdk> zlmSdk, ruvia::event_loop_ref ioLoop, ViewerCountObserver viewerCountObserver = {}, media::ZlmSdk::OwnerIndex owner = media::ZlmSdk::kUnassignedOwner, std::shared_ptr<DigestReplay> replay = std::make_shared<DigestReplay>(), std::function<bool()> admit = {}, OwnsRegistration owns = {});
    ~SipServer();

    void start();
    void stop();

    // The Collector installs a local projection barrier. The handler
    // is invoked on this SipServer's event_loop after the local registry event
    // has been emitted.  It must eventually call the supplied completion with
    // true only after the projections for this request are durable.
    // The completion may run from another thread; SipServer posts
    // the final response back to this event_loop.
    void setAcknowledgementHandler(
        std::function<void(std::function<void(bool)>)> handler
    );
    // The callback receives one public viewer session id for each session
    // removed from the local preview registry.  It runs on this event_loop.
    void setPreviewClosedHandler(
        std::function<void(const std::string& sessionId, std::uint64_t generation)> handler
    );
    // The callback receives one stream id when its local preview session is
    // removed and the SDK RTP server is closed.  It runs on this event_loop;
    // releasing an individual viewer while other viewers remain does not
    // invoke it.
    void setStreamClosedHandler(
        std::function<void(const std::string& streamId, std::uint64_t generation)> handler
    );

    // Runs on the accepting Worker. Late handoff notifications may only
    // invalidate the exact registration they displaced.
    void invalidateDevice(const std::string& deviceId, std::uint64_t generation);

    // One command can issue at most one physical request. The caller waits
    // for its local socket write, not just admission into the TCP queue.
    struct Control {
        std::uint64_t generation;
        std::chrono::steady_clock::time_point deadline;
        ruvia::stop_token stop;
        std::optional<infra::WorkerCompletionReceiver<bool>> written{};
    };

    bool queryCatalog(const std::string& deviceId, Control* control = nullptr);
    bool sendPtzControl(const std::string& deviceId, const std::string& channelId, const std::string& action, uint8_t speed, Control* control = nullptr);
    bool sendPtzPreciseControl(const std::string& deviceId, const std::string& channelId, double pan, double tilt, double zoom, Control* control = nullptr);
    std::optional<SipPreviewStartResult> startPreview(const std::string& deviceId, const std::string& channelId, Control* control = nullptr);
    std::optional<SipPreviewStopResult> stopPreview(const std::string& sessionId, Control* control = nullptr);
    bool renewPreview(const std::string& sessionId);
    std::optional<SipPreviewStopResult> stopPreviewByStream(const std::string& streamId);
    void markStreamOnline(const std::string& streamId, bool online);

    enum class SipTransport {
        Udp,
        Tcp,
    };

    struct TcpConnection final {
        explicit TcpConnection(asio::ip::tcp::socket value)
            : socket(std::move(value)) {}

        struct Write {
            std::string packet;
            std::string device;
            std::uint64_t generation;
            std::chrono::steady_clock::time_point deadline;
            ruvia::stop_token stop;
            std::optional<infra::WorkerCompletionSender<bool>> receipt;
        };

        std::uint64_t id{};
        asio::ip::tcp::socket socket;
        std::string key;
        std::string address;
        std::uint16_t port{ 0 };
        ruvia::http_io_buffer pending;
        std::size_t headerScanOffset{ 0 };
        std::optional<std::size_t> packetSize;
        std::unordered_set<std::string> registrations;
        std::deque<Write> writes;
    };

    using TcpConnectionPtr = std::shared_ptr<TcpConnection>;

    struct SipPeer {
        SipTransport transport{ SipTransport::Udp };
        asio::ip::udp::endpoint udp;
        TcpConnectionPtr tcp;
        std::string address;
        uint16_t port{ 0 };
    };

  private:
    enum class DeadlineKind {
        Catalog,
        Registration,
        Invite,
        ViewerLease,
        TcpIdle,
        UdpRetry,
        TcpRetry,
    };

    using Deadline = std::pair<DeadlineKind, std::string>;
    using DeadlineView = std::pair<DeadlineKind, std::string_view>;

    struct DeadlineLess {
        using is_transparent = void;

        bool operator()(DeadlineView left, DeadlineView right) const noexcept {
            return left < right;
        }
    };

    struct PreviewSession {
        std::string sessionId;
        std::string deviceId;
        std::string channelId;
        std::string streamId;
        std::uint64_t generation{};
        std::string callId;
        std::string fromTag;
        std::string toTag;
        std::string branch;
        std::string ssrc;
        unsigned int inviteCseq{ 0 };
        uint16_t rtpPort{ 0 };
        media::PlayUrls playUrls;
        SipPeer remote;
        bool established{ false };
        bool mediaOnline{ false };
        unsigned int viewerCount{ 0 };
        std::chrono::steady_clock::time_point inviteExpiresAt{};
    };

    service::common::UuidV7State& uuidState_;
    SipConfig sipConfig_;
    MediaConfig mediaConfig_;
    device::DeviceRegistry& deviceRegistry_;
    std::shared_ptr<media::ZlmSdk> zlmSdk_;
    ViewerCountObserver viewerCountObserver_;
    media::ZlmSdk::OwnerIndex owner_{ media::ZlmSdk::kUnassignedOwner };
    enum class State { Stopped,
                       Running,
                       Stopping };
    std::atomic<State> state_{ State::Stopped };

    [[nodiscard]] bool running() const noexcept { return state_.load() == State::Running; }

    ruvia::event_loop_ref ioLoop_;
    std::unique_ptr<asio::ip::udp::socket> udpSocket_;
    std::unique_ptr<asio::ip::tcp::acceptor> tcpAcceptor_;
    ruvia::event_loop_stop_registration stopRegistration_;
    std::array<char, 8192> udpBuffer_{};
    asio::ip::udp::endpoint udpRemote_;
    SipUnsupportedRequestGuard unsupportedRequestGuard_;
    std::atomic_uint cseq_{ 1 };
    std::uint64_t nextTcpConnectionId_{ 1 };
    std::unordered_map<std::string, TcpConnectionPtr> tcpConnections_;
    std::map<std::string, PreviewSession> previewSessions_;
    std::map<std::string, std::string> previewViewers_;
    std::shared_ptr<DigestReplay> replay_;
    std::function<bool()> admit_;
    OwnsRegistration owns_;
    std::map<Deadline, ruvia::worker_timer_registration, DeadlineLess> deadlines_;

    void startInLoop();
    void stopInLoop();
    void notifyViewerCountChanged(const std::string& streamId, unsigned int viewerCount) const noexcept;
    void notifyPreviewClosed(const std::string& sessionId, std::uint64_t generation) noexcept;
    void notifyStreamClosed(const std::string& streamId, std::uint64_t generation) noexcept;
    void receiveUdp();
    void acceptTcp();
    void readTcp(const TcpConnectionPtr& connection);
    void removeTcpConnection(const TcpConnectionPtr& connection);
    void processTcpPending(const TcpConnectionPtr& connection);
    [[nodiscard]] bool currentConnection(const TcpConnectionPtr& connection) const;
    [[nodiscard]] bool registered(const std::string& deviceId, std::uint64_t generation) const;
    [[nodiscard]] bool registeredRemoteMatches(const std::string& deviceId, const SipPeer& remote) const;
    bool continueTcpWrite(const TcpConnectionPtr& connection);
    void handlePacket(std::string_view packet, const SipPeer& remote);
    void handleRegister(const SipMessage& message, const SipPeer& remote);
    void handleMessage(const SipMessage& message, const SipPeer& remote);
    void handleResponse(const SipMessage& message, const SipPeer& remote);
    void handleInviteOk(const SipMessage& message, const SipPeer& remote);
    void sendResponse(const SipMessage& request, const SipPeer& remote, int statusCode, const std::string& reason, const std::string& extraHeaders = {}, const std::string& deviceId = {}, std::uint64_t generation = 0);
    void acknowledge(const SipMessage& request, const SipPeer& remote, const std::string& deviceId);
    [[nodiscard]] bool sendRequest(std::string request, const SipPeer& remote, const std::string& deviceId, std::uint64_t generation, Control* control = nullptr);
    std::optional<SipPeer> registeredPeer(const device::DeviceRouteSnapshot& route) const;
    void scheduleCatalogQuery(const std::string& deviceId);
    void scheduleDeadline(DeadlineKind kind, const std::string& key, std::chrono::milliseconds delay);
    void cancelDeadline(DeadlineKind kind, const std::string& key);
    void expireDeadline(const Deadline& deadline);
    void closeDeviceSessions(const std::string& deviceId);
    void invalidateDeviceInLoop(const std::string& deviceId, std::string reason, bool closeTransport);

    std::function<void(std::function<void(bool)>)> acknowledgementHandler_;
    std::function<void(const std::string& sessionId, std::uint64_t)> previewClosedHandler_;
    std::function<void(const std::string& streamId, std::uint64_t)> streamClosedHandler_;
};

} // namespace service::gb28181::sip
