#include "service/features/gb28181/sip/sip.transport.h"

#include <algorithm>
#include <array>
#include <asio/write.hpp>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <exception>
#include <iostream>
#include <locale>
#include <pugixml.hpp>
#include <random>
#include <sstream>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/asio_bridge.h>
#include <ruvia/binary_text_encoding.h>
#include <ruvia/borrowed_text.h>
#include <ruvia/decimal_text.h>
#include <ruvia/task.h>
#include <ruvia/timeout_duration.h>

#include "service/common/types/uuid.h"
#include "service/features/gb28181/sip/sip.protocol.h"
#include "service/infra/logging/log.h"

#if !defined(_WIN32)
#include <sys/socket.h>

#include "service/infra/worker/uuid_v7.h"
#endif

namespace service::gb28181::sip {

namespace {

constexpr std::size_t kMaxSipHeaderBytes = 64 * 1024;
constexpr std::size_t kMaxSipBodyBytes = 8 * 1024 * 1024;
constexpr std::string_view kSipHeaderSeparator = "\r\n\r\n";
constexpr std::size_t kMaxPendingSipBytes = kMaxSipHeaderBytes + kSipHeaderSeparator.size() + kMaxSipBodyBytes;
constexpr std::size_t kTcpReadBytes = 8192;
constexpr std::size_t kMaxTcpConnections = 2048;
constexpr auto kTcpIdleTimeout = std::chrono::seconds(180);

struct RemoteEndpoint {
    std::string host;
    uint16_t port{ 0 };
};

template <typename Endpoint>
std::string endpointKey(const Endpoint& endpoint) {
    const auto address = endpoint.address().to_string();
    return endpoint.address().is_v6()
        ? "[" + address + "]:" + std::to_string(endpoint.port())
        : address + ":" + std::to_string(endpoint.port());
}

std::string extractUserFromSipUri(const std::string& value) {
    const auto sip = value.find("sip:");
    if (sip == std::string::npos) {
        return {};
    }
    const auto begin = sip + 4;
    const auto end = value.find_first_of("@;>", begin);
    if (end == std::string::npos) {
        return value.substr(begin);
    }
    return value.substr(begin, end - begin);
}

std::string extractTag(const std::string& value) {
    const auto tag = value.find("tag=");
    if (tag == std::string::npos) {
        return {};
    }
    const auto begin = tag + 4;
    const auto end = value.find_first_of(";> \t\r\n", begin);
    if (end == std::string::npos) {
        return value.substr(begin);
    }
    return value.substr(begin, end - begin);
}

std::optional<int> registrationExpires(const SipMessage& message) {
    auto value = message.header("Expires");
    std::string_view seconds = value;
    if (value.empty()) {
        value = message.header("Contact");
        constexpr std::string_view marker = "expires=";
        const auto match = std::ranges::search(value, marker, {}, ruvia::http_ascii_to_lower);
        if (match.empty()) {
            return std::nullopt;
        }
        seconds = std::string_view(match.end(), value.end());
        seconds = seconds.substr(0, seconds.find_first_of(";> \t\r\n"));
    }
    const auto parsed = ruvia::parse_integer<unsigned int>(seconds);
    if (!parsed || !std::in_range<int>(*parsed)) {
        return std::nullopt;
    }
    return static_cast<int>(*parsed);
}

struct CSeqValue {
    unsigned int number{ 0 };
    std::string method;
};

std::optional<CSeqValue> parseCSeq(const std::string& value) {
    std::istringstream input(value);
    std::string numberText;
    std::string method;
    std::string extra;
    if (!(input >> numberText >> method) || (input >> extra)) {
        return std::nullopt;
    }
    const auto number = ruvia::parse_integer<unsigned int>(numberText);
    if (!number) {
        return std::nullopt;
    }
    return CSeqValue{ .number = *number, .method = std::move(method) };
}

std::string peerToString(const SipServer::SipPeer& peer) {
    const auto host = peer.address.find(':') != std::string::npos &&
            !peer.address.starts_with('[')
        ? "[" + peer.address + "]"
        : peer.address;
    return host + ":" + std::to_string(peer.port);
}

const char* transportName(SipServer::SipTransport transport) {
    return transport == SipServer::SipTransport::Tcp ? "TCP" : "UDP";
}

bool samePeer(const SipServer::SipPeer& expected, const SipServer::SipPeer& actual) {
    if (expected.transport != actual.transport || expected.address != actual.address ||
        expected.port != actual.port) {
        return false;
    }
    return expected.transport == SipServer::SipTransport::Udp ||
        (expected.tcp && expected.tcp == actual.tcp);
}

std::optional<std::uint64_t> connectionId(const SipServer::SipPeer& remote) {
    if (remote.transport == SipServer::SipTransport::Tcp) {
        return remote.tcp->id;
    }
    return std::nullopt;
}

bool withinControlWindow(const SipServer::Control* control, std::uint64_t generation) {
    return !control || (control->generation == generation && !control->stop.stop_requested() && std::chrono::steady_clock::now() < control->deadline);
}

std::string lower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return value;
}

std::string trim(std::string value) {
    const auto notSpace = [](unsigned char c) {
        return !std::isspace(c);
    };
    value.erase(value.begin(), std::find_if(value.begin(), value.end(), notSpace));
    value.erase(std::find_if(value.rbegin(), value.rend(), notSpace).base(), value.end());
    return value;
}

std::optional<unsigned int> parseUnsigned(std::string value) {
    return ruvia::parse_integer<unsigned int>(trim(std::move(value)));
}

std::string compactForLog(std::string_view value, std::size_t limit = 512) {
    const auto truncated = value.size() > limit;
    value = value.substr(0, limit);

    std::string output;
    output.reserve(value.size());
    for (const auto ch : value) {
        if (ch == '\r') {
            output += "\\r";
        } else if (ch == '\n') {
            output += "\\n";
        } else if (ch == '\t') {
            output += "\\t";
        } else {
            output.push_back(ch);
        }
    }
    if (truncated) {
        output += "...";
    }
    return output;
}

std::optional<RemoteEndpoint> parseRemoteEndpoint(const std::string& remoteAddress) {
    const auto colon = remoteAddress.rfind(':');
    if (colon == std::string::npos || colon == 0 || colon + 1 >= remoteAddress.size()) {
        return std::nullopt;
    }

    const auto port = parseUnsigned(remoteAddress.substr(colon + 1));
    if (!port || *port == 0 || *port > 65535) {
        return std::nullopt;
    }
    auto host = remoteAddress.substr(0, colon);
    if (host.front() == '[') {
        if (host.size() < 3 || host.back() != ']') {
            return std::nullopt;
        }
        host = host.substr(1, host.size() - 2);
    } else if (host.find(':') != std::string::npos) {
        return std::nullopt;
    }
    return RemoteEndpoint{ std::move(host), static_cast<uint16_t>(*port) };
}

std::string routeUnavailableReason(const std::optional<device::DeviceRouteSnapshot>& route) {
    if (!route.has_value()) {
        return "device_not_registered";
    }
    if (!route->online) {
        return "device_offline";
    }
    if (route->remoteAddress.empty()) {
        return "remote_address_empty";
    }
    return {};
}

void logSipPacket(
    const char* direction,
    const SipMessage& message,
    const SipServer::SipPeer& remote,
    std::size_t bytes,
    bool includeBody
) {
    LOG_DEBUG << "[GB28181][SIP][" << direction << "] " << transportName(remote.transport)
              << " " << peerToString(remote)
              << ", start_line=\"" << message.startLine << "\""
              << ", call_id=" << message.header("Call-ID")
              << ", cseq=\"" << message.header("CSeq") << "\""
              << ", bytes=" << bytes
              << ", body_bytes=" << message.body.size();

    if (includeBody && !message.body.empty()) {
        LOG_TRACE << "[GB28181][SIP][" << direction << "_BODY] " << transportName(remote.transport)
                  << " " << peerToString(remote)
                  << ", call_id=" << message.header("Call-ID")
                  << ", body=\"" << compactForLog(message.body, 2048) << "\"";
    }
}

void logSipSend(const std::string& packet, const SipServer::SipPeer& remote, bool includeBody) {
    const auto message = SipMessage::parse(packet);
    if (!message.has_value()) {
        LOG_DEBUG << "[GB28181][SIP][TX] " << transportName(remote.transport)
                  << " " << peerToString(remote)
                  << ", bytes=" << packet.size()
                  << ", first_bytes=\"" << compactForLog(packet, 160) << "\"";
        return;
    }
    logSipPacket("TX", *message, remote, packet.size(), includeBody);
}

std::string xmlText(const pugi::xml_node& node, const char* name) {
    return node.child(name).text().as_string();
}

int xmlInt(const pugi::xml_node& node, const char* name, int fallback = -1) {
    auto text = xmlText(node, name);
    if (text.empty()) {
        text = xmlText(node.child("Info"), name);
    }
    return ruvia::parse_integer<int>(trim(std::move(text))).value_or(fallback);
}

bool statusOnline(const std::string& status) {
    return status == "ON" || status == "ONLINE" || status == "OK";
}

std::string escapeXmlText(std::string_view value) {
    std::string escaped;
    escaped.reserve(value.size());
    for (const char ch : value) {
        switch (ch) {
            case '&':
                escaped += "&amp;";
                break;
            case '<':
                escaped += "&lt;";
                break;
            case '>':
                escaped += "&gt;";
                break;
            case '"':
                escaped += "&quot;";
                break;
            case '\'':
                escaped += "&apos;";
                break;
            default:
                escaped.push_back(ch);
                break;
        }
    }
    return escaped;
}

std::string makeToken(const char* prefix) {
    static thread_local std::mt19937_64 rng{ std::random_device{}() };
    std::ostringstream output;
    output << prefix << std::chrono::steady_clock::now().time_since_epoch().count() << rng();
    return output.str();
}

std::string ptzCommand(const std::string& action, uint8_t speed) {
    const auto clamped = static_cast<uint8_t>(std::min<unsigned int>(speed, 255));
    uint8_t command = 0x00;
    uint8_t panSpeed = 0x00;
    uint8_t tiltSpeed = 0x00;
    uint8_t zoomSpeed = 0x00;

    if (action == "left") {
        command = 0x02;
        panSpeed = clamped;
    } else if (action == "right") {
        command = 0x01;
        panSpeed = clamped;
    } else if (action == "up") {
        command = 0x08;
        tiltSpeed = clamped;
    } else if (action == "down") {
        command = 0x04;
        tiltSpeed = clamped;
    } else if (action == "zoomin") {
        command = 0x10;
        zoomSpeed = clamped;
    } else if (action == "zoomout") {
        command = 0x20;
        zoomSpeed = clamped;
    }

    std::array<uint8_t, 8> bytes{ 0xA5, 0x0F, 0x01, command, panSpeed, tiltSpeed, zoomSpeed, 0x00 };
    unsigned int checksum = 0;
    for (std::size_t i = 0; i < bytes.size() - 1; ++i) {
        checksum += bytes[i];
    }
    bytes.back() = static_cast<uint8_t>(checksum & 0xFF);

    return ruvia::encode_upper_hex(std::as_bytes(std::span(bytes)));
}

ruvia::task<void> runLoopWork(auto work) {
    work();
    co_return;
}

void runOnLoopAndWait(const ruvia::event_loop_ref& loop, auto work) {
    // Supervisor-only lifecycle barrier used before HTTP serving starts and
    // after it stops. Request/Worker paths stay asynchronous on their Worker.
    if (!loop.valid()) {
        throw std::runtime_error("GB28181 SIP IO loop is not configured");
    }
    if (loop.worker().is_current()) {
        work();
        return;
    }
    // A different Ruvia worker cannot wait for a root task. Reject before
    // admission so no work borrowing the caller's state is left behind.
    if (ruvia::worker_ref::current().valid()) {
        throw std::logic_error("GB28181 SIP lifecycle cannot block another worker");
    }
    auto submitted = loop.submit(runLoopWork(std::move(work)));
    if (!submitted.accepted()) {
        throw std::runtime_error("GB28181 SIP worker rejected operation");
    }
    std::move(submitted).take_value().take_value();
}

template <typename Socket>
void enablePortReuse(Socket& socket, std::error_code& error) {
#if defined(SO_REUSEPORT) && !defined(_WIN32)
    int enabled = 1;
    if (::setsockopt(socket.native_handle(), SOL_SOCKET, SO_REUSEPORT, &enabled, sizeof(enabled)) != 0) {
        error = std::error_code(errno, std::generic_category());
        return;
    }
#else
    (void)socket;
#endif
    error.clear();
}

} // namespace

SipServer::SipServer(service::common::UuidV7State& uuidState, SipConfig sipConfig, MediaConfig mediaConfig, device::DeviceRegistry& deviceRegistry, std::shared_ptr<media::ZlmSdk> zlmSdk, ruvia::event_loop_ref ioLoop, ViewerCountObserver viewerCountObserver, media::ZlmSdk::OwnerIndex owner, std::shared_ptr<DigestReplay> replay, std::function<bool()> admit, OwnsRegistration owns)
    : uuidState_(uuidState),
      sipConfig_(std::move(sipConfig)),
      mediaConfig_(std::move(mediaConfig)),
      deviceRegistry_(deviceRegistry),
      zlmSdk_(std::move(zlmSdk)),
      viewerCountObserver_(std::move(viewerCountObserver)),
      owner_(owner),
      ioLoop_(std::move(ioLoop)), replay_(std::move(replay)), admit_(std::move(admit)), owns_(std::move(owns)) {}

void SipServer::setAcknowledgementHandler(
    std::function<void(std::function<void(bool)>)> handler
) {
    if (state_.load() != State::Stopped && ioLoop_.valid() && !ioLoop_.worker().is_current()) {
        runOnLoopAndWait(ioLoop_, [this, handler = std::move(handler)]() mutable {
            acknowledgementHandler_ = std::move(handler);
        });
        return;
    }
    acknowledgementHandler_ = std::move(handler);
}

void SipServer::setPreviewClosedHandler(
    std::function<void(const std::string& sessionId, std::uint64_t generation)> handler
) {
    if (state_.load() != State::Stopped && ioLoop_.valid() && !ioLoop_.worker().is_current()) {
        runOnLoopAndWait(ioLoop_, [this, handler = std::move(handler)]() mutable {
            previewClosedHandler_ = std::move(handler);
        });
        return;
    }
    previewClosedHandler_ = std::move(handler);
}

void SipServer::setStreamClosedHandler(
    std::function<void(const std::string& streamId, std::uint64_t generation)> handler
) {
    if (state_.load() != State::Stopped && ioLoop_.valid() && !ioLoop_.worker().is_current()) {
        runOnLoopAndWait(ioLoop_, [this, handler = std::move(handler)]() mutable {
            streamClosedHandler_ = std::move(handler);
        });
        return;
    }
    streamClosedHandler_ = std::move(handler);
}

void SipServer::invalidateDevice(const std::string& deviceId, std::uint64_t generation) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return;
    }
    const auto current = deviceRegistry_.findRouteSnapshot(deviceId);
    if (current && current->online && current->sessionGeneration == generation) {
        invalidateDeviceInLoop(deviceId, "registration_replaced", true);
    }
}

SipServer::~SipServer() {
    if (!running()) {
        return;
    }
    if (ioLoop_.valid() && ioLoop_.worker().is_current()) {
        stopInLoop();
    } else {
        LOG_WARN << "[GB28181][SIP] SipServer destroyed while running; call stop() before destruction";
    }
}

void SipServer::start() {
    if (weak_from_this().expired()) {
        throw std::logic_error(
            "SipServer must be owned by std::shared_ptr before start()"
        );
    }
    if (state_.load() != State::Stopped) {
        LOG_DEBUG << "[GB28181][SIP] Start skipped: server already running or stopping";
        return;
    }

    LOG_DEBUG << "[GB28181][SIP] Starting, listen=" << sipConfig_.host << ":" << sipConfig_.port
              << ", domain=" << sipConfig_.domain
              << ", sip_id=" << sipConfig_.id
              << ", public_ip=" << sipConfig_.publicIp
              << ", media_rtp_ip=" << mediaConfig_.rtpPublicIp
              << ", rtp_port_range=" << mediaConfig_.rtpPortRangeStart << "-" << mediaConfig_.rtpPortRangeEnd
              << ", zlm_media_workers=" << mediaConfig_.workerThreads;

    if (!ioLoop_.valid()) {
        throw std::runtime_error("GB28181 SIP IO loop is not configured");
    }
    const auto transport = lower(sipConfig_.transport);
    if (transport != "udp" && transport != "tcp" && transport != "both") {
        throw std::runtime_error(
            "GB28181 SIP transport must be udp, tcp or both"
        );
    }
    if (sipConfig_.registrationTimeoutSeconds <= 0 ||
        sipConfig_.inviteTimeoutSeconds <= 0 ||
        sipConfig_.viewerLeaseTimeoutSeconds <= 0 ||
        sipConfig_.nonceTtlSeconds <= 0) {
        throw std::runtime_error("GB28181 SIP timeouts must be positive");
    }
    runOnLoopAndWait(ioLoop_, [this] {
        if (state_.load() != State::Stopped) {
            return;
        }
        state_.store(State::Running);
        try {
            startInLoop();
        } catch (...) {
            // startInLoop may have bound one transport before another
            // transport failed (for example TCP after UDP).  Clear every
            // partially-created socket and timer while still on the owning
            // event_loop so a failed Collector initialization cannot leak a
            // listener into the next worker incarnation.
            stopInLoop();
            throw;
        }
    });
}

void SipServer::stop() {
    if (state_.load() == State::Stopped) {
        LOG_DEBUG << "[GB28181][SIP] Stop skipped: server is not running";
        return;
    }

    if (!ioLoop_.valid()) {
        LOG_DEBUG << "[GB28181][SIP] Stop skipped: IO loop is not available";
        return;
    }
    LOG_DEBUG << "[GB28181][SIP] Stopping";
    runOnLoopAndWait(ioLoop_, [this] {
        stopInLoop();
    });
}

void SipServer::startInLoop() {
    if (!ioLoop_.valid() || !ioLoop_.worker().is_current()) {
        throw std::runtime_error("GB28181 SIP IO loop is not available");
    }

    stopRegistration_ = ioLoop_.on_stop([weak = weak_from_this()]() -> ruvia::task<void> {
        if (const auto self = weak.lock()) {
            self->stopInLoop();
        }
        co_return;
    });

    std::error_code error;
    const auto address = asio::ip::make_address(sipConfig_.host, error);
    if (error) {
        throw std::runtime_error("Invalid GB28181 SIP listen address: " + error.message());
    }

    const auto transport = lower(sipConfig_.transport);
    if (transport == "udp" || transport == "both") {
        const asio::ip::udp::endpoint endpoint(address, sipConfig_.port);
        udpSocket_ = std::make_unique<asio::ip::udp::socket>(ruvia::asio_context(ioLoop_));
        udpSocket_->open(endpoint.protocol(), error);
        if (error) {
            throw std::runtime_error("Could not open GB28181 UDP socket: " + error.message());
        }
        udpSocket_->set_option(asio::socket_base::reuse_address(true), error);
        if (error) {
            throw std::runtime_error("Could not configure GB28181 UDP socket: " + error.message());
        }
        enablePortReuse(*udpSocket_, error);
        if (error) {
            throw std::runtime_error("Could not configure GB28181 UDP port reuse: " + error.message());
        }
        udpSocket_->bind(endpoint, error);
        if (error) {
            throw std::runtime_error("Could not bind GB28181 UDP socket: " + error.message());
        }
        receiveUdp();
        LOG_DEBUG << "[GB28181][SIP] UDP listening on " << sipConfig_.host << ":"
                  << sipConfig_.port << " via Ruvia core worker " << ioLoop_.worker().id();
    }

    if (transport == "tcp" || transport == "both") {
        const asio::ip::tcp::endpoint endpoint(address, sipConfig_.port);
        tcpAcceptor_ =
            std::make_unique<asio::ip::tcp::acceptor>(ruvia::asio_context(ioLoop_));
        tcpAcceptor_->open(endpoint.protocol(), error);
        if (error) {
            throw std::runtime_error("Could not open GB28181 TCP acceptor: " + error.message());
        }
        tcpAcceptor_->set_option(asio::socket_base::reuse_address(true), error);
        if (error) {
            throw std::runtime_error("Could not configure GB28181 TCP acceptor: " + error.message());
        }
        enablePortReuse(*tcpAcceptor_, error);
        if (error) {
            throw std::runtime_error("Could not configure GB28181 TCP port reuse: " + error.message());
        }
        tcpAcceptor_->bind(endpoint, error);
        if (error) {
            throw std::runtime_error("Could not bind GB28181 TCP acceptor: " + error.message());
        }
        tcpAcceptor_->listen(asio::socket_base::max_listen_connections, error);
        if (error) {
            throw std::runtime_error("Could not listen on GB28181 TCP acceptor: " + error.message());
        }
        acceptTcp();
        LOG_DEBUG << "[GB28181][SIP] TCP listening on " << sipConfig_.host << ":"
                  << sipConfig_.port << " via Ruvia core worker " << ioLoop_.worker().id();
    }
}

void SipServer::stopInLoop() {
    if (!running()) {
        return;
    }
    // Close notifications can reenter start()/stop() on this same worker.
    state_.store(State::Stopping);
    stopRegistration_.reset();
    deadlines_.clear();
    const auto sessionCount = previewSessions_.size();
    const auto viewerCount = previewViewers_.size();
    std::vector<std::string> sessions;
    sessions.reserve(sessionCount);
    for (const auto& [id, _] : previewSessions_) {
        sessions.push_back(id);
    }
    for (const auto& id : sessions) {
        (void)stopPreview(id);
    }

    for (const auto& id : deviceRegistry_.onlineDeviceIds()) {
        deviceRegistry_.markOffline(id);
    }

    std::error_code error;
    if (udpSocket_) {
        udpSocket_->cancel(error);
        udpSocket_->close(error);
        udpSocket_.reset();
    }
    if (tcpAcceptor_) {
        tcpAcceptor_->cancel(error);
        tcpAcceptor_->close(error);
        tcpAcceptor_.reset();
    }

    std::size_t tcpConnectionCount = 0;
    tcpConnectionCount = tcpConnections_.size();
    for (auto& [_, connection] : tcpConnections_) {
        if (!connection) {
            continue;
        }
        for (auto& write : connection->writes) {
            write.receipt.reset();
        }
        connection->socket.cancel(error);
        connection->socket.shutdown(asio::ip::tcp::socket::shutdown_both, error);
        connection->socket.close(error);
    }
    tcpConnections_.clear();
    state_.store(State::Stopped);

    LOG_DEBUG << "[GB28181][SIP] Stopped, active_sessions=" << sessionCount
              << ", active_viewers=" << viewerCount
              << ", tcp_connections=" << tcpConnectionCount;
}

void SipServer::notifyViewerCountChanged(const std::string& streamId, unsigned int viewerCount) const noexcept {
    if (!viewerCountObserver_) {
        return;
    }
    try {
        viewerCountObserver_(streamId, viewerCount);
    } catch (const std::exception& error) {
        LOG_WARN << "[GB28181][Preview] Viewer count observer failed, stream_id="
                 << streamId << ", viewers=" << viewerCount
                 << ", error=" << error.what();
    } catch (...) {
        LOG_WARN << "[GB28181][Preview] Viewer count observer failed, stream_id="
                 << streamId << ", viewers=" << viewerCount
                 << ", error=unknown";
    }
}

void SipServer::notifyPreviewClosed(const std::string& sessionId, std::uint64_t generation) noexcept {
    if (!previewClosedHandler_) {
        return;
    }
    try {
        const auto handler = previewClosedHandler_;
        handler(sessionId, generation);
    } catch (const std::exception& error) {
        LOG_WARN << "[GB28181][Preview] Closed observer failed, session="
                 << sessionId << ", error=" << error.what();
    } catch (...) {
        LOG_WARN << "[GB28181][Preview] Closed observer failed, session="
                 << sessionId << ", error=unknown";
    }
}

void SipServer::notifyStreamClosed(const std::string& streamId, std::uint64_t generation) noexcept {
    if (!streamClosedHandler_ || streamId.empty()) {
        return;
    }
    try {
        const auto handler = streamClosedHandler_;
        handler(streamId, generation);
    } catch (const std::exception& error) {
        LOG_WARN << "[GB28181][Preview] Stream closed observer failed, stream_id="
                 << streamId << ", error=" << error.what();
    } catch (...) {
        LOG_WARN << "[GB28181][Preview] Stream closed observer failed, stream_id="
                 << streamId << ", error=unknown";
    }
}

void SipServer::receiveUdp() {
    if (!running() || !udpSocket_ || !udpSocket_->is_open()) {
        return;
    }
    const auto weak = weak_from_this();
    udpSocket_->async_receive_from(
        asio::buffer(udpBuffer_),
        udpRemote_,
        [weak](const std::error_code& error, std::size_t size) {
            const auto self = weak.lock();
            if (!self || !self->running()) {
                return;
            }
            if (error) {
                if (error == asio::error::operation_aborted) {
                    return;
                }
                LOG_WARN << "[GB28181][SIP] UDP receive failed: " << error.message();
                self->scheduleDeadline(DeadlineKind::UdpRetry, {}, std::chrono::milliseconds(50));
                return;
            }
            SipPeer peer;
            peer.transport = SipTransport::Udp;
            peer.udp = self->udpRemote_;
            peer.address = self->udpRemote_.address().to_string();
            peer.port = self->udpRemote_.port();
            if (self->sipConfig_.logging) {
                LOG_DEBUG << "[GB28181][SIP][UDP_RX] remote=" << peerToString(peer)
                          << ", bytes=" << size;
            }
            self->handlePacket({ self->udpBuffer_.data(), size }, peer);
            self->receiveUdp();
        }
    );
}

void SipServer::acceptTcp() {
    if (!running() || !tcpAcceptor_ || !tcpAcceptor_->is_open()) {
        return;
    }
    const auto weak = weak_from_this();
    tcpAcceptor_->async_accept([weak](const std::error_code& error, asio::ip::tcp::socket socket) {
        const auto self = weak.lock();
        if (!self || !self->running()) {
            return;
        }
        if (error) {
            if (error == asio::error::operation_aborted) {
                return;
            }
            LOG_WARN << "[GB28181][SIP] TCP accept failed: " << error.message();
            self->scheduleDeadline(DeadlineKind::TcpRetry, {}, std::chrono::milliseconds(50));
            return;
        }
        std::error_code endpointError;
        const auto endpoint = socket.remote_endpoint(endpointError);
        if (endpointError) {
            LOG_WARN << "[GB28181][SIP] TCP remote endpoint failed: "
                     << endpointError.message();
            socket.close(endpointError);
            self->acceptTcp();
            return;
        }
        const auto key = endpointKey(endpoint);
        if (!self->tcpConnections_.contains(key) &&
            self->tcpConnections_.size() >= kMaxTcpConnections) {
            LOG_WARN << "[GB28181][SIP] Rejecting TCP connection from " << key
                     << ", active_connections=" << self->tcpConnections_.size();
            socket.close(endpointError);
            self->acceptTcp();
            return;
        }
        if (const auto found = self->tcpConnections_.find(key); found != self->tcpConnections_.end()) {
            // Retire the previous socket while it still owns the idle timer.
            const auto previous = found->second;
            self->removeTcpConnection(previous);
        }
        auto connection = std::make_shared<TcpConnection>(std::move(socket));
        connection->id = self->nextTcpConnectionId_++;
        connection->key = key;
        connection->address = endpoint.address().to_string();
        connection->port = endpoint.port();
        self->tcpConnections_[connection->key] = connection;
        self->scheduleDeadline(DeadlineKind::TcpIdle, connection->key, kTcpIdleTimeout);
        LOG_DEBUG << "[GB28181][SIP] TCP connected from " << connection->key;
        self->readTcp(connection);
        self->acceptTcp();
    });
}

void SipServer::readTcp(const TcpConnectionPtr& connection) {
    if (!running() || !connection || !connection->socket.is_open()) {
        return;
    }
    auto& pending = connection->pending;
    if (pending.empty()) {
        pending.clear_retaining_small(kTcpReadBytes);
    }
    // Only an incomplete frame remains. Leave bytes beyond the maximum
    // frame in the socket for the next read, even for pipelined requests.
    const auto limit = std::min(kTcpReadBytes, kMaxPendingSipBytes - pending.size());
    auto writable = pending.prepare_spare();
    if (writable.empty()) {
        writable = pending.prepare(limit);
    }
    const auto weak = weak_from_this();
    connection->socket.async_read_some(
        asio::buffer(writable.data(), std::min(writable.size(), limit)),
        [weak, connection](const std::error_code& error, std::size_t size) {
            const auto self = weak.lock();
            if (!self || !self->running() || !self->currentConnection(connection)) {
                return;
            }
            if (error) {
                if (error != asio::error::operation_aborted &&
                    error != asio::error::eof) {
                    LOG_WARN << "[GB28181][SIP] TCP receive failed from "
                             << connection->key << ": " << error.message();
                }
                self->removeTcpConnection(connection);
                return;
            }
            connection->pending.commit(size);
            self->scheduleDeadline(DeadlineKind::TcpIdle, connection->key, kTcpIdleTimeout);
            self->processTcpPending(connection);
            self->readTcp(connection);
        }
    );
}

bool SipServer::currentConnection(const TcpConnectionPtr& connection) const {
    if (!connection || !connection->socket.is_open()) {
        return false;
    }
    const auto found = tcpConnections_.find(connection->key);
    return found != tcpConnections_.end() && found->second == connection;
}

bool SipServer::registered(const std::string& deviceId, std::uint64_t generation) const {
    return deviceRegistry_.registered(deviceId, generation) && (!owns_ || owns_(deviceId, generation));
}

bool SipServer::registeredRemoteMatches(const std::string& deviceId, const SipPeer& remote) const {
    const auto route = deviceRegistry_.findRouteSnapshot(deviceId);
    return route && (remote.transport != SipTransport::Tcp || currentConnection(remote.tcp)) &&
        route->registration.tcpConnectionId == connectionId(remote) && route->remoteAddress == peerToString(remote) &&
        registered(deviceId, route->sessionGeneration);
}

void SipServer::removeTcpConnection(const TcpConnectionPtr& connection) {
    if (!connection) {
        return;
    }
    std::error_code ignored;
    connection->socket.close(ignored);
    // The in-flight front buffer is borrowed by Asio until its callback.
    for (auto& write : connection->writes) {
        write.receipt.reset();
    }
    const auto found = tcpConnections_.find(connection->key);
    if (found == tcpConnections_.end() || found->second != connection) {
        return;
    }
    tcpConnections_.erase(found);
    cancelDeadline(DeadlineKind::TcpIdle, connection->key);

    LOG_DEBUG << "[GB28181][SIP] TCP disconnected from " << connection->key;
    // EOF belongs to the transport. It retires every remaining registration,
    // but never a device which has already moved to another connection.
    for (const auto& deviceId : connection->registrations) {
        const auto route = deviceRegistry_.findRouteSnapshot(deviceId);
        if (route && route->online && route->registration.tcpConnectionId == connection->id) {
            invalidateDeviceInLoop(deviceId, "tcp_connection_closed", false);
        }
    }
}

void SipServer::processTcpPending(const TcpConnectionPtr& connection) {
    if (!connection) {
        return;
    }
    if (sipConfig_.logging) {
        LOG_DEBUG << "[GB28181][SIP][TCP_RX] remote=" << connection->key
                  << ", pending_bytes=" << connection->pending.size();
    }
    while (!connection->pending.empty()) {
        const auto pending = connection->pending.view();
        if (!connection->packetSize) {
            const auto headerEnd = pending.find(kSipHeaderSeparator, connection->headerScanOffset);
            if (headerEnd == std::string_view::npos) {
                // A split delimiter is not part of the header byte budget.
                constexpr auto overlap = kSipHeaderSeparator.size() - 1;
                auto offset = pending.size() > overlap ? pending.size() - overlap : 0;
                while (!kSipHeaderSeparator.starts_with(pending.substr(offset))) {
                    ++offset;
                }
                if (offset > kMaxSipHeaderBytes) {
                    LOG_WARN << "[GB28181][SIP] Closing TCP connection with oversized SIP header from "
                             << connection->key << ", pending_bytes=" << pending.size();
                    removeTcpConnection(connection);
                    return;
                }
                connection->headerScanOffset = offset;
                break;
            }
            if (headerEnd > kMaxSipHeaderBytes) {
                LOG_WARN << "[GB28181][SIP] Closing TCP connection with oversized SIP header from "
                         << connection->key << ", header_bytes=" << headerEnd;
                removeTcpConnection(connection);
                return;
            }
            const auto head = pending.substr(0, headerEnd);
            const auto contentLength = SipMessage::tcpBodyLength(head);
            if (!contentLength.has_value()) {
                LOG_WARN << "[GB28181][SIP] Closing TCP connection with invalid Content-Length from "
                         << connection->key << ", header=\""
                         << compactForLog(head, 300)
                         << "\"";
                removeTcpConnection(connection);
                return;
            }
            if (*contentLength > kMaxSipBodyBytes) {
                LOG_WARN << "[GB28181][SIP] Closing TCP connection with oversized SIP body from "
                         << connection->key << ", content_length=" << *contentLength;
                removeTcpConnection(connection);
                return;
            }
            connection->packetSize = headerEnd + kSipHeaderSeparator.size() + *contentLength;
        }
        if (pending.size() < *connection->packetSize) {
            break;
        }
        const auto packet = pending.substr(0, *connection->packetSize);
        // consume() preserves the view until readTcp prepares the next read.
        connection->pending.consume(packet.size());
        connection->headerScanOffset = 0;
        connection->packetSize.reset();
        SipPeer peer;
        peer.transport = SipTransport::Tcp;
        peer.tcp = connection;
        peer.address = connection->address;
        peer.port = connection->port;
        handlePacket(packet, peer);
        if (!currentConnection(connection)) {
            return;
        }
    }
}

void SipServer::handlePacket(std::string_view packet, const SipPeer& remote) {
    const auto floodDecision = unsupportedRequestGuard_.inspect(packet);
    if (!floodDecision.allowed) {
        if (sipConfig_.logging && floodDecision.suppressedToReport > 0) {
            LOG_WARN << "[GB28181][SIP] Unsupported request flood suppressed, count="
                     << floodDecision.suppressedToReport
                     << ", last_remote=" << transportName(remote.transport) << " "
                     << peerToString(remote);
        }
        return;
    }

    const auto message = SipMessage::parse(packet);
    if (!message.has_value()) {
        LOG_WARN << "[GB28181][SIP] Ignored malformed packet from " << transportName(remote.transport)
                 << " " << peerToString(remote)
                 << ", bytes=" << packet.size()
                 << ", first_bytes=\"" << compactForLog(packet, 200) << "\"";
        return;
    }

    if (sipConfig_.logging) {
        logSipPacket("RX", *message, remote, packet.size(), true);
    }

    if (message->statusCode > 0) {
        handleResponse(*message, remote);
        return;
    }

    if (admit_ && !admit_()) {
        sendResponse(*message, remote, 503, "Service Unavailable");
        return;
    }
    if (message->method == "REGISTER") {
        handleRegister(*message, remote);
        return;
    }

    if (message->method == "MESSAGE") {
        handleMessage(*message, remote);
        return;
    }

    if (sipConfig_.logging) {
        LOG_WARN << "[GB28181][SIP] Unsupported method, method=" << message->method
                 << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
                 << ", call_id=" << message->header("Call-ID")
                 << ", cseq=\"" << message->header("CSeq") << "\"";
    }
    sendResponse(*message, remote, 405, "Method Not Allowed");
}

void SipServer::handleResponse(const SipMessage& message, const SipPeer& remote) {
    const auto cseqHeader = message.header("CSeq");
    const auto cseq = parseCSeq(cseqHeader);
    if (message.statusCode == 200 && cseq && cseq->method == "INVITE") {
        handleInviteOk(message, remote);
        return;
    }

    if (message.statusCode >= 300) {
        LOG_WARN << "[GB28181][SIP] Error response, status=" << message.statusCode
                 << ", reason=\"" << message.reasonPhrase << "\""
                 << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
                 << ", call_id=" << message.header("Call-ID")
                 << ", cseq=\"" << cseqHeader << "\""
                 << ", body=\"" << compactForLog(message.body, 300) << "\"";
        if (cseq && cseq->method == "INVITE") {
            const auto callId = message.header("Call-ID");
            std::optional<std::string> sessionToStop;
            for (const auto& [sessionId, session] : previewSessions_) {
                if (session.callId == callId && session.inviteCseq == cseq->number &&
                    samePeer(session.remote, remote) && registered(session.deviceId, session.generation)) {
                    sessionToStop = sessionId;
                    break;
                }
            }
            if (sessionToStop) {
                (void)stopPreview(*sessionToStop);
            }
        }
        return;
    }

    LOG_DEBUG << "[GB28181][SIP] Unhandled response, status=" << message.statusCode
              << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
              << ", call_id=" << message.header("Call-ID")
              << ", cseq=\"" << cseqHeader << "\"";
}

void SipServer::handleInviteOk(const SipMessage& message, const SipPeer& remote) {
    const auto callId = message.header("Call-ID");
    if (callId.empty()) {
        LOG_WARN << "[GB28181][Invite] 200 OK without Call-ID from "
                 << transportName(remote.transport) << " " << peerToString(remote);
        return;
    }

    const auto cseq = parseCSeq(message.header("CSeq"));
    if (!cseq || cseq->method != "INVITE") {
        LOG_WARN << "[GB28181][Invite] 200 OK with non-INVITE CSeq ignored, call_id="
                 << callId
                 << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
                 << ", cseq=\"" << message.header("CSeq") << "\"";
        return;
    }

    PreviewSession* session = nullptr;
    for (auto& [_, candidate] : previewSessions_) {
        if (candidate.callId == callId) {
            session = &candidate;
            break;
        }
    }

    if (!session) {
        LOG_WARN << "[GB28181][Invite] 200 OK for unknown Call-ID, call_id=" << callId
                 << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
                 << ", cseq=\"" << message.header("CSeq") << "\"";
        return;
    }
    if (session->inviteCseq != cseq->number || !samePeer(session->remote, remote) ||
        !registered(session->deviceId, session->generation)) {
        LOG_WARN << "[GB28181][Invite] 200 OK correlation mismatch, session="
                 << session->sessionId
                 << ", call_id=" << callId
                 << ", expected_cseq=" << session->inviteCseq
                 << ", actual_cseq=" << cseq->number
                 << ", expected_remote=" << transportName(session->remote.transport) << " "
                 << peerToString(session->remote)
                 << ", actual_remote=" << transportName(remote.transport) << " "
                 << peerToString(remote);
        return;
    }

    const auto to = message.header("To");
    const auto toTag = extractTag(to);
    if (!message.body.empty()) {
        LOG_DEBUG << "[GB28181][Invite] 200 OK SDP received, session=" << session->sessionId
                  << ", device=" << session->deviceId
                  << ", channel=" << session->channelId
                  << ", stream_id=" << session->streamId
                  << ", call_id=" << callId
                  << ", body=\"" << compactForLog(message.body, 1200) << "\"";
    }
    session->toTag = toTag;
    session->established = true;
    cancelDeadline(DeadlineKind::Invite, session->sessionId);
    for (const auto& [viewerId, streamSessionId] : previewViewers_) {
        if (streamSessionId == session->sessionId) {
            scheduleDeadline(
                DeadlineKind::ViewerLease,
                viewerId,
                std::chrono::seconds(sipConfig_.viewerLeaseTimeoutSeconds)
            );
        }
    }

    const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
    const auto branch = "z9hG4bK-" + makeToken("ack");

    const SipRequestHead ack{
        .method = "ACK",
        .targetUser = session->channelId,
        .targetHost = remote.address,
        .targetPort = remote.port,
        .transport = transportName(remote.transport),
        .platformId = sipConfig_.id,
        .platformHost = publicHost,
        .platformPort = sipConfig_.port,
        .domain = sipConfig_.domain,
        .branch = branch,
        .fromTag = session->fromTag,
        .echoedTo = to,
        .callId = callId,
        .cseq = cseq->number,
        .contact = true,
    };

    if (!sendRequest(ack.serialize({}), remote, session->deviceId, session->generation)) {
        return;
    }
    LOG_DEBUG << "[GB28181][Invite] ACK sent, session=" << session->sessionId
              << ", device=" << session->deviceId
              << ", channel=" << session->channelId
              << ", stream_id=" << session->streamId
              << ", call_id=" << callId
              << ", cseq=" << cseq->number
              << ", to_tag=" << toTag
              << ", remote=" << transportName(remote.transport) << " " << peerToString(remote);
}

void SipServer::handleRegister(const SipMessage& message, const SipPeer& remote) {
    const auto proof = DigestAuth::verifyRegister(
        message,
        sipConfig_.domain,
        sipConfig_.password,
        sipConfig_.password,
        sipConfig_.nonceTtlSeconds
    );
    bool replay = false;
    std::string deviceId;
    if (proof) {
        deviceId = extractUserFromSipUri(message.header("From"));
        if (deviceId.empty()) {
            deviceId = extractUserFromSipUri(message.header("Contact"));
        }
        if (deviceId.empty()) {
            deviceId = proof->username;
        }
        if (proof->username.empty() || deviceId != proof->username) {
            sendResponse(message, remote, 403, "Forbidden");
            LOG_WARN << "[GB28181][Register] Authenticated username mismatch, username="
                     << proof->username
                     << ", declared_device=" << deviceId
                     << ", remote=" << transportName(remote.transport) << " "
                     << peerToString(remote)
                     << ", call_id=" << message.header("Call-ID")
                     << ", cseq=\"" << message.header("CSeq") << "\"";
            return;
        }
        const auto decision = replay_->check(*proof, sipConfig_.nonceTtlSeconds);
        if (decision == DigestReplay::Decision::Full) {
            LOG_WARN << "[GB28181][Register] Nonce replay cache full, rejecting register from "
                     << transportName(remote.transport) << " " << peerToString(remote);
            sendResponse(message, remote, 503, "Service Unavailable");
            return;
        }
        replay = decision == DigestReplay::Decision::Replay;
    }
    if (!proof || replay) {
        const auto nonce = DigestAuth::makeNonce(sipConfig_.password);
        std::ostringstream auth;
        auth << "WWW-Authenticate: Digest realm=\"" << sipConfig_.domain
             << "\", nonce=\"" << nonce
             << "\", algorithm=MD5, qop=\"auth\"\r\n";
        sendResponse(message, remote, 401, "Unauthorized", auth.str());
        if (sipConfig_.logging) {
            LOG_DEBUG << "[GB28181][Register] Auth challenge sent, device_hint="
                      << extractUserFromSipUri(message.header("From"))
                      << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
                      << ", call_id=" << message.header("Call-ID")
                      << ", cseq=\"" << message.header("CSeq") << "\"";
        }
        return;
    }

    const auto expires = registrationExpires(message);
    if (expires && *expires == 0) {
        if (!registeredRemoteMatches(deviceId, remote)) {
            sendResponse(message, remote, 403, "Forbidden");
            return;
        }
        invalidateDeviceInLoop(deviceId, "device_unregistered", false);
        acknowledge(message, remote, deviceId);
        LOG_INFO << "[GB28181][Register] Device unregistered, device=" << deviceId
                 << ", remote=" << transportName(remote.transport) << " "
                 << peerToString(remote);
        return;
    }

    const auto remoteAddress = peerToString(remote);
    const auto tcpId = connectionId(remote);
    if (const auto previous = deviceRegistry_.findRouteSnapshot(deviceId); previous && previous->online) {
        const bool moved = previous->remoteAddress != remoteAddress || previous->registration.tcpConnectionId != tcpId;
        if (moved || !registered(deviceId, previous->sessionGeneration)) {
            // A fresh REGISTER may win back a displaced socket before the
            // previous handoff callback arrives. Keep the socket, not its epoch.
            invalidateDeviceInLoop(deviceId, "registration_replaced", moved);
        }
    }
    const auto lifetime = std::chrono::seconds(std::min(expires.value_or(sipConfig_.registrationTimeoutSeconds), sipConfig_.registrationTimeoutSeconds));
    deviceRegistry_.upsertRegistration(deviceId, remoteAddress, { tcpId, ruvia::deadline_after(lifetime) });
    if (tcpId) {
        remote.tcp->registrations.insert(deviceId);
    }
    scheduleDeadline(DeadlineKind::Registration, deviceId, lifetime);
    LOG_INFO << "[GB28181][Register] Device registered, device=" << deviceId
             << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
             << ", contact=\"" << message.header("Contact") << "\""
             << ", expires=\"" << message.header("Expires") << "\""
             << ", call_id=" << message.header("Call-ID")
             << ", cseq=\"" << message.header("CSeq") << "\"";

    acknowledge(message, remote, deviceId);

    scheduleCatalogQuery(deviceId);
}

void SipServer::handleMessage(const SipMessage& message, const SipPeer& remote) {
    pugi::xml_document document;
    const auto result = document.load_string(message.body.c_str());
    if (!result) {
        LOG_WARN << "[GB28181][Message] Ignored invalid XML from " << transportName(remote.transport)
                 << " " << peerToString(remote)
                 << ", error=" << result.description()
                 << ", body=\"" << compactForLog(message.body, 500) << "\"";
        sendResponse(message, remote, 200, "OK");
        return;
    }

    auto root = document.first_child();
    const auto cmdType = xmlText(root, "CmdType");
    auto deviceId = xmlText(root, "DeviceID");
    if (deviceId.empty()) {
        LOG_WARN << "[GB28181][Message] Ignored MESSAGE without DeviceID, cmd_type=" << cmdType
                 << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
                 << ", body=\"" << compactForLog(message.body, 500) << "\"";
        sendResponse(message, remote, 200, "OK");
        return;
    }
    const auto snText = xmlText(root, "SN");
    LOG_DEBUG << "[GB28181][Message] Received, cmd_type=" << cmdType
              << ", device=" << deviceId
              << ", sn=" << snText
              << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
              << ", body_bytes=" << message.body.size();

    auto rejectUnexpectedRemote = [&](std::string_view context,
                                      const std::string& targetDeviceId) {
        if (registeredRemoteMatches(targetDeviceId, remote)) {
            return false;
        }
        LOG_WARN << "[GB28181][" << context
                 << "] Ignored MESSAGE from unexpected remote, device="
                 << targetDeviceId
                 << ", remote=" << transportName(remote.transport) << " "
                 << peerToString(remote);
        return true;
    };

    if (cmdType == "Keepalive") {
        if (rejectUnexpectedRemote("Keepalive", deviceId)) {
            sendResponse(message, remote, 403, "Forbidden");
            return;
        }
        const auto status = xmlText(root, "Status");
        bool shouldQueryCatalog = false;
        if (statusOnline(status)) {
            const auto lifetime = std::chrono::seconds(sipConfig_.registrationTimeoutSeconds);
            shouldQueryCatalog = deviceRegistry_.updateKeepaliveAndNeedsCatalog(deviceId, ruvia::deadline_after(lifetime));
            scheduleDeadline(DeadlineKind::Registration, deviceId, lifetime);
            if (shouldQueryCatalog) {
                scheduleCatalogQuery(deviceId);
            }
        } else {
            invalidateDeviceInLoop(deviceId, "device_keepalive_offline", false);
        }
        LOG_DEBUG << "[GB28181][Keepalive] device=" << deviceId
                  << ", status=" << status
                  << ", online=" << statusOnline(status)
                  << ", catalog_scheduled=" << shouldQueryCatalog
                  << ", remote=" << transportName(remote.transport) << " " << peerToString(remote);
        acknowledge(message, remote, deviceId);
        return;
    }

    if (cmdType == "Catalog") {
        if (rejectUnexpectedRemote("Catalog", deviceId)) {
            sendResponse(message, remote, 403, "Forbidden");
            return;
        }
        std::vector<device::Channel> channels;
        std::size_t onlineCount = 0;
        for (auto item : root.child("DeviceList").children("Item")) {
            device::Channel channel;
            channel.id = xmlText(item, "DeviceID");
            channel.name = xmlText(item, "Name");
            channel.manufacturer = xmlText(item, "Manufacturer");
            channel.online = statusOnline(xmlText(item, "Status"));
            channel.ptzType = xmlInt(item, "PTZType");
            if (!channel.id.empty()) {
                if (channel.online) {
                    ++onlineCount;
                }
                LOG_DEBUG << "[GB28181][Catalog] Channel, device=" << deviceId
                          << ", channel=" << channel.id
                          << ", name=\"" << channel.name << "\""
                          << ", manufacturer=\"" << channel.manufacturer << "\""
                          << ", online=" << channel.online
                          << ", ptz_type=" << channel.ptzType;
                channels.push_back(std::move(channel));
            }
        }
        const auto channelCount = channels.size();
        deviceRegistry_.updateCatalog(deviceId, std::move(channels));
        LOG_DEBUG << "[GB28181][Catalog] Updated, device=" << deviceId
                  << ", sn=" << snText
                  << ", channels=" << channelCount
                  << ", online_channels=" << onlineCount
                  << ", remote=" << transportName(remote.transport) << " " << peerToString(remote);
        acknowledge(message, remote, deviceId);
        return;
    }

    LOG_WARN << "[GB28181][Message] Unhandled CmdType, cmd_type=" << cmdType
             << ", device=" << deviceId
             << ", sn=" << snText
             << ", remote=" << transportName(remote.transport) << " " << peerToString(remote);
    sendResponse(message, remote, 200, "OK");
}

bool SipServer::queryCatalog(const std::string& deviceId, Control* control) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return false;
    }
    LOG_DEBUG << "[GB28181][Catalog] Query requested, device=" << deviceId;

    const auto route = deviceRegistry_.findRouteSnapshot(deviceId);
    const auto unavailableReason = routeUnavailableReason(route);
    if (!unavailableReason.empty()) {
        LOG_WARN << "[GB28181][Catalog] Query skipped, device=" << deviceId
                 << ", reason=" << unavailableReason;
        return false;
    }

    const auto remote = registeredPeer(*route);
    if (!remote.has_value()) {
        LOG_WARN << "[GB28181][Catalog] Query skipped, device=" << deviceId
                 << ", reason=peer_unavailable"
                 << ", remote_address=" << route->remoteAddress;
        return false;
    }

    const auto sn = cseq_.fetch_add(1);
    std::ostringstream body;
    body << "<?xml version=\"1.0\" encoding=\"GB2312\"?>\r\n"
         << "<Query>\r\n"
         << "<CmdType>Catalog</CmdType>\r\n"
         << "<SN>" << sn << "</SN>\r\n"
         << "<DeviceID>" << escapeXmlText(deviceId) << "</DeviceID>\r\n"
         << "</Query>\r\n";

    const auto bodyText = body.str();
    const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
    const auto branch = "z9hG4bK-" + makeToken("branch");
    const auto tag = makeToken("tag");
    const auto callId = makeToken("catalog") + "@" + sipConfig_.domain;

    const SipRequestHead request{
        .method = "MESSAGE",
        .targetUser = deviceId,
        .targetHost = remote->address,
        .targetPort = remote->port,
        .transport = transportName(remote->transport),
        .platformId = sipConfig_.id,
        .platformHost = publicHost,
        .platformPort = sipConfig_.port,
        .domain = sipConfig_.domain,
        .branch = branch,
        .fromTag = tag,
        .callId = callId,
        .cseq = sn,
        .contentType = "Application/MANSCDP+xml",
    };

    if (!sendRequest(request.serialize(bodyText), *remote, deviceId, route->sessionGeneration, control)) {
        return false;
    }
    LOG_DEBUG << "[GB28181][Catalog] Query sent, device=" << deviceId
              << ", sn=" << sn
              << ", call_id=" << callId
              << ", branch=" << branch
              << ", remote=" << transportName(remote->transport) << " " << peerToString(*remote)
              << ", body_bytes=" << bodyText.size();
    return true;
}

bool SipServer::sendPtzControl(const std::string& deviceId, const std::string& channelId, const std::string& action, uint8_t speed, Control* control) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return false;
    }
    LOG_DEBUG << "[GB28181][PTZ] Control requested, device=" << deviceId
              << ", channel=" << channelId
              << ", action=" << action
              << ", speed=" << static_cast<unsigned int>(speed);

    const auto route = deviceRegistry_.findRouteSnapshot(deviceId);
    const auto unavailableReason = routeUnavailableReason(route);
    if (!unavailableReason.empty()) {
        LOG_WARN << "[GB28181][PTZ] Control skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", action=" << action
                 << ", reason=" << unavailableReason;
        return false;
    }

    const auto remote = registeredPeer(*route);
    if (!remote.has_value()) {
        LOG_WARN << "[GB28181][PTZ] Control skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", action=" << action
                 << ", reason=peer_unavailable"
                 << ", remote_address=" << route->remoteAddress;
        return false;
    }

    const auto sn = cseq_.fetch_add(1);
    const auto command = ptzCommand(action, speed);
    std::ostringstream body;
    body << "<?xml version=\"1.0\" encoding=\"GB2312\"?>\r\n"
         << "<Control>\r\n"
         << "<CmdType>DeviceControl</CmdType>\r\n"
         << "<SN>" << sn << "</SN>\r\n"
         << "<DeviceID>" << escapeXmlText(channelId) << "</DeviceID>\r\n"
         << "<PTZCmd>" << command << "</PTZCmd>\r\n"
         << "<Info>\r\n"
         << "<ControlPriority>5</ControlPriority>\r\n"
         << "</Info>\r\n"
         << "</Control>\r\n";

    const auto bodyText = body.str();
    const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
    const auto branch = "z9hG4bK-" + makeToken("ptz");
    const auto tag = makeToken("tag");
    const auto callId = makeToken("ptz") + "@" + sipConfig_.domain;

    const SipRequestHead request{
        .method = "MESSAGE",
        .targetUser = channelId,
        .targetHost = remote->address,
        .targetPort = remote->port,
        .transport = transportName(remote->transport),
        .platformId = sipConfig_.id,
        .platformHost = publicHost,
        .platformPort = sipConfig_.port,
        .domain = sipConfig_.domain,
        .branch = branch,
        .fromTag = tag,
        .callId = callId,
        .cseq = sn,
        .contentType = "Application/MANSCDP+xml",
    };

    if (!sendRequest(request.serialize(bodyText), *remote, deviceId, route->sessionGeneration, control)) {
        return false;
    }
    LOG_DEBUG << "[GB28181][PTZ] Control sent, device=" << deviceId
              << ", channel=" << channelId
              << ", action=" << action
              << ", speed=" << static_cast<unsigned int>(speed)
              << ", command=" << command
              << ", sn=" << sn
              << ", call_id=" << callId
              << ", branch=" << branch
              << ", remote=" << transportName(remote->transport) << " " << peerToString(*remote)
              << ", body_bytes=" << bodyText.size();
    return true;
}

bool SipServer::sendPtzPreciseControl(
    const std::string& deviceId,
    const std::string& channelId,
    double pan,
    double tilt,
    double zoom,
    Control* control
) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return false;
    }
    LOG_DEBUG << "[GB28181][PTZ] Precise control requested, device=" << deviceId
              << ", channel=" << channelId
              << ", pan=" << pan
              << ", tilt=" << tilt
              << ", zoom=" << zoom;

    const auto route = deviceRegistry_.findRouteSnapshot(deviceId);
    const auto unavailableReason = routeUnavailableReason(route);
    if (!unavailableReason.empty()) {
        LOG_WARN << "[GB28181][PTZ] Precise control skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=" << unavailableReason;
        return false;
    }

    const auto remote = registeredPeer(*route);
    if (!remote.has_value()) {
        LOG_WARN << "[GB28181][PTZ] Precise control skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=peer_unavailable"
                 << ", remote_address=" << route->remoteAddress;
        return false;
    }

    const auto sn = cseq_.fetch_add(1);
    std::ostringstream body;
    body.imbue(std::locale::classic());
    body << std::fixed << std::setprecision(2)
         << "<?xml version=\"1.0\" encoding=\"GB2312\"?>\r\n"
         << "<Control>\r\n"
         << "<CmdType>DeviceControl</CmdType>\r\n"
         << "<SN>" << sn << "</SN>\r\n"
         << "<DeviceID>" << escapeXmlText(channelId) << "</DeviceID>\r\n"
         << "<PTZPreciseCtrl>\r\n"
         << "<Pan>" << pan << "</Pan>\r\n"
         << "<Tilt>" << tilt << "</Tilt>\r\n"
         << "<Zoom>" << zoom << "</Zoom>\r\n"
         << "</PTZPreciseCtrl>\r\n"
         << "</Control>\r\n";

    const auto bodyText = body.str();
    const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
    const auto branch = "z9hG4bK-" + makeToken("ptz-precise");
    const auto tag = makeToken("tag");
    const auto callId = makeToken("ptz-precise") + "@" + sipConfig_.domain;

    const SipRequestHead request{
        .method = "MESSAGE",
        .targetUser = channelId,
        .targetHost = remote->address,
        .targetPort = remote->port,
        .transport = transportName(remote->transport),
        .platformId = sipConfig_.id,
        .platformHost = publicHost,
        .platformPort = sipConfig_.port,
        .domain = sipConfig_.domain,
        .branch = branch,
        .fromTag = tag,
        .callId = callId,
        .cseq = sn,
        .contentType = "Application/MANSCDP+xml",
    };

    if (!sendRequest(request.serialize(bodyText), *remote, deviceId, route->sessionGeneration, control)) {
        return false;
    }
    LOG_DEBUG << "[GB28181][PTZ] Precise control sent, device=" << deviceId
              << ", channel=" << channelId
              << ", pan=" << pan
              << ", tilt=" << tilt
              << ", zoom=" << zoom
              << ", sn=" << sn
              << ", call_id=" << callId
              << ", branch=" << branch
              << ", remote=" << transportName(remote->transport) << " " << peerToString(*remote)
              << ", body_bytes=" << bodyText.size();
    return true;
}

std::optional<SipPreviewStartResult>
SipServer::startPreview(const std::string& deviceId, const std::string& channelId, Control* control) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return std::nullopt;
    }
    // Every SDK call made by this SIP actor is attributed to the Collector
    // that owns its listening socket.  The marker is thread-local and the
    // whole method runs on ioLoop_, so SDK callbacks can route back without
    // hashing or handing the session to another worker.
    media::ZlmSdk::OwnerScope sdkOwner(owner_);
    LOG_DEBUG << "[GB28181][Preview] Start requested, device=" << deviceId
              << ", channel=" << channelId;

    const auto route = deviceRegistry_.findRouteSnapshot(deviceId, channelId);
    const auto unavailableReason = routeUnavailableReason(route);
    if (!unavailableReason.empty()) {
        LOG_WARN << "[GB28181][Preview] Start skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=" << unavailableReason;
        return std::nullopt;
    }
    if (route->hasChannels && !route->channelExists) {
        LOG_WARN << "[GB28181][Preview] Start skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=channel_not_found";
        return std::nullopt;
    }

    const auto remote = registeredPeer(*route);
    if (!remote || !registered(deviceId, route->sessionGeneration) || !withinControlWindow(control, route->sessionGeneration)) {
        LOG_WARN << "[GB28181][Preview] Start skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=peer_unavailable"
                 << ", remote_address=" << route->remoteAddress;
        return std::nullopt;
    }

    std::vector<std::string> staleSessionIds;
    const auto now = std::chrono::steady_clock::now();
    for (auto& [_, session] : previewSessions_) {
        if (session.deviceId == deviceId && session.channelId == channelId) {
            if (session.generation != route->sessionGeneration || !samePeer(session.remote, *remote) ||
                (!session.mediaOnline && now >= session.inviteExpiresAt)) {
                staleSessionIds.push_back(session.sessionId);
                continue;
            }
            const auto viewerId = makeToken("viewer");
            ++session.viewerCount;
            previewViewers_[viewerId] = session.sessionId;
            if (zlmSdk_) {
                session.playUrls = zlmSdk_->buildPlayUrls(session.streamId);
            }
            scheduleDeadline(
                DeadlineKind::ViewerLease,
                viewerId,
                std::chrono::seconds(sipConfig_.viewerLeaseTimeoutSeconds)
            );
            LOG_DEBUG << "[GB28181][Preview] Stream reused, device=" << deviceId
                      << ", channel=" << channelId
                      << ", viewer_session=" << viewerId
                      << ", stream_session=" << session.sessionId
                      << ", stream_id=" << session.streamId
                      << ", viewers=" << session.viewerCount;
            SipPreviewStartResult result{
                viewerId,
                session.deviceId,
                session.channelId,
                session.streamId,
                session.ssrc,
                session.rtpPort,
                session.playUrls,
                static_cast<unsigned int>(sipConfig_.viewerLeaseTimeoutSeconds),
            };
            notifyViewerCountChanged(result.streamId, session.viewerCount);
            return result;
        }
    }

    for (const auto& staleSessionId : staleSessionIds) {
        const auto result = stopPreview(staleSessionId);
        if (result.has_value()) {
            LOG_DEBUG << "[GB28181][Preview] Closed stale session before restart, session=" << staleSessionId
                      << ", stream_id=" << result->streamId
                      << ", bye_sent=" << result->byeSent
                      << ", rtp_server_closed=" << result->rtpServerClosed;
        }
    }

    const auto cseq = cseq_.fetch_add(1);
    const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
    const auto mediaHost = mediaConfig_.rtpPublicIp.empty() || mediaConfig_.rtpPublicIp == "YOUR_PUBLIC_SERVER_IP" ? publicHost : mediaConfig_.rtpPublicIp;
    const auto sessionId = makeToken("preview");
    const auto branch = "z9hG4bK-" + makeToken("branch");
    const auto fromTag = makeToken("tag");
    const auto callId = sessionId + "@" + sipConfig_.domain;
    const auto nowMs = static_cast<unsigned long long>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
    const auto ssrcNumber = 1000000000ULL + ((nowMs + cseq) % 899999999ULL);
    const auto ssrc = std::to_string(ssrcNumber);
    LOG_DEBUG << "[GB28181][Preview] Opening ZLM RTP server, device=" << deviceId
              << ", channel=" << channelId
              << ", ssrc=" << ssrc;
    const auto rtpServer = zlmSdk_->openRtpServer(deviceId, channelId, ssrc, service::infra::nextUuidV7(uuidState_));
    if (!rtpServer.has_value()) {
        LOG_WARN << "[GB28181][Preview] Start failed, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=zlm_open_rtp_failed"
                 << ", ssrc=" << ssrc;
        return std::nullopt;
    }
    LOG_DEBUG << "[GB28181][Preview] ZLM RTP server opened, stream_id=" << rtpServer->streamId
              << ", rtp_port=" << rtpServer->port
              << ", ssrc=" << ssrc;

    std::ostringstream body;
    body << "v=0\r\n"
         << "o=" << channelId << " 0 0 IN IP4 " << mediaHost << "\r\n"
         << "s=Play\r\n"
         << "c=IN IP4 " << mediaHost << "\r\n"
         << "t=0 0\r\n"
         << "m=video " << rtpServer->port << " TCP/RTP/AVP 96\r\n"
         << "a=recvonly\r\n"
         << "a=setup:passive\r\n"
         << "a=connection:new\r\n"
         << "a=rtpmap:96 PS/90000\r\n"
         << "y=" << ssrc << "\r\n";

    const auto bodyText = body.str();
    const auto subject = channelId + ":" + ssrc + "," + sipConfig_.id + ":0";
    const SipRequestHead invite{
        .method = "INVITE",
        .targetUser = channelId,
        .targetHost = remote->address,
        .targetPort = remote->port,
        .transport = transportName(remote->transport),
        .platformId = sipConfig_.id,
        .platformHost = publicHost,
        .platformPort = sipConfig_.port,
        .domain = sipConfig_.domain,
        .branch = branch,
        .fromTag = fromTag,
        .callId = callId,
        .cseq = cseq,
        .contact = true,
        .subject = subject,
        .contentType = "application/sdp",
    };

    PreviewSession session;
    session.sessionId = sessionId;
    session.deviceId = deviceId;
    session.channelId = channelId;
    session.streamId = rtpServer->streamId;
    session.generation = route->sessionGeneration;
    session.callId = callId;
    session.fromTag = fromTag;
    session.branch = branch;
    session.ssrc = ssrc;
    session.inviteCseq = cseq;
    session.rtpPort = rtpServer->port;
    session.playUrls = rtpServer->playUrls;
    session.remote = *remote;
    session.viewerCount = 1;
    session.inviteExpiresAt =
        ruvia::deadline_after(std::chrono::seconds(sipConfig_.inviteTimeoutSeconds));

    const auto viewerId = makeToken("viewer");

    if (!sendRequest(invite.serialize(bodyText), *remote, deviceId, session.generation, control)) {
        (void)zlmSdk_->closeRtpServer(session.streamId);
        return std::nullopt;
    }
    previewSessions_.emplace(sessionId, session);
    previewViewers_.emplace(viewerId, sessionId);
    scheduleDeadline(DeadlineKind::Invite, sessionId, std::chrono::seconds(sipConfig_.inviteTimeoutSeconds));
    scheduleDeadline(DeadlineKind::ViewerLease, viewerId, std::chrono::seconds(sipConfig_.viewerLeaseTimeoutSeconds));
    LOG_DEBUG << "[GB28181][Preview] Session stored, viewer_session=" << viewerId
              << ", stream_session=" << sessionId
              << ", stream_id=" << session.streamId
              << ", call_id=" << callId
              << ", cseq=" << cseq;

    notifyViewerCountChanged(session.streamId, session.viewerCount);
    LOG_DEBUG << "[GB28181][Preview] INVITE sent, device=" << deviceId
              << ", channel=" << channelId
              << ", viewer_session=" << viewerId
              << ", stream_session=" << sessionId
              << ", stream_id=" << rtpServer->streamId
              << ", rtp_port=" << rtpServer->port
              << ", ssrc=" << ssrc
              << ", call_id=" << callId
              << ", branch=" << branch
              << ", remote=" << transportName(remote->transport) << " " << peerToString(*remote)
              << ", sdp=\"" << compactForLog(bodyText, 700) << "\"";

    return SipPreviewStartResult{
        viewerId,
        session.deviceId,
        session.channelId,
        session.streamId,
        session.ssrc,
        session.rtpPort,
        session.playUrls,
        static_cast<unsigned int>(sipConfig_.viewerLeaseTimeoutSeconds),
    };
}

void SipServer::markStreamOnline(const std::string& streamId, bool online) {
    bool found = false;
    for (auto& [_, session] : previewSessions_) {
        if (session.streamId == streamId) {
            found = true;
            session.mediaOnline = online;
            LOG_DEBUG << "[GB28181][Media] Session media state changed, session=" << session.sessionId
                      << ", device=" << session.deviceId
                      << ", channel=" << session.channelId
                      << ", stream_id=" << streamId
                      << ", online=" << online
                      << ", viewers=" << session.viewerCount;
        }
    }
    if (!found) {
        LOG_DEBUG << "[GB28181][Media] Stream state ignored because session was not found, stream_id="
                  << streamId << ", online=" << online;
    }
}

std::optional<SipPreviewStopResult>
SipServer::stopPreview(const std::string& sessionId, Control* control) {
    if (!ioLoop_.worker().is_current()) {
        return std::nullopt;
    }
    media::ZlmSdk::OwnerScope sdkOwner(owner_);
    LOG_DEBUG << "[GB28181][Preview] Stop requested, session=" << sessionId;

    PreviewSession session;
    std::string streamSessionId = sessionId;
    std::vector<std::string> closedSessionIds;
    const auto viewerIter = previewViewers_.find(sessionId);
    const bool viewerRequest = viewerIter != previewViewers_.end();
    if (viewerRequest) {
        streamSessionId = viewerIter->second;
    }

    const auto iter = previewSessions_.find(streamSessionId);
    if (iter == previewSessions_.end()) {
        LOG_WARN << "[GB28181][Preview] Stop skipped, session=" << sessionId
                 << ", resolved_stream_session=" << streamSessionId
                 << ", reason=session_not_found";
        return std::nullopt;
    }

    if (control && (!registered(iter->second.deviceId, iter->second.generation) || !withinControlWindow(control, iter->second.generation))) {
        return std::nullopt;
    }
    if (viewerRequest) {
        closedSessionIds.push_back(sessionId);
        cancelDeadline(DeadlineKind::ViewerLease, sessionId);
        previewViewers_.erase(viewerIter);
    }
    if (viewerRequest && iter->second.viewerCount > 0) {
        --iter->second.viewerCount;
        if (iter->second.viewerCount > 0) {
            LOG_DEBUG << "[GB28181][Preview] Viewer released, viewer_session=" << sessionId
                      << ", stream_session=" << streamSessionId
                      << ", stream_id=" << iter->second.streamId
                      << ", viewers=" << iter->second.viewerCount;
            SipPreviewStopResult result{ sessionId, iter->second.streamId, false, false };
            const auto generation = iter->second.generation;
            notifyViewerCountChanged(result.streamId, iter->second.viewerCount);
            notifyPreviewClosed(result.sessionId, generation);
            return result;
        }
    }

    session = std::move(iter->second);
    for (auto viewer = previewViewers_.begin(); viewer != previewViewers_.end();) {
        if (viewer->second == streamSessionId) {
            cancelDeadline(DeadlineKind::ViewerLease, viewer->first);
            if (!viewerRequest || viewer->first != sessionId) {
                closedSessionIds.push_back(viewer->first);
            }
            viewer = previewViewers_.erase(viewer);
        } else {
            ++viewer;
        }
    }
    previewSessions_.erase(iter);
    cancelDeadline(DeadlineKind::Invite, streamSessionId);
    if (viewerRequest) {
        notifyViewerCountChanged(session.streamId, 0);
    }
    for (const auto& closedSessionId : closedSessionIds) {
        notifyPreviewClosed(closedSessionId, session.generation);
    }
    if (!viewerRequest && session.viewerCount > 0) {
        notifyViewerCountChanged(session.streamId, 0);
    }

    LOG_DEBUG << "[GB28181][Preview] Stream session removed, requested_session=" << sessionId
              << ", stream_session=" << streamSessionId
              << ", device=" << session.deviceId
              << ", channel=" << session.channelId
              << ", stream_id=" << session.streamId
              << ", established=" << session.established
              << ", media_online=" << session.mediaOnline
              << ", viewers=" << session.viewerCount;

    bool byeSent = false;
    bool admitted;
    if (session.established) {
        const auto cseq = cseq_.fetch_add(1);
        const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
        const auto branch = "z9hG4bK-" + makeToken("bye");

        const SipRequestHead bye{
            .method = "BYE",
            .targetUser = session.channelId,
            .targetHost = session.remote.address,
            .targetPort = session.remote.port,
            .transport = transportName(session.remote.transport),
            .platformId = sipConfig_.id,
            .platformHost = publicHost,
            .platformPort = sipConfig_.port,
            .domain = sipConfig_.domain,
            .branch = branch,
            .fromTag = session.fromTag,
            .toTag = session.toTag,
            .callId = session.callId,
            .cseq = cseq,
            .contact = true,
        };

        admitted = sendRequest(bye.serialize({}), session.remote, session.deviceId, session.generation, control);
        byeSent = admitted;
        LOG_DEBUG << "[GB28181][Preview] BYE admitted=" << admitted << ", session=" << streamSessionId
                  << ", stream_id=" << session.streamId
                  << ", call_id=" << session.callId
                  << ", cseq=" << cseq
                  << ", remote=" << transportName(session.remote.transport) << " " << peerToString(session.remote);
    } else {
        const auto publicHost =
            sipConfig_.publicIp.empty() ||
                sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP"
            ? sipConfig_.host
            : sipConfig_.publicIp;
        const SipRequestHead cancel{
            .method = "CANCEL",
            .targetUser = session.channelId,
            .targetHost = session.remote.address,
            .targetPort = session.remote.port,
            .transport = transportName(session.remote.transport),
            .platformId = sipConfig_.id,
            .platformHost = publicHost,
            .platformPort = sipConfig_.port,
            .domain = sipConfig_.domain,
            .branch = session.branch,
            .fromTag = session.fromTag,
            .callId = session.callId,
            .cseq = session.inviteCseq,
        };
        admitted = sendRequest(cancel.serialize({}), session.remote, session.deviceId, session.generation, control);
        LOG_DEBUG << "[GB28181][Preview] CANCEL admitted=" << admitted << ", session="
                  << streamSessionId << ", stream_id=" << session.streamId
                  << ", call_id=" << session.callId;
    }

    const bool rtpServerClosed = zlmSdk_->closeRtpServer(session.streamId);
    notifyStreamClosed(session.streamId, session.generation);
    LOG_DEBUG << "[GB28181][Preview] RTP server close finished, session=" << streamSessionId
              << ", stream_id=" << session.streamId
              << ", closed=" << rtpServerClosed
              << ", bye_sent=" << byeSent;

    if (control && !admitted) {
        return std::nullopt;
    }
    return SipPreviewStopResult{
        sessionId,
        session.streamId,
        byeSent,
        rtpServerClosed,
    };
}

bool SipServer::renewPreview(const std::string& sessionId) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return false;
    }
    const auto viewer = previewViewers_.find(sessionId);
    if (viewer == previewViewers_.end()) {
        LOG_DEBUG << "[GB28181][Preview] Viewer lease renewal skipped, viewer_session="
                  << sessionId << ", reason=viewer_not_found";
        return false;
    }
    const auto session = previewSessions_.find(viewer->second);
    if (session == previewSessions_.end()) {
        cancelDeadline(DeadlineKind::ViewerLease, sessionId);
        previewViewers_.erase(viewer);
        LOG_WARN << "[GB28181][Preview] Orphan viewer lease removed, viewer_session="
                 << sessionId;
        return false;
    }
    if (!registered(session->second.deviceId, session->second.generation)) {
        return false;
    }
    scheduleDeadline(DeadlineKind::ViewerLease, sessionId, std::chrono::seconds(sipConfig_.viewerLeaseTimeoutSeconds));
    LOG_DEBUG << "[GB28181][Preview] Viewer lease renewed, viewer_session="
              << sessionId << ", stream_session=" << session->second.sessionId
              << ", stream_id=" << session->second.streamId
              << ", timeout_seconds=" << sipConfig_.viewerLeaseTimeoutSeconds;
    return true;
}

std::optional<SipPreviewStopResult>
SipServer::stopPreviewByStream(const std::string& streamId) {
    LOG_DEBUG << "[GB28181][Preview] Stop by stream requested, stream_id=" << streamId;

    std::string sessionId;
    for (const auto& [candidateSessionId, session] : previewSessions_) {
        if (session.streamId == streamId) {
            sessionId = candidateSessionId;
            break;
        }
    }

    if (sessionId.empty()) {
        LOG_WARN << "[GB28181][Preview] Stop by stream skipped, stream_id=" << streamId
                 << ", reason=session_not_found";
        return std::nullopt;
    }
    return stopPreview(sessionId);
}

void SipServer::sendResponse(const SipMessage& request, const SipPeer& remote, int statusCode, const std::string& reason, const std::string& extraHeaders, const std::string& deviceId, std::uint64_t generation) {
    std::ostringstream response;
    response << "SIP/2.0 " << statusCode << ' ' << reason << "\r\n";

    const auto via = request.header("Via");
    const auto from = request.header("From");
    const auto to = request.header("To");
    const auto callId = request.header("Call-ID");
    const auto cseq = request.header("CSeq");

    if (!via.empty()) {
        response << "Via: " << via << "\r\n";
    }
    if (!from.empty()) {
        response << "From: " << from << "\r\n";
    }
    if (!to.empty()) {
        response << "To: " << to << "\r\n";
    }
    if (!callId.empty()) {
        response << "Call-ID: " << callId << "\r\n";
    }
    if (!cseq.empty()) {
        response << "CSeq: " << cseq << "\r\n";
    }

    response << "User-Agent: gb28181-platform-cpp\r\n";
    response << extraHeaders;
    response << "Content-Length: 0\r\n\r\n";

    if (sendRequest(std::move(response).str(), remote, deviceId, generation) && sipConfig_.logging) {
        LOG_DEBUG << "[GB28181][SIP] Response sent, status=" << statusCode
                  << ", reason=\"" << reason << "\""
                  << ", remote=" << transportName(remote.transport) << " " << peerToString(remote)
                  << ", call_id=" << callId
                  << ", cseq=\"" << cseq << "\"";
    }
}

void SipServer::acknowledge(const SipMessage& request, const SipPeer& remote, const std::string& deviceId) {
    const auto handler = acknowledgementHandler_;
    const auto route = deviceRegistry_.findRouteSnapshot(deviceId);
    if (!handler) {
        if (route->online) {
            sendResponse(request, remote, 200, "OK", {}, deviceId, route->sessionGeneration);
        } else {
            sendResponse(request, remote, 200, "OK");
        }
        return;
    }

    const auto completed = std::make_shared<std::atomic_bool>(false);
    const auto weak = weak_from_this();
    auto completion = [weak, response = SipMessage{ .headers = request.headers }, remote, deviceId = std::string(deviceId), generation = route->sessionGeneration, online = route->online, completed](bool persisted) mutable {
        if (completed->exchange(true)) {
            return;
        }
        const auto self = weak.lock();
        if (!self || !self->running()) {
            return;
        }
        auto respond = [weak, response = std::move(response), remote = std::move(remote), deviceId = std::move(deviceId), generation, online, persisted] {
            const auto owner = weak.lock();
            if (!owner || !owner->running()) {
                return;
            }
            const auto current = owner->deviceRegistry_.findRouteSnapshot(deviceId);
            if (!persisted || !current || current->sessionGeneration != generation || current->online != online ||
                (online && !owner->registered(deviceId, generation))) {
                owner->sendResponse(response, remote, 503, "Service Unavailable");
            } else if (online) {
                owner->sendResponse(response, remote, 200, "OK", {}, deviceId, generation);
            } else {
                owner->sendResponse(response, remote, 200, "OK");
            }
        };
        const auto& worker = self->ioLoop_.worker();
        if (worker.is_current()) {
            respond();
        } else if (!worker.defer_completion(std::move(respond))) {
            LOG_WARN << "[GB28181][SIP] Acknowledgement lost its Worker";
        }
    };

    try {
        handler(std::move(completion));
    } catch (const std::exception& error) {
        LOG_WARN << "[GB28181][SIP] Acknowledgement handler failed: "
                 << error.what();
        if (!completed->exchange(true)) {
            if (running()) {
                sendResponse(request, remote, 503, "Service Unavailable");
            }
        }
    } catch (...) {
        LOG_WARN << "[GB28181][SIP] Acknowledgement handler failed: unknown error";
        if (!completed->exchange(true)) {
            if (running()) {
                sendResponse(request, remote, 503, "Service Unavailable");
            }
        }
    }
}

bool SipServer::sendRequest(std::string request, const SipPeer& remote, const std::string& deviceId, std::uint64_t generation, Control* control) {
    if (!running() || !ioLoop_.worker().is_current() || !ioLoop_.worker().accepting()) {
        return false;
    }
    if (sipConfig_.logging) {
        logSipSend(request, remote, true);
    }
    const bool tcp = remote.transport == SipTransport::Tcp;
    if (tcp ? !currentConnection(remote.tcp) : (!udpSocket_ || !udpSocket_->is_open())) {
        return false;
    }
    if (!withinControlWindow(control, generation)) {
        return false;
    }
    if (tcp && !remote.tcp->writes.empty()) {
        // Recheck ownership again when this frame reaches the physical writer.
        if (!deviceId.empty() && !registered(deviceId, generation)) {
            return false;
        }
        constexpr std::size_t kMaxTcpWriteQueueSize = 256;
        if (remote.tcp->writes.size() >= kMaxTcpWriteQueueSize) {
            LOG_WARN << "[GB28181][SIP] Rejecting write on overloaded TCP connection " << remote.tcp->key;
            return false;
        }
    }

    std::optional<infra::WorkerCompletionSender<bool>> receipt;
    if (control) {
        auto [sender, receiver] = infra::makeWorkerCompletion<bool>(ioLoop_.worker());
        control->written.emplace(std::move(receiver));
        receipt.emplace(std::move(sender));
    }
    if (tcp) {
        const auto& connection = remote.tcp;
        connection->writes.push_back({
            std::move(request),
            deviceId,
            generation,
            control ? control->deadline : std::chrono::steady_clock::time_point::max(),
            control ? control->stop : ruvia::stop_token{},
            std::move(receipt),
        });
        return connection->writes.size() > 1 || continueTcpWrite(connection);
    }

    auto data = std::make_shared<std::string>(std::move(request));
    if ((!deviceId.empty() && !registered(deviceId, generation)) || !withinControlWindow(control, generation)) {
        return false;
    }
    udpSocket_->async_send_to(
        asio::buffer(*data),
        remote.udp,
        [weak = weak_from_this(), data, receipt = std::move(receipt)](const std::error_code& error, std::size_t sent) mutable {
            if (receipt) {
                (void)receipt->complete(!error && sent == data->size());
            }
            if (error && error != asio::error::operation_aborted) {
                LOG_WARN << "[GB28181][SIP] UDP send failed: " << error.message();
            } else if (const auto self = weak.lock(); !error && self && self->sipConfig_.logging) {
                LOG_DEBUG << "[GB28181][SIP][UDP_TX] bytes=" << sent;
            }
        }
    );
    return true;
}

bool SipServer::continueTcpWrite(const TcpConnectionPtr& connection) {
    if (!running() || !currentConnection(connection)) {
        return false;
    }
    // Only the front is in flight. The deque and its front buffer remain
    // alive through the handler even when this socket is displaced.
    auto& writes = connection->writes;
    while (!writes.empty()) {
        auto& write = writes.front();
        if ((!write.device.empty() && !registered(write.device, write.generation)) ||
            write.stop.stop_requested() || std::chrono::steady_clock::now() >= write.deadline) {
            if (write.receipt) {
                (void)write.receipt->complete(false);
            }
            writes.pop_front();
            continue;
        }
        asio::async_write(
            connection->socket,
            asio::buffer(write.packet),
            [weak = weak_from_this(), connection](const std::error_code& error, std::size_t sent) {
                const auto self = weak.lock();
                if (!self || !self->currentConnection(connection)) {
                    return;
                }
                auto& write = connection->writes.front();
                if (write.receipt) {
                    (void)write.receipt->complete(!error && sent == write.packet.size());
                }
                connection->writes.pop_front();
                if (error) {
                    if (error != asio::error::operation_aborted) {
                        LOG_WARN << "[GB28181][SIP] TCP send failed to " << connection->key << ": " << error.message();
                    }
                    self->removeTcpConnection(connection);
                    return;
                }
                if (self->sipConfig_.logging) {
                    LOG_DEBUG << "[GB28181][SIP][TCP_TX] remote=" << connection->key << ", bytes=" << sent;
                }
                (void)self->continueTcpWrite(connection);
            }
        );
        return true;
    }
    return false;
}

std::optional<SipServer::SipPeer> SipServer::registeredPeer(const device::DeviceRouteSnapshot& route) const {
    SipPeer peer;
    if (const auto tcpId = route.registration.tcpConnectionId) {
        const auto iter = tcpConnections_.find(route.remoteAddress);
        if (iter == tcpConnections_.end() || iter->second->id != *tcpId || !iter->second->socket.is_open()) {
            return std::nullopt;
        }
        peer.transport = SipTransport::Tcp;
        peer.tcp = iter->second;
        peer.address = peer.tcp->address;
        peer.port = peer.tcp->port;
        return peer;
    }
    if (!udpSocket_ || !udpSocket_->is_open()) {
        return std::nullopt;
    }
    auto endpoint = parseRemoteEndpoint(route.remoteAddress);
    if (!endpoint) {
        return std::nullopt;
    }
    std::error_code error;
    const auto address = asio::ip::make_address(endpoint->host, error);
    if (error) {
        return std::nullopt;
    }
    peer.address = std::move(endpoint->host);
    peer.port = endpoint->port;
    peer.udp = asio::ip::udp::endpoint(address, peer.port);
    return peer;
}

void SipServer::scheduleCatalogQuery(const std::string& deviceId) {
    if (!ioLoop_.valid() || !ioLoop_.worker().is_current()) {
        LOG_WARN << "[GB28181][Catalog] Schedule skipped, device=" << deviceId
                 << ", reason=io_loop_unavailable";
        return;
    }
    LOG_DEBUG << "[GB28181][Catalog] Query scheduled, device=" << deviceId
              << ", delay_seconds=0.5";
    scheduleDeadline(DeadlineKind::Catalog, deviceId, std::chrono::milliseconds(500));
}

void SipServer::scheduleDeadline(DeadlineKind kind, const std::string& key, std::chrono::milliseconds delay) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return;
    }
    const DeadlineView lookup{ kind, key };
    auto timer = deadlines_.lower_bound(lookup);
    if (timer == deadlines_.end() || DeadlineLess{}(lookup, timer->first)) {
        timer = deadlines_.try_emplace(timer, Deadline{ kind, key });
    } else {
        timer->second.cancel();
    }

    // Map iterators stay stable across insertions. Erasure quietly cancels on
    // this worker; extract before dispatch so a callback may rearm or stop.
    auto completion = [weak = weak_from_this(), timer](ruvia::worker_timer_status status) noexcept {
        const auto self = weak.lock();
        if (!self) {
            return;
        }
        const auto retired = self->deadlines_.extract(timer);
        if (status == ruvia::worker_timer_status::expired && self->running()) {
            try {
                self->expireDeadline(retired.key());
            } catch (...) {
                self->ioLoop_.report_failure(std::current_exception());
            }
        }
    };
    try {
        if (!timer->second.schedule(ioLoop_.worker(), ruvia::deadline_after(delay), std::move(completion))) {
            deadlines_.erase(timer);
        }
    } catch (...) {
        deadlines_.erase(timer);
        throw;
    }
}

void SipServer::cancelDeadline(DeadlineKind kind, const std::string& key) {
    const auto timer = deadlines_.find(DeadlineView{ kind, key });
    if (timer != deadlines_.end()) {
        deadlines_.erase(timer);
    }
}

void SipServer::expireDeadline(const Deadline& deadline) {
    const auto& [kind, key] = deadline;
    switch (kind) {
        case DeadlineKind::Catalog:
            if (queryCatalog(key)) {
                LOG_DEBUG << "[GB28181][Catalog] Scheduled query sent, device="
                          << key;
            } else {
                LOG_WARN << "[GB28181][Catalog] Scheduled query failed, device="
                         << key;
            }
            break;
        case DeadlineKind::Registration:
            invalidateDeviceInLoop(key, "registration_expired", true);
            LOG_WARN << "[GB28181][Register] Device expired, device=" << key;
            break;
        case DeadlineKind::Invite:
            LOG_WARN << "[GB28181][Invite] Session timed out, session="
                     << key;
            (void)stopPreview(key);
            break;
        case DeadlineKind::ViewerLease: {
            const auto viewer = previewViewers_.find(key);
            if (viewer == previewViewers_.end()) {
                break;
            }
            const auto session = previewSessions_.find(viewer->second);
            LOG_INFO << "[GB28181][Preview] Viewer lease expired, viewer_session="
                     << key << ", stream_session=" << viewer->second
                     << ", stream_id="
                     << (session == previewSessions_.end()
                             ? std::string{ "unknown" }
                             : session->second.streamId)
                     << ", viewers_before="
                     << (session == previewSessions_.end() ? 0U
                                                           : session->second.viewerCount);
            (void)stopPreview(key);
            break;
        }
        case DeadlineKind::TcpIdle: {
            const auto found = tcpConnections_.find(key);
            if (found != tcpConnections_.end() && found->second) {
                LOG_DEBUG << "[GB28181][SIP] Closing idle TCP connection " << key;
                const auto connection = found->second;
                removeTcpConnection(connection);
            }
            break;
        }
        case DeadlineKind::UdpRetry:
            receiveUdp();
            break;
        case DeadlineKind::TcpRetry:
            acceptTcp();
            break;
    }
}

void SipServer::closeDeviceSessions(const std::string& deviceId) {
    std::vector<std::string> sessions;
    for (const auto& [id, session] : previewSessions_) {
        if (session.deviceId == deviceId) {
            sessions.push_back(id);
        }
    }
    for (const auto& id : sessions) {
        (void)stopPreview(id);
    }
}

void SipServer::invalidateDeviceInLoop(const std::string& deviceId, std::string reason, bool closeTransport) {
    if (!ioLoop_.worker().is_current()) {
        LOG_WARN << "[GB28181][SIP] Device invalidation ignored outside owning loop, device="
                 << deviceId;
        return;
    }

    const auto device = deviceRegistry_.findRouteSnapshot(deviceId);
    cancelDeadline(DeadlineKind::Registration, deviceId);
    cancelDeadline(DeadlineKind::Catalog, deviceId);
    deviceRegistry_.markOffline(deviceId);
    closeDeviceSessions(deviceId);
    bool closed = false;
    if (device && device->registration.tcpConnectionId) {
        const auto found = tcpConnections_.find(device->remoteAddress);
        if (found != tcpConnections_.end() && found->second->id == *device->registration.tcpConnectionId) {
            const auto connection = found->second;
            connection->registrations.erase(deviceId);
            if (closeTransport && connection->registrations.empty()) {
                removeTcpConnection(connection);
                closed = true;
            }
        }
    }

    LOG_INFO << "[GB28181][SIP] Device session invalidated, device=" << deviceId
             << ", reason=" << (reason.empty() ? "unspecified" : reason)
             << ", transport_closed=" << closed;
}

} // namespace service::gb28181::sip
