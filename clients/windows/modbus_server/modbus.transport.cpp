#include "modbus.transport.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <stdexcept>
#include <thread>
#include <utility>
#include <windows.h>
#include <winsock2.h>
#include <mstcpip.h>
#include <ws2tcpip.h>

#include "../common/win32.h"
#include "modbus.protocol.h"

namespace modbus_server {
namespace {

using namespace std::chrono_literals;
using iotvpn::win32Error;

struct Winsock {
    Winsock() {
        WSADATA info{};
        if (const auto error = WSAStartup(MAKEWORD(2, 2), &info)) {
            win32Error("初始化 TCP 失败", error);
        }
    }

    ~Winsock() { WSACleanup(); }
};

struct Socket {
    SOCKET value;

    explicit Socket(SOCKET socket) : value(socket) {}

    Socket(Socket&& other) noexcept : value(std::exchange(other.value, INVALID_SOCKET)) {}

    Socket& operator=(Socket&& other) noexcept {
        if (this != &other) {
            if (value != INVALID_SOCKET) {
                closesocket(value);
            }
            value = std::exchange(other.value, INVALID_SOCKET);
        }
        return *this;
    }

    ~Socket() {
        if (value != INVALID_SOCKET) {
            closesocket(value);
        }
    }
};

Socket listenTcp(const TcpSettings& settings) {
    Socket listener(socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
    if (listener.value == INVALID_SOCKET) {
        win32Error("创建 Modbus TCP 监听失败", WSAGetLastError());
    }
    sockaddr_in endpoint{};
    endpoint.sin_family = AF_INET;
    endpoint.sin_port = htons(settings.port);
    if (InetPtonA(AF_INET, settings.address.c_str(), &endpoint.sin_addr) != 1) {
        throw std::invalid_argument("TCP 监听地址必须为 IPv4 地址");
    }
    const int exclusive = 1;
    if (setsockopt(listener.value, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, reinterpret_cast<const char*>(&exclusive), sizeof(exclusive)) != 0 ||
        bind(listener.value, reinterpret_cast<const sockaddr*>(&endpoint), sizeof(endpoint)) != 0 ||
        listen(listener.value, SOMAXCONN) != 0) {
        const auto message = "绑定 Modbus TCP 地址失败 (" + settings.address + ":" + std::to_string(settings.port) + ")";
        win32Error(message.c_str(), WSAGetLastError());
    }
    u_long nonblocking = 1;
    if (ioctlsocket(listener.value, FIONBIO, &nonblocking) != 0) {
        win32Error("设置 Modbus TCP 监听非阻塞模式失败", WSAGetLastError());
    }
    return listener;
}

void enableKeepAlive(SOCKET socket) {
    const BOOL enabled = TRUE;
    (void)setsockopt(socket, SOL_SOCKET, SO_KEEPALIVE, reinterpret_cast<const char*>(&enabled), sizeof(enabled));
    tcp_keepalive keepalive{};
    keepalive.onoff = 1;
    keepalive.keepalivetime = 30000;
    keepalive.keepaliveinterval = 5000;
    DWORD ignored = 0;
    (void)WSAIoctl(socket, SIO_KEEPALIVE_VALS, &keepalive, sizeof(keepalive), nullptr, 0, &ignored, nullptr, nullptr);
}

bool waitSocket(SOCKET socket, bool write, std::stop_token stop, std::chrono::steady_clock::time_point deadline) {
    while (!stop.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        fd_set ready;
        FD_ZERO(&ready);
        FD_SET(socket, &ready);
        timeval timeout{ 0, 100000 };
        const auto result = select(0, write ? nullptr : &ready, write ? &ready : nullptr, nullptr, &timeout);
        if (result > 0) {
            return true;
        }
        if (result == SOCKET_ERROR) {
            win32Error("Modbus TCP 等待失败", WSAGetLastError());
        }
    }
    return false;
}

bool normalDisconnect(int error) {
    return error == WSAECONNRESET || error == WSAECONNABORTED || error == WSAENETRESET || error == WSAESHUTDOWN || error == WSAETIMEDOUT;
}

bool sendFrame(SOCKET socket, std::span<const unsigned char> bytes, std::stop_token stop) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!bytes.empty() && waitSocket(socket, true, stop, deadline)) {
        const auto count = send(socket, reinterpret_cast<const char*>(bytes.data()), static_cast<int>(bytes.size()), 0);
        if (count == SOCKET_ERROR) {
            const auto error = WSAGetLastError();
            if (error == WSAEWOULDBLOCK) {
                continue;
            }
            if (normalDisconnect(error)) {
                return false;
            }
            win32Error("Modbus TCP 发送失败", error);
        }
        if (count == 0) {
            return false;
        }
        bytes = bytes.subspan(static_cast<std::size_t>(count));
    }
    return bytes.empty();
}

void serveTcp(SOCKET socket, const std::string& address, unsigned short port, const PduReceiver& receive, std::stop_token stop) {
    constexpr auto kIdleTimeout = 300s;
    std::vector<unsigned char> pending;
    std::array<unsigned char, 1024> bytes{};
    auto deadline = std::chrono::steady_clock::now() + kIdleTimeout;
    while (waitSocket(socket, false, stop, deadline)) {
        const auto count = recv(socket, reinterpret_cast<char*>(bytes.data()), static_cast<int>(bytes.size()), 0);
        if (count == 0) {
            return;
        }
        if (count == SOCKET_ERROR) {
            const auto error = WSAGetLastError();
            if (error == WSAEWOULDBLOCK) {
                continue;
            }
            if (normalDisconnect(error)) {
                return;
            }
            win32Error("Modbus TCP 接收失败", error);
        }
        const bool empty = pending.empty();
        pending.insert(pending.end(), bytes.begin(), bytes.begin() + count);
        bool consumed = false;
        while (!pending.empty() && !stop.stop_requested()) {
            const auto parsed = decodeTcpFrame(pending);
            if (const auto* error = std::get_if<FrameError>(&parsed)) {
                if (*error == FrameError::invalid) {
                    return;
                }
                break;
            }
            const auto& frame = std::get<TcpFrame>(parsed);
            const auto pdu = receive(address, port, frame.unit, frame.pdu, stop);
            if (!sendFrame(socket, encodeTcpFrame(frame.transaction, frame.unit, pdu), stop)) {
                return;
            }
            pending.erase(pending.begin(), pending.begin() + frame.consumed);
            consumed = true;
        }
        if (pending.empty()) {
            deadline = std::chrono::steady_clock::now() + kIdleTimeout;
        } else if (empty || consumed) {
            deadline = std::chrono::steady_clock::now() + 5s;
        }
    }
}

} // namespace

struct ModbusTransport::State {
    struct Endpoint {
        TcpSettings tcp;
        Socket listener;
        std::jthread thread;

        explicit Endpoint(TcpSettings settings) : tcp(std::move(settings)), listener(listenTcp(tcp)) {}
    };

    Winsock winsock;
    std::vector<std::unique_ptr<Endpoint>> endpoints;

    explicit State(const std::vector<TcpSettings>& list) {
        if (list.empty()) {
            throw std::invalid_argument("至少需要一个 Modbus TCP 监听端口");
        }
        endpoints.reserve(list.size());
        for (const auto& item : list) {
            endpoints.push_back(std::make_unique<Endpoint>(item));
        }
    }

    static void acceptClients(Endpoint& endpoint, const PduReceiver& receive, const TransportFailure& failed, std::stop_token stop) {
        struct Client {
            std::shared_ptr<std::atomic<bool>> done;
            std::jthread worker;
        };

        constexpr std::size_t kMaxClientsPerEndpoint = 32;
        std::vector<Client> clients;
        clients.reserve(kMaxClientsPerEndpoint);
        while (waitSocket(endpoint.listener.value, false, stop, std::chrono::steady_clock::time_point::max())) {
            std::erase_if(clients, [](const Client& client) {
                return client.done->load();
            });
            sockaddr_in peer{};
            int peerSize = sizeof(peer);
            Socket client(accept(endpoint.listener.value, reinterpret_cast<sockaddr*>(&peer), &peerSize));
            if (client.value == INVALID_SOCKET) {
                const auto error = WSAGetLastError();
                if (normalDisconnect(error) || error == WSAEWOULDBLOCK) {
                    continue;
                }
                win32Error("接受 Modbus TCP 连接失败", error);
            }
            if (clients.size() >= kMaxClientsPerEndpoint) {
                failed("Modbus TCP 并发连接数已达上限（32），已拒绝新连接", false);
                continue;
            }
            u_long nonblocking = 1;
            if (ioctlsocket(client.value, FIONBIO, &nonblocking) != 0) {
                failed("设置 Modbus TCP 连接模式失败", false);
                continue;
            }
            enableKeepAlive(client.value);
            auto done = std::make_shared<std::atomic<bool>>(false);
            const auto& listenAddress = endpoint.tcp.address;
            const auto listenPort = endpoint.tcp.port;
            clients.push_back({ done, std::jthread([socket = std::move(client), done, &receive, &failed, listenAddress, listenPort](std::stop_token cancel) {
                                    try {
                                        serveTcp(socket.value, listenAddress, listenPort, receive, cancel);
                                    } catch (const std::exception& error) {
                                        if (!cancel.stop_requested()) {
                                            failed(error.what(), false);
                                        }
                                    }
                                    done->store(true);
                                }) });
        }
        for (auto& client : clients) {
            client.worker.request_stop();
        }
    }
};

ModbusTransport::ModbusTransport(const std::vector<TcpSettings>& endpoints)
    : state_(std::make_unique<State>(endpoints)) {}

ModbusTransport::~ModbusTransport() {
    stop();
}

void ModbusTransport::start(PduReceiver receive, TransportFailure failed) {
    for (auto& endpoint : state_->endpoints) {
        auto* target = endpoint.get();
        target->thread = std::jthread([target, receive, failed](std::stop_token stop) {
            try {
                State::acceptClients(*target, receive, failed, stop);
            } catch (const std::exception& error) {
                if (!stop.stop_requested()) {
                    failed(error.what(), true);
                }
            }
        });
    }
}

void ModbusTransport::stop() noexcept {
    if (!state_) {
        return;
    }
    for (auto& endpoint : state_->endpoints) {
        endpoint->thread.request_stop();
    }
    for (auto& endpoint : state_->endpoints) {
        if (endpoint->thread.joinable()) {
            endpoint->thread.join();
        }
    }
}

} // namespace modbus_server
