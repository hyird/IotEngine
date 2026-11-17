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
        win32Error("绑定 Modbus TCP 地址失败", WSAGetLastError());
    }
    return listener;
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

void serveTcp(SOCKET socket, unsigned char unit, const PduReceiver& receive, std::stop_token stop) {
    std::vector<unsigned char> pending;
    std::array<unsigned char, 1024> bytes{};
    auto deadline = std::chrono::steady_clock::time_point::max();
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
            const auto pdu = frame.unit == unit ? receive(frame.pdu, stop) : errorResponse(frame.pdu.front(), ModbusError::gatewayUnavailable);
            if (!sendFrame(socket, encodeTcpFrame(frame.transaction, frame.unit, pdu), stop)) {
                return;
            }
            pending.erase(pending.begin(), pending.begin() + frame.consumed);
            consumed = true;
        }
        if (pending.empty()) {
            deadline = std::chrono::steady_clock::time_point::max();
        } else if (empty || consumed) {
            deadline = std::chrono::steady_clock::now() + 5s;
        }
    }
}

} // namespace

struct ModbusTransport::State {
    Winsock winsock;
    Socket listener;
    unsigned char unit;
    std::vector<std::uint32_t> allowedClients;
    std::jthread tcpThread;

    State(const TcpSettings& tcp, unsigned char id)
        : listener(listenTcp(tcp)), unit(id), allowedClients(tcp.clients) {}

    void acceptClients(const PduReceiver& receive, const TransportFailure& failed, std::stop_token stop) {
        struct Client {
            std::shared_ptr<std::atomic<bool>> done;
            std::jthread worker;
        };

        std::vector<Client> clients;
        clients.reserve(8);
        while (waitSocket(listener.value, false, stop, std::chrono::steady_clock::time_point::max())) {
            std::erase_if(clients, [](const Client& client) {
                return client.done->load();
            });
            sockaddr_in peer{};
            int peerSize = sizeof(peer);
            Socket client(accept(listener.value, reinterpret_cast<sockaddr*>(&peer), &peerSize));
            if (client.value == INVALID_SOCKET) {
                const auto error = WSAGetLastError();
                if (normalDisconnect(error) || error == WSAEWOULDBLOCK) {
                    continue;
                }
                win32Error("接受 Modbus TCP 连接失败", error);
            }
            const auto address = ntohl(peer.sin_addr.S_un.S_addr);
            const bool allowed = allowedClients.empty() ? (address >> 24) == 127
                                                        : std::ranges::find(allowedClients, address) != allowedClients.end();
            if (!allowed || clients.size() == 8) {
                continue;
            }
            u_long nonblocking = 1;
            if (ioctlsocket(client.value, FIONBIO, &nonblocking) != 0) {
                failed("设置 Modbus TCP 连接模式失败");
                continue;
            }
            auto done = std::make_shared<std::atomic<bool>>(false);
            clients.push_back({ done, std::jthread([socket = std::move(client), done, &receive, &failed, id = unit](std::stop_token cancel) {
                                    try {
                                        serveTcp(socket.value, id, receive, cancel);
                                    } catch (const std::exception& error) {
                                        if (!cancel.stop_requested()) {
                                            failed(error.what());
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

ModbusTransport::ModbusTransport(const TcpSettings& tcp, unsigned char unit)
    : state_(std::make_unique<State>(tcp, unit)) {}

ModbusTransport::~ModbusTransport() {
    stop();
}

void ModbusTransport::start(PduReceiver receive, TransportFailure failed) {
    auto* state = state_.get();
    state->tcpThread = std::jthread([state, receive = std::move(receive), failed = std::move(failed)](std::stop_token stop) {
        try {
            state->acceptClients(receive, failed, stop);
        } catch (const std::exception& error) {
            if (!stop.stop_requested()) {
                failed(error.what());
            }
        }
    });
}

void ModbusTransport::stop() noexcept {
    state_->tcpThread.request_stop();
    if (state_->tcpThread.joinable()) {
        state_->tcpThread.join();
    }
}

} // namespace modbus_server
