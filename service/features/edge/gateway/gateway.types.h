#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <edge.pb.h>
#include <filesystem>
#include <string>
#include <string_view>
#include <utility>

namespace service::edge::gateway {

// nodeId 为空表示节点尚无注册记录。
struct Enrollment final {
    std::string nodeId;
    bool approved{};
};

struct ConnectionIdentity final {
    std::string nodeId;
    std::uint64_t epoch{};
    std::size_t workerIndex{};
    // 会话租约的内容，本会话有效期间与 Redis 中的值相同。
    std::string lease;
    std::string sessionKey;
};

struct EgressQueues final {
    std::string configuration;
    std::string terminal;
    std::string serialDebug;
    std::string command;
    std::string vpn;
    std::string task;
};

struct QueuedEnvelope final {
    explicit QueuedEnvelope(std::string bytes) : wire(std::move(bytes)) {}

    std::string wire;
    ::iot::edge::v1::Envelope envelope;
    bool deliver{};
};

struct FirmwareTransfer final {
    std::array<std::uint8_t, 16> requestId{};
    std::filesystem::path path;
    std::uint64_t size{};
    bool loaded{};
};

// Maximum firmware bytes carried by one FirmwareChunk over the node WebSocket.
inline constexpr std::size_t kFirmwareChunkSize{ 8192 };
// Records and owned files become collectable one hour after their last use.
inline constexpr std::chrono::hours kFirmwareRetention{ 1 };
// Upper bound per cleanup for each of records and orphan files.
inline constexpr std::size_t kFirmwareCleanupBatch{ 32 };

struct FirmwareSource final {
    std::string storagePath;
    std::uint64_t sizeBytes{};
};

struct FirmwareChunk final {
    std::string data;
    std::string error;
    bool eof{};
};

} // namespace service::edge::gateway
