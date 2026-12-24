#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace service::message {

inline constexpr std::int64_t kCommandLifetimeMs = 60'000;

struct ProtocolTask {
    std::string messageId;
    std::string causationId;
    std::string protocol;
    std::string transport;
    std::string kind;
    std::string linkId;
    std::string deviceId;
    std::string deviceCode;
    std::string connectionId;
    std::string executionVersion;
    std::string payload;
    std::string readbackPayload;
    std::string expectedReadbackData;
    std::string expectedValue;
    std::vector<std::pair<std::string, std::string>> elements;
    std::string mqttMessageId;
    bool expectsResponse = true;
    std::int64_t responseTimeoutMs = 5000;
    std::int64_t createdAtMs = 0;
    std::uint64_t sessionEpoch = 0;
    std::size_t reservedBytes = 0;

    [[nodiscard]] bool expired(std::int64_t nowMs) const noexcept {
        return createdAtMs <= nowMs - kCommandLifetimeMs;
    }
};

struct CommandResult {
    std::string commandId;
    std::string deviceId;
    bool success{};
    std::string reason;
    // Edge 有明确的结果状态和实测值；直连由协议确认及原因判定。
    std::string state;
    std::string actualValues{ "[]" };
};

} // namespace service::message
