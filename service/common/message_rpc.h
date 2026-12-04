#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <ruvia/model_json.h>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/redis_scope.h"

namespace service::message::rpc {

struct Contract final {
    static constexpr std::string_view version = "1";
    static constexpr std::size_t maximumPayload = 1024 * 1024;
    static constexpr auto timeout = std::chrono::seconds(120);
    static constexpr std::string_view replyLifetime = "600";

    static std::string requests(std::string_view instance, std::size_t workerIndex) {
        return "iot:rpc:requests:" + std::string(instance) + ":worker:" + std::to_string(workerIndex);
    }

    static std::string reply(std::string_view id) {
        return "iot:rpc:reply:" + std::string(id);
    }

    static std::string replyChannel(const RedisChannelScope& scope, std::string_view id) {
        return scope.name({ "rpc:reply:", id });
    }

    static std::string cancellationChannel(const RedisChannelScope& scope, std::string_view instance, std::size_t workerIndex) {
        return scope.name({ "rpc:cancel:", instance, ":", std::to_string(workerIndex) });
    }

    static std::string cancelled(std::string_view id) {
        return "iot:rpc:cancelled:" + std::string(id);
    }

    static std::string claim(std::string_view id) {
        return "iot:rpc:claim:" + std::string(id);
    }

    static std::int64_t now() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::system_clock::now().time_since_epoch()
        )
            .count();
    }

    static std::string success(std::string_view payload) {
        return "OK\n" + std::string(payload);
    }

    static std::string failure(std::uint16_t status, std::string_view code, std::string_view message) {
        return "ERR\n" + std::to_string(status) + "\n" + std::string(code) + "\n" +
            std::string(message);
    }

    // XADD argument vector of one request entry on `requests(instance, worker)`.
    static std::vector<std::string> requestArguments(std::string_view stream, std::string_view id, std::string_view component, std::string_view operation, std::string payload, std::int64_t deadline) {
        return { "XADD", std::string(stream), "*", "version", std::string(version), "id", std::string(id), "component", std::string(component), "operation", std::string(operation), "payload", std::move(payload), "deadline", std::to_string(deadline) };
    }
};

// Serializes an RPC request or reply model. Every JSON RPC payload is a model below.
template <typename Model>
std::string encode(const Model& model) {
    return ruvia::to_json(model);
}

// Text payload "<first>\n<second>"; the first part never contains a newline.
struct LinePair final {
    std::string_view first;
    std::string_view second;
};

inline std::string encodeLinePair(std::string_view first, std::string_view second) {
    std::string result;
    result.reserve(first.size() + second.size() + 1);
    result.append(first).push_back('\n');
    result.append(second);
    return result;
}

inline std::optional<LinePair> decodeLinePair(std::string_view payload) {
    const auto separator = payload.find('\n');
    if (separator == std::string_view::npos) {
        return std::nullopt;
    }
    return LinePair{ payload.substr(0, separator), payload.substr(separator + 1) };
}

} // namespace service::message::rpc
