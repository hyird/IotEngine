#pragma once

#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace service::message {

// Redis SELECT 不隔离 Pub/Sub；共享频道由实际数据库配置显式派生。
class RedisChannelScope final {
  public:
    explicit RedisChannelScope(std::uint32_t database) noexcept {
        constexpr std::string_view base{ "iot:db:" };
        std::copy(base.begin(), base.end(), prefix_.begin());
        const auto end = std::to_chars(prefix_.data() + base.size(), prefix_.data() + prefix_.size() - 1, database).ptr;
        *end = ':';
        size_ = static_cast<std::size_t>(end - prefix_.data()) + 1;
    }

    [[nodiscard]] std::string name(std::initializer_list<std::string_view> parts) const {
        auto capacity = size_;
        for (const auto part : parts) {
            capacity += part.size();
        }
        std::string result;
        result.reserve(capacity);
        result.append(prefix_.data(), size_);
        for (const auto part : parts) {
            result.append(part);
        }
        return result;
    }

  private:
    std::array<char, 7 + 10 + 1> prefix_{};
    std::size_t size_{};
};

} // namespace service::message

namespace service::message::consumer {
inline std::string inputChannel(const RedisChannelScope& scope, std::string_view stream) {
    return scope.name({ "consumer:input:", stream });
}

inline std::string deadlineKey(std::string_view stream, std::string_view group) {
    return "iot:consumer:pending:" + std::string(group) + ":" + std::string(stream);
}

inline std::string deadlineChannel(const RedisChannelScope& scope, std::string_view stream, std::string_view group) {
    return scope.name({ "consumer:deadline:", group, ":", stream });
}
} // namespace service::message::consumer

namespace service::message::wake {

inline constexpr std::string_view kFreshness{ "freshness" };
inline constexpr std::string_view kFreshnessAlerts{ "freshness-alerts" };
inline constexpr std::string_view kCommandDispatch{ "command-dispatch" };
inline constexpr std::string_view kGb28181Owners{ "gb28181-owners" };
inline constexpr std::string_view kEdgeIoDeadline{ "edge-io-deadline" };

inline std::string channel(const RedisChannelScope& scope, std::string_view topic) {
    return scope.name({ "wake:", topic });
}

} // namespace service::message::wake
