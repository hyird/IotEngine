#pragma once

#include <chrono>
#include <cstdint>
#include <string_view>

namespace service::message {

inline constexpr std::string_view kMessageSchemaVersion{ "2" };

inline std::int64_t utcNowMilliseconds() noexcept {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()
    )
        .count();
}

} // namespace service::message
