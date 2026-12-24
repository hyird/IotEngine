#pragma once

#include <chrono>
#include <cstdint>

namespace service::message {

inline std::int64_t utcNowMilliseconds() noexcept {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()
    )
        .count();
}

} // namespace service::message
