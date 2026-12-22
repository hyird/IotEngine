#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/http_date.h>

namespace service::common {

// Internal pipelines keep time as time_point, epoch milliseconds, or TIMESTAMPTZ.
// Convert to the public RFC 3339 contract only at an API or webhook boundary.
inline std::string utcTimestamp(std::chrono::system_clock::time_point value) {
    return ruvia::format_rfc3339_utc(std::chrono::floor<std::chrono::seconds>(value)).value_or("");
}

inline std::string utcTimestampFromMilliseconds(std::int64_t milliseconds) {
    // Keep the source precision until Ruvia checks the four-digit year range.
    const std::chrono::sys_time<std::chrono::milliseconds> value{ std::chrono::milliseconds{ milliseconds } };
    return ruvia::format_rfc3339_utc(value).value_or("");
}

inline std::string utcTimestampNow() {
    return utcTimestamp(std::chrono::system_clock::now());
}

// Keep the full four-digit year range until a consumer needs a native clock.
// Only normalize device/DB zone suffixes; Ruvia validates the entire timestamp.
inline std::optional<std::chrono::sys_time<std::chrono::microseconds>>
parseUtcTimestampMicros(std::string_view input, int defaultOffsetMinutes = 0) {
    constexpr std::size_t dateTimeSize = 19;
    if (input.size() < dateTimeSize) {
        return std::nullopt;
    }
    const auto hasOffset = [&](std::size_t width) {
        if (input.size() < dateTimeSize + width) {
            return false;
        }
        const auto sign = input[input.size() - width];
        return sign == '+' || sign == '-';
    };
    if (input.ends_with('Z') || input.ends_with('z') || hasOffset(6)) {
        return ruvia::parse_rfc3339_utc(input);
    }

    std::string normalized;
    normalized.reserve(input.size() + 3);
    if (hasOffset(3)) {
        normalized.append(input).append(":00");
    } else if (hasOffset(5)) {
        normalized.append(input.substr(0, input.size() - 2)).append(":").append(input.substr(input.size() - 2));
    } else {
        // GB28181 and MQTT local time must not depend on the server timezone.
        normalized.append(input).push_back('Z');
        auto parsed = ruvia::parse_rfc3339_utc(normalized);
        if (parsed) {
            *parsed -= std::chrono::minutes(defaultOffsetMinutes);
        }
        return parsed;
    }
    return ruvia::parse_rfc3339_utc(normalized);
}

inline std::optional<std::chrono::system_clock::time_point>
parseUtcTimestamp(std::string_view input, int defaultOffsetMinutes = 0) {
    using namespace std::chrono;
    const auto parsed = parseUtcTimestampMicros(input, defaultOffsetMinutes);
    if (!parsed || *parsed < ceil<microseconds>(system_clock::time_point::min()) ||
        *parsed > floor<microseconds>(system_clock::time_point::max())) {
        return std::nullopt;
    }
    return time_point_cast<system_clock::duration>(*parsed);
}

inline std::string canonicalUtcTimestamp(std::string_view input, int defaultOffsetMinutes = 0) {
    const auto parsed = parseUtcTimestampMicros(input, defaultOffsetMinutes);
    return parsed ? ruvia::format_rfc3339_utc(*parsed).value_or("") : std::string{};
}

} // namespace service::common
