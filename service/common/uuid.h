#pragma once

#include <array>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/model_value.h>

namespace service::common {

struct UuidV7State {
    std::uint64_t timestamp = 0;
    std::array<std::uint8_t, 10> sequence{};
};

inline bool uuidBytes(std::string_view value, std::span<std::uint8_t, ruvia::uuid::byte_size> output) noexcept {
    const auto id = ruvia::uuid::try_parse(value);
    if (!id) {
        return false;
    }
    std::memcpy(output.data(), id->bytes().data(), output.size());
    return true;
}

inline std::string uuidText(std::string_view wire) {
    const auto id = ruvia::uuid::try_from_bytes(ruvia::as_bytes(wire));
    return id ? id->to_string() : std::string{};
}

inline bool isOptionalUuidField(const ruvia::string& value) noexcept {
    return value.empty() || ruvia::uuid::try_parse(value.view());
}

} // namespace service::common
