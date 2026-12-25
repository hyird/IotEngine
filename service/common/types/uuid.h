#pragma once

#include <array>
#include <cstdint>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_containers.h>
#include <ruvia/model_scalars.h>

namespace service::common {

struct UuidV7State {
    std::uint64_t timestamp = 0;
    std::array<std::uint8_t, 10> sequence{};
};

[[nodiscard]] bool uuidBytes(std::string_view value, std::span<std::uint8_t, ruvia::uuid::byte_size> output) noexcept;

[[nodiscard]] std::string uuidText(std::string_view wire);

// 变更通知可能混有非 UUID 标识。只把已解析的 UUID 用于实体筛选。
inline std::vector<ruvia::uuid> changeUuids(const std::ranges::sized_range auto& ids) {
    std::vector<ruvia::uuid> result;
    result.reserve(ids.size());
    for (const auto& id : ids) {
        if (const auto parsed = ruvia::uuid::try_parse(id)) {
            result.push_back(*parsed);
        }
    }
    return result;
}

[[nodiscard]] bool isOptionalUuidField(const ruvia::model_string& value) noexcept;

} // namespace service::common
