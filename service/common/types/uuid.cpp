#include "service/common/types/uuid.h"

#include <cstring>

namespace service::common {

bool uuidBytes(std::string_view value, std::span<std::uint8_t, ruvia::uuid::byte_size> output) noexcept {
    const auto id = ruvia::uuid::try_parse(value);
    if (!id) {
        return false;
    }
    std::memcpy(output.data(), id->bytes().data(), output.size());
    return true;
}

std::string uuidText(std::string_view wire) {
    const auto id = ruvia::uuid::try_from_value(ruvia::as_bytes(wire));
    return id ? id->to_string() : std::string{};
}

bool isOptionalUuidField(const ruvia::model_string& value) noexcept {
    return value.empty() || ruvia::uuid::try_parse(value.view());
}

} // namespace service::common
