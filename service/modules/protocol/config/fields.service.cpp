#include "service/modules/protocol/config/fields.internal.h"
#include "service/utils/json.h"

namespace service::protocol::internal {

bool ConfigFields::overlay(const ruvia::json_value& config) {
    bool duplicate = false;
    (void)config.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        if (!values.insert_or_assign(key, value.view()).second) {
            duplicate = true;
        }
        return true;
    });
    return duplicate;
}

std::string ConfigFields::json() const {
    std::string result = "{";
    for (const auto& [key, value] : values) {
        if (result.size() > 1) {
            result += ',';
        }
        result += '"';
        utils::appendJsonEscaped(result, key);
        result += "\":";
        result += value;
    }
    result += '}';
    return result;
}

} // namespace service::protocol::internal
