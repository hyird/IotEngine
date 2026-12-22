#include <string_view>

#include "service/modules/protocol/config/fields.internal.h"

namespace service::protocol::internal {

void overlayConfig(ruvia::model_map<ruvia::json_value>& fields, const ruvia::json_value& config) {
    (void)config.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        fields.insert_or_assign(key, value);
        return true;
    });
}

} // namespace service::protocol::internal
