#include <string_view>

#include "service/modules/protocol/config/fields.internal.h"

namespace service::protocol::internal {

void overlayConfig(ruvia::model_map<ruvia::json_value>& fields, const ruvia::json_value& config) {
    (void)config.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        // 取出共享原文的子令牌；直接插入左值会深拷贝整个子树。
        fields.insert_or_assign(key, value.get<ruvia::json_value>().value());
        return true;
    });
}

} // namespace service::protocol::internal
