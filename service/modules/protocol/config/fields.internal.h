#pragma once

#include <map>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>

namespace service::protocol::internal {

// 借用配置文档与新字段的原始 JSON，保留未知字段和数字精度；文档须存活至 json() 完成。
struct ConfigFields {
    std::map<std::string_view, std::string_view> values;

    // 同名字段以后者为准，与 jsonb 合并一致；返回是否遇到重复键。
    bool overlay(const ruvia::json_value& config);
    [[nodiscard]] std::string json() const;
};

} // namespace service::protocol::internal
