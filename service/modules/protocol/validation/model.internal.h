#pragma once

#include <algorithm>
#include <initializer_list>
#include <optional>
#include <string_view>
#include <utility>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/modules/protocol/config/fields.internal.h"
#include "service/modules/protocol/protocol.error.h"

namespace service::protocol::internal {

struct ConfigField {
    std::string_view name;
    std::string_view message;
};

[[noreturn]] inline void fail(std::string_view message) {
    service::common::fail(kInvalidConfigErrorCode, message, 400);
}

template <typename Message>
    requires requires(const Message& message) { message.view(); }
[[noreturn]] void fail(const Message& message) {
    fail(message.view());
}

bool numberValid(const std::optional<ruvia::json_value>& value, const auto& rule) {
    return !value || rule(*value);
}

template <typename Model>
auto parseLastValue(const ruvia::json_value& config, bool lastValue = true) {
    auto parsed = ruvia::from_json<Model>(config);
    if (!parsed && lastValue && std::ranges::any_of(parsed.error().issues(), [](const ruvia::validation_issue& issue) {
            return issue.code() == "duplicate" && issue.field().find_first_of(".[") == std::string_view::npos;
        })) {
        ruvia::model_map<ruvia::json_value> fields;
        overlayConfig(fields, config);
        parsed = ruvia::parse_json<Model>(ruvia::to_json(fields));
    }
    if (!parsed && parsed.error().code() == ruvia::model_parse_error::code_type::validation_failed && !parsed.error().issues().empty()) {
        fail(parsed.error().issues().front().message());
    }
    return parsed;
}

inline std::string_view structureMessage(const ruvia::model_parse_error& error, std::initializer_list<ConfigField> fields, std::string_view fallback) {
    for (const auto& [name, message] : fields) {
        for (const auto& issue : error.issues()) {
            const auto path = issue.field();
            if (path.substr(0, path.find_first_of(".[")) == name) {
                return message;
            }
        }
    }
    return fallback;
}

template <typename Model>
Model parseConfig(const ruvia::json_value& config, std::initializer_list<ConfigField> fields, std::string_view fallback, bool lastValue = true) {
    auto parsed = parseLastValue<Model>(config, lastValue);
    if (!parsed) {
        fail(structureMessage(parsed.error(), fields, fallback));
    }
    return std::move(parsed).value();
}

} // namespace service::protocol::internal
