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

[[nodiscard]] inline tl::unexpected<service::common::DomainError> invalidConfig(std::string_view message) {
    return service::common::err(kInvalidConfigErrorCode, message, 400);
}

template <typename Message>
    requires requires(const Message& message) { message.view(); }
[[nodiscard]] inline tl::unexpected<service::common::DomainError> invalidConfig(const Message& message) {
    return invalidConfig(message.view());
}

bool numberValid(const std::optional<ruvia::json_value>& value, const auto& rule) {
    return !value || rule(*value);
}

inline std::optional<std::string_view> validationMessage(const ruvia::model_parse_error& error) {
    if (error.code() == ruvia::model_parse_error::code_type::validation_failed && !error.issues().empty()) {
        return error.issues().front().message();
    }
    return std::nullopt;
}

template <typename Model>
auto parseLastValue(const ruvia::json_value& config, bool lastValue = true) {
    auto parsed = ruvia::from_json<Model>(config);
    if (!parsed && lastValue && std::ranges::any_of(parsed.error().issues(), [](const ruvia::validation_issue& issue) {
            return issue.code() == "duplicate" && issue.field().find_first_of(".[") == std::string_view::npos;
        })) {
        ruvia::model_map<ruvia::json_value> fields;
        overlayConfig(fields, config);
        parsed = ruvia::from_json<Model>(ruvia::json_value::from(fields));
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
service::common::Result<Model> parseConfig(const ruvia::json_value& config, std::initializer_list<ConfigField> fields, std::string_view fallback, bool lastValue = true) {
    auto parsed = parseLastValue<Model>(config, lastValue);
    if (!parsed) {
        if (const auto message = validationMessage(parsed.error())) {
            return invalidConfig(*message);
        }
        return invalidConfig(structureMessage(parsed.error(), fields, fallback));
    }
    return std::move(parsed).value();
}

} // namespace service::protocol::internal
