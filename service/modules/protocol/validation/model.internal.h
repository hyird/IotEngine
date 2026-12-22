#pragma once

#include <initializer_list>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/modules/protocol/config/fields.internal.h"
#include "service/modules/protocol/protocol.error.h"
#include "service/utils/json.h"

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
Model configurationModel(std::string_view text) {
    auto parsed = ruvia::parse_json<Model>(text);
    if (!parsed.has_value()) {
        const auto& error = parsed.error();
        if (error.code() == ruvia::model_parse_error::code_type::validation_failed && !error.issues().empty()) {
            fail(error.issues().front().message());
        }
        throw std::invalid_argument("invalid protocol configuration");
    }
    return std::move(parsed).value();
}

template <typename Model>
std::optional<Model> parseLastValue(const ruvia::json_value& config) {
    try {
        return configurationModel<Model>(config.view());
    } catch (const std::invalid_argument&) {
    }
    ConfigFields fields;
    if (!fields.overlay(config)) {
        return std::nullopt;
    }
    const auto unique = fields.json();
    try {
        return configurationModel<Model>(unique);
    } catch (const std::invalid_argument&) {
        return std::nullopt;
    }
}

template <typename Model>
std::string_view structureMessage(const ruvia::json_value& config, std::initializer_list<ConfigField> fields, std::string_view fallback) {
    for (const auto& [name, message] : fields) {
        const auto value = config.get<ruvia::json_value>(name).take_value();
        if (value) {
            const auto document = "{" + service::utils::jsonQuoted(name) + ":" + std::string(value->view()) + "}";
            const auto object = std::move(ruvia::json_value::parse(document)).value();
            if (!object.template get<Model>()) {
                return message;
            }
        }
    }
    return fallback;
}

template <typename Model>
Model parseConfig(const ruvia::json_value& config, std::initializer_list<ConfigField> fields, std::string_view fallback, bool lastValue = true) {
    try {
        std::optional<Model> parsed = lastValue ? parseLastValue<Model>(config) : std::optional<Model>{ configurationModel<Model>(config.view()) };
        if (!parsed) {
            fail(structureMessage<Model>(config, fields, fallback));
        }
        return std::move(*parsed);
    } catch (const std::invalid_argument&) {
        fail(structureMessage<Model>(config, fields, fallback));
    }
}

} // namespace service::protocol::internal
