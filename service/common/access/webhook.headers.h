#pragma once

#include <algorithm>
#include <array>
#include <set>
#include <string>
#include <string_view>

#include <ruvia/borrowed_text.h>
#include <ruvia/http_field_syntax.h>
#include <ruvia/model_containers.h>

namespace service::common {

using WebhookHeaders = ruvia::model_map<ruvia::model_string>;

inline bool validWebhookHeaderSyntax(std::string_view name, std::string_view value) {
    return ruvia::is_valid_http_header_name(name) && ruvia::is_valid_http_field_value_bytes(value) && value.find('\t') == std::string_view::npos;
}

inline bool managedWebhookHeader(std::string_view name, bool includeApplicationHeaders) {
    static constexpr std::array<std::string_view, 11> transport{
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "proxy-connection",
        "trailer",
        "te",
        "upgrade",
        "expect",
        "content-type",
        "user-agent"
    };
    static constexpr std::array<std::string_view, 4> application{
        "x-iot-event",
        "x-iot-timestamp",
        "x-iot-delivery",
        "x-iot-signature"
    };
    const auto matches = [name](std::string_view reserved) {
        return ruvia::http_ascii_equals_ignore_case(name, reserved);
    };
    return std::ranges::any_of(transport, matches) || (includeApplicationHeaders && std::ranges::any_of(application, matches));
}

inline bool isWebhookHeaders(const WebhookHeaders& headers) {
    std::set<std::string> names;
    for (const auto& [key, value] : headers) {
        const auto name = key.view();
        if (!validWebhookHeaderSyntax(name, value.view()) || managedWebhookHeader(name, true) ||
            (headers.size() > 1 && !names.emplace(ruvia::http_ascii_lowercase(name)).second)) {
            return false;
        }
    }
    return true;
}

} // namespace service::common
