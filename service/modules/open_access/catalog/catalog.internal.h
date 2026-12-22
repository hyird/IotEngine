#pragma once

#include <functional>
#include <optional>
#include <set>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"

namespace service::open_access {

std::optional<std::string> trimAccessText(const std::optional<ruvia::model_string>& value);
std::set<std::string, std::less<>> accessStringSet(const ruvia::model_array<ruvia::model_string>& values);
std::set<std::string, std::less<>> parseStringArray(std::string_view json);

template <typename Range>
ruvia::model_array<ruvia::model_string> accessStrings(const Range& values) {
    ruvia::model_array<ruvia::model_string> result;
    result.reserve(values.size());
    for (const auto& value : values) {
        result.emplace_back(value);
    }
    return result;
}

ruvia::task<void> notifyCatalogCommitted(service::middleware::RequestContext& c);

} // namespace service::open_access
