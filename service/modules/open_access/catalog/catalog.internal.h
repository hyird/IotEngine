#pragma once

#include <functional>
#include <optional>
#include <set>
#include <string>
#include <string_view>

#include <ruvia/db_query.h>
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

ruvia::db_predicate activeTarget(std::string_view kind, std::string_view id);
ruvia::task<void> ensureTargetNameAvailable(service::middleware::RequestContext& c, std::string_view kind, std::string_view accessKeyId, std::string_view name, std::optional<std::string_view> except);
ruvia::task<void> removeTarget(service::middleware::RequestContext& c, std::string_view kind, std::string_view id, std::string_view accessKeyId);
ruvia::task<void> notifyCatalogCommitted(service::middleware::RequestContext& c);

} // namespace service::open_access
