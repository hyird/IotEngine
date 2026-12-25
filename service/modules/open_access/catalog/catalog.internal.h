#pragma once

#include <functional>
#include <optional>
#include <set>
#include <string>
#include <string_view>

#include <ruvia/db_query.h>
#include <ruvia/db_transaction.h>
#include <ruvia/function_ref.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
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
ruvia::task<service::common::Result<void>> ensureTargetNameAvailable(service::middleware::RequestContext& c, std::string_view kind, std::string_view accessKeyId, std::string_view name, std::optional<std::string_view> except);

struct TargetChange final {
    std::string_view keyId;
    std::string_view previousKeyId{};
    std::string_view targetId{};
    std::string_view status{};
    const std::set<std::string, std::less<>>* events{};
    ruvia::db_predicate transportChanged{};
    bool grants{};
    bool removed{};
};

ruvia::db_predicate realtimeGrant();
ruvia::task<std::string> boundDeviceIds(ruvia::db_transaction& tx, std::string_view keyId, std::string_view previousKeyId = {});
void invalidateTargets(service::middleware::RequestContext& c, std::string_view deviceIds);
ruvia::task<service::common::Result<void>> writeTarget(service::middleware::RequestContext& c, TargetChange change, ruvia::function_ref<ruvia::task<service::common::Result<void>>(ruvia::db_transaction&)> write);
ruvia::task<service::common::Result<void>> removeTarget(service::middleware::RequestContext& c, std::string_view kind, std::string_view id, std::string_view accessKeyId);

} // namespace service::open_access
