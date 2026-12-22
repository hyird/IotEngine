#include <exception>
#include <utility>

#include <ruvia/redis_executor.h>

#include "service/common/access/access.message.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/log.h"
#include "service/utils/text.h"

namespace service::open_access {

std::optional<std::string> trimAccessText(const std::optional<ruvia::model_string>& value) {
    if (!value) {
        return std::nullopt;
    }
    auto text = service::utils::trim(value->view());
    return text.empty() ? std::nullopt : std::optional<std::string>(std::move(text));
}

std::set<std::string, std::less<>> accessStringSet(const ruvia::model_array<ruvia::model_string>& values) {
    std::set<std::string, std::less<>> result;
    for (const auto& value : values) {
        result.emplace(value.view());
    }
    return result;
}

std::set<std::string, std::less<>> parseStringArray(std::string_view json) {
    const auto value = ruvia::json_value::parse(json);
    if (!value.has_value() || !value.value().is_array()) {
        return {};
    }
    const auto parsed = value.value().get<ruvia::model_array<ruvia::model_string>>();
    if (!parsed) {
        return {};
    }
    return accessStringSet(*parsed);
}

ruvia::task<void> notifyCatalogCommitted(service::middleware::RequestContext& c) {
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        (void)co_await redis(c).command("INCR", service::message::access::session::kCatalogRevisionKey);
    } catch (const std::exception& error) {
        LOG_WARN << "open access catalog revision update failed: " << error.what();
    }
}

} // namespace service::open_access
