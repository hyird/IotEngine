#include "service/modules/alert/live/live.query.h"

#include <utility>

#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/middleware/permission.h"
#include "service/modules/alert/record/record.service.h"

namespace service::alert {

namespace topic = service::message::live::topic;
using service::message::live::ChangeSet;
using service::middleware::LiveChannel;
using service::middleware::LiveCollection;
using service::middleware::RequestContext;

AlertLiveQuery::AlertLiveQuery(const AlertListQuery& parameters) : parameters_(parameters) {}

std::vector<LiveChannel> AlertLiveQuery::channels() & {
    std::vector<LiveChannel> channels;
    channels.reserve(2);
    channels.push_back({
        "records",
        { std::string(topic::kAlert), std::string(topic::kAlertRule), std::string(topic::kDevice), std::string(topic::kDeviceAccess) },
        [this](RequestContext& request) {
            return snapshot(request);
        },
        [this](RequestContext& request, const ChangeSet& changes) {
            return update(request, changes);
        },
    });
    channels.push_back({
        .event = "stats",
        .topics = { std::string(topic::kAlert), std::string(topic::kDeviceAccess) },
        .snapshot = [this](RequestContext& request) {
            return stats(request);
        },
        .update = {},
        .refreshAt = [this] {
            return nextDay_;
        },
    });
    return channels;
}

ruvia::task<service::common::Result<std::string>> AlertLiveQuery::snapshot(RequestContext& request) {
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:alert:query"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    auto page = co_await AlertRecordService::page(request, parameters_);
    if (!page) {
        co_return service::common::err(std::move(page.error()));
    }
    auto payload = records_.assignPage(std::move(page->rows), page->total, LiveCollection::Pagination{ parameters_.get<"page">(), parameters_.get<"pageSize">() });
    visibleIds_ = std::move(page->visibleIds);
    co_return payload;
}

ruvia::task<service::common::Result<std::optional<std::string>>> AlertLiveQuery::update(RequestContext& request, const ChangeSet& changes) {
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:alert:query"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    AlertRecordChanges affected;
    const ChangeSet::Ids noRecords;
    const auto* requested = &noRecords;
    for (const auto& [name, ids] : changes.topics) {
        // A membership change may remove visible rows or reveal records
        // outside the old window, even if no alert itself changed.
        if (!ids || name == topic::kDeviceAccess) {
            auto full = co_await snapshot(request);
            if (!full) {
                co_return service::common::err(std::move(full.error()));
            }
            co_return std::optional<std::string>(std::move(*full));
        }
        if (name == topic::kAlert) {
            requested = &*ids;
            affected.records = service::common::changeUuids(*ids);
        } else if (name == topic::kAlertRule) {
            affected.rules = service::common::changeUuids(*ids);
        } else if (name == topic::kDevice) {
            affected.devices = service::common::changeUuids(*ids);
        }
    }
    auto changed = co_await AlertRecordService::rows(request, parameters_, affected, visibleIds_);
    if (!changed) {
        co_return service::common::err(std::move(changed.error()));
    }
    // Related rows are present by construction; only direct record changes can remove an id.
    auto answer = records_.answer(*requested, std::move(*changed));
    if (answer.outcome == LiveCollection::Outcome::Snapshot) {
        auto full = co_await snapshot(request);
        if (!full) {
            co_return service::common::err(std::move(full.error()));
        }
        co_return std::optional<std::string>(std::move(*full));
    }
    if (answer.outcome == LiveCollection::Outcome::Unchanged) {
        co_return std::optional<std::string>{ std::nullopt };
    }
    co_return std::optional<std::string>(std::move(answer.payload));
}

ruvia::task<service::common::Result<std::string>> AlertLiveQuery::stats(RequestContext& request) {
    using namespace std::chrono;
    // Use the same UTC day for the query and its one-shot deadline. A read
    // spanning midnight must immediately catch up, not wait another day.
    const AlertStatsWindow window{ system_clock::now(), steady_clock::now() };
    nextDay_ = window.expires;
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:alert:query"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    auto document = co_await AlertRecordService::stats(request, window.day);
    if (!document) {
        co_return service::common::err(std::move(document.error()));
    }
    co_return ruvia::to_json(service::common::jsonResponse(std::move(*document)));
}

} // namespace service::alert
