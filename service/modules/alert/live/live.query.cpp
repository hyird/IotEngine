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
        { std::string(topic::kAlert), std::string(topic::kAlertRule), std::string(topic::kDevice), std::string(topic::kDeviceGroup) },
        [this](RequestContext& request) {
            return snapshot(request);
        },
        [this](RequestContext& request, const ChangeSet& changes) {
            return update(request, changes);
        },
    });
    channels.push_back({
        "stats",
        { std::string(topic::kAlert), std::string(topic::kDevice), std::string(topic::kDeviceGroup) },
        stats,
        {},
    });
    return channels;
}

ruvia::task<std::string> AlertLiveQuery::snapshot(RequestContext& request) {
    co_await service::middleware::requirePermission(request, "iot:alert:query");
    auto page = co_await AlertRecordService::page(request, parameters_);
    auto payload = records_.assignPage(std::move(page.rows), page.total, LiveCollection::Pagination{ parameters_.get<"page">(), parameters_.get<"pageSize">() });
    visibleIds_ = std::move(page.visibleIds);
    co_return payload;
}

ruvia::task<std::optional<std::string>> AlertLiveQuery::update(RequestContext& request, const ChangeSet& changes) {
    co_await service::middleware::requirePermission(request, "iot:alert:query");
    AlertRecordChanges affected;
    const ChangeSet::Ids noRecords;
    const auto* requested = &noRecords;
    for (const auto& [name, ids] : changes.topics) {
        // A group id cannot identify the records whose device grants changed.
        if (!ids || name == topic::kDeviceGroup) {
            co_return co_await snapshot(request);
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
    // Related rows are present by construction; only direct record changes can remove an id.
    auto answer = records_.answer(*requested, std::move(changed));
    if (answer.outcome == LiveCollection::Outcome::Snapshot) {
        co_return co_await snapshot(request);
    }
    if (answer.outcome == LiveCollection::Outcome::Unchanged) {
        co_return std::nullopt;
    }
    co_return std::move(answer.payload);
}

ruvia::task<std::string> AlertLiveQuery::stats(RequestContext& request) {
    co_await service::middleware::requirePermission(request, "iot:alert:query");
    co_return ruvia::to_json(service::common::jsonResponse(co_await AlertRecordService::stats(request)));
}

} // namespace service::alert
