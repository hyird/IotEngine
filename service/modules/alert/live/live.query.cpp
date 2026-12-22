#include "service/modules/alert/live/live.query.h"

#include <stdexcept>
#include <utility>

#include <ruvia/model_json.h>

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
    const auto page = co_await AlertRecordService::page(request, parameters_);
    const auto parsedPage = ruvia::json_value::parse(page);
    if (!parsedPage.has_value()) {
        throw std::runtime_error("invalid alert record page");
    }
    const auto list = parsedPage.value().get<ruvia::json_value>("list").take_value();
    if (!list) {
        throw std::runtime_error("alert record page has no list");
    }
    std::vector<LiveCollection::Row> rows;
    std::vector<ruvia::uuid> visibleIds;
    const auto pageSize = static_cast<std::size_t>(parameters_.get<"pageSize">());
    rows.reserve(pageSize);
    visibleIds.reserve(pageSize);
    const bool valid = list->for_each_element([&rows, &visibleIds](const ruvia::json_value& record) {
        const auto id = record.get<ruvia::model_string>("id").take_value();
        if (!id) {
            throw std::runtime_error("alert record without id");
        }
        visibleIds.push_back(ruvia::uuid::try_parse(id->view()).value());
        rows.push_back({ std::string(id->view()), std::string(record.view()) });
        return true;
    });
    if (!valid) {
        throw std::runtime_error("invalid alert record list");
    }
    records_.assign(rows);
    visibleIds_ = std::move(visibleIds);
    co_return service::middleware::dataJson(page);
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
    auto rows = co_await AlertRecordService::rows(request, parameters_, affected, visibleIds_);
    std::vector<LiveCollection::Row> changed;
    changed.reserve(rows.size());
    for (auto& row : rows) {
        changed.push_back({ std::move(row.id), std::move(row.json) });
    }
    // Related rows are present by construction; only direct record changes can remove an id.
    auto answer = records_.answer(*requested, changed);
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
    co_return service::middleware::dataJson(co_await AlertRecordService::stats(request));
}

} // namespace service::alert
