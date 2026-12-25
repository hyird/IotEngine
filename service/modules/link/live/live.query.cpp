#include "service/modules/link/live/live.query.h"

#include <utility>

#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/link/debug/debug.service.h"

namespace service::link {

namespace {

namespace topic = service::message::live::topic;
using service::middleware::LiveCollection;

std::string_view text(const std::optional<ruvia::model_string>& value) {
    return value ? value->view() : std::string_view{};
}

} // namespace

LinkLiveQuery::LinkLiveQuery(const LinkListQuery& query) : defaults_(query), filter_(query) {}

ruvia::task<service::common::Result<std::string>> LinkLiveQuery::snapshot(service::middleware::RequestContext& request) {
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:link:query"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    const auto page = co_await LinkQueryService::list(request, filter_);
    if (!page) {
        co_return service::common::err(page.error());
    }
    co_return visible_.assignPage(LiveCollection::modelRows(page->get<"list">().value()), page->get<"total">().value(), LiveCollection::Pagination{ page->get<"page">().value(), page->get<"pageSize">().value() });
}

ruvia::task<service::common::Result<std::optional<std::string>>> LinkLiveQuery::update(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) {
    const auto* links = changes.find(topic::kLink);
    const auto* devices = changes.find(topic::kDevice);
    if ((links && !*links) || (devices && !*devices)) {
        auto full = co_await snapshot(request);
        if (!full) {
            co_return service::common::err(std::move(full.error()));
        }
        co_return std::optional<std::string>(std::move(*full));
    }
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:link:query"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    service::message::live::ChangeSet::Ids requested;
    if (links) {
        requested.insert((*links)->begin(), (*links)->end());
    }
    // 设备增删或换链路会改变边缘链路可见性。
    if (devices) {
        for (auto& id : co_await LinkQueryService::linksOfDevices(request, **devices)) {
            requested.insert(std::move(id));
        }
    }
    const auto changed = co_await LinkQueryService::listByIds(request, requested, filter_);
    if (!changed) {
        co_return service::common::err(changed.error());
    }
    auto answer = visible_.answer(requested, LiveCollection::modelRows(*changed));
    if (answer.outcome == LiveCollection::Outcome::Snapshot) {
        auto full = co_await snapshot(request);
        if (!full) {
            co_return service::common::err(std::move(full.error()));
        }
        co_return std::optional<std::string>(std::move(*full));
    }
    if (answer.outcome == LiveCollection::Outcome::Unchanged) {
        co_return std::optional<std::string>{};
    }
    co_return std::optional<std::string>(std::move(answer.payload));
}

ruvia::task<service::common::Result<std::string>> LinkLiveQuery::packets(service::middleware::RequestContext& request) {
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:link:edit"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    auto result = co_await LinkDebugService::packets(request, debugLinkId_);
    if (!result) {
        co_return service::common::err(std::move(result.error()));
    }
    co_return ruvia::to_json(service::common::ok<LinkDebugPacketsResponse>(std::move(*result)));
}

std::vector<service::middleware::LiveChannel> LinkLiveQuery::channels(std::string_view debugLinkId) {
    debugLinkId_ = debugLinkId;
    std::vector<service::middleware::LiveChannel> result;
    result.reserve(debugLinkId_.empty() ? 1 : 2);
    result.push_back({
        .event = "links",
        .topics = { std::string(topic::kLink), std::string(topic::kDevice) },
        .snapshot = [this](service::middleware::RequestContext& request) {
            return snapshot(request);
        },
        .update = [this](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) {
            return update(request, changes);
        },
        .scopeKey = "links:" + std::to_string(filter_.page) + ":" + std::to_string(filter_.pageSize) + ":" + filter_.keyword + ":" + filter_.mode + ":" + filter_.protocol + ":" + filter_.status,
    });
    if (!debugLinkId_.empty()) {
        result.push_back({
            .event = "packets",
            .topics = { std::string(topic::kPacketDebug) },
            .snapshot = [this](service::middleware::RequestContext& request) {
                return packets(request);
            },
            .update = {},
            .scopeKey = "packets:" + debugLinkId_,
            .acceptsId = [this](std::string_view, std::string_view id) {
                return id == debugLinkId_;
            },
            .renewLease = [this](ruvia::context& c) {
                return LinkDebugService::extendLease(ruvia::redis(c), debugLinkId_);
            },
        });
    }
    return result;
}

ruvia::task<std::vector<service::middleware::LiveChannel>> LinkLiveQuery::resolve(std::string_view scopeJson) {
    filter_ = LinkFilter(defaults_);
    const auto parsed = ruvia::parse_json<LinkEventsScopeBody>(scopeJson);
    if (!parsed.has_value()) {
        co_return channels({});
    }
    const auto& body = parsed.value();
    if (body.is_present<"page">()) {
        filter_.page = body.get<"page">().value_or(1);
    }
    if (body.is_present<"pageSize">()) {
        filter_.pageSize = body.get<"pageSize">().value_or(10);
    }
    if (body.is_present<"keyword">()) {
        filter_.keyword = text(body.get<"keyword">());
    }
    if (body.is_present<"mode">()) {
        filter_.mode = text(body.get<"mode">());
    }
    if (body.is_present<"protocol">()) {
        filter_.protocol = text(body.get<"protocol">());
    }
    if (body.is_present<"status">()) {
        filter_.status = text(body.get<"status">());
    }
    co_return channels(text(body.get<"debugLinkId">()));
}

ruvia::task<service::common::Result<void>> LinkLiveQuery::updateScope(service::middleware::RequestContext& request, std::string_view sessionId, const LinkEventsScopeBody& body) {
    if (!text(body.get<"debugLinkId">()).empty()) {
        if (auto allowed = co_await service::middleware::requirePermission(request, "iot:link:edit"); !allowed) {
            co_return allowed;
        }
    }
    co_return co_await service::middleware::updateLiveScope(request.connection(), { sessionId, request.userId, "link" }, body);
}

ruvia::task<void> LinkLiveQuery::serve(ruvia::stream_context& c, const LinkListQuery& query, const LinkEventsQuery& eventsQuery) {
    auto request = service::middleware::EventStreamRequest::negotiate(c);
    if (!request) {
        c.respond(service::common::errorResponse(c, request.error()));
        co_return;
    }
    // 所有回调仅由本次 serveLiveDynamic 借用，连接结束即释放本页可见集和调试授权。
    LinkLiveQuery live(query);
    auto sessionId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    std::vector<std::string> extraTopics{ std::string(topic::kPacketDebug) };
    auto initial = live.channels(text(eventsQuery.get<"debugLinkId">()));
    co_await service::middleware::serveLiveDynamic(
        std::move(*request),
        service::middleware::requireAuth(c).userId,
        std::move(sessionId),
        "link",
        std::move(extraTopics),
        std::move(initial),
        [&live](ruvia::context&, std::string_view scopeJson) {
            return live.resolve(scopeJson);
        }
    );
}

} // namespace service::link
