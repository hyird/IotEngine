#include "service/modules/link/live/live.query.h"

#include <utility>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/types/uuid.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/link/debug/debug.service.h"
#include "service/utils/uuid.h"

namespace service::link {

namespace {

namespace topic = service::message::live::topic;

std::string_view text(const std::optional<ruvia::model_string>& value) {
    return value ? value->view() : std::string_view{};
}

std::vector<service::middleware::LiveCollection::Row> rows(const ruvia::model_boxed_array<LinkItemDto>& links) {
    std::vector<service::middleware::LiveCollection::Row> result;
    result.reserve(links.size());
    for (const auto& item : links) {
        const auto& id = item.get<"id">();
        result.push_back({ id ? std::string(id->view()) : std::string(), service::middleware::modelJson(item) });
    }
    return result;
}

} // namespace

LinkLiveQuery::LinkLiveQuery(const LinkListQuery& query) : defaults_(query), filter_(query) {}

ruvia::task<std::string> LinkLiveQuery::snapshot(service::middleware::RequestContext& request) {
    co_await service::middleware::requirePermission(request, "iot:link:query");
    auto page = co_await LinkQueryService::list(request, filter_);
    if (const auto& list = page.get<"list">()) {
        visible_.assign(rows(*list));
    } else {
        visible_.assign({});
    }
    co_return service::middleware::modelJson(service::common::ok<LinkPageResponse>(std::move(page)));
}

ruvia::task<std::optional<std::string>> LinkLiveQuery::update(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) {
    const auto* links = changes.find(topic::kLink);
    const auto* devices = changes.find(topic::kDevice);
    if ((links && !*links) || (devices && !*devices)) {
        co_return co_await snapshot(request);
    }
    co_await service::middleware::requirePermission(request, "iot:link:query");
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
    auto answer = visible_.answer(requested, rows(changed));
    if (answer.outcome == service::middleware::LiveCollection::Outcome::Snapshot) {
        co_return co_await snapshot(request);
    }
    if (answer.outcome == service::middleware::LiveCollection::Outcome::Unchanged) {
        co_return std::nullopt;
    }
    co_return std::move(answer.payload);
}

ruvia::task<std::string> LinkLiveQuery::packets(service::middleware::RequestContext& request) {
    debugAuthorized_ = false;
    co_await service::middleware::requirePermission(request, "iot:link:edit");
    auto payload = service::middleware::modelJson(service::common::ok<LinkDebugPacketsResponse>(co_await LinkDebugService::packets(request, debugLinkId_)));
    debugAuthorized_ = true;
    co_return payload;
}

ruvia::task<std::optional<std::string>> LinkLiveQuery::updatePackets(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) {
    const auto* changed = changes.find(topic::kPacketDebug);
    if (!changed || (*changed && !(*changed)->contains(debugLinkId_))) {
        co_return std::nullopt;
    }
    co_return co_await packets(request);
}

ruvia::task<void> LinkLiveQuery::keepalive(ruvia::context& c) const {
    if (debugAuthorized_) {
        co_await LinkDebugService::extendLease(c, debugLinkId_);
    }
}

std::vector<service::middleware::LiveChannel> LinkLiveQuery::channels(std::string_view debugLinkId) {
    if (debugLinkId != debugLinkId_) {
        debugLinkId_ = debugLinkId;
        debugAuthorized_ = false;
    }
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
            .update = [this](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) {
                return updatePackets(request, changes);
            },
            .scopeKey = "packets:" + debugLinkId_,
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

ruvia::task<void> LinkLiveQuery::updateScope(service::middleware::RequestContext& request, std::string_view sessionId, const LinkEventsScopeBody& body) {
    if (!text(body.get<"debugLinkId">()).empty()) {
        co_await service::middleware::requirePermission(request, "iot:link:edit");
    }
    co_await service::middleware::updateLiveScope(request.connection(), { sessionId, request.userId, "link" }, body);
}

ruvia::task<void> LinkLiveQuery::serve(service::middleware::RequestContext& request, const LinkListQuery& query, const LinkEventsQuery& eventsQuery) {
    // 所有回调仅由本次 serveLiveDynamic 借用，连接结束即释放本页可见集和调试授权。
    LinkLiveQuery live(query);
    auto& c = request.connection();
    auto sessionId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    std::vector<std::string> extraTopics{ std::string(topic::kPacketDebug) };
    auto initial = live.channels(text(eventsQuery.get<"debugLinkId">()));
    co_await service::middleware::serveLiveDynamic(
        service::middleware::EventStreamRequest{ c },
        request.userId,
        std::move(sessionId),
        "link",
        std::move(extraTopics),
        std::move(initial),
        [&live](ruvia::context&, std::string_view scopeJson) {
            return live.resolve(scopeJson);
        },
        [&c] {
            (void)service::middleware::requireAuth(c);
        },
        [&c, &live] {
            return live.keepalive(c);
        }
    );
}

} // namespace service::link
