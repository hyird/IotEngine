#include "service/modules/open_access/live/live.query.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/http_header.h>
#include <ruvia/timeout_duration.h>

#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/middleware/live/live.stream.h"
#include "service/modules/open_access/authorization/authorization.service.h"
#include "service/modules/open_access/external/history.service.h"
#include "service/modules/open_access/external/query.service.h"
#include "service/modules/open_access/log/log.service.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.types.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace {

namespace topic = service::message::live::topic;

struct QuerySpec final {
    std::string_view scope;
    std::string_view action;
    std::span<const std::string_view> topics;
    bool byDevice;
};

QuerySpec describe(AccessLiveQuery::View view) {
    using View = AccessLiveQuery::View;
    static constexpr std::array devices{ topic::kDevice };
    static constexpr std::array realtime{ topic::kDeviceRealtime, topic::kDeviceState, topic::kDevice };
    static constexpr std::array history{ topic::kDeviceHistory };
    static constexpr std::array alerts{ topic::kAlert, topic::kDevice };
    switch (view) {
        case View::Devices:
            return { {}, "device-list", devices, false };
        case View::Realtime:
            return { kScopeRealtime, "realtime", realtime, true };
        case View::History:
            return { kScopeHistory, "history", history, true };
        case View::Alerts:
            return { kScopeAlert, "alert", alerts, false };
    }
    throw std::logic_error("invalid open access view");
}

} // namespace

AccessLiveQuery::AccessLiveQuery(ruvia::context& context, View view) : view_(view) {
    if (describe(view).byDevice) {
        deviceId_ = service::utils::trim(context.request().query("deviceId").value_or(""));
    }
}

bool AccessLiveQuery::relevant(const service::message::live::ChangeSet& changes) const {
    const auto spec = describe(view_);
    for (const auto name : spec.topics) {
        const auto* ids = changes.find(name);
        if (!ids) {
            continue;
        }
        // Alert notifications contain record ids, not device ids.
        if (!*ids || name == topic::kAlert) {
            return true;
        }
        if (spec.byDevice ? (**ids).contains(deviceId_) : std::ranges::any_of(**ids, [this](const auto& id) {
                return session_.allowsDevice(id);
            })) {
            return true;
        }
    }
    return false;
}

ruvia::task<std::string> AccessLiveQuery::read(ruvia::context& context) const {
    switch (view_) {
        case View::Devices:
            return ExternalQueryService::devices(context, session_);
        case View::Realtime:
            return ExternalQueryService::realtime(context, session_, deviceId_);
        case View::History:
            return ExternalHistoryService::history(context, session_, deviceId_);
        case View::Alerts:
            return ExternalQueryService::alerts(context, session_);
    }
    throw std::logic_error("invalid open access view");
}

ruvia::task<std::string> AccessLiveQuery::snapshot(ruvia::context& context, bool reauthorize) {
    const auto spec = describe(view_);
    if (reauthorize) {
        session_ = co_await AccessAuthorizationService::authenticate(context, spec.scope);
    }
    if (session_.expiresAtMs > 0 && session_.expiresAtMs <= service::message::utcNowMilliseconds()) {
        service::common::fail(kUnauthorizedErrorCode, "AccessKey 已过期", 401);
    }
    const auto data = co_await read(context);
    if (!audited_) {
        co_await AccessLogService::audit(context, spec.action, session_, deviceId_, data);
        audited_ = true;
    }
    co_return service::middleware::dataJson(data);
}

// The coroutine frame owns one query and its authorization for the full request.
ruvia::task<void> AccessLiveQuery::serve(ruvia::context& context, View view) {
    const auto mediaType = context.request().negotiate(ruvia::context_request::negotiable_field::media_type, { "application/json", "text/event-stream" });
    if (!mediaType) {
        service::common::fail(service::common::kNotAcceptableErrorCode, "This query requires text/event-stream", 406);
    }
    AccessLiveQuery query(context, view);
    if (*mediaType == "application/json") {
        auto body = co_await query.snapshot(context, true);
        const ruvia::http_header_view headers[]{ { "Cache-Control", "no-store" }, { "Vary", "Accept" }, { "X-Snapshot-Topic", topic::kAccess }, { "X-Snapshot-Coalesce-Ms", "0" } };
        context.respond(context.json_raw(std::move(body), { .headers_ = headers }));
        co_return;
    }
    const auto names = describe(view).topics;
    std::vector<std::string> topics(names.begin(), names.end());
    topics.emplace_back(topic::kAccess);
    middleware::LiveChannel channel{
        "snapshot",
        std::move(topics),
        [&query](middleware::RequestContext& request) {
            return query.snapshot(request.connection(), true);
        },
        [&query](middleware::RequestContext& request, const message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
            const bool reauthorize = changes.find(topic::kAccess) != nullptr;
            if (!reauthorize && !query.relevant(changes)) {
                co_return std::nullopt;
            }
            co_return co_await query.snapshot(request.connection(), reauthorize);
        }
    };
    middleware::SnapshotStream policy{
        std::chrono::minutes(5),
        [&query] {
            const auto expires = query.session_.expiresAtMs;
            if (expires <= 0) {
                return std::chrono::steady_clock::time_point::max();
            }
            const auto remaining = expires - message::utcNowMilliseconds();
            if (remaining <= 0) {
                common::fail(kUnauthorizedErrorCode, "AccessKey 已过期", 401);
            }
            return ruvia::deadline_after(std::chrono::milliseconds(remaining));
        }
    };
    co_await middleware::serveNumberedSnapshots(context, std::move(channel), std::move(policy));
}

} // namespace service::open_access
