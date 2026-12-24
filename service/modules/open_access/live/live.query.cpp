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
    // 开放点位取自已发布的目录，等待 active 切换后再读，不在配置事务刚提交时抢读旧版。
    static constexpr std::array realtime{ topic::kDeviceRealtime, topic::kDeviceState, topic::kRuntimeConfig };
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

ruvia::task<ruvia::json_value> AccessLiveQuery::read(ruvia::context& context) const {
    switch (view_) {
        case View::Devices:
            co_return ruvia::json_value::parse(co_await ExternalQueryService::devices(context, session_)).value();
        case View::Realtime:
            co_return co_await ExternalQueryService::realtime(context, session_, deviceId_);
        case View::History:
            co_return co_await ExternalHistoryService::history(context, session_, deviceId_);
        case View::Alerts:
            co_return ruvia::json_value::parse(co_await ExternalQueryService::alerts(context, session_)).value();
    }
    throw std::logic_error("invalid open access view");
}

ruvia::task<service::common::DataResponse<ruvia::json_value>> AccessLiveQuery::snapshot(ruvia::context& context, bool reauthorize) {
    const auto spec = describe(view_);
    if (reauthorize) {
        session_ = co_await AccessAuthorizationService::authenticate(context, spec.scope);
    }
    if (session_.expiresAtMs > 0 && session_.expiresAtMs <= service::message::utcNowMilliseconds()) {
        service::common::fail(kUnauthorizedErrorCode, "AccessKey 已过期", 401);
    }
    if (!audited_ && spec.byDevice) {
        deviceId_ = service::utils::trim(ExternalQueryService::parameter(context.request(), "deviceId"));
        if (subscription_ && session_.allowsDevice(deviceId_)) {
            const std::string_view ids[]{ deviceId_ };
            subscription_->updateVisible(ids);
        }
    }
    auto data = co_await read(context);
    if (!audited_) {
        co_await AccessLogService::audit(context, spec.action, session_, deviceId_, data.view());
        audited_ = true;
    }
    co_return service::common::dataResponse(std::move(data));
}

// The coroutine frame owns one query and its authorization for the full request.
ruvia::task<void> AccessLiveQuery::serve(ruvia::context& context, View view) {
    const auto mediaType = context.request().negotiate(ruvia::context_request::negotiable_field::media_type, { "application/json", "text/event-stream" });
    if (!mediaType) {
        service::common::fail(service::common::kNotAcceptableErrorCode, "This query requires text/event-stream", 406);
    }
    AccessLiveQuery query(view);
    if (*mediaType == "application/json") {
        auto body = co_await query.snapshot(context, true);
        const ruvia::http_header_view headers[]{ { "Cache-Control", "no-store" }, { "Vary", "Accept" }, { "X-Snapshot-Topic", topic::kAccess }, { "X-Snapshot-Coalesce-Ms", "0" } };
        context.respond(context.json(body, { .headers_ = headers }));
        co_return;
    }
    if (view == View::Realtime) {
        query.subscription_ = common::requirePort<common::TelemetryPort>(context, "Telemetry port is not registered").subscribe(context);
    }
    const auto names = describe(view).topics;
    std::vector<std::string> topics(names.begin(), names.end());
    topics.emplace_back(topic::kAccess);
    middleware::LiveChannel channel{
        "snapshot",
        std::move(topics),
        [&query](middleware::RequestContext& request) -> ruvia::task<std::string> {
            co_return ruvia::to_json(co_await query.snapshot(request.connection(), true));
        },
        [&query](middleware::RequestContext& request, const message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
            const bool reauthorize = changes.find(topic::kAccess) != nullptr;
            if (!reauthorize && !query.relevant(changes)) {
                co_return std::nullopt;
            }
            co_return ruvia::to_json(co_await query.snapshot(request.connection(), reauthorize));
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
