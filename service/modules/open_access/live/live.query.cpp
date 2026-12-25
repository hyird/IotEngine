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
    // 等待只读目录切换后再读，不在配置事务刚提交时抢读旧版。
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

ruvia::task<service::common::Result<ruvia::json_value>> AccessLiveQuery::read(service::middleware::RequestContext& request) const {
    switch (view_) {
        case View::Devices: {
            auto payload = co_await ExternalQueryService::devices(request, session_);
            if (!payload) {
                co_return service::common::err(std::move(payload.error()));
            }
            co_return ruvia::json_value::parse(std::move(*payload)).value();
        }
        case View::Realtime:
            co_return co_await ExternalQueryService::realtime(request, session_, deviceId_);
        case View::History:
            co_return co_await ExternalHistoryService::history(request, session_, deviceId_);
        case View::Alerts: {
            auto payload = co_await ExternalQueryService::alerts(request, session_);
            if (!payload) {
                co_return service::common::err(std::move(payload.error()));
            }
            co_return ruvia::json_value::parse(std::move(*payload)).value();
        }
    }
    throw std::logic_error("invalid open access view");
}

ruvia::task<service::common::Result<service::common::DataResponse<ruvia::json_value>>> AccessLiveQuery::snapshot(service::middleware::RequestContext& request, bool reauthorize) {
    const auto spec = describe(view_);
    if (reauthorize) {
        auto session = co_await AccessAuthorizationService::authenticate(request, spec.scope);
        if (!session) {
            co_return service::common::err(std::move(session.error()));
        }
        session_ = std::move(*session);
    }
    if (session_.expiresAtMs > 0 && session_.expiresAtMs <= service::message::utcNowMilliseconds()) {
        co_return service::common::err(kUnauthorizedErrorCode, "AccessKey 已过期", 401);
    }
    if (!audited_ && spec.byDevice) {
        auto deviceParam = ExternalQueryService::parameter(request.connection().request(), "deviceId");
        if (!deviceParam) {
            co_return service::common::err(std::move(deviceParam.error()));
        }
        deviceId_ = service::utils::trim(*deviceParam);
        if (subscription_ && session_.allowsDevice(deviceId_)) {
            const std::string_view ids[]{ deviceId_ };
            subscription_->updateVisible(ids);
        }
    }
    auto data = co_await read(request);
    if (!data) {
        co_return service::common::err(std::move(data.error()));
    }
    if (!audited_) {
        co_await AccessLogService::audit(request, spec.action, session_, deviceId_, data->view());
        audited_ = true;
    }
    co_return service::common::dataResponse(std::move(*data));
}

// The coroutine frame owns one query and its authorization for the full request.
ruvia::task<void> AccessLiveQuery::serve(ruvia::stream_context& context, View view) {
    const auto mediaType = context.request().negotiate(ruvia::context_request::negotiable_field::media_type, { "application/json", "text/event-stream" });
    if (!mediaType) {
        context.respond(service::common::errorResponse(context, service::common::DomainError::of(service::common::kNotAcceptableErrorCode, "This query requires text/event-stream", 406)));
        co_return;
    }
    AccessLiveQuery query(view);
    if (*mediaType == "application/json") {
        service::middleware::RequestContext request(context, {});
        auto body = co_await query.snapshot(request, true);
        if (!body) {
            context.respond(service::common::errorResponse(context, body.error()));
            co_return;
        }
        const ruvia::http_header_view headers[]{ { "Cache-Control", "no-store" }, { "Vary", "Accept" }, { "X-Snapshot-Topic", topic::kAccess }, { "X-Snapshot-Coalesce-Ms", "0" } };
        context.respond(context.json(*body, { .headers_ = headers }));
        co_return;
    }
    if (view == View::Realtime) {
        const auto& telemetryPort = context.worker_state<common::TelemetryPort>();
        if (!telemetryPort) {
            context.respond(service::common::errorResponse(context, service::common::DomainError::of(service::common::kServiceUnavailableErrorCode, "Telemetry port is not registered", 503)));
            co_return;
        }
        query.subscription_ = telemetryPort.subscribe(context);
    }
    const auto names = describe(view).topics;
    std::vector<std::string> topics(names.begin(), names.end());
    topics.emplace_back(topic::kAccess);
    middleware::LiveChannel channel{
        "snapshot",
        std::move(topics),
        [&query](middleware::RequestContext& request) -> ruvia::task<service::common::Result<std::string>> {
            auto result = co_await query.snapshot(request, true);
            if (!result) {
                co_return service::common::err(std::move(result.error()));
            }
            co_return ruvia::to_json(*result);
        },
        [&query](middleware::RequestContext& request, const message::live::ChangeSet& changes) -> ruvia::task<service::common::Result<std::optional<std::string>>> {
            const bool reauthorize = changes.find(topic::kAccess) != nullptr;
            if (!reauthorize && !query.relevant(changes)) {
                co_return std::optional<std::string>{};
            }
            auto result = co_await query.snapshot(request, reauthorize);
            if (!result) {
                co_return service::common::err(std::move(result.error()));
            }
            co_return std::optional<std::string>(ruvia::to_json(*result));
        }
    };
    middleware::SnapshotStream policy{
        std::chrono::minutes(5),
        [&query]() -> service::common::Result<std::chrono::steady_clock::time_point> {
            const auto expires = query.session_.expiresAtMs;
            if (expires <= 0) {
                return std::chrono::steady_clock::time_point::max();
            }
            const auto remaining = expires - message::utcNowMilliseconds();
            if (remaining <= 0) {
                return service::common::err(kUnauthorizedErrorCode, "AccessKey 已过期", 401);
            }
            return ruvia::deadline_after(std::chrono::milliseconds(remaining));
        }
    };
    co_await middleware::serveNumberedSnapshots(context, std::move(channel), std::move(policy));
}

} // namespace service::open_access
