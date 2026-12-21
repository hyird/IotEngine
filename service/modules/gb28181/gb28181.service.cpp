#include "service/modules/gb28181/gb28181.service.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/db_repository.h>
#include <ruvia/http_client.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/streaming.h>
#include <ruvia/url_encoding.h>

#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_envelope.h"
#include "service/common/message_gb28181.h"
#include "service/modules/gb28181/gb28181.entity.h"
#include "service/modules/gb28181/gb28181.error.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::gb28181 {

namespace {

template <typename Response>
Response parseResponse(std::string_view body) {
    auto parsed = ruvia::parse_json<Response>(body);
    if (!parsed.has_value() || !parsed.value().template get<"data">()) {
        service::common::fail(23004, "GB28181 RPC 响应无效", 502);
    }
    return std::move(parsed).value();
}

ruvia::task<void> requireSessionAccess(service::middleware::RequestContext& c, std::string_view sessionId) {
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (actor.superadmin) {
        co_return;
    }
    const auto deviceId = co_await redis(c).get(service::message::gb28181::sessionDeviceKey(sessionId));
    if (deviceId && !deviceId->empty()) {
        co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", *deviceId, "read");
        co_return;
    }
    if (co_await redis(c).get(service::message::gb28181::sessionOwnerKey(sessionId))) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
}

ruvia::task<void> requireStreamAccess(service::middleware::RequestContext& c, std::string_view streamId, std::string_view action) {
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (actor.superadmin) {
        co_return;
    }
    const auto deviceId = co_await redis(c).get(service::message::gb28181::streamDeviceKey(streamId));
    if (deviceId && !deviceId->empty()) {
        co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", *deviceId, action);
        co_return;
    }
    const auto data = co_await service::common::requirePort<service::common::Gb28181ControlPort>(c, "GB28181 control port is not registered")
                          .streamResolve(service::common::connectionContext(c), streamId);
    if (const auto& resolvedDevice = data.get<"deviceId">(); resolvedDevice && !resolvedDevice->empty()) {
        co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", resolvedDevice->view(), action);
        co_return;
    }
    if (data.get<"sent">() && static_cast<bool>(*data.get<"sent">())) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
}

ruvia::task<std::string> callControl(service::middleware::RequestContext& c, std::string_view operation, const service::message::gb28181::ControlRequest& payload) {
    return service::common::requirePort<service::common::Gb28181ControlPort>(c, "GB28181 control port is not registered")
        .executeControl(service::common::connectionContext(c), operation, payload);
}

ruvia::task<void> callVoid(service::middleware::RequestContext& c, std::string_view operation, const service::message::gb28181::ControlRequest& payload) {
    (void)co_await callControl(c, operation, payload);
}

[[noreturn]] void throwUpstreamFailure(const ruvia::http_client_failure& failure) {
    throw ruvia::http_client_error(failure.code(), failure.message(), failure.status(), failure.connection_info(), failure.request_written(), failure.redirect_hops());
}

std::string lower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char ch) {
        return static_cast<char>(std::tolower(ch));
    });
    return value;
}

bool forwardedResponseHeader(std::string_view name) noexcept {
    return name == "content-type" || name == "cache-control" ||
        name == "content-range" || name == "accept-ranges" || name == "etag" ||
        name == "last-modified" || name == "access-control-allow-origin" ||
        name == "access-control-expose-headers" || name == "location";
}

std::string queryString(const ruvia::context_request& request) {
    std::string result;
    std::string storage;
    for (const auto& field : request.query_fields()) {
        if (!result.empty()) {
            result.push_back('&');
        }
        result.append(ruvia::percent_encode_url_component(field.name(), storage));
        result.push_back('=');
        result.append(ruvia::percent_encode_url_component(field.value(), storage));
    }
    return result;
}

} // namespace

ruvia::task<GbHealthDto> Gb28181Service::health(service::middleware::RequestContext& c) {
    return service::common::requirePort<service::common::Gb28181ControlPort>(c, "GB28181 control port is not registered")
        .health(service::common::connectionContext(c));
}

ruvia::task<GbDeviceListDto> Gb28181Service::devices(service::middleware::RequestContext& c) {
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    auto result = co_await service::common::requirePort<service::common::Gb28181ControlPort>(c, "GB28181 control port is not registered")
                      .devices(service::common::connectionContext(c));
    if (!result.get<"items">()) {
        result.set<"items">(ruvia::model_boxed_array<GbDeviceDto>{});
    }
    if (!actor.superadmin) {
        const std::array<ruvia::borrowed_text, 1> allowedColumns{ { "resource_id" } };
        auto allowedBuilder = db(c).repository<service::auth::entities::ResourceGrantEntity>().query_builder("allowed");
        allowedBuilder.select({ { "id", ruvia::db_expr::table_column("allowed", "resource_id") } })
            .with("allowed", service::auth::ResourceAcl::accessibleIdsQuery(actor, "gb_device", "read"), { .columns_ = allowedColumns })
            .from_cte("allowed")
            .where(ruvia::db_expr::table_column("allowed", "resource_id").is_not_null());
        auto allowedRows = co_await allowedBuilder.get_scalars<std::string>();
        std::unordered_set<std::string> allowed;
        allowed.reserve(allowedRows.size());
        for (auto& value : allowedRows) {
            if (!value.empty()) {
                allowed.emplace(std::move(value));
            }
        }
        ruvia::model_boxed_array<GbDeviceDto> filtered{};
        for (auto& item : *result.get<"items">()) {
            const auto itemId = item.get<"id">() ? item.get<"id">()->view() : std::string_view{};
            if (!itemId.empty() && allowed.contains(std::string(itemId))) {
                filtered.push_back(std::move(item));
            }
        }
        result.set<"items">(std::move(filtered));
    }
    co_return std::move(result);
}

ruvia::task<void> Gb28181Service::queryCatalog(service::middleware::RequestContext& c, std::string_view deviceId) {
    co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "read");
    service::message::gb28181::ControlRequest payload;
    payload.set<"deviceId">(deviceId);
    co_await callVoid(c, "catalog", payload);
}

ruvia::task<void> Gb28181Service::renameDevice(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view name) {
    co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "write");
    service::message::gb28181::ControlRequest payload;
    payload.set<"deviceId">(deviceId);
    payload.set<"name">(name);
    co_await callVoid(c, "rename_device", payload);
}

ruvia::task<void> Gb28181Service::renameChannel(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, std::string_view name) {
    co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "write");
    service::message::gb28181::ControlRequest payload;
    payload.set<"deviceId">(deviceId);
    payload.set<"channelId">(channelId);
    payload.set<"name">(name);
    co_await callVoid(c, "rename_channel", payload);
}

ruvia::task<void> Gb28181Service::ptz(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, std::string_view action, std::uint8_t speed) {
    co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "control");
    service::message::gb28181::ControlRequest payload;
    payload.set<"deviceId">(deviceId);
    payload.set<"channelId">(channelId);
    payload.set<"action">(action);
    payload.set<"speed">(speed);
    co_await callVoid(c, "ptz", payload);
}

ruvia::task<void> Gb28181Service::ptzPosition(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, double pan, double tilt, double zoom) {
    co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "control");
    service::message::gb28181::ControlRequest payload;
    payload.set<"deviceId">(deviceId);
    payload.set<"channelId">(channelId);
    payload.set<"pan">(pan);
    payload.set<"tilt">(tilt);
    payload.set<"zoom">(zoom);
    co_await callVoid(c, "ptz.position", payload);
}

ruvia::task<GbPreviewStartDto> Gb28181Service::startPreview(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId) {
    co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "read");
    service::message::gb28181::ControlRequest payload;
    payload.set<"deviceId">(deviceId);
    payload.set<"channelId">(channelId);
    const auto raw = co_await callControl(c, "preview.start", payload);
    auto response = parseResponse<service::message::gb28181::PreviewStartResponse>(raw);
    co_return *std::move(response).take<"data">();
}

ruvia::task<GbPreviewStopDto> Gb28181Service::stopPreview(service::middleware::RequestContext& c, std::string_view sessionId) {
    co_await requireSessionAccess(c, sessionId);
    service::message::gb28181::ControlRequest payload;
    payload.set<"sessionId">(sessionId);
    const auto raw = co_await callControl(c, "preview.stop", payload);
    auto response = parseResponse<service::message::gb28181::PreviewStopResponse>(raw);
    co_return *std::move(response).take<"data">();
}

ruvia::task<void> Gb28181Service::renewPreview(service::middleware::RequestContext& c, std::string_view sessionId) {
    co_await requireSessionAccess(c, sessionId);
    service::message::gb28181::ControlRequest payload;
    payload.set<"sessionId">(sessionId);
    co_await callVoid(c, "preview.heartbeat", payload);
}

ruvia::task<bool> Gb28181Service::recording(service::middleware::RequestContext& c, std::string_view streamId) {
    co_await requireStreamAccess(c, streamId, "read");
    service::message::gb28181::ControlRequest payload;
    payload.set<"streamId">(streamId);
    const auto raw = co_await callControl(c, "recording", payload);
    auto response = parseResponse<service::message::gb28181::ActionResponse>(raw);
    const auto& value = response.get<"data">()->get<"recording">();
    co_return value&& static_cast<bool>(*value);
}

ruvia::task<void> Gb28181Service::startRecording(service::middleware::RequestContext& c, std::string_view streamId) {
    co_await requireStreamAccess(c, streamId, "control");
    service::message::gb28181::ControlRequest payload;
    payload.set<"streamId">(streamId);
    co_await callVoid(c, "recording.start", payload);
}

ruvia::task<void> Gb28181Service::stopRecording(service::middleware::RequestContext& c, std::string_view streamId) {
    co_await requireStreamAccess(c, streamId, "control");
    service::message::gb28181::ControlRequest payload;
    payload.set<"streamId">(streamId);
    co_await callVoid(c, "recording.stop", payload);
}

ruvia::task<bool> MediaProxyService::mediaStarted(ruvia::context& c) {
    const auto started = co_await ruvia::redis(c).hget(MediaStateRecord::kKey, MediaStateRecord::kStartedField);
    co_return started&& MediaStateRecord::started(std::string_view(*started));
}

ruvia::task<void> MediaProxyService::forward(ruvia::context& context) {
    const auto request = context.request();
    const auto path = request.path();
    if (!path.starts_with("/media")) {
        service::common::fail(23001, "媒体代理路径无效", 400);
    }
    const auto upstreamPath = path.substr(6);
    if (!allowedTarget(request.method(), upstreamPath)) {
        service::common::fail(23002, "媒体资源不存在", 404);
    }

    const auto query = queryString(request);
    std::string target(upstreamPath);
    if (!query.empty()) {
        target.push_back('?');
        target.append(query);
    }
    auto upstreamRequest = context.http_client("gb-media").request(request.method(), target);
    upstreamRequest.redirects(0);
    for (const auto name : { "Content-Type", "Accept", "Range" }) {
        if (const auto value = request.header(name)) {
            upstreamRequest.set_header(name, *value);
        }
    }
    if (request.method() == "POST") {
        upstreamRequest.body(co_await context.read_body());
    }
    // The registered client, upstream socket, and response body all belong to
    // the accepting Service Worker. Ruvia supplies cancellation and backpressure.
    auto upstreamResult = co_await std::move(upstreamRequest).send();
    if (!upstreamResult) {
        throwUpstreamFailure(upstreamResult.error());
    }
    auto upstream = std::move(*upstreamResult);
    if (upstream.status().value() < 200 || upstream.status().value() > 599) {
        service::common::fail(23004, "媒体服务返回了无效状态", 502);
    }
    std::vector<ruvia::http_header_view> headers;
    for (const auto& header : upstream.headers()) {
        if (forwardedResponseHeader(lower(std::string(header.name())))) {
            headers.emplace_back(header.name(), header.value());
        }
    }

    // Upstream failures before the head commits still become error responses.
    auto& writer = context.stream({ .status_ = upstream.status(), .headers_ = headers });
    if (upstream.ok() && upstreamPath.ends_with(".m3u8")) {
        auto playlistResult = co_await upstream.bytes(2U * 1024U * 1024U);
        if (!playlistResult) {
            throwUpstreamFailure(playlistResult.error());
        }
        const auto& playlist = *playlistResult;
        auto rewritten = rewriteHlsPlaylist(playlist.text(), query);
        if (co_await writer.commit() == ruvia::stream_commit_result::completed) {
            co_return;
        }
        co_await writer.write(std::move(rewritten));
    } else {
        if (co_await writer.commit() == ruvia::stream_commit_result::completed) {
            co_return;
        }
        auto pipeResult = co_await upstream.body().pipe_to(writer);
        if (!pipeResult) {
            throwUpstreamFailure(pipeResult.error());
        }
    }
    if (!writer.aborted()) {
        co_await writer.finish();
    }
}

} // namespace service::gb28181
