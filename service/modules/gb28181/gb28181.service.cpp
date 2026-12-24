#include "service/modules/gb28181/gb28181.service.h"

#include <algorithm>
#include <cctype>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/http_client.h>
#include <ruvia/streaming.h>
#include <ruvia/url_encoding.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/common/gb28181/gb28181.port.h"
#include "service/common/http/http.h"
#include "service/modules/gb28181/gb28181.error.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::gb28181 {

namespace {

using message::gb28181::ControlRequest;
using message::gb28181::ControlResult;
using message::gb28181::Operation;

ruvia::task<ControlResult> callControl(service::middleware::RequestContext& c, ControlRequest request, std::string_view access) {
    const auto& port = common::requirePort<common::Gb28181ControlPort>(c, "GB28181 control port is not registered");
    auto& context = common::connectionContext(c);
    if (!request.sessionId.empty()) {
        request.deviceId = port.sessionDevice(context, request.sessionId);
    } else if (!request.streamId.empty()) {
        request.deviceId = port.streamDevice(context, request.streamId);
    }
    co_await auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", request.deviceId, access);
    co_return co_await port.executeControl(context, std::move(request));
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
        const auto allowed = co_await service::auth::ResourceAcl::accessibleIds(db(c), actor, "gb_device", "read");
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
    ControlRequest request{ .operation = Operation::Catalog, .deviceId = std::string(deviceId) };
    (void)co_await callControl(c, std::move(request), "read");
}

ruvia::task<void> Gb28181Service::renameDevice(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view name) {
    ControlRequest request{ .operation = Operation::RenameDevice, .deviceId = std::string(deviceId), .name = std::string(name) };
    (void)co_await callControl(c, std::move(request), "write");
}

ruvia::task<void> Gb28181Service::renameChannel(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, std::string_view name) {
    ControlRequest request{ .operation = Operation::RenameChannel, .deviceId = std::string(deviceId), .channelId = std::string(channelId), .name = std::string(name) };
    (void)co_await callControl(c, std::move(request), "write");
}

ruvia::task<void> Gb28181Service::ptz(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, std::string_view action, std::uint8_t speed) {
    ControlRequest request{ .operation = Operation::Ptz, .deviceId = std::string(deviceId), .channelId = std::string(channelId), .action = std::string(action), .speed = speed };
    (void)co_await callControl(c, std::move(request), "control");
}

ruvia::task<void> Gb28181Service::ptzPosition(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, double pan, double tilt, double zoom) {
    ControlRequest request{ .operation = Operation::PtzPosition, .deviceId = std::string(deviceId), .channelId = std::string(channelId), .pan = pan, .tilt = tilt, .zoom = zoom };
    (void)co_await callControl(c, std::move(request), "control");
}

ruvia::task<GbPreviewStartDto> Gb28181Service::startPreview(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId) {
    ControlRequest request{ .operation = Operation::PreviewStart, .deviceId = std::string(deviceId), .channelId = std::string(channelId) };
    co_return std::get<GbPreviewStartDto>(co_await callControl(c, std::move(request), "read"));
}

ruvia::task<GbPreviewStopDto> Gb28181Service::stopPreview(service::middleware::RequestContext& c, std::string_view sessionId) {
    ControlRequest request{ .operation = Operation::PreviewStop, .sessionId = std::string(sessionId) };
    co_return std::get<GbPreviewStopDto>(co_await callControl(c, std::move(request), "read"));
}

ruvia::task<void> Gb28181Service::renewPreview(service::middleware::RequestContext& c, std::string_view sessionId) {
    ControlRequest request{ .operation = Operation::PreviewHeartbeat, .sessionId = std::string(sessionId) };
    (void)co_await callControl(c, std::move(request), "read");
}

ruvia::task<bool> Gb28181Service::recording(service::middleware::RequestContext& c, std::string_view streamId) {
    ControlRequest request{ .operation = Operation::Recording, .streamId = std::string(streamId) };
    co_return std::get<bool>(co_await callControl(c, std::move(request), "read"));
}

ruvia::task<void> Gb28181Service::startRecording(service::middleware::RequestContext& c, std::string_view streamId) {
    ControlRequest request{ .operation = Operation::RecordingStart, .streamId = std::string(streamId) };
    (void)co_await callControl(c, std::move(request), "control");
}

ruvia::task<void> Gb28181Service::stopRecording(service::middleware::RequestContext& c, std::string_view streamId) {
    ControlRequest request{ .operation = Operation::RecordingStop, .streamId = std::string(streamId) };
    (void)co_await callControl(c, std::move(request), "control");
}

bool MediaProxyService::mediaStarted(ruvia::context& c) {
    return common::requirePort<common::Gb28181ControlPort>(c, "GB28181 control port is not registered").mediaStarted(c);
}

ruvia::task<void> MediaProxyService::forward(ruvia::context& context) {
    const auto request = context.request();
    const auto path = request.path();
    if (!path.starts_with("/media")) {
        service::common::fail(kInvalidRequestErrorCode, "媒体代理路径无效", 400);
    }
    const auto upstreamPath = path.substr(6);
    if (!allowedTarget(request.method(), upstreamPath)) {
        service::common::fail(kNotFoundErrorCode, "媒体资源不存在", 404);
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
    // the accepting Worker. Ruvia supplies cancellation and backpressure.
    auto upstreamResult = co_await std::move(upstreamRequest).send();
    if (!upstreamResult) {
        throwUpstreamFailure(upstreamResult.error());
    }
    auto upstream = std::move(*upstreamResult);
    if (upstream.status().value() < 200 || upstream.status().value() > 599) {
        service::common::fail(kBadGatewayErrorCode, "媒体服务返回了无效状态", 502);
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
