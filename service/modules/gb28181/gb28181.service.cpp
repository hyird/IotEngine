#include "service/modules/gb28181/gb28181.service.h"

#include <algorithm>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/borrowed_text.h>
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

service::common::Result<const common::Gb28181ControlPort*> controlPort(service::middleware::RequestContext& c) {
    const auto& port = c.worker_state<common::Gb28181ControlPort>();
    if (!port) {
        return service::common::err(service::common::kServiceUnavailableErrorCode, "GB28181 control port is not registered", 503);
    }
    return &port;
}

ruvia::task<service::common::Result<ControlResult>> callControl(service::middleware::RequestContext& c, ControlRequest request, std::string_view access) {
    const auto portResult = controlPort(c);
    if (!portResult) {
        co_return service::common::err(portResult.error());
    }
    const auto& port = **portResult;
    auto& context = common::connectionContext(c);
    if (!request.sessionId.empty()) {
        auto deviceId = port.sessionDevice(context, request.sessionId);
        if (!deviceId) {
            co_return service::common::err(std::move(deviceId.error()));
        }
        request.deviceId = std::move(*deviceId);
    } else if (!request.streamId.empty()) {
        auto deviceId = port.streamDevice(context, request.streamId);
        if (!deviceId) {
            co_return service::common::err(std::move(deviceId.error()));
        }
        request.deviceId = std::move(*deviceId);
    }
    if (auto allowed = co_await auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", request.deviceId, access); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    co_return co_await port.executeControl(context, std::move(request));
}

[[noreturn]] void throwUpstreamFailure(const ruvia::http_client_failure& failure) {
    throw ruvia::http_client_error(failure.code(), failure.message(), failure.status(), failure.connection_info(), failure.request_written(), failure.redirect_hops());
}

bool forwardedResponseHeader(std::string_view name) noexcept {
    constexpr std::string_view allowed[]{
        "content-type",
        "cache-control",
        "content-range",
        "accept-ranges",
        "etag",
        "last-modified",
        "access-control-allow-origin",
        "access-control-expose-headers",
        "location"
    };
    return std::ranges::any_of(allowed, [name](std::string_view candidate) {
        return ruvia::http_ascii_equals_ignore_case(name, candidate);
    });
}

std::size_t appendQuery(std::string& target, const ruvia::context_request& request) {
    const auto& fields = request.query_fields();
    if (fields.empty()) {
        return target.size();
    }
    target.push_back('?');
    const auto start = target.size();
    std::string storage;
    const auto append = [&](ruvia::borrowed_text component) {
        // Unchanged text borrows the field; escaped text borrows storage.
        target.append(ruvia::percent_encode_url_component(component, storage));
    };
    for (const auto& field : fields) {
        if (target.size() != start) {
            target.push_back('&');
        }
        append(field.name());
        target.push_back('=');
        append(field.value());
    }
    return start;
}

} // namespace

ruvia::task<service::common::Result<GbHealthDto>> Gb28181Service::health(service::middleware::RequestContext& c) {
    const auto port = controlPort(c);
    if (!port) {
        co_return service::common::err(port.error());
    }
    co_return co_await (*port)->health(service::common::connectionContext(c));
}

ruvia::task<service::common::Result<GbDeviceListDto>> Gb28181Service::devices(service::middleware::RequestContext& c) {
    const auto actorResult = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actorResult) {
        co_return service::common::err(actorResult.error());
    }
    const auto& actor = *actorResult;
    const auto port = controlPort(c);
    if (!port) {
        co_return service::common::err(port.error());
    }
    auto devicesResult = co_await (*port)->devices(service::common::connectionContext(c));
    if (!devicesResult) {
        co_return service::common::err(std::move(devicesResult.error()));
    }
    auto& result = *devicesResult;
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

ruvia::task<service::common::Result<void>> Gb28181Service::queryCatalog(service::middleware::RequestContext& c, std::string_view deviceId) {
    ControlRequest request{ .operation = Operation::Catalog, .deviceId = std::string(deviceId) };
    if (auto outcome = co_await callControl(c, std::move(request), "read"); !outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> Gb28181Service::renameDevice(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view name) {
    ControlRequest request{ .operation = Operation::RenameDevice, .deviceId = std::string(deviceId), .name = std::string(name) };
    if (auto outcome = co_await callControl(c, std::move(request), "write"); !outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> Gb28181Service::renameChannel(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, std::string_view name) {
    ControlRequest request{ .operation = Operation::RenameChannel, .deviceId = std::string(deviceId), .channelId = std::string(channelId), .name = std::string(name) };
    if (auto outcome = co_await callControl(c, std::move(request), "write"); !outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> Gb28181Service::ptz(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, std::string_view action, std::uint8_t speed) {
    ControlRequest request{ .operation = Operation::Ptz, .deviceId = std::string(deviceId), .channelId = std::string(channelId), .action = std::string(action), .speed = speed };
    if (auto outcome = co_await callControl(c, std::move(request), "control"); !outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> Gb28181Service::ptzPosition(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, double pan, double tilt, double zoom) {
    ControlRequest request{ .operation = Operation::PtzPosition, .deviceId = std::string(deviceId), .channelId = std::string(channelId), .pan = pan, .tilt = tilt, .zoom = zoom };
    if (auto outcome = co_await callControl(c, std::move(request), "control"); !outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<GbPreviewStartDto>> Gb28181Service::startPreview(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId) {
    ControlRequest request{ .operation = Operation::PreviewStart, .deviceId = std::string(deviceId), .channelId = std::string(channelId) };
    auto outcome = co_await callControl(c, std::move(request), "read");
    if (!outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return std::get<GbPreviewStartDto>(std::move(*outcome));
}

ruvia::task<service::common::Result<GbPreviewStopDto>> Gb28181Service::stopPreview(service::middleware::RequestContext& c, std::string_view sessionId) {
    ControlRequest request{ .operation = Operation::PreviewStop, .sessionId = std::string(sessionId) };
    auto outcome = co_await callControl(c, std::move(request), "read");
    if (!outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return std::get<GbPreviewStopDto>(std::move(*outcome));
}

ruvia::task<service::common::Result<void>> Gb28181Service::renewPreview(service::middleware::RequestContext& c, std::string_view sessionId) {
    ControlRequest request{ .operation = Operation::PreviewHeartbeat, .sessionId = std::string(sessionId) };
    if (auto outcome = co_await callControl(c, std::move(request), "read"); !outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<bool>> Gb28181Service::recording(service::middleware::RequestContext& c, std::string_view streamId) {
    ControlRequest request{ .operation = Operation::Recording, .streamId = std::string(streamId) };
    auto outcome = co_await callControl(c, std::move(request), "read");
    if (!outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return std::get<bool>(*outcome);
}

ruvia::task<service::common::Result<void>> Gb28181Service::startRecording(service::middleware::RequestContext& c, std::string_view streamId) {
    ControlRequest request{ .operation = Operation::RecordingStart, .streamId = std::string(streamId) };
    if (auto outcome = co_await callControl(c, std::move(request), "control"); !outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> Gb28181Service::stopRecording(service::middleware::RequestContext& c, std::string_view streamId) {
    ControlRequest request{ .operation = Operation::RecordingStop, .streamId = std::string(streamId) };
    if (auto outcome = co_await callControl(c, std::move(request), "control"); !outcome) {
        co_return service::common::err(std::move(outcome.error()));
    }
    co_return service::common::Result<void>{};
}

service::common::Result<bool> MediaProxyService::mediaStarted(const service::common::Gb28181ControlPort& control, ruvia::stream_context& c) {
    if (!control) {
        return service::common::err(service::common::kServiceUnavailableErrorCode, "GB28181 control port is not registered", 503);
    }
    return control.mediaStarted(c);
}

ruvia::task<service::common::Result<void>> MediaProxyService::forward(ruvia::stream_context& context) {
    const auto request = context.request();
    const auto path = request.path();
    if (!path.starts_with("/media")) {
        co_return service::common::err(kInvalidRequestErrorCode, "媒体代理路径无效", 400);
    }
    const auto upstreamPath = path.substr(6);
    if (!allowedTarget(request.method(), upstreamPath)) {
        co_return service::common::err(kNotFoundErrorCode, "媒体资源不存在", 404);
    }

    const bool playlist = upstreamPath.ends_with(".m3u8");
    std::string target(upstreamPath);
    const auto queryStart = appendQuery(target, request);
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
        co_return service::common::err(kBadGatewayErrorCode, "媒体服务返回了无效状态", 502);
    }
    // Upstream failures before the head commits still become error responses.
    std::optional<std::string> rewritten;
    if (upstream.ok() && playlist) {
        auto playlistResult = co_await upstream.bytes(2U * 1024U * 1024U);
        if (!playlistResult) {
            throwUpstreamFailure(playlistResult.error());
        }
        rewritten = rewriteHlsPlaylist(playlistResult->text(), std::string_view(target).substr(queryStart));
    }
    std::vector<ruvia::http_header_view> headers;
    for (const auto& header : upstream.headers()) {
        if (forwardedResponseHeader(header.name())) {
            headers.push_back(header);
        }
    }
    auto head = context.stream({ .status_ = upstream.status(), .headers_ = headers });
    auto committed = co_await std::move(head).commit();
    if (!committed) {
        co_return service::common::Result<void>{};
    }
    auto& writer = *committed;
    if (rewritten) {
        co_await writer.write(std::move(*rewritten));
    } else {
        auto pipeResult = co_await upstream.body().pipe_to(writer);
        if (!pipeResult) {
            throwUpstreamFailure(pipeResult.error());
        }
    }
    if (!writer.aborted()) {
        co_await std::move(writer).finish();
    }
    co_return service::common::Result<void>{};
}

} // namespace service::gb28181
