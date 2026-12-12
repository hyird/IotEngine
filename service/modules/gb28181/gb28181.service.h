#pragma once

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/context.h>
#include <ruvia/http_client.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/streaming.h>

#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_envelope.h"
#include "service/common/message_gb28181.h"
#include "service/common/message_rpc.h"
#include "service/modules/gb28181/gb28181.entity.h"
#include "service/modules/gb28181/gb28181.error.h"
#include "service/modules/gb28181/gb28181.types.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::gb28181 {

namespace detail {

template <typename Response>
Response parseResponse(std::string_view body) {
    auto parsed = ruvia::parse_json<Response>(body);
    if (!parsed.has_value() || !parsed.value().template get<"data">()) {
        service::common::fail(23004, "GB28181 RPC 响应无效", 502);
    }
    return std::move(parsed).value();
}

} // namespace detail

class Gb28181Service final {
  public:
    template <typename Context>
    [[nodiscard]] ruvia::task<GbHealthDto> health(Context& c) const {
        const auto raw = co_await call(c, "health", "{}");
        auto response = detail::parseResponse<service::message::gb28181::HealthResponse>(raw);
        co_return *std::move(response).template take<"data">();
    }

    template <typename Context>
    [[nodiscard]] ruvia::task<GbDeviceListDto> devices(Context& c) const {
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        const auto raw = co_await call(c, "devices", "{}");
        auto response = detail::parseResponse<service::message::gb28181::DeviceListResponse>(raw);
        auto result = *std::move(response).template take<"data">();
        if (!result.template get<"items">()) {
            result.template set<"items">(ruvia::boxed_array<GbDeviceDto>{});
        }
        if (!actor.superadmin) {
            const std::array<ruvia::borrowed_text, 1> allowedColumns{ { "resource_id" } };
            auto allowedBuilder = db(c).template repository<service::auth::entities::ResourceGrantEntity>().query_builder("allowed");
            allowedBuilder.select({ { "id", ruvia::db_expr::table_column("allowed", "resource_id") } })
                .with("allowed", service::auth::ResourceAcl::accessibleIdsQuery(actor, "gb_device", "read"), { .columns_ = allowedColumns })
                .from_cte("allowed")
                .where(ruvia::db_expr::table_column("allowed", "resource_id").is_not_null());
            auto allowedRows = co_await allowedBuilder.template get_scalars<std::string>();
            std::unordered_set<std::string> allowed;
            allowed.reserve(allowedRows.size());
            for (auto& value : allowedRows) {
                if (!value.empty()) {
                    allowed.emplace(std::move(value));
                }
            }
            ruvia::boxed_array<GbDeviceDto> filtered{};
            for (auto& item : *result.template get<"items">()) {
                const auto itemId = item.template get<"id">() ? item.template get<"id">()->view() : std::string_view{};
                if (!itemId.empty() && allowed.contains(std::string(itemId))) {
                    filtered.push_back(std::move(item));
                }
            }
            result.template set<"items">(std::move(filtered));
        }
        co_return std::move(result);
    }

    template <typename Context>
    ruvia::task<void> queryCatalog(Context& c, std::string_view deviceId) const {
        co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "read");
        service::message::gb28181::ControlRequest payload;
        payload.template set<"deviceId">(deviceId);
        co_await callVoid(c, "catalog", service::message::rpc::encode(payload));
    }

    template <typename Context>
    ruvia::task<void> renameDevice(Context& c, std::string_view deviceId, std::string_view name) const {
        co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "write");
        service::message::gb28181::ControlRequest payload;
        payload.template set<"deviceId">(deviceId);
        payload.template set<"name">(name);
        co_await callVoid(c, "rename_device", service::message::rpc::encode(payload));
    }

    template <typename Context>
    ruvia::task<void> renameChannel(Context& c, std::string_view deviceId, std::string_view channelId, std::string_view name) const {
        co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "write");
        service::message::gb28181::ControlRequest payload;
        payload.template set<"deviceId">(deviceId);
        payload.template set<"channelId">(channelId);
        payload.template set<"name">(name);
        co_await callVoid(c, "rename_channel", service::message::rpc::encode(payload));
    }

    template <typename Context>
    ruvia::task<void> ptz(Context& c, std::string_view deviceId, std::string_view channelId, std::string_view action, std::uint8_t speed) const {
        co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "control");
        service::message::gb28181::ControlRequest payload;
        payload.template set<"deviceId">(deviceId);
        payload.template set<"channelId">(channelId);
        payload.template set<"action">(action);
        payload.template set<"speed">(speed);
        co_await callVoid(c, "ptz", service::message::rpc::encode(payload));
    }

    template <typename Context>
    ruvia::task<void> ptzPosition(Context& c, std::string_view deviceId, std::string_view channelId, double pan, double tilt, double zoom) const {
        co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "control");
        service::message::gb28181::ControlRequest payload;
        payload.template set<"deviceId">(deviceId);
        payload.template set<"channelId">(channelId);
        payload.template set<"pan">(pan);
        payload.template set<"tilt">(tilt);
        payload.template set<"zoom">(zoom);
        co_await callVoid(c, "ptz.position", service::message::rpc::encode(payload));
    }

    template <typename Context>
    ruvia::task<GbPreviewStartDto> startPreview(Context& c, std::string_view deviceId, std::string_view channelId) const {
        co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", deviceId, "read");
        service::message::gb28181::ControlRequest payload;
        payload.template set<"deviceId">(deviceId);
        payload.template set<"channelId">(channelId);
        const auto raw = co_await call(c, "preview.start", service::message::rpc::encode(payload));
        auto response = detail::parseResponse<service::message::gb28181::PreviewStartResponse>(raw);
        co_return *std::move(response).template take<"data">();
    }

    template <typename Context>
    ruvia::task<GbPreviewStopDto> stopPreview(Context& c, std::string_view sessionId) const {
        co_await requireSessionAccess(c, sessionId);
        service::message::gb28181::ControlRequest payload;
        payload.template set<"sessionId">(sessionId);
        const auto raw = co_await call(c, "preview.stop", service::message::rpc::encode(payload));
        auto response = detail::parseResponse<service::message::gb28181::PreviewStopResponse>(raw);
        co_return *std::move(response).template take<"data">();
    }

    template <typename Context>
    ruvia::task<void> renewPreview(Context& c, std::string_view sessionId) const {
        co_await requireSessionAccess(c, sessionId);
        service::message::gb28181::ControlRequest payload;
        payload.template set<"sessionId">(sessionId);
        co_await callVoid(c, "preview.heartbeat", service::message::rpc::encode(payload));
    }

    template <typename Context>
    ruvia::task<bool> recording(Context& c, std::string_view streamId) const {
        co_await requireStreamAccess(c, streamId, "read");
        service::message::gb28181::ControlRequest payload;
        payload.template set<"streamId">(streamId);
        const auto raw = co_await call(c, "recording", service::message::rpc::encode(payload));
        auto response = detail::parseResponse<service::message::gb28181::ActionResponse>(raw);
        const auto& value = response.template get<"data">()->template get<"recording">();
        co_return value&& static_cast<bool>(*value);
    }

    template <typename Context>
    ruvia::task<void> startRecording(Context& c, std::string_view streamId) const {
        co_await requireStreamAccess(c, streamId, "control");
        service::message::gb28181::ControlRequest payload;
        payload.template set<"streamId">(streamId);
        co_await callVoid(c, "recording.start", service::message::rpc::encode(payload));
    }

    template <typename Context>
    ruvia::task<void> stopRecording(Context& c, std::string_view streamId) const {
        co_await requireStreamAccess(c, streamId, "control");
        service::message::gb28181::ControlRequest payload;
        payload.template set<"streamId">(streamId);
        co_await callVoid(c, "recording.stop", service::message::rpc::encode(payload));
    }

  private:
    template <typename Context>
    static ruvia::task<void> requireSessionAccess(Context& c, std::string_view sessionId) {
        using ruvia::redis;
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

    template <typename Context>
    static ruvia::task<void> requireStreamAccess(Context& c, std::string_view streamId, std::string_view action) {
        using ruvia::redis;
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (actor.superadmin) {
            co_return;
        }
        const auto deviceId = co_await redis(c).get(service::message::gb28181::streamDeviceKey(streamId));
        if (deviceId && !deviceId->empty()) {
            co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", *deviceId, action);
            co_return;
        }
        service::message::gb28181::ControlRequest payload;
        payload.template set<"streamId">(streamId);
        const auto raw = co_await call(c, "stream.resolve", service::message::rpc::encode(payload));
        const auto response = detail::parseResponse<service::message::gb28181::ActionResponse>(raw);
        const auto& data = response.template get<"data">();
        if (const auto& resolvedDevice = data->template get<"deviceId">(); resolvedDevice && !resolvedDevice->empty()) {
            co_await service::auth::ResourceAcl::requireAccess(c, c.userId, "gb_device", resolvedDevice->view(), action);
            co_return;
        }
        if (data->template get<"sent">() && static_cast<bool>(*data->template get<"sent">())) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
        }
    }

    template <typename Context>
    static ruvia::task<std::string> call(Context& c, std::string_view operation, std::string payload) {
        co_return co_await service::common::requirePort<service::common::Gb28181ControlPort>(c, "GB28181 control port is not registered")
            .executeOperation(service::common::connectionContext(c), operation, std::move(payload));
    }

    template <typename Context>
    static ruvia::task<void> callVoid(Context& c, std::string_view operation, std::string payload) {
        (void)co_await call(c, operation, std::move(payload));
    }
};

inline Gb28181Service& gb28181Service() {
    static thread_local Gb28181Service value;
    return value;
}

// Proxies player requests under /media to the process-local ZLMediaKit HTTP
// listener through the worker's "gb-media" client.  Playback is authorized by
// the signed play token, which ZLMediaKit verifies for every play request.
class MediaProxyService final {
  public:
    // Media readiness is published by the Collector that holds the SDK handle.
    static ruvia::task<bool> mediaStarted(ruvia::context& c) {
        const auto started = co_await ruvia::redis(c).hget(MediaStateRecord::kKey, MediaStateRecord::kStartedField);
        co_return started&& MediaStateRecord::started(std::string_view(*started));
    }

    static bool allowedTarget(std::string_view method, std::string_view path) noexcept {
        if (method == "POST") {
            return path == "/index/api/webrtc";
        }
        if (method != "GET" || !path.starts_with("/rtp/") ||
            path.find("..") != std::string_view::npos) {
            return false;
        }
        return std::ranges::none_of(path, [](unsigned char character) {
            return character <= 0x20U || character == 0x7FU || character == '\\' ||
                character == '%' || character == '?' || character == '#';
        });
    }

    // HLS child URLs carry the playlist's play token.
    static std::string rewriteHlsPlaylist(std::string_view playlist, std::string_view query) {
        if (query.empty()) {
            return std::string(playlist);
        }
        std::string output;
        output.reserve(playlist.size() + query.size() * 8U);
        while (!playlist.empty()) {
            const auto end = playlist.find('\n');
            auto line =
                end == std::string_view::npos ? playlist : playlist.substr(0, end);
            const auto carriage = line.ends_with('\r');
            if (carriage) {
                line.remove_suffix(1);
            }
            if (!line.empty() && !line.starts_with('#')) {
                output.append(line);
                output.push_back(line.find('?') == std::string_view::npos ? '?' : '&');
                output.append(query);
            } else {
                output.append(line);
            }
            if (carriage) {
                output.push_back('\r');
            }
            if (end == std::string_view::npos) {
                break;
            }
            output.push_back('\n');
            playlist.remove_prefix(end + 1);
        }
        return output;
    }

    static ruvia::task<void> forward(ruvia::context& context) {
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
            target += '?' + query;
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

  private:
    [[noreturn]] static void throwUpstreamFailure(const ruvia::http_client_failure& failure) {
        throw ruvia::http_client_error(failure.code(), failure.message(), failure.status(), failure.connection_info(), failure.request_written(), failure.redirect_hops());
    }

    static std::string lower(std::string value) {
        std::transform(value.begin(), value.end(), value.begin(), [](unsigned char ch) {
            return static_cast<char>(std::tolower(ch));
        });
        return value;
    }

    static bool forwardedResponseHeader(std::string_view name) noexcept {
        return name == "content-type" || name == "cache-control" ||
            name == "content-range" || name == "accept-ranges" || name == "etag" ||
            name == "last-modified" || name == "access-control-allow-origin" ||
            name == "access-control-expose-headers" || name == "location";
    }

    static std::string percentEncode(std::string_view value) {
        std::string result;
        result.reserve(value.size());
        for (const auto ch : value) {
            const auto byte = static_cast<unsigned char>(ch);
            if (std::isalnum(byte) != 0 || ch == '-' || ch == '_' || ch == '.' ||
                ch == '~') {
                result.push_back(ch);
            } else {
                result.push_back('%');
                result.push_back(ruvia::upper_hex_digit(byte >> 4U));
                result.push_back(ruvia::upper_hex_digit(byte));
            }
        }
        return result;
    }

    static std::string queryString(const ruvia::context_request& request) {
        std::string result;
        for (const auto& field : request.query_fields()) {
            if (!result.empty()) {
                result.push_back('&');
            }
            result.append(percentEncode(field.name()));
            result.push_back('=');
            result.append(percentEncode(field.value()));
        }
        return result;
    }
};

} // namespace service::gb28181
