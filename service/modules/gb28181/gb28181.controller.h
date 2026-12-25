#pragma once

#include <utility>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>
#include <ruvia/model_json.h>

#include "service/common/gb28181/gb28181.port.h"
#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/live/live.stream.h"
#include "service/middleware/permission.h"
#include "service/modules/gb28181/gb28181.error.h"
#include "service/modules/gb28181/gb28181.service.h"
#include "service/modules/gb28181/gb28181.types.h"
#include "service/modules/gb28181/live/live.query.h"
#include "service/utils/text.h"

namespace service::gb28181 {
class Gb28181Controller final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/gb28181", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(Gb28181Controller)
    RUVIA_GET("/health", health, service::middleware::PermissionMiddleware<"iot:gb28181:query">);
    RUVIA_GET("/devices/events", devicesEvents, service::middleware::PermissionMiddleware<"iot:gb28181:query">);
    RUVIA_GET("/streams/:streamId/recording", recording, service::middleware::PermissionMiddleware<"iot:gb28181:record">, ruvia::path_model<GbStreamParams>);
    RUVIA_POST("/devices/:deviceId/catalog/query", catalog, service::middleware::PermissionMiddleware<"iot:gb28181:control">, ruvia::path_model<GbDeviceParams>);
    RUVIA_PUT("/devices/:deviceId/name", renameDevice, service::middleware::PermissionMiddleware<"iot:gb28181:control">, ruvia::path_model<GbDeviceParams>, ruvia::json_body<GbNameBody>);
    RUVIA_PUT("/devices/:deviceId/channels/:channelId/name", renameChannel, service::middleware::PermissionMiddleware<"iot:gb28181:control">, ruvia::path_model<GbChannelParams>, ruvia::json_body<GbNameBody>);
    RUVIA_POST("/devices/:deviceId/channels/:channelId/preview/start", startPreview, service::middleware::PermissionMiddleware<"iot:gb28181:control">, ruvia::path_model<GbChannelParams>);
    RUVIA_POST("/previews/:sessionId/stop", stopPreview, service::middleware::PermissionMiddleware<"iot:gb28181:control">, ruvia::path_model<GbSessionParams>);
    RUVIA_POST("/previews/:sessionId/heartbeat", heartbeatPreview, service::middleware::PermissionMiddleware<"iot:gb28181:control">, ruvia::path_model<GbSessionParams>);
    RUVIA_POST("/devices/:deviceId/channels/:channelId/ptz/position/set", ptzPosition, service::middleware::PermissionMiddleware<"iot:gb28181:control">, ruvia::path_model<GbChannelParams>, ruvia::json_body<GbPositionBody>);
    RUVIA_POST("/devices/:deviceId/channels/:channelId/ptz/:action", ptz, service::middleware::PermissionMiddleware<"iot:gb28181:control">, ruvia::path_model<GbPtzParams>, ruvia::json_body<GbPtzBody>);
    RUVIA_POST("/streams/:streamId/recording/start", startRecording, service::middleware::PermissionMiddleware<"iot:gb28181:record">, ruvia::path_model<GbStreamParams>);
    RUVIA_POST("/streams/:streamId/recording/stop", stopRecording, service::middleware::PermissionMiddleware<"iot:gb28181:record">, ruvia::path_model<GbStreamParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> health(ruvia::buffered_context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<GbHealthResponse>(c, co_await Gb28181Service::health(request));
    }

    ruvia::task<void> devicesEvents(ruvia::stream_context& c) {
        auto stream = service::middleware::EventStreamRequest::negotiate(c);
        if (!stream) {
            c.respond(service::common::errorResponse(c, stream.error()));
            co_return;
        }
        co_await service::middleware::serveLive(*stream, service::middleware::requireAuth(c).userId, GbDeviceLiveQuery::channels());
    }

    ruvia::task<ruvia::http_response> recording(ruvia::buffered_context& c, const GbStreamParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto active = co_await Gb28181Service::recording(request, params.get<"streamId">().view());
        if (!active) {
            co_return service::common::errorResponse(c, active.error());
        }
        GbActionDto result;
        result.set<"recording">(*active);
        co_return c.json(service::common::ok<GbActionResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> catalog(ruvia::buffered_context& c, const GbDeviceParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (auto outcome = co_await Gb28181Service::queryCatalog(request, params.get<"deviceId">().view()); !outcome) {
            co_return service::common::errorResponse(c, outcome.error());
        }
        GbActionDto result;
        result.set<"sent">(true);
        result.set<"deviceId">(params.get<"deviceId">().view());
        co_return c.json(service::common::ok<GbActionResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> renameDevice(ruvia::buffered_context& c, const GbDeviceParams& params, const GbNameBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await Gb28181Service::renameDevice(request, params.get<"deviceId">().view(), service::utils::trim(body.get<"name">().view())), "操作成功");
    }

    ruvia::task<ruvia::http_response> renameChannel(ruvia::buffered_context& c, const GbChannelParams& params, const GbNameBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await Gb28181Service::renameChannel(request, params.get<"deviceId">().view(), params.get<"channelId">().view(), service::utils::trim(body.get<"name">().view())), "操作成功");
    }

    ruvia::task<ruvia::http_response> startPreview(ruvia::buffered_context& c, const GbChannelParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<GbPreviewStartResponse>(c, co_await Gb28181Service::startPreview(request, params.get<"deviceId">().view(), params.get<"channelId">().view()));
    }

    ruvia::task<ruvia::http_response> stopPreview(ruvia::buffered_context& c, const GbSessionParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<GbPreviewStopResponse>(c, co_await Gb28181Service::stopPreview(request, params.get<"sessionId">().view()));
    }

    ruvia::task<ruvia::http_response> heartbeatPreview(ruvia::buffered_context& c, const GbSessionParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (auto outcome = co_await Gb28181Service::renewPreview(request, params.get<"sessionId">().view()); !outcome) {
            co_return service::common::errorResponse(c, outcome.error());
        }
        GbActionDto result;
        result.set<"sent">(true);
        result.set<"action">("heartbeat");
        co_return c.json(service::common::ok<GbActionResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> ptzPosition(ruvia::buffered_context& c, const GbChannelParams& params, const GbPositionBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (auto outcome = co_await Gb28181Service::ptzPosition(request, params.get<"deviceId">().view(), params.get<"channelId">().view(), body.get<"pan">(), body.get<"tilt">(), body.get<"zoom">()); !outcome) {
            co_return service::common::errorResponse(c, outcome.error());
        }
        GbActionDto result;
        result.set<"pan">(body.get<"pan">());
        result.set<"tilt">(body.get<"tilt">());
        result.set<"zoom">(body.get<"zoom">());
        result.set<"sent">(true);
        co_return c.json(service::common::ok<GbActionResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> ptz(ruvia::buffered_context& c, const GbPtzParams& params, const GbPtzBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto speed = static_cast<std::uint8_t>(body.get<"speed">().value_or(80));
        if (auto outcome = co_await Gb28181Service::ptz(request, params.get<"deviceId">().view(), params.get<"channelId">().view(), params.get<"action">().view(), speed); !outcome) {
            co_return service::common::errorResponse(c, outcome.error());
        }
        GbActionDto result;
        result.set<"deviceId">(params.get<"deviceId">().view());
        result.set<"channelId">(params.get<"channelId">().view());
        result.set<"action">(params.get<"action">().view());
        result.set<"speed">(speed);
        result.set<"sent">(true);
        co_return c.json(service::common::ok<GbActionResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> startRecording(ruvia::buffered_context& c, const GbStreamParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (auto outcome = co_await Gb28181Service::startRecording(request, params.get<"streamId">().view()); !outcome) {
            co_return service::common::errorResponse(c, outcome.error());
        }
        GbActionDto result;
        result.set<"recording">(true);
        co_return c.json(service::common::ok<GbActionResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> stopRecording(ruvia::buffered_context& c, const GbStreamParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (auto outcome = co_await Gb28181Service::stopRecording(request, params.get<"streamId">().view()); !outcome) {
            co_return service::common::errorResponse(c, outcome.error());
        }
        GbActionDto result;
        result.set<"recording">(false);
        co_return c.json(service::common::ok<GbActionResponse>(std::move(result)));
    }
};

// Player URLs embed a signed play token instead of a session, so the media
// routes carry no authentication middleware; ZLMediaKit rejects unsigned or
// expired playback.
class MediaProxyController final {
  public:
    RUVIA_CONTROLLER_GROUP("/media")
    RUVIA_ROUTES_BEGIN(MediaProxyController)
    RUVIA_GET("/*", proxy);
    RUVIA_POST("/*", proxy);
    RUVIA_ROUTES_END

  private:
    ruvia::task<void> proxy(ruvia::stream_context& c) {
        const auto& control = c.worker_state<service::common::Gb28181ControlPort>();
        auto started = MediaProxyService::mediaStarted(control, c);
        if (!started) {
            c.respond(service::common::errorResponse(c, started.error()));
            co_return;
        }
        if (!*started) {
            c.respond(service::common::errorResponse(c, service::common::DomainError::of(kServiceUnavailableErrorCode, "GB28181 媒体服务未启用", 503)));
            co_return;
        }
        if (auto forwarded = co_await MediaProxyService::forward(c); !forwarded) {
            c.respond(service::common::errorResponse(c, forwarded.error()));
            co_return;
        }
    }
};
} // namespace service::gb28181
