#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>
#include <ruvia/operation_options.h>
#include <ruvia/timeout_duration.h>

#include "service/common/http.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/middleware/live.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/open_access/open_access.service.h"
#include "service/modules/open_access/open_access.types.h"
#include "service/utils/json.h"
#include "service/utils/text.h"

namespace service::open_access {

class AccessAdminController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/open-access", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(AccessAdminController)
    RUVIA_GET("/devices/options", devices, service::middleware::PermissionMiddleware<"iot:open-access:query">);
    RUVIA_GET("/keys", keys, service::middleware::PermissionMiddleware<"iot:open-access:query">);
    RUVIA_GET("/webhooks", webhooks, service::middleware::PermissionMiddleware<"iot:open-access:query">, ruvia::query_model<WebhookQueryParams>);
    RUVIA_GET("/logs", logs, service::middleware::PermissionMiddleware<"iot:open-access:query">, ruvia::query_model<AccessLogParams>);
    RUVIA_POST("/keys", createKey, service::middleware::PermissionMiddleware<"iot:open-access:add">, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<CreateAccessKeyBody>);
    RUVIA_PUT("/keys/:id", updateKey, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<UpdateAccessKeyBody>);
    RUVIA_POST("/keys/:id/rotate", rotateKey, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>);
    RUVIA_DELETE("/keys/:id", removeKey, service::middleware::PermissionMiddleware<"iot:open-access:delete">, ruvia::path_model<AccessIdParams>);
    RUVIA_POST("/webhooks", createWebhook, service::middleware::PermissionMiddleware<"iot:open-access:add">, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<CreateWebhookBody>);
    RUVIA_PUT("/webhooks/:id", updateWebhook, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<UpdateWebhookBody>);
    RUVIA_DELETE("/webhooks/:id", removeWebhook, service::middleware::PermissionMiddleware<"iot:open-access:delete">, ruvia::path_model<AccessIdParams>);
    RUVIA_GET("/mqtt-configs", mqtt, service::middleware::PermissionMiddleware<"iot:open-access:query">, ruvia::query_model<WebhookQueryParams>);
    RUVIA_POST("/mqtt-configs", createMqtt, service::middleware::PermissionMiddleware<"iot:open-access:add">, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<MqttSaveBody>);
    RUVIA_PUT("/mqtt-configs/:id", updateMqtt, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<MqttSaveBody>);
    RUVIA_DELETE("/mqtt-configs/:id", removeMqtt, service::middleware::PermissionMiddleware<"iot:open-access:delete">, ruvia::path_model<AccessIdParams>);
    RUVIA_ROUTES_END
  private:
    ruvia::task<ruvia::http_response> devices(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AccessService::instance().deviceOptions(request)));
    }

    ruvia::task<ruvia::http_response> keys(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AccessService::instance().listKeys(request)));
    }

    ruvia::task<ruvia::http_response> webhooks(ruvia::context& c, const WebhookQueryParams& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AccessService::instance().listWebhooks(request, query)));
    }

    ruvia::task<ruvia::http_response> logs(ruvia::context& c, const AccessLogParams& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AccessService::instance().listLogs(request, query)));
    }

    ruvia::task<ruvia::http_response> createKey(ruvia::context& c, const CreateAccessKeyBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AccessService::instance().createKey(request, body)));
    }

    ruvia::task<ruvia::http_response> updateKey(ruvia::context& c, const AccessIdParams& params, const UpdateAccessKeyBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().updateKey(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> rotateKey(ruvia::context& c, const AccessIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AccessService::instance().rotateKey(request, params.get<"id">().view())));
    }

    ruvia::task<ruvia::http_response> removeKey(ruvia::context& c, const AccessIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().removeKey(request, params.get<"id">().view());
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> createWebhook(ruvia::context& c, const CreateWebhookBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AccessService::instance().createWebhook(request, body)));
    }

    ruvia::task<ruvia::http_response> updateWebhook(ruvia::context& c, const AccessIdParams& params, const UpdateWebhookBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().updateWebhook(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> mqtt(ruvia::context& c, const WebhookQueryParams& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto data = co_await AccessService::instance().listMqtt(request, query);
        co_return c.json(service::common::ok<MqttListResponse>(std::move(data)));
    }

    ruvia::task<ruvia::http_response> createMqtt(ruvia::context& c, const MqttSaveBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().saveMqtt(request, std::nullopt, body);
        co_return c.json(service::common::operation("MQTT 配置已创建"));
    }

    ruvia::task<ruvia::http_response> updateMqtt(ruvia::context& c, const AccessIdParams& params, const MqttSaveBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().saveMqtt(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("MQTT 配置已更新"));
    }

    ruvia::task<ruvia::http_response> removeMqtt(ruvia::context& c, const AccessIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().removeMqtt(request, params.get<"id">().view());
        co_return c.json(service::common::operation("MQTT 配置已删除"));
    }

    ruvia::task<ruvia::http_response> removeWebhook(ruvia::context& c, const AccessIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().removeWebhook(request, params.get<"id">().view());
        co_return c.json(service::common::operation("操作成功"));
    }
};

class AccessController final {
  public:
    RUVIA_CONTROLLER_GROUP("/open-api/device")
    RUVIA_ROUTES_BEGIN(AccessController)
    RUVIA_GET("/list", devices);
    RUVIA_GET("/realtime", realtime);
    RUVIA_GET("/history", history);
    RUVIA_POST("/command", command);
    RUVIA_GET("/alert", alerts);
    RUVIA_ROUTES_END

  private:
    // True when `topic` changed as a whole or for an id accepted by `accepts`.
    template <typename Accepts>
    static bool touches(const service::message::live::ChangeSet& changes, std::string_view topic, Accepts accepts) {
        const auto* ids = changes.find(topic);
        if (!ids) {
            return false;
        }
        if (!*ids) {
            return true;
        }
        for (const auto& id : **ids) {
            if (accepts(id)) {
                return true;
            }
        }
        return false;
    }

    // The SSE head commits with the first frame, so failures before it keep
    // their HTTP/JSON contract. False means the response completed without a
    // body (HEAD), which ends event production normally.
    static ruvia::task<bool> openPublicStream(ruvia::context& context, std::optional<ruvia::sse_writer>& stream) {
        if (stream) {
            co_return true;
        }
        stream.emplace(context.stream_sse({ .headers_ = service::middleware::kSseHeaders }));
        co_return co_await stream->commit() == ruvia::stream_commit_result::body;
    }

    // Third-party snapshot/id/retry/expiry and JSON mode remain unchanged.
    // Every SSE owns its subscription and confirms it before querying. Idle
    // heartbeats are comments; authorization is reloaded only for real changes.
    template <typename Query, typename Relevant>
    static ruvia::task<void> servePublicQuery(ruvia::context& context, std::vector<std::string> topics, Query query, Relevant relevant, std::function<ruvia::task<std::int64_t>()> authorize, std::chrono::milliseconds coalesceDelay = {}) {
        const auto mediaType = context.request().negotiate(ruvia::context_request::negotiable_field::media_type, { "application/json", "text/event-stream" });
        if (!mediaType) {
            service::common::fail(service::common::kNotAcceptableErrorCode, "This query requires text/event-stream", 406);
        }
        if (*mediaType == "application/json") {
            (void)co_await authorize();
            auto snapshot = co_await query();
            const auto coalesceMs = std::to_string(coalesceDelay.count());
            const ruvia::http_header_view responseHeaders226[]{ { "Cache-Control", "no-store" }, { "Vary", "Accept" }, { "X-Snapshot-Topic", service::message::live::topic::kAccess }, { "X-Snapshot-Coalesce-Ms", coalesceMs } };
            context.respond(context.json_raw(std::move(snapshot), { .headers_ = responseHeaders226 }));
            co_return;
        }
        topics.emplace_back(service::message::live::topic::kAuth);
        topics.emplace_back(service::message::live::topic::kAccess);
        co_await service::middleware::withLiveSubscription(context, std::move(topics), context.stop_token(), [&](service::middleware::LiveSubscription& subscription) -> ruvia::task<void> {
            std::optional<ruvia::sse_writer> stream;
            std::uint64_t revision = 0;
            const auto expires = std::chrono::steady_clock::now() + (coalesceDelay.count() > 0 ? std::chrono::minutes(1) : std::chrono::minutes(5));
            auto heartbeat = std::chrono::steady_clock::now() + std::chrono::seconds(15);
            bool refresh = true;
            std::int64_t expiresAtMs = 0;
            while ((!stream || !stream->aborted()) && !subscription.stop_token().stop_requested() && std::chrono::steady_clock::now() < expires) {
                if (expiresAtMs > 0 && expiresAtMs <= service::message::utcNowMilliseconds()) {
                    if (!co_await openPublicStream(context, stream)) {
                        co_return;
                    }
                    const auto error = service::middleware::modelJson(service::common::error(19010, "AccessKey 已过期"));
                    co_await stream->write({ .data_ = error, .event_ = "error" });
                    co_return;
                }
                const auto changes = subscription.take();
                refresh = refresh || changes.recovered;
                if (!subscription.ready()) {
                    refresh = true;
                } else if (refresh || changes.find(service::message::live::topic::kAuth) || changes.find(service::message::live::topic::kAccess) || relevant(changes)) {
                    bool reauthorize = refresh || changes.find(service::message::live::topic::kAuth) ||
                        changes.find(service::message::live::topic::kAccess);
                    if (revision != 0 && coalesceDelay.count() > 0) {
                        (void)co_await ruvia::sleep_for(context.worker(), coalesceDelay, subscription.stop_token());
                        if ((stream && stream->aborted()) || subscription.stop_token().stop_requested()) {
                            co_return;
                        }
                        // Everything received before this full query is
                        // covered by it; do not emit one snapshot per wake.
                        const auto coalesced = subscription.take();
                        reauthorize = reauthorize || coalesced.recovered ||
                            coalesced.find(service::message::live::topic::kAuth) || coalesced.find(service::message::live::topic::kAccess);
                    }
                    if (!subscription.ready()) {
                        refresh = true;
                        continue;
                    }
                    const auto generation = subscription.generation();
                    std::string error;
                    std::string next;
                    try {
                        if (reauthorize) {
                            expiresAtMs = co_await authorize();
                        }
                        if (expiresAtMs > 0 && expiresAtMs <= service::message::utcNowMilliseconds()) {
                            service::common::fail(19010, "AccessKey 已过期", 401);
                        }
                        next = co_await query();
                    } catch (const service::common::HttpError& failure) {
                        if (revision == 0) {
                            // No SSE frame has committed yet: admission and
                            // scope failures keep their original HTTP/JSON contract.
                            throw;
                        }
                        const auto info = failure.view();
                        error = service::middleware::modelJson(service::common::error(service::common::errorCode(info.code(), info.status().value()), info.message()));
                    } catch (const std::exception& failure) {
                        if (revision == 0) {
                            throw;
                        }
                        LOG_WARN << "Public SSE query failed: " << failure.what();
                        error = "{\"code\":10004,\"message\":\"Subscription interrupted\"}";
                    }
                    // Never publish a query completed across revocation or
                    // subscription loss; recovery reauthorizes first.
                    if (!subscription.ready() || generation != subscription.generation()) {
                        refresh = true;
                        continue;
                    }
                    if (!co_await openPublicStream(context, stream)) {
                        co_return;
                    }
                    if (!error.empty()) {
                        co_await stream->write({ .data_ = error, .event_ = "error" });
                        co_return;
                    }
                    const auto id = std::to_string(++revision);
                    co_await stream->write({ .data_ = next, .event_ = "snapshot", .id_ = id, .retry_ = revision == 1 ? std::optional<std::chrono::milliseconds>(std::chrono::seconds(1)) : std::nullopt });
                    refresh = false;
                    heartbeat = std::chrono::steady_clock::now() + std::chrono::seconds(15);
                }
                auto deadline = (std::min)(heartbeat, expires);
                if (expiresAtMs > 0) {
                    const auto keyLifetime = std::chrono::milliseconds(expiresAtMs - service::message::utcNowMilliseconds());
                    deadline = (std::min)(deadline, ruvia::deadline_after(keyLifetime));
                }
                const auto woke = co_await subscription.wait(ruvia::operation_timeout(deadline));
                if (woke == service::middleware::LiveWait::Stopped) {
                    co_return;
                }
                if (std::chrono::steady_clock::now() >= heartbeat) {
                    if (!co_await openPublicStream(context, stream)) {
                        co_return;
                    }
                    co_await context.stream().write(": keepalive\n\n");
                    heartbeat = std::chrono::steady_clock::now() + std::chrono::seconds(15);
                }
            }
        });
    }

    // Ids of devices whose change can alter a result bound to `session`.
    static auto boundDevice(const std::shared_ptr<AccessSession>& session) {
        return [session](const std::string& id) {
            return session->allowsDevice(id);
        };
    }

    static auto requestedDevice(ruvia::context& c) {
        return [id = std::string(service::utils::trim(c.request().query("deviceId").value_or("")))](const std::string& changed) {
            return changed == id;
        };
    }

    ruvia::task<void> devices(ruvia::context& c) {
        bool audited = false;
        auto session = std::make_shared<AccessSession>();
        co_await servePublicQuery(c, { std::string(service::message::live::topic::kDevice) }, [this, &c, &audited, session]() {
            return devicesSnapshot(c, audited, *session);
        },
                                  [session](const service::message::live::ChangeSet& changes) {
                                      return touches(changes, service::message::live::topic::kDevice, boundDevice(session));
                                  },
                                  [&c, session]() -> ruvia::task<std::int64_t> {
                                      *session = co_await AccessService::instance().authenticate(c, {});
                                      co_return session->expiresAtMs;
                                  });
    }

    ruvia::task<std::string> devicesSnapshot(ruvia::context& c, bool& audited, AccessSession& session) {
        const auto data = co_await AccessService::instance().publicDevices(c, session);
        if (!audited) {
            co_await AccessService::instance().audit(c, "device-list", session, std::string_view{}, "{}", data);
            audited = true;
        }
        co_return service::middleware::dataJson(data);
    }

    ruvia::task<void> realtime(ruvia::context& c) {
        bool audited = false;
        auto session = std::make_shared<AccessSession>();
        co_await servePublicQuery(c, { std::string(service::message::live::topic::kDeviceRealtime), std::string(service::message::live::topic::kDeviceState), std::string(service::message::live::topic::kDevice) }, [this, &c, &audited, session]() {
            return realtimeSnapshot(c, audited, *session);
        },
                                  [device = requestedDevice(c)](const service::message::live::ChangeSet& changes) {
                                      return touches(changes, service::message::live::topic::kDeviceRealtime, device) ||
                                          touches(changes, service::message::live::topic::kDeviceState, device) ||
                                          touches(changes, service::message::live::topic::kDevice, device);
                                  },
                                  [&c, session]() -> ruvia::task<std::int64_t> {
                                      *session = co_await AccessService::instance().authenticate(c, kScopeRealtime);
                                      co_return session->expiresAtMs;
                                  });
    }

    ruvia::task<std::string> realtimeSnapshot(ruvia::context& c, bool& audited, const AccessSession& session) {
        const auto id = service::utils::trim(c.request().query("deviceId").value_or(""));
        const auto data = co_await AccessService::instance().publicRealtime(c, session, id);
        if (!audited) {
            co_await AccessService::instance().audit(c, "realtime", session, id, "{}", data);
            audited = true;
        }
        co_return service::middleware::dataJson(data);
    }

    ruvia::task<void> history(ruvia::context& c) {
        bool audited = false;
        auto session = std::make_shared<AccessSession>();
        co_await servePublicQuery(c, { std::string(service::message::live::topic::kDeviceHistory) }, [this, &c, &audited, session]() {
            return historySnapshot(c, audited, *session);
        },
                                  [device = requestedDevice(c)](const service::message::live::ChangeSet& changes) {
                                      return touches(changes, service::message::live::topic::kDeviceHistory, device);
                                  },
                                  [&c, session]() -> ruvia::task<std::int64_t> {
                                      *session = co_await AccessService::instance().authenticate(c, kScopeHistory);
                                      co_return session->expiresAtMs;
                                  });
    }

    ruvia::task<std::string> historySnapshot(ruvia::context& c, bool& audited, const AccessSession& session) {
        const auto id = service::utils::trim(c.request().query("deviceId").value_or(""));
        const auto data = co_await AccessService::instance().publicHistory(c, session, id);
        if (!audited) {
            co_await AccessService::instance().audit(c, "history", session, id, "{}", data);
            audited = true;
        }
        co_return service::middleware::dataJson(data);
    }

    ruvia::task<ruvia::http_response> command(ruvia::context& c) {
        const auto session = co_await AccessService::instance().authenticate(c, kScopeCommand);
        const auto parsedBody = co_await c.read_json_if<service::device::DeviceCommandBody>();
        if (!parsedBody) {
            co_return c.error_response(parsedBody.error().view());
        }
        if (!parsedBody.value()) {
            co_return c.error_response({
                .status_ = ruvia::http_status::unsupported_media_type,
                .code_ = "unsupported_media_type",
                .message_ = "request body must be application/json",
            });
        }
        auto result = co_await AccessService::instance().publicCommand(c, session, *parsedBody.value());
        co_return c.json(service::common::ok<service::device::DeviceCommandCreateResponse>(std::move(result)));
    }

    ruvia::task<void> alerts(ruvia::context& c) {
        bool audited = false;
        auto session = std::make_shared<AccessSession>();
        co_await servePublicQuery(c, { std::string(service::message::live::topic::kAlert), std::string(service::message::live::topic::kDevice) }, [this, &c, &audited, session]() {
            return alertsSnapshot(c, audited, *session);
        },
                                  [session](const service::message::live::ChangeSet& changes) {
                                      // Alert record ids cannot be mapped to devices without a query.
                                      return changes.find(service::message::live::topic::kAlert) != nullptr ||
                                          touches(changes, service::message::live::topic::kDevice, boundDevice(session));
                                  },
                                  [&c, session]() -> ruvia::task<std::int64_t> {
                                      *session = co_await AccessService::instance().authenticate(c, kScopeAlert);
                                      co_return session->expiresAtMs;
                                  });
    }

    ruvia::task<std::string> alertsSnapshot(ruvia::context& c, bool& audited, AccessSession& session) {
        const auto data = co_await AccessService::instance().publicAlerts(c, session);
        if (!audited) {
            co_await AccessService::instance().audit(c, "alert", session, std::string_view{}, "{}", data);
            audited = true;
        }
        co_return service::middleware::dataJson(data);
    }
};

} // namespace service::open_access
