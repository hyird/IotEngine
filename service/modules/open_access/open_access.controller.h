#pragma once

#include <algorithm>
#include <chrono>
#include <controller.h>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/http.h"
#include "service/middleware/live.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/open_access/open_access.service.h"
#include "service/modules/open_access/open_access.types.h"
#include "service/utils/json.h"
#include "service/utils/text.h"

namespace service::open_access {

inline ruvia::http_response jsonData(ruvia::context& c, std::string_view data, std::string_view message = "ok") {
    std::string body;
    body.append("{\"code\":0,\"message\":");
    body.append(service::utils::jsonQuoted(message));
    body.append(",\"data\":");
    body.append(data);
    body.push_back('}');
    auto response = c.body(std::move(body));
    response.header("Content-Type", "application/json; charset=UTF-8");
    return response;
}

class AccessAdminController final {
  public:
    RUVIA_CONTROLLER_GROUP("/api", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(AccessAdminController)
    RUVIA_GET("/device/options", devices, service::middleware::PermissionMiddleware<"iot:open-access:query">);
    RUVIA_GET("/open-access-key", keys, service::middleware::PermissionMiddleware<"iot:open-access:query">);
    RUVIA_GET("/open-webhook", webhooks, service::middleware::PermissionMiddleware<"iot:open-access:query">, ruvia::query_model<WebhookQueryParams>);
    RUVIA_GET("/open-access-log", logs, service::middleware::PermissionMiddleware<"iot:open-access:query">, ruvia::query_model<AccessLogParams>);
    RUVIA_POST("/open-access-key", createKey, service::middleware::PermissionMiddleware<"iot:open-access:add">, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<CreateAccessKeyBody>);
    RUVIA_PUT("/open-access-key/:id", updateKey, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<UpdateAccessKeyBody>);
    RUVIA_POST("/open-access-key/:id/rotate", rotateKey, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>);
    RUVIA_DELETE("/open-access-key/:id", removeKey, service::middleware::PermissionMiddleware<"iot:open-access:delete">, ruvia::path_model<AccessIdParams>);
    RUVIA_POST("/open-webhook", createWebhook, service::middleware::PermissionMiddleware<"iot:open-access:add">, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<CreateWebhookBody>);
    RUVIA_PUT("/open-webhook/:id", updateWebhook, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<UpdateWebhookBody>);
    RUVIA_DELETE("/open-webhook/:id", removeWebhook, service::middleware::PermissionMiddleware<"iot:open-access:delete">, ruvia::path_model<AccessIdParams>);
    RUVIA_GET("/open-mqtt", mqtt, service::middleware::PermissionMiddleware<"iot:open-access:query">, ruvia::query_model<WebhookQueryParams>);
    RUVIA_POST("/open-mqtt", createMqtt, service::middleware::PermissionMiddleware<"iot:open-access:add">, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<MqttSaveBody>);
    RUVIA_PUT("/open-mqtt/:id", updateMqtt, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<MqttSaveBody>);
    RUVIA_DELETE("/open-mqtt/:id", removeMqtt, service::middleware::PermissionMiddleware<"iot:open-access:delete">, ruvia::path_model<AccessIdParams>);
    RUVIA_ROUTES_END
  private:
    static std::string id(ruvia::context& c) {
        return std::string(c.req().validated<AccessIdParams>().get<"id">().view());
    }

    ruvia::task<ruvia::http_response> devices(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto payload = co_await devicesSnapshot(c, request);
        const ruvia::http_header_view responseHeaders65[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders65 });
    }

    ruvia::task<std::string> devicesSnapshot(ruvia::context& c, service::middleware::RequestContext& request) {
        co_return service::middleware::dataJson(co_await AccessService::instance().deviceOptions(request));
    }

    ruvia::task<ruvia::http_response> keys(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto payload = co_await keysSnapshot(c, request);
        const ruvia::http_header_view responseHeaders75[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders75 });
    }

    ruvia::task<std::string> keysSnapshot(ruvia::context& c, service::middleware::RequestContext& request) {
        co_return service::middleware::dataJson(co_await AccessService::instance().listKeys(request));
    }

    ruvia::task<ruvia::http_response> webhooks(ruvia::context& c) {

        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto payload = co_await webhooksSnapshot(c, request);
        const ruvia::http_header_view responseHeaders86[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders86 });
    }

    ruvia::task<std::string> webhooksSnapshot(ruvia::context& c, service::middleware::RequestContext& request) {
        co_return service::middleware::dataJson(co_await AccessService::instance().listWebhooks(request, c.req().validated<WebhookQueryParams>()));
    }

    ruvia::task<ruvia::http_response> logs(ruvia::context& c) {

        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto payload = co_await logsSnapshot(c, request);
        const ruvia::http_header_view responseHeaders97[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders97 });
    }

    ruvia::task<std::string> logsSnapshot(ruvia::context& c, service::middleware::RequestContext& request) {
        co_return service::middleware::dataJson(co_await AccessService::instance().listLogs(request, c.req().validated<AccessLogParams>()));
    }

    ruvia::task<ruvia::http_response> createKey(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& body = c.req().validated<CreateAccessKeyBody>();
        co_return jsonData(c, co_await AccessService::instance().createKey(request, body));
    }

    ruvia::task<ruvia::http_response> updateKey(ruvia::context& c) {

        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().updateKey(request, id(c), c.req().validated<UpdateAccessKeyBody>());
        co_return c.json(service::common::operation(c, "操作成功"));
    }

    ruvia::task<ruvia::http_response> rotateKey(ruvia::context& c) {

        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return jsonData(c, co_await AccessService::instance().rotateKey(request, id(c)));
    }

    ruvia::task<ruvia::http_response> removeKey(ruvia::context& c) {

        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().removeKey(request, id(c));
        co_return c.json(service::common::operation(c, "操作成功"));
    }

    ruvia::task<ruvia::http_response> createWebhook(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& body = c.req().validated<CreateWebhookBody>();
        co_return jsonData(c, co_await AccessService::instance().createWebhook(request, body));
    }

    ruvia::task<ruvia::http_response> updateWebhook(ruvia::context& c) {

        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().updateWebhook(request, id(c), c.req().validated<UpdateWebhookBody>());
        co_return c.json(service::common::operation(c, "操作成功"));
    }

    ruvia::task<ruvia::http_response> mqtt(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto data = co_await AccessService::instance().listMqtt(request, c.req().validated<WebhookQueryParams>());
        co_return c.json(service::common::ok<MqttListResponse>(c, std::move(data)));
    }

    ruvia::task<ruvia::http_response> createMqtt(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().saveMqtt(request, std::nullopt, c.req().validated<MqttSaveBody>());
        co_return c.json(service::common::operation(c, "MQTT 配置已创建"));
    }

    ruvia::task<ruvia::http_response> updateMqtt(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().saveMqtt(request, id(c), c.req().validated<MqttSaveBody>());
        co_return c.json(service::common::operation(c, "MQTT 配置已更新"));
    }

    ruvia::task<ruvia::http_response> removeMqtt(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().removeMqtt(request, id(c));
        co_return c.json(service::common::operation(c, "MQTT 配置已删除"));
    }

    ruvia::task<ruvia::http_response> removeWebhook(ruvia::context& c) {

        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AccessService::instance().removeWebhook(request, id(c));
        co_return c.json(service::common::operation(c, "操作成功"));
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
        const ruvia::http_header_view responseHeaders212[]{ { "X-Accel-Buffering", "no" }, { "Cache-Control", "no-store" } };
        stream.emplace(context.stream_sse({ .headers_ = responseHeaders212 }));
        co_return co_await stream->commit() == ruvia::stream_commit_result::body;
    }

    // Third-party snapshot/id/retry/expiry and JSON mode remain unchanged.
    // Every SSE owns its subscription and confirms it before querying. Idle
    // heartbeats are comments; authorization is reloaded only for real changes.
    template <typename Query, typename Relevant>
    static ruvia::task<void> servePublicQuery(ruvia::context& context, std::vector<std::string> topics, Query query, Relevant relevant, std::function<ruvia::task<std::int64_t>()> authorize, std::chrono::milliseconds coalesceDelay = {}) {
        using namespace std::chrono_literals;
        if (context.req().header("Accept").value_or("").find("application/json") != std::string_view::npos) {
            co_await authorize();
            const auto snapshot = co_await query();
            const auto coalesceMs = std::to_string(coalesceDelay.count());
            const ruvia::http_header_view responseHeaders226[]{ { "Content-Type", "application/json" }, { "Cache-Control", "no-store" }, { "Vary", "Accept" }, { "X-Snapshot-Topic", service::message::live::topic::kAccess }, { "X-Snapshot-Coalesce-Ms", coalesceMs } };
            context.respond(context.body(std::string_view(snapshot), { .headers_ = responseHeaders226 }));
            co_return;
        }
        if (context.req().header("Accept").value_or("").find("text/event-stream") ==
            std::string_view::npos) {
            service::common::fail(10002, "This query requires text/event-stream", 406);
        }
        topics.emplace_back(service::message::live::topic::kAuth);
        topics.emplace_back(service::message::live::topic::kAccess);
        co_await service::middleware::withLiveSubscription(context, std::move(topics), context.stop_token(), [&](service::middleware::LiveSubscription& subscription) -> ruvia::task<void> {
            std::optional<ruvia::sse_writer> stream;
            std::uint64_t revision = 0;
            const auto expires = std::chrono::steady_clock::now() + (coalesceDelay.count() > 0 ? 1min : 5min);
            auto heartbeat = std::chrono::steady_clock::now() + 15s;
            bool refresh = true;
            std::int64_t expiresAtMs = 0;
            while ((!stream || !stream->aborted()) && !subscription.stop_token().stop_requested() && std::chrono::steady_clock::now() < expires) {
                if (expiresAtMs > 0 && expiresAtMs <= service::message::utcNowMilliseconds()) {
                    if (!co_await openPublicStream(context, stream)) {
                        co_return;
                    }
                    const auto error = service::middleware::modelJson(service::common::error(context, 19010, "AccessKey 已过期"));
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
                    } catch (const ruvia::http_error& failure) {
                        if (revision == 0) {
                            // No SSE frame has committed yet: admission and
                            // scope failures keep their original HTTP/JSON contract.
                            throw;
                        }
                        const auto info = failure.info();
                        error = service::middleware::modelJson(service::common::error(context, service::common::errorCode(info.code(), info.status().value()), info.message()));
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
                    co_await stream->write({ .data_ = next, .event_ = "snapshot", .id_ = id, .retry_ = revision == 1 ? std::optional<std::chrono::milliseconds>(1s) : std::nullopt });
                    refresh = false;
                    heartbeat = std::chrono::steady_clock::now() + 15s;
                }
                auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(heartbeat - std::chrono::steady_clock::now());
                if (expiresAtMs > 0) {
                    remaining = std::min(remaining, std::chrono::milliseconds(expiresAtMs - service::message::utcNowMilliseconds()));
                }
                const auto woke = co_await subscription.wait(std::max(remaining, std::chrono::milliseconds(0)));
                if (woke == service::middleware::LiveWait::Stopped) {
                    co_return;
                }
                if (std::chrono::steady_clock::now() >= heartbeat) {
                    if (!co_await openPublicStream(context, stream)) {
                        co_return;
                    }
                    co_await context.stream().write(": keepalive\n\n");
                    heartbeat = std::chrono::steady_clock::now() + 15s;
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
        return [id = std::string(service::utils::trim(c.req().query("deviceId").value_or("")))](const std::string& changed) {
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
        const auto id = service::utils::trim(c.req().query("deviceId").value_or(""));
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
        const auto id = service::utils::trim(c.req().query("deviceId").value_or(""));
        const auto data = co_await AccessService::instance().publicHistory(c, session, id);
        if (!audited) {
            co_await AccessService::instance().audit(c, "history", session, id, "{}", data);
            audited = true;
        }
        co_return service::middleware::dataJson(data);
    }

    ruvia::task<ruvia::http_response> command(ruvia::context& c) {
        const auto session = co_await AccessService::instance().authenticate(c, kScopeCommand);
        const auto parsedBody = co_await c.req().json_if<service::device::DeviceCommandBody>();
        if (!parsedBody) {
            throw ruvia::http_error({ .status_ = ruvia::http_status::unsupported_media_type, .code_ = "unsupported_media_type", .message_ = "request body must be application/json" });
        }
        auto result = co_await AccessService::instance().publicCommand(c, session, *parsedBody);
        co_return c.json(service::common::ok<service::device::DeviceCommandCreateResponse>(c, std::move(result)));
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
