#pragma once

#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>
#include <ruvia/model_json.h>

#include "service/common/http.h"
#include "service/common/message_live.h"
#include "service/middleware/auth.h"
#include "service/middleware/live.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/link/link.service.h"
#include "service/modules/link/link.types.h"
#include "service/utils/uuid.h"

namespace service::link {

class LinkController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/links", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(LinkController)
    RUVIA_GET("/events", linkEvents, service::middleware::PermissionMiddleware<"iot:link:query">, ruvia::query_model<LinkListQuery>, ruvia::query_model<LinkEventsQuery>);
    RUVIA_PUT("/events/:sessionId", updateEventsScope, service::middleware::PermissionMiddleware<"iot:link:query">, ruvia::path_model<LinkSessionParams>, ruvia::json_body<LinkEventsScopeBody>);
    RUVIA_PUT("/:id/debug", setDebug, service::middleware::PermissionMiddleware<"iot:link:edit">, ruvia::path_model<LinkIdParams>, ruvia::json_body<LinkDebugBody>);
    RUVIA_GET("/", list, service::middleware::PermissionMiddleware<"iot:link:query">, ruvia::query_model<LinkListQuery>);
    RUVIA_GET("/enums", enums, service::middleware::PermissionMiddleware<"iot:link:query">);
    RUVIA_GET("/public-ip", publicIp, service::middleware::PermissionMiddleware<"iot:link:query">);
    RUVIA_POST("/", create, service::middleware::PermissionMiddleware<"iot:link:add">, service::middleware::ValidationErrorCodeMiddleware<10001, "name", 15002, "too_small">, ruvia::json_body<SaveLinkBody>);
    RUVIA_PUT("/:id", update, service::middleware::PermissionMiddleware<"iot:link:edit">, ruvia::path_model<LinkIdParams>, service::middleware::ValidationErrorCodeMiddleware<10001, "name", 15002, "too_small">, ruvia::json_body<SaveLinkBody>);
    RUVIA_DELETE("/:id", remove, service::middleware::PermissionMiddleware<"iot:link:delete">, ruvia::path_model<LinkIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> setDebug(ruvia::context& c, const LinkIdParams& params, const LinkDebugBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::instance().setDebug(request, params.get<"id">().view(), body.get<"enabled">());
        co_return c.json(service::common::operation("调试设置已保存"));
    }

    static std::optional<std::string> text(const std::optional<ruvia::model_string>& value) {
        return value ? std::optional<std::string>(std::string(value->view())) : std::nullopt;
    }

    ruvia::task<ruvia::http_response> list(ruvia::context& c, const LinkListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<LinkPageResponse>(co_await queryPage(query, request)));
    }

    struct LinkFilterScope final {
        std::int64_t page = 1;
        std::int64_t pageSize = 10;
        std::optional<std::string> keyword;
        std::optional<std::string> mode;
        std::optional<std::string> protocol;
        std::optional<std::string> status;
    };

    struct LinkLiveState final {
        LinkFilterScope defaultQuery;
        std::string debugLinkId;
        bool debugAuthorized{};
    };

    static std::string linkScopeKey(const LinkFilterScope& filter) {
        return "links:" + std::to_string(filter.page) + ":" + std::to_string(filter.pageSize) + ":" +
            filter.keyword.value_or(std::string{}) + ":" +
            filter.mode.value_or(std::string{}) + ":" +
            filter.protocol.value_or(std::string{}) + ":" +
            filter.status.value_or(std::string{});
    }

    static std::vector<service::middleware::LiveChannel> buildLinkChannels(
        const std::shared_ptr<service::middleware::LiveCollection>& visible,
        const std::shared_ptr<LinkLiveState>& liveState,
        const LinkFilterScope& filter,
        std::optional<std::string_view> debugLinkId
    ) {
        namespace topic = service::message::live::topic;
        auto linksSnapshot = [filter, visible](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
            co_await service::middleware::requirePermission(request, "iot:link:query");
            auto page = co_await LinkService::instance().list(request, filter.page, filter.pageSize, filter.keyword, filter.mode, filter.protocol, filter.status);
            if (const auto& list = page.get<"list">()) {
                visible->assign(rows(*list));
            } else {
                visible->assign({});
            }
            co_return service::middleware::modelJson(service::common::ok<LinkPageResponse>(std::move(page)));
        };
        // 边缘链路仅在有设备使用时列出，设备增删改换链路会改变其可见性。
        auto linksUpdate = [filter, visible, linksSnapshot](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
            co_await service::middleware::requirePermission(request, "iot:link:query");
            service::message::live::ChangeSet::Ids requested;
            std::vector<std::string> devices;
            for (const auto& [name, ids] : changes.topics) {
                if (!ids) {
                    co_return co_await linksSnapshot(request);
                }
                if (name == topic::kLink) {
                    requested.insert(ids->begin(), ids->end());
                } else {
                    devices.insert(devices.end(), ids->begin(), ids->end());
                }
            }
            for (auto& id : co_await LinkService::instance().linksOfDevices(request, devices)) {
                requested.insert(std::move(id));
            }
            const auto links = co_await LinkService::instance().listByIds(request, std::vector<std::string>(requested.begin(), requested.end()), filter.keyword, filter.mode, filter.protocol, filter.status);
            auto answer = visible->answer(requested, rows(links));
            if (answer.outcome == service::middleware::LiveCollection::Outcome::Snapshot) {
                co_return co_await linksSnapshot(request);
            }
            if (answer.outcome == service::middleware::LiveCollection::Outcome::Unchanged) {
                co_return std::nullopt;
            }
            co_return std::move(answer.payload);
        };
        std::vector<service::middleware::LiveChannel> channels;
        channels.push_back({ "links", { std::string(topic::kLink), std::string(topic::kDevice) }, linksSnapshot, linksUpdate, false, false, linkScopeKey(filter) });
        if (debugLinkId && !debugLinkId->empty()) {
            std::string debugId(*debugLinkId);
            liveState->debugLinkId = debugId;
            liveState->debugAuthorized = false;
            auto snapshot = [liveState, linkId = debugId](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                liveState->debugAuthorized = false;
                co_await service::middleware::requirePermission(request, "iot:link:edit");
                const auto payload = service::middleware::modelJson(service::common::ok<LinkDebugPacketsResponse>(co_await LinkService::instance().debugPackets(request, linkId)));
                liveState->debugAuthorized = true;
                co_return payload;
            };
            auto update = [snapshot, linkId = debugId](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                const auto* changed = changes.find(topic::kPacketDebug);
                if (changed == nullptr || (*changed && !(*changed)->contains(linkId))) {
                    co_return std::nullopt;
                }
                co_return co_await snapshot(request);
            };
            channels.push_back({ "packets", { std::string(topic::kPacketDebug) }, snapshot, update, false, false, "packets:" + debugId });
        } else {
            liveState->debugLinkId.clear();
            liveState->debugAuthorized = false;
        }
        return channels;
    }

    ruvia::task<ruvia::http_response> updateEventsScope(ruvia::context& c, const LinkSessionParams& params, const LinkEventsScopeBody& body) {
        const auto userId = service::middleware::requireAuth(c).userId;
        if (const auto& debugId = body.get<"debugLinkId">(); debugId && !debugId->view().empty()) {
            service::middleware::RequestContext request(c, userId);
            co_await service::middleware::requirePermission(request, "iot:link:edit");
        }
        const auto& channelScope = c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
        const auto scopeJson = ruvia::to_json(body);
        const bool published = co_await service::middleware::publishLiveScope(
            ruvia::redis(c),
            channelScope,
            params.get<"sessionId">().view(),
            userId,
            "link",
            std::string_view(scopeJson.data(), scopeJson.size())
        );
        if (!published) {
            service::common::fail(service::common::kNotFoundErrorCode, "实时订阅会话不存在或已关闭", 404);
        }
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<void> linkEvents(ruvia::context& c, const LinkListQuery& query, const LinkEventsQuery& eventsQuery) {
        namespace topic = service::message::live::topic;
        service::middleware::RequestContext access(c, service::middleware::requireAuth(c).userId);
        auto visible = std::make_shared<service::middleware::LiveCollection>(true);
        auto liveState = std::make_shared<LinkLiveState>();
        liveState->defaultQuery = {
            .page = query.get<"page">(),
            .pageSize = query.get<"pageSize">(),
            .keyword = text(query.get<"keyword">()),
            .mode = text(query.get<"mode">()),
            .protocol = text(query.get<"protocol">()),
            .status = text(query.get<"status">()),
        };
        const auto initialDebug = eventsQuery.get<"debugLinkId">() ? std::optional<std::string_view>(eventsQuery.get<"debugLinkId">()->view()) : std::nullopt;
        auto channels = buildLinkChannels(visible, liveState, liveState->defaultQuery, initialDebug);
        const auto sessionId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        std::vector<std::string> extraTopics{ std::string(topic::kPacketDebug) };
        co_await service::middleware::serveLiveDynamic(
            service::middleware::EventStreamRequest{ c },
            access.userId,
            sessionId,
            "link",
            std::move(extraTopics),
            std::move(channels),
            [visible, liveState](ruvia::context&, std::string_view scopeJson) -> ruvia::task<std::vector<service::middleware::LiveChannel>> {
                const auto parsed = ruvia::parse_json<LinkEventsScopeBody>(scopeJson);
                if (!parsed.has_value()) {
                    co_return buildLinkChannels(visible, liveState, liveState->defaultQuery, std::nullopt);
                }
                const auto& body = parsed.value();
                LinkFilterScope nextFilter = liveState->defaultQuery;
                if (body.is_present<"page">()) {
                    nextFilter.page = body.get<"page">().value_or(1);
                }
                if (body.is_present<"pageSize">()) {
                    nextFilter.pageSize = body.get<"pageSize">().value_or(10);
                }
                if (body.is_present<"keyword">()) {
                    nextFilter.keyword = (body.get<"keyword">() && !body.get<"keyword">()->view().empty())
                        ? std::optional<std::string>(std::string(body.get<"keyword">()->view()))
                        : std::nullopt;
                }
                if (body.is_present<"mode">()) {
                    nextFilter.mode = (body.get<"mode">() && !body.get<"mode">()->view().empty())
                        ? std::optional<std::string>(std::string(body.get<"mode">()->view()))
                        : std::nullopt;
                }
                if (body.is_present<"protocol">()) {
                    nextFilter.protocol = (body.get<"protocol">() && !body.get<"protocol">()->view().empty())
                        ? std::optional<std::string>(std::string(body.get<"protocol">()->view()))
                        : std::nullopt;
                }
                if (body.is_present<"status">()) {
                    nextFilter.status = (body.get<"status">() && !body.get<"status">()->view().empty())
                        ? std::optional<std::string>(std::string(body.get<"status">()->view()))
                        : std::nullopt;
                }
                const auto debugId = (body.get<"debugLinkId">() && !body.get<"debugLinkId">()->view().empty())
                    ? std::optional<std::string_view>(body.get<"debugLinkId">()->view())
                    : std::nullopt;
                co_return buildLinkChannels(visible, liveState, nextFilter, debugId);
            },
            [&c] {
                (void)service::middleware::requireAuth(c);
            },
            [&c, liveState]() -> ruvia::task<void> {
                if (!liveState->debugLinkId.empty() && liveState->debugAuthorized) {
                    co_await LinkService::instance().extendDebugLease(c, liveState->debugLinkId);
                }
                co_return;
            }
        );
    }

    static std::vector<service::middleware::LiveCollection::Row> rows(const ruvia::model_boxed_array<LinkItemDto>& links) {
        std::vector<service::middleware::LiveCollection::Row> result;
        result.reserve(links.size());
        for (const auto& item : links) {
            const auto& id = item.get<"id">();
            result.push_back({ id ? std::string(id->view()) : std::string(), service::middleware::modelJson(item) });
        }
        return result;
    }

    static ruvia::task<LinkPageDataDto> queryPage(const LinkListQuery& query, service::middleware::RequestContext& request) {
        co_return co_await LinkService::instance().list(request, query.get<"page">(), query.get<"pageSize">(), text(query.get<"keyword">()), text(query.get<"mode">()), text(query.get<"protocol">()), text(query.get<"status">()));
    }

    ruvia::task<ruvia::http_response> enums(ruvia::context& c) {
        (void)service::middleware::requireAuth(c);
        co_return c.json(service::common::ok<LinkEnumsResponse>(LinkService::instance().enums()));
    }

    ruvia::task<ruvia::http_response> publicIp(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        PublicIpDto result{};
        result.set<"ip">(co_await LinkService::instance().publicIp(request));
        co_return c.json(service::common::ok<PublicIpResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c, const SaveLinkBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::instance().create(request, body);
        co_return c.json(service::common::operation("创建成功"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c, const LinkIdParams& params, const SaveLinkBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::instance().update(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("更新成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c, const LinkIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::instance().remove(request, params.get<"id">().view());
        co_return c.json(service::common::operation("删除成功"));
    }
};

} // namespace service::link
