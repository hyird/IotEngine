#pragma once

#include <chrono>
#include <controller.h>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "service/common/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/live.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/link/link.service.h"
#include "service/modules/link/link.types.h"

namespace service::link {

class LinkController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/link", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(LinkController)
    RUVIA_GET("/events", linkEvents, service::middleware::PermissionMiddleware<"iot:link:query">, ruvia::query_model<LinkListQuery>, ruvia::query_model<LinkEventsQuery>);
    RUVIA_PUT("/:id/debug", setDebug, service::middleware::PermissionMiddleware<"iot:link:edit">, ruvia::path_model<LinkIdParams>, ruvia::json_body<LinkDebugBody>);
    RUVIA_GET("/", list, service::middleware::PermissionMiddleware<"iot:link:query">, ruvia::query_model<LinkListQuery>);
    RUVIA_GET("/enums", enums, service::middleware::PermissionMiddleware<"iot:link:query">);
    RUVIA_GET("/public-ip", publicIp, service::middleware::PermissionMiddleware<"iot:link:query">);
    RUVIA_POST("/", create, service::middleware::PermissionMiddleware<"iot:link:add">, service::middleware::ValidationErrorCodeMiddleware<10001, "name", 15002, "too_small">, ruvia::json_body<SaveLinkBody>);
    RUVIA_PUT("/:id", update, service::middleware::PermissionMiddleware<"iot:link:edit">, ruvia::path_model<LinkIdParams>, service::middleware::ValidationErrorCodeMiddleware<10001, "name", 15002, "too_small">, ruvia::json_body<SaveLinkBody>);
    RUVIA_DELETE("/:id", remove, service::middleware::PermissionMiddleware<"iot:link:delete">, ruvia::path_model<LinkIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<LinkDebugPacketsResponse> queryDebugPackets(ruvia::context& c, service::middleware::RequestContext& request, std::string_view linkId) {
        co_return service::common::ok<LinkDebugPacketsResponse>(request, co_await LinkService::instance().debugPackets(request, linkId));
    }

    ruvia::task<ruvia::http_response> setDebug(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::instance().setDebug(request, id(c), c.req().validated<LinkDebugBody>().get<"enabled">());
        co_return c.json(service::common::operation(c, "调试设置已保存"));
    }

    static std::string id(ruvia::context& c) {
        return std::string(c.req().validated<LinkIdParams>().get<"id">().view());
    }

    static std::optional<std::string> text(const std::optional<ruvia::string>& value) {
        return value ? std::optional<std::string>(std::string(value->view())) : std::nullopt;
    }

    ruvia::task<ruvia::http_response> list(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<LinkPageResponse>(request, co_await queryPage(c, request)));
    }

    ruvia::task<void> linkEvents(ruvia::context& c) {
        namespace topic = service::message::live::topic;
        service::middleware::RequestContext access(c, service::middleware::requireAuth(c).userId);
        auto visible = std::make_shared<service::middleware::LiveCollection>(true);
        auto linksSnapshot = [&c, visible](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
            co_await service::middleware::requirePermission(request, "iot:link:query");
            auto page = co_await queryPage(c, request);
            if (const auto& list = page.get<"list">()) {
                visible->assign(rows(*list));
            } else {
                visible->assign({});
            }
            co_return service::middleware::modelJson(service::common::ok<LinkPageResponse>(request, std::move(page)));
        };
        // 边缘链路仅在有设备使用时列出，设备增删改换链路会改变其可见性。
        auto linksUpdate = [&c, visible, linksSnapshot](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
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
            const auto& query = c.req().validated<LinkListQuery>();
            const auto links = co_await LinkService::instance().listByIds(request, std::vector<std::string>(requested.begin(), requested.end()), text(query.get<"keyword">()), text(query.get<"mode">()), text(query.get<"protocol">()), text(query.get<"status">()));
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
        channels.push_back({ "links", { std::string(topic::kLink), std::string(topic::kDevice) }, linksSnapshot, linksUpdate });
        std::string debugId;
        bool debugAuthorized = false;
        if (const auto& value = c.req().validated<LinkEventsQuery>().get<"debugLinkId">()) {
            debugId = std::string(value->view());
            auto snapshot = [this, &c, &debugAuthorized, linkId = debugId](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                debugAuthorized = false;
                co_await service::middleware::requirePermission(request, "iot:link:edit");
                const auto payload = service::middleware::modelJson(co_await queryDebugPackets(c, request, linkId));
                debugAuthorized = true;
                co_return payload;
            };
            auto update = [snapshot, linkId = debugId](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                const auto* changed = changes.find(topic::kPacketDebug);
                if (changed == nullptr || (*changed && !(*changed)->contains(linkId))) {
                    co_return std::nullopt;
                }
                co_return co_await snapshot(request);
            };
            channels.push_back({ "packets", { std::string(topic::kPacketDebug) }, snapshot, update });
        }
        co_await service::middleware::serveLive(
            c,
            access.userId,
            std::move(channels),
            [&c] {
                (void)service::middleware::requireAuth(c);
            },
            [&c, &debugAuthorized, debugId]() -> ruvia::task<void> {
                if (!debugId.empty() && debugAuthorized) {
                    co_await LinkService::instance().extendDebugLease(c, debugId);
                }
                co_return;
            }
        );
    }

    static std::vector<service::middleware::LiveCollection::Row> rows(const ruvia::boxed_array<LinkItemDto>& links) {
        std::vector<service::middleware::LiveCollection::Row> result;
        result.reserve(links.size());
        for (const auto& item : links) {
            const auto& id = item.get<"id">();
            result.push_back({ id ? std::string(id->view()) : std::string(), service::middleware::modelJson(item) });
        }
        return result;
    }

    static ruvia::task<LinkPageDataDto> queryPage(ruvia::context& c, service::middleware::RequestContext& request) {
        const auto& query = c.req().validated<LinkListQuery>();
        co_return co_await LinkService::instance().list(request, static_cast<std::int64_t>(*query.get<"page">()), static_cast<std::int64_t>(*query.get<"pageSize">()), text(query.get<"keyword">()), text(query.get<"mode">()), text(query.get<"protocol">()), text(query.get<"status">()));
    }

    ruvia::task<ruvia::http_response> enums(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<LinkEnumsResponse>(request, LinkService::instance().enums(request)));
    }

    ruvia::task<ruvia::http_response> publicIp(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        PublicIpDto result{};
        result.set<"ip">(co_await LinkService::instance().publicIp(request));
        co_return c.json(service::common::ok<PublicIpResponse>(request, std::move(result)));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::instance().create(request, c.req().validated<SaveLinkBody>());
        co_return c.json(service::common::operation(c, "创建成功"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::instance().update(request, id(c), c.req().validated<SaveLinkBody>());
        co_return c.json(service::common::operation(c, "更新成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::instance().remove(request, id(c));
        co_return c.json(service::common::operation(c, "删除成功"));
    }
};

} // namespace service::link
