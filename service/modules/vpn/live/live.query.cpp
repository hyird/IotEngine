#include "service/modules/vpn/live/live.query.h"

#include <algorithm>
#include <exception>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>
#include <ruvia/model_scalars.h>

#include "service/common/http/http.h"
#include "service/infra/logging/log.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/vpn/desktop/config.service.h"
#include "service/modules/vpn/desktop/session.service.h"

namespace service::vpn {

VpnDesktopLiveQuery::VpnDesktopLiveQuery(std::string_view peerId) : peerId_(ruvia::uuid::try_parse(peerId).value().to_string()) {}

ruvia::task<service::common::Result<std::string>> VpnDesktopLiveQuery::snapshot(service::middleware::RequestContext& request) {
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:vpn:query"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:vpn:enroll"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:edge:query"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    // While replacing the selection, accept changes for newly selected
    // nodes as well. update() filters queued events against the new snapshot.
    networkId_.clear();
    auto config = co_await VpnDesktopConfigService::config(request, peerId_);
    if (!config) {
        co_return service::common::err(std::move(config.error()));
    }
    networkId_ = std::move(config->networkId);
    edgeNodeIds_.clear();
    for (const auto& id : config->document.get<"edgeNodeIds">()) {
        edgeNodeIds_.emplace(id.view());
    }
    co_return ruvia::to_json(common::dataResponse(std::move(config->document)));
}

ruvia::task<service::common::Result<std::optional<std::string>>> VpnDesktopLiveQuery::update(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) {
    const auto* desktops = changes.find(service::message::live::topic::kVpnDesktop);
    const bool desktopChanged = desktops && (!*desktops || (*desktops)->contains(peerId_));
    const auto* networks = changes.find(service::message::live::topic::kVpn);
    const auto* nodes = changes.find(service::message::live::topic::kEdge);
    const bool networkChanged = networks && (!*networks || (*networks)->contains(networkId_));
    const bool edgeChanged = nodes && (!*nodes || std::ranges::any_of(edgeNodeIds_, [nodes](const std::string& id) {
                                 return (*nodes)->contains(id);
                             }));
    if (!desktopChanged && !networkChanged && !edgeChanged) {
        co_return std::optional<std::string>{};
    }
    auto full = co_await snapshot(request);
    if (!full) {
        co_return service::common::err(std::move(full.error()));
    }
    co_return std::optional<std::string>(std::move(*full));
}

ruvia::task<void> VpnDesktopLiveQuery::serve(service::middleware::EventStreamRequest live, std::string userId) & {
    service::middleware::RequestContext request(live.context(), std::move(userId));
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:vpn:enroll"); !allowed) {
        live.context().respond(service::common::errorResponse(live.context(), allowed.error()));
        co_return;
    }
    if (auto allowed = co_await service::middleware::requirePermission(request, "iot:edge:query"); !allowed) {
        live.context().respond(service::common::errorResponse(live.context(), allowed.error()));
        co_return;
    }
    std::vector<service::middleware::LiveChannel> channels;
    channels.push_back({
        .event = "snapshot",
        .topics = { std::string(service::message::live::topic::kVpn), std::string(service::message::live::topic::kVpnDesktop), std::string(service::message::live::topic::kEdge) },
        .snapshot = [this](service::middleware::RequestContext& context) {
            return snapshot(context);
        },
        .update = [this](service::middleware::RequestContext& context, const service::message::live::ChangeSet& changes) {
            return update(context, changes);
        },
        .closeOnDenied = true,
        .closeOnNotFound = true,
        .acceptsId = [this](std::string_view topic, std::string_view id) {
            if (topic == message::live::topic::kVpnDesktop) {
                return id == peerId_;
            }
            if (networkId_.empty()) {
                return true;
            }
            return topic == message::live::topic::kVpn ? id == networkId_ : edgeNodeIds_.contains(id);
        },
    });
    VpnDesktopSessionService session(request, peerId_);
    if (auto opened = co_await session.open(); !opened) {
        live.context().respond(service::common::errorResponse(live.context(), opened.error()));
        co_return;
    }
    std::exception_ptr failure;
    try {
        co_await service::middleware::serveLive(live, request.userId, std::move(channels), [&session, &request]() -> service::common::Result<void> {
            if (auto renewed = session.checkRenewal(); !renewed) {
                return renewed;
            }
            if (auto user = service::middleware::tryRequireAuth(request.connection()); !user) {
                return service::common::err(user.error());
            }
            return {};
        });
    } catch (...) {
        failure = std::current_exception();
    }
    try {
        co_await session.close();
    } catch (const std::exception& error) {
        if (!failure) {
            throw;
        }
        LOG_WARN << "VPN desktop cleanup for peer " << peerId_ << " failed: " << error.what();
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::vpn
