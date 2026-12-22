#include "service/modules/vpn/live/live.query.h"

#include <algorithm>
#include <exception>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/vpn/desktop/config.service.h"
#include "service/modules/vpn/desktop/session.service.h"

namespace service::vpn {

VpnDesktopLiveQuery::VpnDesktopLiveQuery(std::string_view peerId) : peerId_(peerId) {}

ruvia::task<std::string> VpnDesktopLiveQuery::snapshot(service::middleware::RequestContext& request) {
    co_await service::middleware::requirePermission(request, "iot:vpn:query");
    co_await service::middleware::requirePermission(request, "iot:vpn:enroll");
    co_await service::middleware::requirePermission(request, "iot:edge:query");
    auto config = co_await VpnDesktopConfigService::config(request, peerId_);
    // VPN changes identify networks; Edge changes identify nodes selected
    // by this Peer. Refresh both from the same authorized database snapshot.
    networkId_ = std::move(config.networkId);
    edgeNodeIds_.clear();
    auto parsed = ruvia::json_value::parse(std::move(config.document)).value();
    if (const auto ids = parsed.get<ruvia::model_array<ruvia::model_string>>("edgeNodeIds").take_value()) {
        for (const auto& id : *ids) {
            edgeNodeIds_.emplace(id.view());
        }
    }
    co_return ruvia::to_json(common::dataResponse(std::move(parsed)));
}

ruvia::task<std::optional<std::string>> VpnDesktopLiveQuery::update(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) {
    const auto* networks = changes.find(service::message::live::topic::kVpn);
    const auto* nodes = changes.find(service::message::live::topic::kEdge);
    const bool networkChanged = networks && (!*networks || (*networks)->contains(networkId_));
    const bool edgeChanged = nodes && (!*nodes || std::ranges::any_of(edgeNodeIds_, [nodes](const std::string& id) {
                                 return (*nodes)->contains(id);
                             }));
    if (!networkChanged && !edgeChanged) {
        co_return std::nullopt;
    }
    co_return co_await snapshot(request);
}

ruvia::task<void> VpnDesktopLiveQuery::serve(service::middleware::EventStreamRequest live, std::string userId) & {
    service::middleware::RequestContext request(live.context, std::move(userId));
    co_await service::middleware::requirePermission(request, "iot:vpn:enroll");
    co_await service::middleware::requirePermission(request, "iot:edge:query");
    std::vector<service::middleware::LiveChannel> channels;
    channels.push_back({
        .event = "snapshot",
        .topics = { std::string(service::message::live::topic::kVpn), std::string(service::message::live::topic::kEdge) },
        .snapshot = [this](service::middleware::RequestContext& context) {
            return snapshot(context);
        },
        .update = [this](service::middleware::RequestContext& context, const service::message::live::ChangeSet& changes) {
            return update(context, changes);
        },
        .closeOnDenied = true,
        .closeOnNotFound = true,
    });
    VpnDesktopSessionService session(request, peerId_);
    co_await session.open();
    std::exception_ptr failure;
    try {
        co_await service::middleware::serveLive(live, request.userId, std::move(channels), [&session, &request] {
            session.checkRenewal();
            (void)service::middleware::requireAuth(request.connection());
        });
    } catch (...) {
        failure = std::current_exception();
    }
    try {
        co_await session.close();
    } catch (...) {
        if (!failure) {
            throw;
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::vpn
