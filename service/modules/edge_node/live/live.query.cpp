#include "service/modules/edge_node/live/live.query.h"

#include <utility>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/modules/edge_node/dtu/dtu.service.h"
#include "service/modules/edge_node/inventory/inventory.service.h"
#include "service/modules/edge_node/io/io.service.h"
#include "service/modules/edge_node/logs/logs.service.h"

namespace service::edge_node {

namespace topic = service::message::live::topic;
using service::message::live::ChangeSet;
using service::middleware::LiveChannel;
using service::middleware::LiveCollection;
using service::middleware::RequestContext;

namespace {

ruvia::task<void> requireQuery(RequestContext& request) {
    return service::middleware::authPort(request).requirePermission(request, request.userId, "iot:edge:query");
}

bool touches(const ChangeSet& changes, std::string_view topic, std::string_view id) {
    const auto* ids = changes.find(topic);
    return ids && (!*ids || (*ids)->contains(id));
}

bool touchesAny(const ChangeSet::Ids& changed, const ChangeSet::Ids& shown) {
    for (const auto& id : changed) {
        if (shown.contains(id)) {
            return true;
        }
    }
    return false;
}

std::vector<LiveCollection::Row> nodeRows(const ruvia::model_boxed_array<EdgeNodeDto>& nodes, ChangeSet::Ids& vpnNodes) {
    std::vector<LiveCollection::Row> rows;
    rows.reserve(nodes.size());
    for (const auto& node : nodes) {
        std::string id(node.get<"id">()->view());
        const auto& cidrs = node.get<"vpnVirtualCidrs">();
        if (cidrs && cidrs->begin() != cidrs->end()) {
            vpnNodes.insert(id);
        }
        rows.push_back({ std::move(id), ruvia::json_value(node) });
    }
    return rows;
}

void requireScopeNode(bool io, bool logs, bool vpn, bool hasNode) {
    if ((io || logs || vpn) && !hasNode) {
        service::common::fail(17003, "实时范围缺少节点 ID", 400);
    }
}

} // namespace

void EdgeLiveQuery::validateScope(const EdgeEventsScopeBody& body) {
    const auto& nodeId = body.get<"nodeId">();
    requireScopeNode(body.get<"io">().value_or(false), body.get<"logs">().value_or(false), body.get<"vpn">().value_or(false), nodeId && !nodeId->view().empty());
}

std::vector<std::string> EdgeLiveQuery::topics() {
    return { std::string(topic::kEdge), std::string(topic::kEdgeGroup), std::string(topic::kEdgeIo), std::string(topic::kEdgeDtu), std::string(topic::kEdgeLogs), std::string(topic::kVpn), std::string(topic::kDevice) };
}

std::vector<LiveChannel> EdgeLiveQuery::initialChannels(const EdgeEventsQuery& scope, const LogsQuery& logs) & {
    const auto& nodeId = scope.get<"nodeId">();
    requireScopeNode(scope.get<"io">(), scope.get<"logs">(), scope.get<"vpn">(), nodeId.has_value());
    return channels({
        .nodeId = nodeId ? std::string(nodeId->view()) : std::string{},
        .io = scope.get<"io">(),
        .dtu = scope.get<"dtu">(),
        .logs = scope.get<"logs">(),
        .vpn = scope.get<"vpn">(),
        .limit = logs.get<"limit">(),
        .level = logs.get<"level">() ? std::optional<std::string>(logs.get<"level">()->view()) : std::nullopt,
        .source = logs.get<"source">() ? std::optional<std::string>(logs.get<"source">()->view()) : std::nullopt,
    });
}

ruvia::task<std::vector<LiveChannel>> EdgeLiveQuery::resolve(std::string_view scopeJson) & {
    const auto parsed = ruvia::parse_json<EdgeEventsScopeBody>(scopeJson);
    if (!parsed.has_value()) {
        co_return channels({});
    }
    const auto& body = parsed.value();
    Scope next;
    if (const auto& id = body.get<"nodeId">()) {
        next.nodeId = id->view();
    }
    next.io = body.get<"io">().value_or(false);
    next.dtu = body.get<"dtu">().value_or(false);
    next.logs = body.get<"logs">().value_or(false);
    next.vpn = body.get<"vpn">().value_or(false);
    next.limit = body.get<"limit">().value_or(kDefaultLogsLimit);
    if (const auto& level = body.get<"level">(); level && !level->view().empty()) {
        next.level = level->view();
    }
    if (const auto& source = body.get<"source">(); source && !source->view().empty()) {
        next.source = source->view();
    }
    co_return channels(std::move(next));
}

std::vector<LiveChannel> EdgeLiveQuery::channels(Scope scope) {
    if (scope.nodeId != scope_.nodeId) {
        detailGroup_.clear();
    }
    if (scope.nodeId != scope_.nodeId || !scope.io) {
        ioPayload_.clear();
        boundDevices_.clear();
    }
    if (scope.nodeId != scope_.nodeId || !scope.vpn) {
        networks_.clear();
    }
    scope_ = std::move(scope);
    const auto& id = scope_.nodeId;
    std::vector<LiveChannel> result;
    result.reserve(id.empty() ? 1 : 2 + scope_.io + scope_.dtu + scope_.logs + scope_.vpn);
    result.push_back({
        .event = "nodes",
        .topics = { std::string(topic::kEdge), std::string(topic::kEdgeGroup), std::string(topic::kVpn) },
        .snapshot = [this](RequestContext& request) {
            return inventory(request);
        },
        .update = [this](RequestContext& request, const ChangeSet& changes) {
            return updateInventory(request, changes);
        },
        .scopeKey = "nodes",
    });
    if (id.empty()) {
        return result;
    }
    result.push_back({
        .event = "detail",
        .topics = { std::string(topic::kEdge), std::string(topic::kEdgeGroup) },
        .snapshot = [this](RequestContext& request) {
            return detail(request);
        },
        .update = [this](RequestContext& request, const ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
            if (!touches(changes, topic::kEdge, scope_.nodeId) &&
                (detailGroup_.empty() || !touches(changes, topic::kEdgeGroup, detailGroup_))) {
                co_return std::nullopt;
            }
            co_return co_await detail(request);
        },
        .scopeKey = "detail:" + id,
    });
    if (scope_.io) {
        result.push_back({
            .event = "io",
            .topics = { std::string(topic::kEdgeIo), std::string(topic::kEdge), std::string(topic::kDevice) },
            .snapshot = [this](RequestContext& request) {
                return io(request);
            },
            .update = [this](RequestContext& request, const ChangeSet& changes) {
                return updateIo(request, changes);
            },
            .scopeKey = "io:" + id,
        });
    }
    if (scope_.dtu) {
        result.push_back(nodeChannel("dtu", topic::kEdgeDtu, "dtu:" + id, &EdgeLiveQuery::dtu));
    }
    if (scope_.logs) {
        auto key = "logs:" + id + ":" + scope_.level.value_or("") + ":" + scope_.source.value_or("") + ":" + std::to_string(scope_.limit);
        result.push_back(nodeChannel("logs", topic::kEdgeLogs, std::move(key), &EdgeLiveQuery::logs));
    }
    if (scope_.vpn) {
        result.push_back({
            .event = "vpn",
            .topics = { std::string(topic::kVpn), std::string(topic::kEdge) },
            .snapshot = [this](RequestContext& request) {
                return vpn(request);
            },
            .update = [this](RequestContext& request, const ChangeSet& changes) {
                return updateVpn(request, changes);
            },
            .scopeKey = "vpn:" + id,
        });
    }
    return result;
}

LiveChannel EdgeLiveQuery::nodeChannel(std::string event, std::string_view topic, std::string key, ruvia::task<std::string> (EdgeLiveQuery::*load)(RequestContext&)) {
    return {
        .event = std::move(event),
        .topics = { std::string(topic) },
        .snapshot = [this, load](RequestContext& request) {
            return (this->*load)(request);
        },
        .update = [this, load, topic](RequestContext& request, const ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
            if (!touches(changes, topic, scope_.nodeId)) {
                co_return std::nullopt;
            }
            co_return co_await (this->*load)(request);
        },
        .scopeKey = std::move(key),
    };
}

ruvia::task<std::string> EdgeLiveQuery::inventory(RequestContext& request) {
    co_await requireQuery(request);
    auto nodes = co_await EdgeInventoryService::inventory(request);
    ChangeSet::Ids withRoutes;
    auto payload = inventory_.assignList(nodeRows(nodes, withRoutes));
    vpnNodes_ = std::move(withRoutes);
    co_return payload;
}

ruvia::task<std::optional<std::string>> EdgeLiveQuery::updateInventory(RequestContext& request, const ChangeSet& changes) {
    co_await requireQuery(request);
    const auto ids = co_await EdgeInventoryService::changedNodeIds(request, changes, vpnNodes_);
    if (!ids) {
        co_return co_await inventory(request);
    }
    if (ids->empty()) {
        co_return std::nullopt;
    }
    const auto changed = co_await EdgeInventoryService::inventory(request, *ids);
    ChangeSet::Ids withRoutes;
    auto answer = inventory_.answer(*ids, nodeRows(changed, withRoutes));
    if (answer.outcome == LiveCollection::Outcome::Snapshot) {
        co_return co_await inventory(request);
    }
    for (const auto& id : *ids) {
        vpnNodes_.erase(id);
    }
    vpnNodes_.merge(withRoutes);
    if (answer.outcome == LiveCollection::Outcome::Unchanged) {
        co_return std::nullopt;
    }
    co_return std::move(answer.payload);
}

ruvia::task<std::string> EdgeLiveQuery::detail(RequestContext& request) {
    co_await requireQuery(request);
    auto node = co_await EdgeInventoryService::detail(request, scope_.nodeId);
    detailGroup_ = node.get<"groupId">()->view();
    co_return ruvia::to_json(service::common::dataResponse(std::move(node)));
}

ruvia::task<std::string> EdgeLiveQuery::dtu(RequestContext& request) {
    co_await requireQuery(request);
    co_return ruvia::to_json(service::common::dataResponse(co_await DtuService::dtuChannels(request, scope_.nodeId)));
}

ruvia::task<std::string> EdgeLiveQuery::logs(RequestContext& request) {
    co_await requireQuery(request);
    LogsQuery query{};
    query.set<"limit">(scope_.limit);
    if (scope_.level) {
        query.set<"level">(*scope_.level);
    }
    if (scope_.source) {
        query.set<"source">(*scope_.source);
    }
    co_return ruvia::to_json(service::common::dataResponse(co_await LogService::logSnapshot(request, scope_.nodeId, query)));
}

ruvia::task<std::string> EdgeLiveQuery::loadIo(RequestContext& request) {
    co_await requireQuery(request);
    auto state = co_await IoService::ioState(request, scope_.nodeId);
    boundDevices_.clear();
    for (const auto& channel : state.get<"channels">()) {
        for (const auto& binding : channel.get<"bindings">()) {
            boundDevices_.emplace(binding.get<"deviceId">().view());
        }
    }
    co_return ruvia::to_json(service::common::dataResponse(std::move(state)));
}

ruvia::task<std::string> EdgeLiveQuery::io(RequestContext& request) {
    ioPayload_ = co_await loadIo(request);
    co_return ioPayload_;
}

ruvia::task<std::optional<std::string>> EdgeLiveQuery::updateIo(RequestContext& request, const ChangeSet& changes) {
    const auto* devices = changes.find(topic::kDevice);
    const bool boundDeviceChanged = devices && (!*devices || touchesAny(**devices, boundDevices_));
    if (!touches(changes, topic::kEdgeIo, scope_.nodeId) && !touches(changes, topic::kEdge, scope_.nodeId) && !boundDeviceChanged) {
        co_return std::nullopt;
    }
    auto next = co_await loadIo(request);
    if (next == ioPayload_) {
        co_return std::nullopt;
    }
    ioPayload_ = next;
    co_return next;
}

ruvia::task<std::string> EdgeLiveQuery::vpn(RequestContext& request) {
    co_await requireQuery(request);
    networks_ = co_await EdgeInventoryService::nodeNetworks(request, scope_.nodeId);
    co_return ruvia::to_json(service::common::dataResponse(co_await EdgeInventoryService::vpnState(request, scope_.nodeId)));
}

ruvia::task<std::optional<std::string>> EdgeLiveQuery::updateVpn(RequestContext& request, const ChangeSet& changes) {
    // A VPN change applies both when a peer was removed and when it was added.
    if (touches(changes, topic::kEdge, scope_.nodeId)) {
        co_return co_await vpn(request);
    }
    const auto* ids = changes.find(topic::kVpn);
    if (!ids) {
        co_return std::nullopt;
    }
    if (!*ids || touchesAny(**ids, networks_)) {
        co_return co_await vpn(request);
    }
    auto current = co_await EdgeInventoryService::nodeNetworks(request, scope_.nodeId);
    if (!touchesAny(**ids, current)) {
        co_return std::nullopt;
    }
    co_await requireQuery(request);
    networks_ = std::move(current);
    co_return ruvia::to_json(service::common::dataResponse(co_await EdgeInventoryService::vpnState(request, scope_.nodeId)));
}

} // namespace service::edge_node
