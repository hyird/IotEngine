#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class EdgeInventoryService final {
  public:
    static ruvia::task<service::common::Result<ruvia::model_boxed_array<EdgeNodeDto>>> inventory(service::middleware::RequestContext& c);

    // Inventory rows of `ids` that still exist (same row shape as inventory()).
    static ruvia::task<service::common::Result<ruvia::model_boxed_array<EdgeNodeDto>>> inventory(service::middleware::RequestContext& c, const service::message::live::ChangeSet::Ids& ids);

    // Node ids whose inventory row may differ after `changes`. nullopt: a change
    // is not entity-scoped and the whole inventory must be resent. `vpnNodes`
    // are nodes last shown with VPN routes; a removed peer is no longer found
    // through its network, so they are re-read on every VPN change.
    static ruvia::task<std::optional<service::message::live::ChangeSet::Ids>> changedNodeIds(
        service::middleware::RequestContext& c,
        const service::message::live::ChangeSet& changes,
        const service::message::live::ChangeSet::Ids& vpnNodes
    );

    // VPN networks in which `nodeId` holds a peer.
    static ruvia::task<service::message::live::ChangeSet::Ids> nodeNetworks(
        service::middleware::RequestContext& c,
        std::string_view nodeId
    );

    static ruvia::task<service::common::Result<EdgeVpnStateDto>> vpnState(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<service::common::Result<EdgePageDto>> list(
        service::middleware::RequestContext& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> keyword,
        std::optional<std::string_view> status,
        std::optional<std::string_view> groupId
    );

    static ruvia::task<service::common::Result<EdgeNodeDto>> detail(service::middleware::RequestContext& c, std::string_view id);

  private:
    // Edge nodes holding a VPN peer in one of `networks`.
    static ruvia::task<service::message::live::ChangeSet::Ids> networkNodes(
        service::middleware::RequestContext& c,
        const service::message::live::ChangeSet::Ids& networks
    );
};

} // namespace service::edge_node
