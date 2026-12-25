#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/middleware/live/live.channel.h"
#include "service/middleware/live/live.collection.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

// One page connection owns this query. Scope changes replace the channels,
// not the inventory baseline or the bindings of a retained detail view.
class EdgeLiveQuery final {
  public:
    EdgeLiveQuery() = default;
    EdgeLiveQuery(const EdgeLiveQuery&) = delete;
    EdgeLiveQuery& operator=(const EdgeLiveQuery&) = delete;

    static service::common::Result<void> validateScope(const EdgeEventsScopeBody& body);
    static std::vector<std::string> topics();
    service::common::Result<std::vector<service::middleware::LiveChannel>> initialChannels(const EdgeEventsQuery& scope, const LogsQuery& logs) &;
    ruvia::task<std::vector<service::middleware::LiveChannel>> resolve(std::string_view scopeJson) &;

  private:
    struct Scope {
        std::string nodeId;
        bool io{};
        bool dtu{};
        bool logs{};
        bool vpn{};
        std::int64_t limit = kDefaultLogsLimit;
        std::optional<std::string> level;
        std::optional<std::string> source;
    };

    std::vector<service::middleware::LiveChannel> channels(Scope scope);
    service::middleware::LiveChannel nodeChannel(
        std::string event,
        std::string_view topic,
        std::string key,
        ruvia::task<service::common::Result<std::string>> (EdgeLiveQuery::*load)(service::middleware::RequestContext&)
    );

    ruvia::task<service::common::Result<std::string>> inventory(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::optional<std::string>>> updateInventory(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes);
    ruvia::task<service::common::Result<std::string>> detail(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::string>> dtu(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::string>> logs(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::string>> loadIo(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::string>> io(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::optional<std::string>>> updateIo(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes);
    ruvia::task<service::common::Result<std::string>> vpn(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::optional<std::string>>> updateVpn(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes);

    Scope scope_;
    service::middleware::LiveCollection inventory_;
    service::message::live::ChangeSet::Ids vpnNodes_;
    service::message::live::ChangeSet::Ids networks_;
    service::message::live::ChangeSet::Ids boundDevices_;
    std::string detailGroup_;
    std::string ioPayload_;
};

} // namespace service::edge_node
