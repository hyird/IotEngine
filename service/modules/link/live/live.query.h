#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/middleware/live/live.stream.h"
#include "service/middleware/request_context.h"
#include "service/modules/link/link.types.h"
#include "service/modules/link/query/query.service.h"

namespace service::link {

class LinkLiveQuery final {
  public:
    static ruvia::task<void> serve(ruvia::stream_context& c, const LinkListQuery& query, const LinkEventsQuery& eventsQuery);
    static ruvia::task<service::common::Result<void>> updateScope(service::middleware::RequestContext& request, std::string_view sessionId, const LinkEventsScopeBody& body);

  private:
    explicit LinkLiveQuery(const LinkListQuery& query);
    std::vector<service::middleware::LiveChannel> channels(std::string_view debugLinkId);
    ruvia::task<std::vector<service::middleware::LiveChannel>> resolve(std::string_view scopeJson);
    ruvia::task<service::common::Result<std::string>> snapshot(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::optional<std::string>>> update(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes);
    ruvia::task<service::common::Result<std::string>> packets(service::middleware::RequestContext& request);

    const LinkListQuery& defaults_;
    LinkFilter filter_;
    service::middleware::LiveCollection visible_{ true };
    std::string debugLinkId_;
};

} // namespace service::link
