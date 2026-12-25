#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/middleware/live/live.stream.h"
#include "service/middleware/request_context.h"

namespace service::vpn {

// One query per SSE connection; its callbacks borrow the query until serve returns.
class VpnDesktopLiveQuery final {
  public:
    explicit VpnDesktopLiveQuery(std::string_view peerId);
    ruvia::task<void> serve(service::middleware::EventStreamRequest live, std::string userId) &;

  private:
    ruvia::task<service::common::Result<std::string>> snapshot(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::optional<std::string>>> update(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes);

    std::string peerId_;
    std::string networkId_;
    service::message::live::ChangeSet::Ids edgeNodeIds_;
};

} // namespace service::vpn
