#pragma once

#include <exception>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>
#include <ruvia/task_group.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"

namespace service::vpn {

// Bound to one connected desktop Peer. The requesting coroutine owns the
// context until close() has joined the renewal and posted Worker cleanup.
class VpnDesktopSessionService final {
  public:
    VpnDesktopSessionService(service::middleware::RequestContext& request, std::string_view peerId);
    ruvia::task<service::common::Result<void>> open() &;
    service::common::Result<void> checkRenewal() const;
    ruvia::task<void> close() &;

  private:
    ruvia::task<void> renewUntilStopped();
    ruvia::task<service::common::Result<void>> writeLease(service::middleware::RequestContext& c, std::string_view action) const;

    service::middleware::RequestContext& request_;
    std::string_view peerId_;
    std::string connectionId_;
    ruvia::task_group renewals_;
    std::exception_ptr renewalFailure_;
    std::optional<service::common::DomainError> renewalError_;
};

} // namespace service::vpn
