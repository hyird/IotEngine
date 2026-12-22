#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/port.h"
#include "service/common/vpn/vpn.message.h"

namespace service::common {

struct VpnControlPort final {
    ruvia::task<void> (*queueEdgeConfig)(ruvia::context&, std::string_view, std::string_view){};
    ruvia::task<void> (*syncEdgeRoutes)(ruvia::context&, const service::message::vpn::EdgeRouteSync&){};
    ruvia::task<service::message::vpn::RuntimeStatus> (*reconcile)(ruvia::context&){};
    ruvia::task<service::message::vpn::RuntimeStatus> (*reconcileFromWorker)(ruvia::web_worker_context&){};
    ruvia::task<void> (*removePeer)(ruvia::context&, std::string_view){};
    ruvia::task<void> (*notifyEdgeCapability)(ruvia::web_worker_context&, const service::message::vpn::EdgeCapability&){};
    ruvia::task<void> (*notifyEdgeConfigResult)(ruvia::web_worker_context&, const service::message::vpn::EdgeConfigResult&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return queueEdgeConfig != nullptr;
    }
};

} // namespace service::common
