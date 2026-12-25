#pragma once

#include <chrono>

#include <ruvia/context.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/http/http.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/worker/port.h"

namespace service::common {

struct VpnControlPort final {
    void (*trackReservation)(ruvia::context&, std::chrono::steady_clock::time_point){};
    ruvia::task<Result<void>> (*syncEdgeRoutes)(ruvia::context&, const service::message::vpn::EdgeRouteSync&){};
    ruvia::task<Result<service::message::vpn::RuntimeStatus>> (*reconcile)(ruvia::context&){};
    ruvia::task<Result<service::message::vpn::RuntimeStatus>> (*reconcileFromWorker)(ruvia::web_worker_context&){};
    ruvia::task<void> (*notifyEdgeCapability)(ruvia::web_worker_context&, const service::message::vpn::EdgeCapability&){};
    ruvia::task<void> (*notifyEdgeConfigResult)(ruvia::web_worker_context&, const service::message::vpn::EdgeConfigResult&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return trackReservation && syncEdgeRoutes && reconcile && reconcileFromWorker && notifyEdgeCapability && notifyEdgeConfigResult;
    }
};

} // namespace service::common
