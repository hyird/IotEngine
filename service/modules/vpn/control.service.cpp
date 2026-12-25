#include "service/common/vpn/vpn.port.h"
#include "service/modules/vpn/control.internal.h"

namespace service::vpn {

ruvia::task<service::common::Result<void>> reconcileHub(service::middleware::RequestContext& c) {
    const auto& port = c.worker_state<service::common::VpnControlPort>();
    if (!port) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "VPN control port is not registered", 503);
    }
    if (auto reconciled = co_await port.reconcile(service::common::connectionContext(c)); !reconciled) {
        co_return service::common::err(std::move(reconciled.error()));
    }
    co_return service::common::Result<void>{};
}

} // namespace service::vpn
