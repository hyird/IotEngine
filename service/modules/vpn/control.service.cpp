#include "service/common/vpn/vpn.port.h"
#include "service/modules/vpn/control.internal.h"

namespace service::vpn {

ruvia::task<void> reconcileHub(service::middleware::RequestContext& c) {
    const auto& port = service::common::requirePort<service::common::VpnControlPort>(c, "VPN control port is not registered");
    (void)co_await port.reconcile(service::common::connectionContext(c));
}

} // namespace service::vpn
