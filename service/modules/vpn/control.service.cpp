#include "service/common/vpn/vpn.port.h"
#include "service/modules/vpn/control.internal.h"

namespace service::vpn {

ruvia::task<void> reconcileHub(service::middleware::RequestContext& c) {
    const auto& port = service::common::requirePort<service::common::VpnControlPort>(c, "VPN control port is not registered");
    (void)co_await port.reconcile(service::common::connectionContext(c));
}

ruvia::task<void> queueEdgeConfig(service::middleware::RequestContext& c, std::string_view peerId) {
    return service::common::requirePort<service::common::VpnControlPort>(c, "VPN control port is not registered")
        .queueEdgeConfig(service::common::connectionContext(c), peerId, c.userId);
}

} // namespace service::vpn
