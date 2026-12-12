#include "service/modules/vpn/vpn.service.h"

namespace service::vpn {

ruvia::task<void> VpnService::closeDesktopSessionOnWorker(ruvia::web_worker_context& c, std::string_view peerId, std::string_view connectionId) {
    using Peer = service::vpn::entities::VpnPeerEntity;
    const auto key = service::message::vpn::desktopSessionKey(peerId);
    // A late close removes only its own connection, including after reconnect.
    (void)co_await ruvia::redis(c).zrem(key, connectionId);
    auto touchBuilder = ruvia::db(c).template repository<Peer>().update_builder();
    touchBuilder
        .set(Peer::column<"updated_at">().set_now())
        .where(ruvia::db_expr::column(Peer::column_name<"id">()) == ruvia::db_expr::value(peerId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(Peer::column_name<"status">()) == "active");
    if ((co_await touchBuilder.execute()).affected_rows() > 0) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
    co_await reconcileHub(c);
}

void VpnService::requireUuid(std::string_view id, std::string_view message) {
    service::common::requireUuid(21001, id, message);
}

} // namespace service::vpn
