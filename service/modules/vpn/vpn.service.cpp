#include "service/modules/vpn/vpn.service.h"

namespace service::vpn {

ruvia::task<void> VpnService::closeDesktopSessionOnWorker(ruvia::web_worker_context& c, std::string_view peerId, std::string_view connectionId) {
    using Peer = service::vpn::entities::VpnPeerEntity;
    const auto key = service::message::vpn::desktopSessionKey(peerId);
    const std::string_view keys[]{ key };
    const std::string_view arguments[]{ connectionId };
    // A late close removes only its own connection, including after reconnect.
    const auto reply = co_await ruvia::redis(c).eval("return redis.call('ZREM',KEYS[1],ARGV[1])", keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("close desktop VPN session", reply);
    }
    auto touchBuilder = ruvia::db(c).template repository<Peer>().update_builder();
    touchBuilder
        .set({ Peer::column_name<"updated_at">(), ruvia::db_expr::now() })
        .where(ruvia::db_expr::column(Peer::column_name<"id">()) == ruvia::db_expr::value(peerId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(Peer::column_name<"status">()) == "active");
    if ((co_await touchBuilder.execute()).affected_rows() > 0) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
    co_await reconcileHub(c);
}

std::int64_t VpnService::integer(std::string_view value, std::int64_t fallback) {
    std::int64_t result{};
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
    return error == std::errc{} && end == value.data() + value.size() ? result : fallback;
}

void VpnService::requireUuid(std::string_view id, std::string_view message) {
    service::common::requireUuid(21001, id, message);
}

} // namespace service::vpn
