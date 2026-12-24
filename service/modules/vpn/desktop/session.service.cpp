#include "service/modules/vpn/desktop/session.service.h"

#include <chrono>
#include <stdexcept>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/completion.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/vpn/control.internal.h"
#include "service/modules/vpn/desktop/config.service.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"

namespace service::vpn {

namespace {
ruvia::task<void> closeDesktopSessionOnWorker(ruvia::web_worker_context& c, std::string_view peerId, std::string_view connectionId) {
    using Peer = entities::VpnPeerEntity;
    const auto key = service::message::vpn::desktopSessionKey(peerId);
    // A late close removes only its own connection, including after reconnect.
    if (!(co_await ruvia::redis(c).zrem(key, connectionId))) {
        co_return;
    }
    auto touchBuilder = ruvia::db(c).repository<Peer>().update_builder();
    touchBuilder
        .set(Peer::column<"updated_at">().set_now())
        .where(ruvia::db_expr::column(Peer::column_name<"id">()) == ruvia::db_expr::value(peerId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(Peer::column_name<"status">()) == "active")
        .returning({ Peer::column<"network_id">().select() });
    if (const auto id = co_await touchBuilder.get_scalar<std::string>()) {
        common::changed(c, message::live::topic::kVpn, *id);
    }
    const auto& port = service::common::requirePort<service::common::VpnControlPort>(c, "VPN control port is not registered");
    (void)co_await port.reconcileFromWorker(c);
}
} // namespace

VpnDesktopSessionService::VpnDesktopSessionService(service::middleware::RequestContext& request, std::string_view peerId) : request_(request), peerId_(peerId), renewals_(request.worker()) {}

ruvia::task<void> VpnDesktopSessionService::writeLease(service::middleware::RequestContext& c, std::string_view action) const {
    const auto key = service::message::vpn::desktopSessionKey(peerId_);
    const auto duration = std::to_string(service::message::vpn::kDesktopSessionLeaseMs);
    const std::string_view keys[]{ key };
    const std::string_view arguments[]{ connectionId_, duration, action };
    static const ruvia::redis_script script{ entities::kRenewDesktopSessionScript };
    const auto reply = co_await redis(c).eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("desktop VPN session lease", reply);
    }
    if (reply.integer() != 1) {
        service::common::fail(kNotFoundErrorCode, "Windows VPN 会话已失效", 404);
    }
}

ruvia::task<void> VpnDesktopSessionService::open() & {
    auto& c = request_;
    co_await VpnDesktopConfigService::requireReady(c, peerId_);
    connectionId_ = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    co_await writeLease(c, "open");
    std::exception_ptr failure;
    try {
        // Reclaim may have sampled an empty session set immediately before
        // our open. Either it wins and this open fails, or our touch fences it.
        using Peer = entities::VpnPeerEntity;
        auto touch = db(c).repository<Peer>().update_builder();
        touch.set(Peer::column<"updated_at">().set(ruvia::pg_expr::clock_timestamp()))
            .where(Peer::column<"id">() == peerId_)
            .and_where(Peer::column<"user_id">() == c.userId)
            .and_where(Peer::column<"status">() == "active")
            .returning({ Peer::column<"network_id">().select() });
        const auto networkId = co_await touch.get_scalar<std::string>();
        if (!networkId) {
            service::common::fail(kNotFoundErrorCode, "Windows VPN 配置不存在或不属于当前用户", 404);
        }
        common::changed(c, message::live::topic::kVpn, *networkId);
        co_await reconcileHub(c);
        renewals_.spawn(renewUntilStopped());
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure) {
        co_await close();
        std::rethrow_exception(failure);
    }
}

ruvia::task<void> VpnDesktopSessionService::renewUntilStopped() {
    try {
        // Handle options replace tokens: retain both disconnect and explicit stop.
        const ruvia::stop_group stop({ request_.stop_token(), renewals_.token() });
        service::middleware::RequestContext renewal(request_.connection(), request_.userId, stop.token());
        while (!renewal.stop.stop_requested()) {
            (void)co_await ruvia::sleep_for(renewal.worker(), std::chrono::seconds(15), renewal.stop);
            if (renewal.stop.stop_requested()) {
                break;
            }
            // Redis resource maintenance only: no business query or Edge traffic.
            co_await writeLease(renewal, "renew");
        }
    } catch (...) {
        renewalFailure_ = std::current_exception();
    }
}

void VpnDesktopSessionService::checkRenewal() const {
    if (renewalFailure_) {
        std::rethrow_exception(renewalFailure_);
    }
}

ruvia::task<void> VpnDesktopSessionService::close() & {
    renewals_.request_stop();
    co_await renewals_.join();
    // Use the accepting Worker, independent of request cancellation. Expiry is
    // the fallback when the Worker is stopping or Redis is unavailable.
    auto& c = request_;
    auto [complete, done] = service::infra::makeWorkerCompletion<std::exception_ptr>(c.worker());
    const auto posted = c.worker_state<ruvia::web_worker_ref>().post(
        [complete = std::move(complete), peerId = std::string(peerId_), connectionId = std::move(connectionId_)](ruvia::web_worker_context& worker) mutable -> ruvia::task<void> {
            std::exception_ptr failure;
            try {
                co_await closeDesktopSessionOnWorker(worker, peerId, connectionId);
            } catch (...) {
                failure = std::current_exception();
            }
            if (!complete.complete(failure) && failure) {
                std::rethrow_exception(failure);
            }
        }
    );
    if (posted.status() == ruvia::post_status::stopping) {
        co_return;
    }
    if (!posted.accepted()) {
        throw std::runtime_error("Worker rejected desktop VPN session cleanup");
    }
    auto result = co_await done.wait();
    if (result.status() != ruvia::wait_status::worker_stopping) {
        if (auto failure = std::move(result).take_value()) {
            std::rethrow_exception(failure);
        }
    }
}

} // namespace service::vpn
