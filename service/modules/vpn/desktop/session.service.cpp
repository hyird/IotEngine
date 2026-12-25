#include "service/modules/vpn/desktop/session.service.h"

#include <chrono>
#include <optional>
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
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/entities/vpn.entity.h"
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
    using Peer = service::entities::VpnPeerEntity;
    const auto key = service::message::vpn::desktopSessionKey(peerId);
    // A late close removes only its own connection, including after reconnect.
    if (!(co_await ruvia::redis(c).zrem(key, connectionId))) {
        co_return;
    }
    auto touchBuilder = ruvia::db(c).repository<Peer>().update_builder();
    touchBuilder
        .set(Peer::column<"updated_at">().set_now())
        .where(ruvia::db_expr::column(Peer::column_name<"id">()) == ruvia::db_expr::value(peerId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(Peer::column_name<"status">()) == "active");
    (void)co_await touchBuilder.execute();
    const auto& port = c.worker_state<service::common::VpnControlPort>();
    if (!port) {
        throw std::runtime_error("VPN control port is not registered");
    }
    if (auto reconciled = co_await port.reconcileFromWorker(c); !reconciled) {
        throw std::runtime_error(reconciled.error().message);
    }
}
} // namespace

VpnDesktopSessionService::VpnDesktopSessionService(service::middleware::RequestContext& request, std::string_view peerId) : request_(request), peerId_(peerId), renewals_(request.worker()) {}

ruvia::task<service::common::Result<void>> VpnDesktopSessionService::writeLease(service::middleware::RequestContext& c, std::string_view action) const {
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
        co_return service::common::err(kNotFoundErrorCode, "Windows VPN 会话已失效", 404);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> VpnDesktopSessionService::open() & {
    auto& c = request_;
    if (auto ready = co_await VpnDesktopConfigService::requireReady(c, peerId_); !ready) {
        co_return service::common::err(std::move(ready.error()));
    }
    connectionId_ = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    if (auto leased = co_await writeLease(c, "open"); !leased) {
        co_return service::common::err(std::move(leased.error()));
    }
    std::exception_ptr failure;
    std::optional<service::common::DomainError> businessFailure;
    try {
        // Reclaim may have sampled an empty session set immediately before
        // our open. Either it wins and this open fails, or our touch fences it.
        using Peer = service::entities::VpnPeerEntity;
        auto touch = db(c).repository<Peer>().update_builder();
        touch.set(Peer::column<"updated_at">().set(ruvia::pg_expr::clock_timestamp()))
            .where(Peer::column<"id">() == peerId_)
            .and_where(Peer::column<"user_id">() == c.userId)
            .and_where(Peer::column<"status">() == "active");
        if (!(co_await touch.execute()).affected_rows()) {
            businessFailure = service::common::DomainError::of(kNotFoundErrorCode, "Windows VPN 配置不存在或不属于当前用户", 404);
        } else if (auto reconciled = co_await reconcileHub(c); !reconciled) {
            businessFailure = std::move(reconciled.error());
        } else {
            // updated_at fences reclaim but is not part of any desktop configuration.
            renewals_.spawn(renewUntilStopped());
        }
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure) {
        co_await close();
        std::rethrow_exception(failure);
    }
    if (businessFailure) {
        co_await close();
        co_return service::common::err(std::move(*businessFailure));
    }
    co_return service::common::Result<void>{};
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
            if (auto renewed = co_await writeLease(renewal, "renew"); !renewed) {
                renewalError_ = std::move(renewed.error());
                break;
            }
        }
    } catch (...) {
        renewalFailure_ = std::current_exception();
    }
}

service::common::Result<void> VpnDesktopSessionService::checkRenewal() const {
    if (renewalFailure_) {
        std::rethrow_exception(renewalFailure_);
    }
    if (renewalError_) {
        return service::common::err(*renewalError_);
    }
    return {};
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
