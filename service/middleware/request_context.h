#pragma once

#include <any>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_installer.h>
#include <ruvia/http_client.h>
#include <ruvia/redis_executor.h>

#include "service/common/http/http.h"

namespace service::middleware {

// Authorization facts belong to one SSE connection, never to its Worker.
// Invalidating also prevents an in-flight query from caching a stale answer.
class AuthorizationCache final {
  public:
    void invalidate() {
        values_.clear();
        ++generation_;
    }

    [[nodiscard]] std::uint64_t generation() const { return generation_; }

    template <typename Value, typename Load>
    ruvia::task<Value> get(std::string key, Load load) {
        for (;;) {
            if (const auto found = values_.find(key); found != values_.end()) {
                co_return std::any_cast<Value>(found->second);
            }
            const auto generation = generation_;
            Value value = co_await load();
            if (generation != generation_) {
                continue;
            }
            if constexpr (service::common::kIsResult<Value>) {
                if (!value) {
                    co_return value;
                }
            }
            values_.insert_or_assign(std::move(key), value);
            co_return value;
        }
    }

  private:
    std::map<std::string, std::any, std::less<>> values_;
    std::uint64_t generation_ = 0;
};

struct RequestDeviceActorSnapshot final {
    std::string userId;
    std::string departmentPath;
    bool superadmin{};
    bool canEdit{};
    bool canDelete{};
    bool canShare{};
    bool canCommand{};
    bool canGroupShare{};
};

// Single-request authorization facts resolved during this HTTP request;
// strictly bound to AuthMiddleware's coroutine frame and never shared across requests.
struct RequestAclSnapshot final {
    std::string userId;
    std::string departmentId;
    std::string departmentPath;
    bool superadmin{};
};

struct RequestAclSlot final {
    mutable std::optional<RequestAclSnapshot> value;
    mutable std::optional<RequestDeviceActorSnapshot> deviceActor;
};

// Each operation binds its actor identity and cancellation scope on the accepting Worker.
class RequestContext {
  public:
    template <typename Host>
    RequestContext(Host& connection, std::string actorId)
        : RequestContext(connection, std::move(actorId), connection.stop_token()) {}

    template <typename Host>
    RequestContext(Host& connection, std::string actorId, ruvia::stop_token cancellation)
        : userId(std::move(actorId)), stop(std::move(cancellation)), connection_(&connection) {}

    friend ruvia::db_executor db(const RequestContext& request) {
        return std::visit([](auto* host) {
                   return ruvia::db(*host);
               },
                          request.connection_)
            .with_options({ .stop_token_ = request.stop });
    }

    friend ruvia::redis_executor redis(const RequestContext& request) {
        return std::visit([](auto* host) {
                   return ruvia::redis(*host);
               },
                          request.connection_)
            .with_options({ .stop_token_ = request.stop });
    }

    auto http_client(std::string_view alias) const {
        return std::visit([alias](auto* host) {
                   return host->http_client(alias);
               },
                          connection_)
            .with_options({ .stop_token_ = stop });
    }

    // Borrow the connection's stable capability through this operation's awaits.
    const ruvia::worker_ref& worker() const& noexcept {
        return std::visit([](auto* host) -> const auto& {
            return host->worker();
        },
                          connection_);
    }

    const ruvia::worker_ref& worker() const&& = delete;

    template <typename State>
    State& worker_state() const {
        return std::visit([](auto* host) -> State& {
            return host->template worker_state<State>();
        },
                          connection_);
    }

    auto stop_token() const { return stop; }

    // HTTP-only feature ports must never receive an upgraded connection.
    [[nodiscard]] ruvia::context& connection() const { return *std::get<ruvia::context*>(connection_); }

    const auto& env() const {
        return std::visit([](auto* host) -> const auto& {
            return host->env();
        },
                          connection_);
    }

    // Plain requests do not cache across events; live requests borrow their connection cache.
    void shareAuthorization(AuthorizationCache& cache) { authorizations_ = &cache; }

    // Single-request ACL snapshot (plain HTTP only; SSE relies on AuthorizationCache).
    [[nodiscard]] const RequestAclSnapshot* requestAcl(std::string_view targetUserId) const noexcept {
        if (authorizations_ != nullptr || !std::holds_alternative<ruvia::context*>(connection_)) {
            return nullptr;
        }
        const auto* slot = std::get<ruvia::context*>(connection_)->state().try_get<RequestAclSlot>();
        return slot && slot->value && slot->value->userId == targetUserId ? &*slot->value : nullptr;
    }

    void bindRequestAcl(RequestAclSnapshot snapshot) const {
        if (authorizations_ != nullptr || !std::holds_alternative<ruvia::context*>(connection_)) {
            return;
        }
        if (const auto* slot = std::get<ruvia::context*>(connection_)->state().try_get<RequestAclSlot>()) {
            slot->value = std::move(snapshot);
        }
    }

    [[nodiscard]] const RequestDeviceActorSnapshot* requestDeviceActor(std::string_view targetUserId) const noexcept {
        if (authorizations_ != nullptr || !std::holds_alternative<ruvia::context*>(connection_)) {
            return nullptr;
        }
        const auto* slot = std::get<ruvia::context*>(connection_)->state().try_get<RequestAclSlot>();
        return slot && slot->deviceActor && slot->deviceActor->userId == targetUserId ? &*slot->deviceActor : nullptr;
    }

    void bindRequestDeviceActor(RequestDeviceActorSnapshot snapshot) const {
        if (authorizations_ != nullptr || !std::holds_alternative<ruvia::context*>(connection_)) {
            return;
        }
        if (const auto* slot = std::get<ruvia::context*>(connection_)->state().try_get<RequestAclSlot>()) {
            slot->deviceActor = std::move(snapshot);
        }
    }

    template <typename Value, typename Load>
    ruvia::task<Value> authorization(std::string key, Load load) {
        if (authorizations_ == nullptr) {
            co_return co_await load();
        }
        co_return co_await authorizations_->get<Value>(std::move(key), std::move(load));
    }

    std::string userId;
    ruvia::stop_token stop;

  private:
    std::variant<ruvia::context*, ruvia::upgraded_context*> connection_;
    AuthorizationCache* authorizations_ = nullptr;
};

// Bound by authentication middleware for this request only. The query runs
// on the connection's Worker and owns no cross-request mutable state.
struct AuthenticatedUserSnapshot {
    std::function<ruvia::task<service::common::Result<std::string>>(RequestContext&)> query;
};

} // namespace service::middleware
