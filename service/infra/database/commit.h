#pragma once

#include <cstdint>
#include <exception>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>

#include <ruvia/db_executor.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_repository.h>
#include <ruvia/db_result.h>
#include <ruvia/db_transaction.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/http/http.h"

namespace service::infra::database {

// 仅限允许断电丢失的采集和心跳。true 将设置限制在当前事务，不改变池连接的后续提交。
inline constexpr std::string_view kDeferFlush = "SELECT set_config('synchronous_commit', 'off', true)";

// 仅在写回调已结束、COMMIT 可能已发出时使用。服务端明确拒绝提交不属于回包丢失。
inline bool commitUncertain(const std::exception_ptr& failure) noexcept {
    try {
        std::rethrow_exception(failure);
    } catch (const ruvia::db_error& error) {
        return error.code() != ruvia::backend_error_code::command_failed;
    } catch (...) {
        return true;
    }
}

// 新行在 COMMIT 前不可见，不能用它自身的行锁判断事务是否已经结束。
// 没有已锁定的父行时，随实际写入返回顶层 XID，不另发查询。
class CommitId final {
  public:
    static ruvia::db_selection selection() {
        return ruvia::db_expr::call("pg_current_xact_id").cast(ruvia::db_data_type::text).as("xid");
    }

    template <typename Entity>
    ruvia::task<bool> execute(ruvia::db_write_query_builder<Entity>& write) {
        write.returning({ selection() });
        auto id = co_await write.template get_scalar<std::string>();
        if (!id) {
            co_return false;
        }
        observe(std::move(*id));
        co_return true;
    }

    void observe(std::string id) { id_ = std::move(id); }

    const std::string& value() const { return id_; }

  private:
    std::string id_;
};

// 封装 db.in_transaction：当回调返回 Result<T> 且为错误时自动执行 tx.rollback()，防止遗漏回滚。
template <typename Executor, typename Write>
auto inTransaction(Executor& executor, Write write, ruvia::db_transaction_options options = {})
    -> ruvia::task<ruvia::db_transaction_result_t<Write>> {
    using RawResult = ruvia::db_transaction_result_t<Write>;
    if constexpr (service::common::kIsResult<RawResult>) {
        co_return co_await executor.in_transaction(
            [write = std::move(write)](ruvia::db_transaction& tx) mutable -> ruvia::task<RawResult> {
                auto outcome = co_await write(tx);
                if (!outcome) {
                    co_await tx.rollback();
                }
                co_return outcome;
            },
            options
        );
    } else {
        co_return co_await executor.in_transaction(std::move(write), options);
    }
}

namespace detail {
struct LockedRow final {
    std::string_view table;
    std::string_view column;
    std::string_view id;
};

using Witness = std::variant<LockedRow, std::int64_t, CommitId*>;

template <typename Context>
struct Boundary final {
    Context& context;
    Witness witness;
};

ruvia::task<bool> settle(const ruvia::web_worker_ref& worker, Witness witness);
} // namespace detail

// 只选原事务已锁住的既有行。用主键定位，不用可能在事务中改变的状态过滤。
template <typename Entity, typename Context>
auto onRow(Context& context, std::string_view id) {
    return detail::Boundary<Context>{ context, detail::LockedRow{ Entity::table_name(), Entity::template column_name<"id">(), id } };
}

template <typename Context>
auto onLock(Context& context, std::int64_t key) {
    return detail::Boundary<Context>{ context, key };
}

template <typename Context>
auto onCommit(Context& context, CommitId& id) {
    return detail::Boundary<Context>{ context, &id };
}

template <typename Context>
ruvia::task<bool> awaitSettlement(detail::Boundary<Context> target) {
    return detail::settle(target.context.template worker_state<ruvia::web_worker_ref>(), target.witness);
}

namespace detail {
// notify 只能激活基于库内事实的重读，不能直接执行外部动作或发出成功回执。
// 支持返回普通值、void 或 service::common::Result<T>；当返回 Result 错误时自动回滚事务并跳过通知与结算。
template <bool OnSuccess, typename Context, typename Write, typename Notify>
ruvia::task<ruvia::db_transaction_result_t<Write>> commit(Boundary<Context> target, Write write, Notify notify, ruvia::db_transaction_options options) {
    using ruvia::db;
    using RawResult = ruvia::db_transaction_result_t<Write>;
    if constexpr (service::common::kIsResult<RawResult>) {
        using ValueType = typename RawResult::value_type;
        std::optional<std::conditional_t<std::is_void_v<ValueType>, bool, ValueType>> prepared;
        std::optional<service::common::DomainError> businessFailure;
        const auto signal = [&] {
            if constexpr (std::is_void_v<ValueType>) {
                notify();
            } else {
                notify(std::as_const(*prepared));
            }
        };
        std::exception_ptr failure;
        try {
            co_await db(target.context).in_transaction([&](ruvia::db_transaction& tx) -> ruvia::task<void> {
                prepared.reset();
                businessFailure.reset();
                if (const auto* id = std::get_if<CommitId*>(&target.witness)) {
                    **id = {};
                }
                auto outcome = co_await write(tx);
                if (!outcome) {
                    businessFailure.emplace(std::move(outcome.error()));
                    co_await tx.rollback();
                    co_return;
                }
                if constexpr (std::is_void_v<ValueType>) {
                    prepared.emplace(true);
                } else {
                    prepared.emplace(std::move(*outcome));
                }
            },
                                                       options);
        } catch (...) {
            failure = std::current_exception();
        }
        if (failure) {
            if (prepared && commitUncertain(failure) && co_await awaitSettlement(target)) {
                signal();
            }
            std::rethrow_exception(failure);
        }
        if (businessFailure) {
            co_return service::common::err(std::move(*businessFailure));
        }
        if constexpr (OnSuccess) {
            signal();
        }
        if constexpr (std::is_void_v<ValueType>) {
            co_return RawResult{};
        } else {
            co_return std::move(*prepared);
        }
    } else {
        std::optional<std::conditional_t<std::is_void_v<RawResult>, bool, RawResult>> prepared;
        const auto signal = [&] {
            if constexpr (std::is_void_v<RawResult>) {
                notify();
            } else {
                notify(std::as_const(*prepared));
            }
        };
        std::exception_ptr failure;
        try {
            co_await db(target.context).in_transaction([&](ruvia::db_transaction& tx) -> ruvia::task<void> {
                prepared.reset();
                if (const auto* id = std::get_if<CommitId*>(&target.witness)) {
                    **id = {};
                }
                if constexpr (std::is_void_v<RawResult>) {
                    co_await write(tx);
                    prepared.emplace(true);
                } else {
                    prepared.emplace(co_await write(tx));
                }
            },
                                                       options);
        } catch (...) {
            failure = std::current_exception();
        }
        if (failure) {
            if (prepared && commitUncertain(failure) && co_await awaitSettlement(target)) {
                signal();
            }
            std::rethrow_exception(failure);
        }
        if constexpr (OnSuccess) {
            signal();
        }
        if constexpr (!std::is_void_v<RawResult>) {
            co_return std::move(*prepared);
        }
    }
}
} // namespace detail

template <typename Context, typename Write, typename Notify>
auto commitAndNotify(detail::Boundary<Context> target, Write write, Notify notify, ruvia::db_transaction_options options = {}) {
    return detail::commit<true>(target, std::move(write), std::move(notify), options);
}

// 正常路径已经由调用者同步执行首投；只有回包丢失才激活恢复。
template <typename Context, typename Write, typename Recover>
auto commitOrRecover(detail::Boundary<Context> target, Write write, Recover recover, ruvia::db_transaction_options options = {}) {
    return detail::commit<false>(target, std::move(write), std::move(recover), options);
}

} // namespace service::infra::database
