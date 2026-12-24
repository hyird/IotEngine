#pragma once

#include <exception>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_result.h>
#include <ruvia/db_transaction.h>
#include <ruvia/task.h>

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

// notify 只能激活基于库内事实的重读，不能直接执行外部动作或发出成功回执。
template <typename Write, typename Notify>
ruvia::task<ruvia::db_transaction_result_t<Write>> commitAndNotify(ruvia::db_executor database, Write write, Notify notify) {
    using Result = ruvia::db_transaction_result_t<Write>;
    std::optional<std::conditional_t<std::is_void_v<Result>, bool, Result>> prepared;
    const auto signal = [&] {
        if constexpr (std::is_void_v<Result>) {
            notify();
        } else {
            notify(std::as_const(*prepared));
        }
    };
    try {
        co_await database.in_transaction([&](ruvia::db_transaction& tx) -> ruvia::task<void> {
            prepared.reset();
            if constexpr (std::is_void_v<Result>) {
                co_await write(tx);
                prepared.emplace(true);
            } else {
                prepared.emplace(co_await write(tx));
            }
        });
    } catch (...) {
        if (prepared && commitUncertain(std::current_exception())) {
            signal();
        }
        throw;
    }
    signal();
    if constexpr (!std::is_void_v<Result>) {
        co_return std::move(*prepared);
    }
}

} // namespace service::infra::database
