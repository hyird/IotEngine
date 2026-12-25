#include "service/infra/database/commit.h"

#include <algorithm>
#include <chrono>
#include <memory>
#include <system_error>

#include <ruvia/db_query.h>
#include <ruvia/worker_timer.h>

#include "service/infra/logging/log.h"

namespace service::infra::database::detail {
namespace {
using namespace std::chrono_literals;

ruvia::task<bool> resolve(ruvia::web_worker_context& context, const ruvia::db_query& check, bool transactionId) {
    auto delay = 25ms;
    while (!context.stop_token().stop_requested()) {
        try {
            const auto rows = co_await ruvia::db(context).query(check);
            if (!transactionId) {
                // 取得原锁（或等到被删行消失）后再发信号。消费者使用另一个新快照。
                co_return true;
            }
            const auto status = rows.front().at(0).raw_text();
            if (status != "in progress") {
                // NULL 是已超出事务状态保存期，仍以业务表为准。
                co_return status != "aborted";
            }
        } catch (const ruvia::db_error& error) {
            if (error.kind() == ruvia::db_error_kind::syntax_or_schema_error || error.kind() == ruvia::db_error_kind::data_conversion_error) {
                throw;
            }
            LOG_WARN << "commit verification failed: " << error.what();
        }
        if (co_await ruvia::sleep_for(context.worker(), delay, context.stop_token()) != ruvia::sleep_status::elapsed) {
            break;
        }
        delay = (std::min)(delay * 2, 1000ms);
    }
    co_return false;
}
} // namespace

ruvia::task<bool> settle(const ruvia::web_worker_ref& worker, Witness witness) {
    using Expr = ruvia::db_expr;
    using Type = ruvia::db_data_type;
    // 仅在 COMMIT 不确定时构造。独立 Worker 操作拥有查询及其参数，HTTP 断开不取消核实。
    auto query = std::make_shared<ruvia::db_query>();
    const bool transactionId = std::holds_alternative<CommitId*>(witness);
    if (const auto* row = std::get_if<LockedRow>(&witness)) {
        const auto key = Expr::column(row->column);
        query->select(key).from(row->table).where(key == Expr::value(row->id).cast(Type::uuid)).lock({ .mode_ = ruvia::db_row_lock::update });
    } else if (const auto* key = std::get_if<std::int64_t>(&witness)) {
        query->select(Expr::call("pg_advisory_xact_lock", { Expr::value(*key).cast(Type::big_int) }));
    } else {
        const auto& id = std::get<CommitId*>(witness)->value();
        if (id.empty()) {
            co_return false;
        }
        query->select(Expr::call("pg_xact_status", { Expr::value(id).cast({ .custom_name_ = "xid8" }) }));
    }
    const auto operation = [query = std::move(query), transactionId](ruvia::web_worker_context& context) {
        return resolve(context, *query, transactionId);
    };
    while (worker.accepting()) {
        try {
            co_return co_await worker.call(operation);
        } catch (const std::system_error& error) {
            if (error.code() != std::errc::resource_unavailable_try_again) {
                throw;
            }
        }
        const auto current = ruvia::worker_ref::current();
        if (co_await ruvia::sleep_for(current, 25ms) != ruvia::sleep_status::elapsed) {
            break;
        }
    }
    co_return false;
}

} // namespace service::infra::database::detail
