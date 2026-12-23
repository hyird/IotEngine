#include "service/features/open_access/delivery_results.h"

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/infra/database/commit.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/utils/number.h"

namespace service::access::delivery {

namespace {

namespace sql = service::common::database;
using Entity = service::open_access::entities::OpenDeliveryTargetEntity;
using Log = service::open_access::entities::OpenAccessLogEntity;
using Expr = ruvia::db_expr;

// 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
// 无法完成对称转移所需的尾调用（C4737）。builder 入口同步复制借用的列名与选项。
auto targetResultsWrite(ruvia::web_worker_context& context, std::span<const message::StreamMessage> messages) {
    ruvia::db_query incoming;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto& result = messages[index];
        const auto kind = result.get("target_kind");
        const auto httpStatus = service::utils::parseInt64(std::optional<std::string_view>(result.get("http_status")));
        const auto completedAt = service::utils::parseInt64(std::optional<std::string_view>(result.get("completed_at_ms")));
        if ((kind != "webhook" && kind != "mqtt") || !completedAt || !httpStatus || (kind == "mqtt" && *httpStatus != 0)) {
            throw std::invalid_argument("invalid open access delivery result");
        }
        incoming.values({ sql::integer(static_cast<std::int64_t>(index)), sql::uuid(result.get("log_id")), sql::uuid(result.get("access_key_id")), sql::uuid(result.get("target_id")), sql::text(kind), sql::text(result.get("event_type")), sql::text(result.get("status")), sql::text(result.get("target")), sql::integer(*httpStatus), sql::uuid(result.get("device_id")), sql::text(result.get("device_code")), sql::text(result.get("message")), Expr::value(result.get("request_payload")).cast(ruvia::db_data_type::jsonb), Expr::value(result.get("response_payload")).cast(ruvia::db_data_type::jsonb), Expr::value(*completedAt).cast(ruvia::db_data_type::big_int) });
    }
    const std::array<ruvia::borrowed_text, 15> sourceColumns{ { "sequence", "log_id", "access_key_id", "target_id", "kind", "event_type", "status", "target", "http_status", "device_id", "device_code", "message", "request_payload", "response_payload", "completed_at_ms" } };
    const auto input = [](std::string_view name) {
        return Expr::table_column("incoming", name);
    };
    const auto method = Expr::case_when({ { input("kind") == "mqtt", sql::text("PUBLISH") } }, sql::text("POST"));
    ruvia::db_query logRows;
    logRows.select({ input("log_id"), input("access_key_id"), input("target_id"), Expr::value("push"), input("kind"), input("event_type"), input("status"), method, input("target"), Expr::null_if(input("http_status"), Expr::value(0)), input("device_id"), Expr::null_if(input("device_code"), Expr::value("")), Expr::null_if(input("message"), Expr::value("")), input("request_payload"), input("response_payload") }).from("incoming");
    const std::array<std::string_view, 15> writeColumns{
        Log::column_name<"id">(),
        Log::column_name<"access_key_id">(),
        Log::column_name<"target_id">(),
        Log::column_name<"direction">(),
        Log::column_name<"action">(),
        Log::column_name<"event_type">(),
        Log::column_name<"status">(),
        Log::column_name<"http_method">(),
        Log::column_name<"target">(),
        Log::column_name<"http_status">(),
        Log::column_name<"device_id">(),
        Log::column_name<"device_code">(),
        Log::column_name<"message">(),
        Log::column_name<"request_payload">(),
        Log::column_name<"response_payload">()
    };
    const std::array<ruvia::borrowed_text, 1> conflict{ { Log::column_name<"id">() } };
    auto logged = ruvia::db(context).repository<Log>().insert_builder();
    logged.insert_from(writeColumns, logRows).on_conflict({ .conflict_target_ = conflict, .do_nothing_ = true }).returning({ Log::column<"id">().select() });

    // 只归并本次真正插入的结果。重放不更新目标，也不生成重复的实时通知。
    ruvia::db_query accepted;
    accepted.select({ input("target_id"), input("access_key_id"), input("kind"), input("sequence"), input("completed_at_ms"), input("status"), input("message"), input("http_status") })
        .from("incoming")
        .join(ruvia::db_join_type::inner, "logged", "logged", Expr::table_column("logged", "id") == input("log_id"));
    const auto result = [](std::string_view name) {
        return Expr::table_column("accepted", name);
    };
    ruvia::pg_query latest;
    latest.select(Expr::star())
        .distinct_on({ result("target_id"), result("access_key_id") })
        .from("accepted")
        .order_by(result("target_id"))
        .add_order_by(result("access_key_id"))
        .add_order_by(result("completed_at_ms"), ruvia::order_direction::desc)
        .add_order_by(result("sequence"), ruvia::order_direction::desc);
    const auto lastTime = [&result](std::string_view status) {
        return ruvia::pg_expr::filter((Expr::max)(result("completed_at_ms")), result("status") == status);
    };
    ruvia::db_query summary;
    summary.select({ result("target_id"), result("access_key_id"), lastTime("success").as("last_success_ms"), lastTime("failed").as("last_failure_ms") })
        .from("accepted")
        .group_by({ result("target_id"), result("access_key_id") });
    const auto timestamp = [](std::string_view alias, std::string_view column) {
        return Expr::call("to_timestamp", { Expr::table_column(alias, column).cast(ruvia::db_data_type::double_) / 1000.0 });
    };
    const auto last = Entity::column<"last_triggered_at">("t").to_expr();
    const auto completed = timestamp("latest", "completed_at_ms");
    const auto newer = last.is_null() || (last <= completed);
    const auto error = Expr::null_if(Expr::table_column("latest", "message"), Expr::value(""));
    const auto status = Expr::null_if(Expr::table_column("latest", "http_status"), Expr::value(0));
    // 多个 Worker 会同时更新同一批目标，先按固定顺序加锁以免互相等待。
    ruvia::db_query targets;
    targets.select({ Expr::table_column("latest", "target_id") }).from("latest");
    ruvia::db_query locked;
    locked.select({ Entity::column<"id">("target").to_expr() })
        .from(Entity::table_name(), "target")
        .where(Entity::column<"id">("target").in(targets))
        .order_by(Entity::column<"id">("target").to_expr())
        .lock({ .mode_ = ruvia::db_row_lock::update });
    ruvia::db_query lockedIds;
    lockedIds.select({ Expr::table_column("locked", "id") }).from("locked");

    auto update = ruvia::db(context).repository<Entity>().update_builder("t");
    update.with("incoming", incoming, { .columns_ = sourceColumns })
        .with("logged", logged)
        .with("accepted", accepted)
        .with("latest", latest.query())
        .with("summary", summary)
        .with("locked", locked)
        .set(Entity::column<"last_triggered_at">().set(Expr::greatest({ last, completed })))
        .set(Entity::column<"last_success_at">().set(Expr::greatest({ Entity::column<"last_success_at">("t").to_expr(), timestamp("summary", "last_success_ms") })))
        .set(Entity::column<"last_failure_at">().set(Expr::greatest({ Entity::column<"last_failure_at">("t").to_expr(), timestamp("summary", "last_failure_ms") })))
        .set(Entity::column<"last_error">().set(Expr::case_when({ { newer, error } }, Entity::column<"last_error">("t").to_expr())))
        .set(Entity::column<"last_http_status">().set(Expr::case_when({ { newer, status } }, Entity::column<"last_http_status">("t").to_expr())))
        .set(Entity::column<"updated_at">().set_now());
    const auto sameTarget = Expr::table_column("summary", "target_id") == Expr::table_column("latest", "target_id");
    const auto sameKey = Expr::table_column("summary", "access_key_id") == Expr::table_column("latest", "access_key_id");
    ruvia::pg_write_query_builder(update)
        .update_from_cte("latest")
        .builder()
        .join_cte(ruvia::db_join_type::inner, "summary", "summary", sameTarget && sameKey)
        .where(Entity::column<"id">("t").to_expr() == Expr::table_column("latest", "target_id"))
        .and_where(Entity::column<"id">("t").in(lockedIds))
        .and_where(Entity::column<"kind">("t").to_expr() == Expr::table_column("latest", "kind"))
        .and_where(Entity::column<"access_key_id">("t").to_expr() == Expr::table_column("latest", "access_key_id"))
        .and_where(Entity::column<"deleted_at">("t").is_null());
    return update;
}

} // namespace

ruvia::task<void> persistResults(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages) {
    if (messages.empty()) {
        co_return;
    }
    const auto database = ruvia::db(context);
    const auto write = targetResultsWrite(context, messages);
    auto pipeline = database.pipeline();
    pipeline.execute(write.query());
    pipeline.query(infra::database::kDeferFlush);
    (void)co_await pipeline.flush();
    co_await infra::database::flushCommitted(database);
}

} // namespace service::access::delivery
