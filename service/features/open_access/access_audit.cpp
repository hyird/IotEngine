#include "service/features/open_access/access_audit.h"

#include <array>
#include <cstdint>
#include <exception>
#include <memory>
#include <stdexcept>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/utf8.h>

#include "service/common/database/expression.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/open_access/open_access.tables.entity.h"

namespace service::access {

struct AccessAuditor::Batch final {
    explicit Batch(const ruvia::worker_ref& worker) : done(worker) {}

    infra::WakeLatch done;
    ruvia::db_query incoming;
    std::size_t count{};
    std::size_t bytes{};
};

ruvia::task<void> AccessAuditor::publish(ruvia::context& context, const message::access::AuditRequest& request) {
    namespace sql = common::database;
    using Expr = ruvia::db_expr;
    using Type = ruvia::db_data_type;
    constexpr std::size_t kBatchBytes = 2 * 1024 * 1024;
    constexpr std::size_t kBatchCount = 100;
    auto* owner = context.worker_state<AccessWorker>().auditor;
    const auto bytes = request.requestPayload.size() + request.responsePayload.size() + request.target.size() + request.requestIp.size();
    if (!owner || owner->closing_ || owner->batches_.size() >= 8 || (owner->bytes_ && owner->bytes_ + bytes > 4 * kBatchBytes)) {
        throw std::runtime_error("audit queue unavailable");
    }
    auto& batches = owner->batches_;
    if (batches.empty() || batches.back()->count >= kBatchCount || batches.back()->bytes + bytes > kBatchBytes) {
        batches.push_back(std::make_shared<Batch>(context.worker()));
    }
    auto batch = batches.back();
    const auto logId = infra::nextUuidV7(context.worker_state<common::UuidV7State>());
    batch->incoming.values({ sql::integer(static_cast<std::int64_t>(batch->count)), sql::uuid(logId), sql::uuid(request.accessKeyId), sql::text(request.action), sql::text(request.method), sql::text(ruvia::utf8_prefix(request.target, 255)), sql::text(ruvia::utf8_prefix(request.requestIp, 64)), sql::integer(request.httpStatus), sql::nullableUuid(request.deviceId), Expr::value(request.requestPayload).cast(Type::jsonb), Expr::value(request.responsePayload).cast(Type::jsonb), Expr::value(message::utcNowMilliseconds()).cast(Type::big_int) });
    ++batch->count;
    owner->bytes_ += bytes;
    batch->bytes += bytes;
    owner->wake_.notify();
    // 一批的所有请求等待同一次提交。审计失败由后台统一记录，不改变已受理的命令。
    (void)co_await batch->done.wait();
}

static auto auditWrite(ruvia::web_worker_context& context, const ruvia::db_query& incoming) {
    using Log = service::open_access::entities::OpenAccessLogEntity;
    ruvia::pg_query latestUsage;
    latestUsage
        .select({ ruvia::db_expr::table_column("incoming", "access_key_id"), ruvia::db_expr::table_column("incoming", "request_ip"), ruvia::db_expr::table_column("incoming", "used_at_ms") })
        .distinct_on({ ruvia::db_expr::table_column("incoming", "access_key_id") })
        .from("incoming", "incoming")
        .order_by(ruvia::db_expr::table_column("incoming", "access_key_id"))
        .add_order_by(ruvia::db_expr::table_column("incoming", "used_at_ms"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("incoming", "sequence"), ruvia::order_direction::desc);

    ruvia::pg_query usageUpdated;
    const auto latestTimestamp = ruvia::db_expr::call(
        "to_timestamp",
        { (ruvia::db_expr::table_column("latest", "used_at_ms")).cast(ruvia::db_data_type::double_) / 1000.0 }
    );
    usageUpdated
        .update(service::open_access::entities::OpenAccessKeyEntity::table_name(), "key")
        .set(service::open_access::entities::OpenAccessKeyEntity::column<"last_used_at">().set(latestTimestamp))
        .set(service::open_access::entities::OpenAccessKeyEntity::column<"last_used_ip">().set(ruvia::db_expr::null_if(ruvia::db_expr::table_column("latest", "request_ip"), ruvia::db_expr::value(""))))
        .update_from("latest_usage", "latest")
        .where(service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr() == ruvia::db_expr::table_column("latest", "access_key_id"))
        .and_where(service::open_access::entities::OpenAccessKeyEntity::column<"last_used_at">("key").is_null() || service::open_access::entities::OpenAccessKeyEntity::column<"last_used_at">("key").to_expr() <= latestTimestamp)
        .returning({ service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr() });

    ruvia::db_query updateBarrier;
    updateBarrier
        .select((ruvia::db_expr::count()).as("updated_count"))
        .from("usage_updated");

    ruvia::db_query logRows;
    logRows
        .select({ ruvia::db_expr::table_column("incoming", "log_id"), ruvia::db_expr::table_column("incoming", "access_key_id"), ruvia::db_expr::value("pull"), ruvia::db_expr::table_column("incoming", "action"), ruvia::db_expr::value("success"), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "http_method"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "target"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "request_ip"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "http_status"), ruvia::db_expr::value(std::int64_t{ 0 })), ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::table_column("incoming", "request_payload"), ruvia::db_expr::table_column("incoming", "response_payload") })
        .from("incoming", "incoming")
        .join(ruvia::db_join_type::cross, updateBarrier, "update_barrier", {})
        .where(ruvia::db_expr::table_column("update_barrier", "updated_count") >= ruvia::db_expr::value(std::int64_t{ 0 }));

    const std::array<std::string_view, 12> writeColumns{ Log::column<"id">().name(), Log::column<"access_key_id">().name(), Log::column<"direction">().name(), Log::column<"action">().name(), Log::column<"status">().name(), Log::column<"http_method">().name(), Log::column<"target">().name(), Log::column<"request_ip">().name(), Log::column<"http_status">().name(), Log::column<"device_id">().name(), Log::column<"request_payload">().name(), Log::column<"response_payload">().name() };
    auto writeBuilder = ruvia::db(context).template repository<service::open_access::entities::OpenAccessLogEntity>().insert_builder();

    const std::array<ruvia::borrowed_text, 12> sourceColumns4{ { "sequence", "log_id", "access_key_id", "action", "http_method", "target", "request_ip", "http_status", "device_id", "request_payload", "response_payload", "used_at_ms" } };
    const std::array<ruvia::borrowed_text, 1> conflictColumns5{ { Log::column<"id">().name() } };
    ruvia::pg_write_query_builder(writeBuilder).with("incoming", incoming, { .columns_ = sourceColumns4 }).with("latest_usage", latestUsage.query(), { .materialization_ = ruvia::pg_materialization::materialized }).with("usage_updated", usageUpdated.query()).builder().insert_from(writeColumns, logRows).on_conflict(ruvia::db_do_nothing{ ruvia::db_conflict_columns{ conflictColumns5 } });
    return writeBuilder;
}

ruvia::task<void> AccessAuditor::run(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    for (;;) {
        closing_ = stop.stop_requested();
        if (batches_.empty()) {
            if (closing_) {
                co_return;
            }
            (void)co_await wake_.wait({ .stop_token_ = stop });
            continue;
        }
        auto batch = std::move(batches_.front());
        batches_.pop_front();
        try {
            const auto write = auditWrite(context, batch->incoming);
            (void)co_await write.execute();
        } catch (const std::exception& error) {
            LOG_WARN << "open access audit failed for " << batch->count << " requests: " << error.what();
        }
        bytes_ -= batch->bytes;
        batch->done.close();
    }
}

} // namespace service::access
