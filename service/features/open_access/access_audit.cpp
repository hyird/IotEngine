#include "service/features/open_access/access_audit.h"

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/utils/number.h"

namespace service::access {

ruvia::task<void> AccessAuditor::publish(ruvia::context& context, const message::access::AuditRequest& request) {
    constexpr std::size_t kCapacity = 100000;
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    std::vector<service::message::StreamField> fields;
    fields.reserve(11);
    fields.emplace_back("log_id", service::infra::nextUuidV7(context.worker_state<common::UuidV7State>()));
    fields.emplace_back("access_key_id", std::string(request.accessKeyId));
    fields.emplace_back("action", std::string(request.action));
    fields.emplace_back("http_method", std::string(request.method));
    fields.emplace_back("target", std::string(request.target));
    fields.emplace_back("request_ip", std::string(request.requestIp));
    fields.emplace_back("http_status", std::to_string(request.httpStatus));
    fields.emplace_back("device_id", std::string(request.deviceId));
    fields.emplace_back("request_payload", std::string(request.requestPayload));
    fields.emplace_back("response_payload", std::string(request.responsePayload));
    fields.emplace_back("used_at_ms", std::to_string(service::message::utcNowMilliseconds()));
    (void)co_await service::infra::redis::appendStreamEntry(
        ruvia::redis(context),
        identity.channels,
        service::message::access::stream::audit(),
        fields,
        kCapacity
    );
}

ruvia::task<void> AccessAuditor::persist(
    ruvia::web_worker_context& context,
    const std::vector<message::StreamMessage>& messages
) {
    using Log = service::open_access::entities::OpenAccessLogEntity;
    if (messages.empty()) {
        co_return;
    }
    ruvia::db_query incoming;
    std::size_t validCount = 0;
    const auto boundText = [](std::string_view value, std::size_t limit) -> std::string_view {
        return value.size() > limit ? value.substr(0, limit) : value;
    };
    const auto validJsonOrEmpty = [](std::string_view value) -> std::string_view {
        if (value.empty()) {
            return "{}";
        }
        return ruvia::json_value::parse(value).has_value() ? value : std::string_view{ "{}" };
    };
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto logId = messages[index].get("log_id");
        const auto accessKeyId = messages[index].get("access_key_id");
        if (!ruvia::uuid::try_parse(logId) || !ruvia::uuid::try_parse(accessKeyId)) {
            LOG_WARN << "skipping malformed open access audit message id=" << messages[index].id;
            continue;
        }
        auto deviceId = messages[index].get("device_id");
        if (!deviceId.empty() && !ruvia::uuid::try_parse(deviceId)) {
            deviceId = {};
        }
        const auto httpStatus = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index].get("http_status"))
        );
        const auto usedAt = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index].get("used_at_ms"))
        );
        const auto action = boundText(messages[index].get("action"), 64);
        const auto httpMethod = boundText(messages[index].get("http_method"), 16);
        const auto target = boundText(messages[index].get("target"), 255);
        const auto requestIp = boundText(messages[index].get("request_ip"), 64);
        const auto requestPayload = validJsonOrEmpty(messages[index].get("request_payload"));
        const auto responsePayload = validJsonOrEmpty(messages[index].get("response_payload"));
        incoming.values({ (ruvia::db_expr::value(static_cast<std::int64_t>(index))).cast(ruvia::db_data_type::big_int), (ruvia::db_expr::value(logId)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(accessKeyId)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(action)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(httpMethod)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(target)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(requestIp)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(httpStatus.value_or(0))).cast(ruvia::db_data_type::integer), (ruvia::db_expr::null_if(ruvia::db_expr::value(deviceId), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(requestPayload)).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(responsePayload)).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(usedAt.value_or(service::message::utcNowMilliseconds()))).cast(ruvia::db_data_type::big_int) });
        ++validCount;
    }
    if (validCount == 0) {
        co_return;
    }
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
    ruvia::pg_write_query_builder(writeBuilder).with("incoming", incoming, { .columns_ = sourceColumns4 }).with("latest_usage", latestUsage.query(), { .materialization_ = ruvia::pg_materialization::materialized }).with("usage_updated", usageUpdated.query()).builder().insert_from(writeColumns, logRows).on_conflict({ .conflict_target_ = conflictColumns5, .do_nothing_ = true });
    const auto database = ruvia::db(context);
    auto pipeline = database.pipeline();
    pipeline.execute(writeBuilder.query());
    pipeline.query(infra::database::kDeferFlush);
    (void)co_await pipeline.flush();
    co_await infra::database::flushCommitted(database);
}

} // namespace service::access
