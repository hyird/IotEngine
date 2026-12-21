#pragma once
#include <ruvia/db_entity.h>
#include <ruvia/redis_entity.h>

#include "service/common/message_collector.h"

namespace service::messaging {
RUVIA_REDIS_ENTITY(WorkerSnapshotEntity, service::message::worker_metrics::kSnapshotTable, RUVIA_REDIS_COLUMN(id, ruvia::model_string, ruvia::redis_column_options{ .primary_key_ = true }), RUVIA_REDIS_COLUMN(metrics, ruvia::model_string), RUVIA_REDIS_COLUMN(ready, bool), RUVIA_REDIS_COLUMN(health, ruvia::model_string), RUVIA_REDIS_COLUMN(outbox_oldest_at_ms, std::int64_t));
}

namespace service::messaging::persistence {

RUVIA_DB_PROJECTION(PendingEvent, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(event_type, std::string), RUVIA_DB_COLUMN(aggregate_type, std::string), RUVIA_DB_COLUMN(aggregate_id, std::string), RUVIA_DB_COLUMN(action, std::string), RUVIA_DB_COLUMN(schema_version, std::int32_t), RUVIA_DB_COLUMN(occurred_at_ms, std::int64_t), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(data, std::string));

RUVIA_DB_ENTITY(OutboxCountEntity, "outbox_count", RUVIA_DB_COLUMN(stripe, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .primary_key_ = true }), RUVIA_DB_COLUMN(pending, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(dead, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }));

RUVIA_DB_PROJECTION(OutboxMetrics, RUVIA_DB_COLUMN(pending, std::int64_t), RUVIA_DB_COLUMN(dead_lettered, std::int64_t), RUVIA_DB_COLUMN(oldest_at_ms, std::int64_t));

RUVIA_DB_ENTITY(OutboxConsumerReceiptEntity, "outbox_consumer_receipt", RUVIA_DB_COLUMN(consumer_name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 150 }), RUVIA_DB_COLUMN(event_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(processed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_ENTITY(OutboxEventEntity, "outbox_event", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(event_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 100 }), RUVIA_DB_COLUMN(aggregate_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 100 }), RUVIA_DB_COLUMN(aggregate_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(action, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 50 }), RUVIA_DB_COLUMN(schema_version, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer }), RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }), RUVIA_DB_COLUMN(occurred_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(available_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(attempts, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "0" } }), RUVIA_DB_COLUMN(last_error, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(published_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(dead_lettered_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(lane, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "0" } }), RUVIA_DB_COLUMN(claim_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }));

} // namespace service::messaging::persistence
