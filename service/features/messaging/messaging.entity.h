#pragma once
#include <ruvia/db_entity.h>
#include <ruvia/redis_entity.h>

#include "service/common/observability/observability.message.h"

namespace service::messaging {
RUVIA_REDIS_ENTITY(WorkerSnapshotEntity, service::message::worker_metrics::kSnapshotTable, RUVIA_REDIS_COLUMN(id, ruvia::model_string, ruvia::redis_column_options{ .primary_key_ = true }), RUVIA_REDIS_COLUMN(metrics, ruvia::model_string), RUVIA_REDIS_COLUMN(ready, bool), RUVIA_REDIS_COLUMN(health, ruvia::model_string), RUVIA_REDIS_COLUMN(outbox_oldest_at_ms, std::int64_t));
}

namespace service::messaging::persistence {

RUVIA_DB_PROJECTION(OutboxMetrics, RUVIA_DB_COLUMN(pending, std::int64_t), RUVIA_DB_COLUMN(dead_lettered, std::int64_t), RUVIA_DB_COLUMN(oldest_at_ms, std::int64_t));

} // namespace service::messaging::persistence
