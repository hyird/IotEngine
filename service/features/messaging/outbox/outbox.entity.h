#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::messaging::outbox {

RUVIA_DB_PROJECTION(OutboxMetrics, RUVIA_DB_COLUMN(pending, std::int64_t), RUVIA_DB_COLUMN(dead_lettered, std::int64_t), RUVIA_DB_COLUMN(oldest_at_ms, std::int64_t));

// Ruvia 2.0.0 has no LISTEN primitive or notification stream. This fixed
// session command must run on a dedicated connection, never a pooled query.
inline constexpr char kListenChanges[] = "LISTEN iot_changed";

// 上批确认与下批认领共用一次同步提交。Ruvia 构造器不能对锁定后的候选集做窗口限量。
// 截止时间查询和写入使用同一快照，须排除本批确认项。报告由独立的投递协程处理。
inline constexpr std::string_view kAdvanceOutbox = R"sql(
WITH settled AS (
    UPDATE outbox_event
       SET claim_id = NULL, published_at = now(), attempts = attempts + 1, last_error = NULL
     WHERE id = ANY($1::uuid[]) AND claim_id = $2::uuid
       AND published_at IS NULL AND dead_lettered_at IS NULL AND available_at > clock_timestamp()
    RETURNING id
), candidates AS (
    SELECT id, available_at, occurred_at, pg_column_size(payload) + octet_length(aggregate_id) AS bytes
      FROM outbox_event
     WHERE vpn = $3::boolean AND available_at <= now()
       AND aggregate_type NOT IN ('telemetry','command','alert')
       AND published_at IS NULL AND dead_lettered_at IS NULL
     ORDER BY available_at, occurred_at, id
     LIMIT $4::int FOR UPDATE SKIP LOCKED
), pending AS (
    SELECT id, available_at, bytes,
           sum(bytes) OVER (ORDER BY available_at, occurred_at, id ROWS UNBOUNDED PRECEDING) AS total_bytes
      FROM candidates
), claimed AS (
    UPDATE outbox_event AS event
       SET claim_id = $5::uuid, available_at = clock_timestamp() + make_interval(secs => $6::int)
      FROM pending
     WHERE event.id = pending.id AND (pending.total_bytes <= $7::bigint OR pending.total_bytes = pending.bytes)
    RETURNING event.id, event.event_type, event.aggregate_type, event.aggregate_id,
              event.occurred_at, event.payload, pending.available_at
)
SELECT c.id::text AS id, c.event_type, c.aggregate_type, c.aggregate_id,
       (c.payload->'data')::text AS data, summary.acked,
       CASE WHEN c.id IS NULL AND $4 > 0 THEN
           ceil(extract(epoch FROM (
               SELECT available_at FROM outbox_event
                WHERE vpn = $3 AND published_at IS NULL AND dead_lettered_at IS NULL
                  AND aggregate_type NOT IN ('telemetry','command','alert')
                  AND id NOT IN (SELECT id FROM settled)
                ORDER BY available_at, occurred_at, id LIMIT 1
           ) - clock_timestamp()) * 1000)::bigint
       END AS delay
  FROM (SELECT count(*) AS acked FROM settled) AS summary
  LEFT JOIN claimed c ON true
 ORDER BY c.available_at, c.occurred_at, c.id
)sql";

} // namespace service::messaging::outbox
