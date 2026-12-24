#pragma once

#include <string_view>

namespace service::messaging::outbox {

// Ruvia 2.0.0 has no LISTEN primitive or notification stream. This fixed
// session command must run on a dedicated connection, never a pooled query.
inline constexpr char kListenChanges[] = "LISTEN iot_changed";

// Ruvia 构造器不能绑定两组 UNNEST 并对锁定后的候选集做窗口限量。
// 上批确认、流满延后与下批认领共用一次同步提交，不持锁等待外部动作。
// 同一语句的各 CTE 用同一快照，故读截止时间时须排除已结算项，再纳入新的延后时间。
inline constexpr std::string_view kAdvanceOutbox = R"sql(
WITH outcomes(id, delivered) AS (
    SELECT unnest($1::uuid[]), true
    UNION ALL SELECT unnest($2::uuid[]), false
), settled AS (
    UPDATE outbox_event AS event
       SET claim_id = NULL,
           published_at = CASE WHEN delivered THEN now() END,
           attempts = attempts + delivered::int,
           last_error = CASE WHEN NOT delivered THEN last_error END,
           available_at = CASE WHEN delivered THEN available_at ELSE clock_timestamp() + interval '1 second' END
      FROM outcomes
     WHERE event.id = outcomes.id AND event.claim_id = $3::uuid
       AND published_at IS NULL AND dead_lettered_at IS NULL AND available_at > clock_timestamp()
    RETURNING event.id, delivered, event.available_at
), candidates AS (
    SELECT id, available_at, occurred_at, aggregate_type IN ('telemetry','command','alert') AS report,
           pg_column_size(payload) + octet_length(aggregate_id) AS bytes
      FROM outbox_event
     WHERE vpn = $4::boolean AND available_at <= now()
       AND published_at IS NULL AND dead_lettered_at IS NULL
     ORDER BY available_at, occurred_at, id
     LIMIT $5::int FOR UPDATE SKIP LOCKED
), pending AS (
    SELECT id, available_at, report, bytes, sum(bytes) OVER batch AS total_bytes,
           count(*) FILTER (WHERE NOT report) OVER batch AS actions
      FROM candidates
    WINDOW batch AS (ORDER BY available_at, occurred_at, id ROWS UNBOUNDED PRECEDING)
), claimed AS (
    UPDATE outbox_event AS event
       SET claim_id = $6::uuid,
           available_at = clock_timestamp() + make_interval(secs => CASE WHEN pending.report THEN $7::int ELSE $8::int END)
      FROM pending
     WHERE event.id = pending.id AND (pending.total_bytes <= $9::bigint OR pending.total_bytes = pending.bytes)
       AND pending.actions <= $10::int
    RETURNING event.id, event.event_type, event.aggregate_type, event.aggregate_id,
              event.occurred_at, event.payload, pending.available_at, pending.report
)
SELECT c.id::text AS id, c.event_type, c.aggregate_type, c.aggregate_id, c.report,
       floor(extract(epoch FROM c.occurred_at) * 1000)::bigint AS occurred_at_ms,
       c.payload->>'device_code' AS device_code, (c.payload->'data')::text AS data,
       summary.acked,
       CASE WHEN c.id IS NULL AND $5 > 0 THEN
           ceil(extract(epoch FROM least(summary.deferred, (
               SELECT available_at FROM outbox_event
                WHERE vpn = $4 AND published_at IS NULL AND dead_lettered_at IS NULL
                  AND id NOT IN (SELECT id FROM settled)
                ORDER BY available_at, occurred_at, id LIMIT 1
           )) - clock_timestamp()) * 1000)::bigint
       END AS delay
  FROM (SELECT count(*) FILTER (WHERE delivered) AS acked,
               min(available_at) FILTER (WHERE NOT delivered) AS deferred FROM settled) AS summary
  LEFT JOIN claimed c ON true
 ORDER BY c.available_at, c.occurred_at, c.id
)sql";

} // namespace service::messaging::outbox
