#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::messaging::outbox {

RUVIA_DB_PROJECTION(OutboxMetrics, RUVIA_DB_COLUMN(pending, std::int64_t), RUVIA_DB_COLUMN(dead_lettered, std::int64_t), RUVIA_DB_COLUMN(oldest_at_ms, std::int64_t));

// 撤权消息写同一有序通道，密钥投影替换同一快照。其他动作只按真实资源保序。
// 先限定候选，再跳过锁定行；同一资源不能越过被锁的队首。没有容量时等待在途归还。
inline constexpr std::string_view kAdvanceOutbox = R"sql(
WITH queue AS NOT MATERIALIZED (
    SELECT e.id, e.available_at, e.occurred_at, k.resource,
           octet_length(e.aggregate_id) + octet_length(e.event_type) + octet_length(e.aggregate_type)
             + CASE WHEN e.vpn THEN coalesce(octet_length((e.payload->'data')::text), 0) ELSE 0 END AS bytes
      FROM outbox_event e
      CROSS JOIN LATERAL (SELECT CASE
          WHEN e.event_type = 'auth.revoked' THEN 'revoke'
          WHEN e.aggregate_type = 'access_key' THEN 'access'
          ELSE e.aggregate_type || ':' || e.aggregate_id END AS resource) k
     WHERE e.vpn = $1::boolean AND e.published_at IS NULL AND e.dead_lettered_at IS NULL
       AND e.aggregate_type NOT IN ('telemetry','command','alert')
       AND k.resource NOT IN (SELECT jsonb_array_elements_text($2::jsonb))
), page AS MATERIALIZED (
    SELECT * FROM queue ORDER BY available_at, occurred_at, id LIMIT $3::int OFFSET $8::int
), locked AS MATERIALIZED (
    SELECT e.id FROM page p JOIN outbox_event e ON e.id = p.id
     WHERE p.available_at <= now() AND e.available_at = p.available_at
       AND e.published_at IS NULL AND e.dead_lettered_at IS NULL
     ORDER BY p.available_at, p.occurred_at, p.id
     FOR UPDATE OF e SKIP LOCKED
), heads AS (
    SELECT p.*, bool_and(l.id IS NOT NULL) OVER
        (PARTITION BY resource ORDER BY available_at, occurred_at, p.id) AS ready
      FROM page p LEFT JOIN locked l USING (id)
), sized AS (
    SELECT *, sum(bytes) OVER (ORDER BY available_at, occurred_at, id) AS total_bytes
      FROM heads WHERE ready
       -- 仅在前页全部被锁时向后找独立资源；前页同一资源即使刚解锁也不能被越过。
       AND ($8::int = 0 OR resource NOT IN (
           SELECT resource FROM queue ORDER BY available_at, occurred_at, id LIMIT $8::int
       ))
), claimed AS (
    UPDATE outbox_event AS e
       SET claim_id = $4::uuid, available_at = clock_timestamp() + make_interval(secs => $5::int)
      FROM sized s
     WHERE e.id = s.id AND (s.total_bytes <= $6::bigint OR ($7::boolean AND s.total_bytes = s.bytes))
    RETURNING e.id, e.event_type, e.aggregate_type, e.aggregate_id, e.occurred_at,
              CASE WHEN e.vpn THEN (e.payload->'data')::text END AS data,
              s.available_at, s.resource, s.bytes
)
SELECT c.id::text AS id, c.event_type, c.aggregate_type, c.aggregate_id, c.data, c.resource, c.bytes,
       (SELECT count(*) = $3::int AND max(available_at) <= now() FROM page) AS full_due,
       CASE WHEN NOT EXISTS (SELECT FROM sized)
            THEN ceil(extract(epoch FROM ((SELECT min(available_at) FROM page) - clock_timestamp())) * 1000)::bigint
       END AS delay
  FROM (VALUES (1)) AS summary LEFT JOIN claimed c ON true
 ORDER BY c.available_at, c.occurred_at, c.id
)sql";

// 结算重交只锁定这一组原事件。锁到手以后才判断租约，既不能覆盖新 owner，也不能
// 将等待行锁期间已过期的认领写成成功。失败项按自己的尝试次数计算退避和死信。
inline constexpr std::string_view kSettleOutbox = R"sql(
WITH locked AS MATERIALIZED (
    SELECT e.id, r.error FROM json_to_recordset($1::json) AS r(id uuid, error text)
      JOIN outbox_event e USING (id)
     ORDER BY e.id FOR UPDATE OF e
), updated AS (
    UPDATE outbox_event AS e
       SET claim_id = NULL, attempts = e.attempts + 1, last_error = l.error,
           published_at = CASE WHEN l.error IS NULL THEN now() END,
           available_at = CASE WHEN l.error IS NULL THEN e.available_at
                               ELSE now() + make_interval(secs => 1 << least(e.attempts, 8)) END,
           dead_lettered_at = CASE WHEN l.error IS NOT NULL AND e.attempts + 1 >= 20 THEN now() END
      FROM locked l WHERE e.id = l.id AND e.claim_id = $2::uuid
       AND e.published_at IS NULL AND e.dead_lettered_at IS NULL
       AND e.available_at > clock_timestamp()
    RETURNING e.published_at
)
SELECT count(published_at) AS published, count(*) - count(published_at) AS failed FROM updated
)sql";

} // namespace service::messaging::outbox
