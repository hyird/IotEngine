#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::access::persistence {

// 访问会话投影激活：KEYS[1]=当前版本指针，KEYS[2]=新版本 Hash；ARGV[1]=新版本，ARGV[2]=版本键前缀，
// ARGV[3..5]=旧版本保留秒数、读库前的版本、预期字段数。并发替换时丢弃候选并重新读库。
inline constexpr std::string_view kSessionActivateScript = R"lua(
local previous = redis.call('GET', KEYS[1])
if (previous or '') ~= ARGV[4] then return false end
if redis.call('HLEN', KEYS[2]) ~= tonumber(ARGV[5]) then return redis.error_reply('incomplete session snapshot') end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('PERSIST', KEYS[2])
if previous and previous ~= ARGV[1] then
  redis.call('EXPIRE', ARGV[2] .. previous, ARGV[3])
end
return previous or ''
)lua";

RUVIA_DB_PROJECTION(SessionSnapshot, RUVIA_DB_COLUMN(access_key_hash, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(expires_at_ms, std::string), RUVIA_DB_COLUMN(scopes, std::string), RUVIA_DB_COLUMN(device_ids, std::string));

// 首投按设备排除，重试按 (事件, 目标) 排除；重启时从已提交进度继续，不需要租约。
// 选批只读。没有有效目标也返回原键，和网络回执一样在原窗口内幂等结算。
inline constexpr std::string_view kDueDeliveries = R"sql(
WITH pending AS MATERIALIZED (
    SELECT id, aggregate_id, available_at, occurred_at
      FROM outbox_event
     WHERE aggregate_type IN ('telemetry','command','alert')
       AND published_at IS NULL AND dead_lettered_at IS NULL
       AND aggregate_id <> ALL($1::text[])
     ORDER BY available_at, occurred_at, id
     LIMIT CASE WHEN $3::int > 0 THEN 256 ELSE 0 END
), heads AS (
    SELECT DISTINCT ON (aggregate_id) id, available_at, occurred_at
      FROM pending WHERE available_at <= now()
     ORDER BY aggregate_id, available_at, occurred_at, id
), retries AS MATERIALIZED (
    SELECT event_id, target_id, access_key_id, kind, attempts, retry_at, expires_at, body
      FROM open_delivery_progress p
     WHERE retry_at IS NOT NULL AND NOT EXISTS (
         SELECT FROM unnest($2::uuid[], $7::uuid[]) busy(event_id, target_id)
          WHERE (busy.event_id, busy.target_id) = (p.event_id, p.target_id)
     )
     ORDER BY retry_at, event_id, target_id LIMIT $4::int
), due AS (
    -- 先取每台设备的队首，再按空闲名额截断，避免反复为本轮发不出的设备查授权。
    (SELECT id, NULL::uuid AS previous_target, NULL::uuid AS previous_key, NULL::varchar AS previous_kind,
            0 AS attempts, available_at AS due_at, NULL::timestamptz AS expires_at, NULL::text AS body
       FROM heads ORDER BY available_at, occurred_at, id LIMIT $3::int)
    UNION ALL
    SELECT event_id, target_id, access_key_id, kind, attempts, retry_at, expires_at, body
      FROM retries WHERE retry_at <= now()
), authorized AS MATERIALIZED (
    SELECT d.*, e.event_type, e.aggregate_id AS device_id, e.occurred_at, e.payload, destination.*
      FROM due d JOIN outbox_event e ON e.id = d.id
      LEFT JOIN LATERAL (
        SELECT t.id AS target_id, t.access_key_id, t.kind, t.url, t.headers, t.secret, t.username, t.password,
               t.timeout_seconds, t.skip_tls_verify, k.expires_at AS key_expiry,
               v.name AS device_name, v.protocol_params->>'device_code' AS current_code
          FROM open_access_key_device b
          JOIN device v ON v.id = b.device_id AND v.deleted_at IS NULL
          JOIN open_access_key k ON k.id = b.access_key_id
          JOIN open_delivery_target t ON t.access_key_id = k.id
         WHERE b.device_id = e.aggregate_id::uuid
           AND k.deleted_at IS NULL AND k.status = 'enabled' AND (k.expires_at IS NULL OR k.expires_at > now())
           AND t.deleted_at IS NULL AND t.status = 'enabled' AND t.event_types ? e.event_type
           AND k.scopes ? CASE e.event_type
               WHEN 'device.alert.triggered' THEN 'alert:read' WHEN 'device.alert.resolved' THEN 'alert:read'
               WHEN 'device.command.accepted' THEN 'device:command' WHEN 'device.command.updated' THEN 'device:command'
               WHEN 'device.data.reported' THEN 'device:realtime' WHEN 'device.image.reported' THEN 'device:realtime' END
           AND CASE WHEN d.attempts = 0 THEN
               NOT EXISTS (SELECT FROM open_delivery_progress p WHERE p.event_id = d.id AND p.target_id = t.id)
               ELSE d.expires_at > now() AND t.id = d.previous_target AND t.kind = d.previous_kind AND k.id = d.previous_key END
         ORDER BY t.id LIMIT 4
      ) destination ON true
), candidates AS (
    -- 先判断是否只剩一个首投目标，再按全局名额和字节截断；在途设备不参与首投选择。
    (SELECT *, count(*) OVER (PARTITION BY id) = 1 AS last_target
       FROM authorized WHERE attempts = 0 ORDER BY due_at, id, target_id LIMIT $3)
    UNION ALL
    SELECT *, false FROM authorized WHERE attempts > 0
), sized AS (
    SELECT *, CASE WHEN target_id IS NULL THEN 0 ELSE coalesce(octet_length(body), octet_length(payload::text)) +
           octet_length(url) + octet_length(headers::text) END AS bytes FROM candidates
), ranked AS (
    SELECT *, sum(bytes) OVER (ORDER BY due_at, id, target_id) AS total FROM sized
), batch AS (
    SELECT id::text AS event_id, event_type, device_id, payload->>'device_code' AS device_code,
           floor(extract(epoch FROM occurred_at) * 1000)::bigint AS occurred_at_ms,
           CASE WHEN target_id IS NULL THEN NULL WHEN attempts = 0 THEN (payload->'data')::text ELSE body END AS data,
           device_name, current_code, coalesce(target_id, previous_target)::text AS target_id, target_id IS NULL AS retire,
           access_key_id::text, kind, url, headers::text,
           secret, username, password, timeout_seconds, skip_tls_verify, attempts, due_at, last_target,
           floor(extract(epoch FROM least(key_expiry, expires_at)) * 1000)::bigint AS expires_at_ms
      FROM ranked WHERE total <= $5::bigint OR (total = bytes AND $6::boolean)
)
SELECT b.*, summary.* FROM (
    SELECT (SELECT count(*) = 256 FROM pending) AS full_page,
           -- 本轮已到期的行不能盖住后续截止。选中但字节不足的行等在途归还容量。
           ceil(extract(epoch FROM least((SELECT min(available_at) FROM pending WHERE available_at > now()),
                                         (SELECT min(retry_at) FROM retries WHERE retry_at > now()))
                                  - clock_timestamp()) * 1000)::bigint AS delay
) summary LEFT JOIN batch b ON true ORDER BY b.due_at, b.event_id, b.target_id
)sql";

// 最后一个首投目标成功时，直接用父事件结算，不再写目标进度、重查授权。部分完成或失败
// 才需要独立进度。只有本次推进的目标能写日志，提交回包丢失后可按原批重交。
inline constexpr std::string_view kPersistDeliveries = R"sql(
WITH incoming AS MATERIALIZED (
    SELECT *, to_timestamp(completed_ms / 1000.0) AS completed,
           CASE WHEN failed THEN to_timestamp(completed_ms / 1000.0) + delay_ms * interval '1 millisecond' END AS due
      FROM json_to_recordset($1::json) AS r(
        log_id uuid, event_id uuid, target_id uuid, access_key_id uuid, kind text, attempts int,
        failed boolean, finish boolean, completed_ms bigint, delay_ms int, target text, http_status int,
        message text, body text, response jsonb
      )
), discarded AS MATERIALIZED (
    SELECT * FROM json_to_recordset($2::json) AS r(event_id uuid, target_id uuid, attempts int)
), retired AS (
    UPDATE open_delivery_progress p SET retry_at = NULL, expires_at = NULL, body = NULL
      FROM discarded d WHERE p.event_id = d.event_id AND p.target_id = d.target_id
       AND p.retry_at IS NOT NULL AND p.attempts = d.attempts
), finished AS (
    UPDATE outbox_event e SET published_at = now(), attempts = e.attempts + 1, last_error = NULL
      FROM (SELECT event_id, target_id FROM incoming WHERE finish
            UNION ALL SELECT event_id, target_id FROM discarded WHERE target_id IS NULL) i
     WHERE e.id = i.event_id AND e.published_at IS NULL AND e.dead_lettered_at IS NULL
    RETURNING e.id AS event_id, i.target_id
), started AS (
    INSERT INTO open_delivery_progress(event_id, target_id, access_key_id, kind, attempts, retry_at, expires_at, body)
    SELECT event_id, target_id, access_key_id, kind, attempts, due,
           CASE WHEN failed THEN completed + interval '168 hours' END,
           CASE WHEN failed THEN body END
      FROM incoming WHERE attempts = 1 AND NOT finish
    ON CONFLICT (event_id, target_id) DO NOTHING
    RETURNING event_id, target_id
), retried AS (
    -- 上次重试成功但回包丢失，保留期回收可能已经级联删除进度。重交不能重新插入。
    UPDATE open_delivery_progress p SET
        attempts = i.attempts,
        retry_at = CASE WHEN i.failed THEN least(i.due, p.expires_at) END,
        expires_at = CASE WHEN i.failed THEN p.expires_at END,
        body = CASE WHEN i.failed THEN p.body END
      FROM incoming i
     WHERE i.attempts > 1 AND p.event_id = i.event_id AND p.target_id = i.target_id
       AND p.retry_at IS NOT NULL AND p.attempts + 1 = i.attempts
       AND p.access_key_id = i.access_key_id AND p.kind = i.kind
    RETURNING p.event_id, p.target_id
), logged AS (
    INSERT INTO open_access_log(id, access_key_id, target_id, direction, action, event_type, status,
                                http_method, target, http_status, device_id, device_code, message,
                                request_payload, response_payload, created_at)
    SELECT i.log_id, i.access_key_id, i.target_id, 'push', i.kind, e.event_type,
           CASE WHEN i.failed THEN 'failed' ELSE 'success' END,
           CASE WHEN i.kind = 'mqtt' THEN 'PUBLISH' ELSE 'POST' END,
           i.target, nullif(i.http_status, 0), e.aggregate_id::uuid, nullif(e.payload->>'device_code', ''),
           nullif(i.message, ''), i.body::jsonb, i.response, i.completed
      FROM incoming i JOIN (SELECT * FROM finished UNION ALL SELECT * FROM started UNION ALL SELECT * FROM retried) applied USING (event_id, target_id)
      JOIN outbox_event e ON e.id = i.event_id
    RETURNING id, target_id, access_key_id, action, created_at, status, message, http_status
), latest AS (
    SELECT DISTINCT ON (target_id, access_key_id) *,
           max(created_at) FILTER (WHERE status = 'success') OVER target AS succeeded,
           max(created_at) FILTER (WHERE status = 'failed') OVER target AS failed
      FROM logged WINDOW target AS (PARTITION BY target_id, access_key_id)
     ORDER BY target_id, access_key_id, created_at DESC, id DESC
), refreshed AS (
    UPDATE open_delivery_target t
       SET last_triggered_at = greatest(t.last_triggered_at, l.created_at),
           last_success_at = greatest(t.last_success_at, l.succeeded),
           last_failure_at = greatest(t.last_failure_at, l.failed),
           last_error = CASE WHEN t.last_triggered_at > l.created_at THEN t.last_error ELSE l.message END,
           last_http_status = CASE WHEN t.last_triggered_at > l.created_at THEN t.last_http_status ELSE l.http_status END,
           updated_at = now()
      FROM latest l WHERE t.id = l.target_id AND t.access_key_id = l.access_key_id AND t.kind = l.action AND t.deleted_at IS NULL
)
SELECT count(*) AS published FROM finished
)sql";

} // namespace service::access::persistence
