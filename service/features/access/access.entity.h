#pragma once

#include <cstdint>
#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>
#include <map>
#include <ruvia/redis_executor.h>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>

#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/features/access/access.types.h"
#include "service/utils/json.h"
#include "service/utils/number.h"

namespace service::access::persistence {

// 访问会话投影激活：KEYS[1]=当前版本指针，KEYS[2]=新版本 Hash；ARGV[1]=新版本，ARGV[2]=版本键前缀，
// ARGV[3]=旧版本保留秒数。切换指针、持久化新版本并让旧版本按宽限期过期，返回旧版本或空串。
inline constexpr std::string_view kSessionActivateScript = R"lua(
local previous = redis.call('GET', KEYS[1])
redis.call('SET', KEYS[1], ARGV[1])
redis.call('PERSIST', KEYS[2])
if previous and previous ~= ARGV[1] then
  redis.call('EXPIRE', ARGV[2] .. previous, ARGV[3])
end
return previous or ''
)lua";

// 开放接入事件发布契约（Webhook/开放 MQTT 消费 event() 流）：同一 eventType + eventId 只写入一次，
// 幂等键保留 kEventPublicationTtlSeconds；写入后唤醒发布实例的共享 Webhook 任务。
// KEYS：1=事件流，2=幂等键，3=唤醒流，4=事件输入频道，5=唤醒输入频道；
// ARGV：1=事件流长度上限，2=幂等键 TTL 秒，3=唤醒流长度上限，4=唤醒任务名，5.. 为事件字段名/值。已发布时返回 false。
inline constexpr std::string_view kPublishEventScript = R"lua(
if redis.call('EXISTS', KEYS[2]) ~= 0 then return false end
local arguments = {'MAXLEN', '~', ARGV[1], '*'}
for index = 5, #ARGV do arguments[#arguments + 1] = ARGV[index] end
local id = redis.call('XADD', KEYS[1], unpack(arguments))
redis.call('SET', KEYS[2], '1', 'EX', ARGV[2])
local wake = redis.call('XADD', KEYS[3], 'MAXLEN', '~', ARGV[3], '*', 'task', ARGV[4])
redis.call('PUBLISH', KEYS[4], id)
redis.call('PUBLISH', KEYS[5], wake)
return id
)lua";

// 投递结果入队与 DeliveryProgressRecord 进度原子写入：KEYS[1]=结果流，KEYS[2]=进度 Hash，KEYS[3]=唤醒流；
// KEYS[4]=结果流输入通知频道，KEYS[5]=唤醒流输入通知频道。
// ARGV[1]=目标 ID，ARGV[2]=结果流长度上限，ARGV[3]=进度 TTL 秒，ARGV[4]=唤醒流长度上限，ARGV[5]=唤醒任务名，
// ARGV[6]='1' 时记录目标已完成，ARGV[7..]=结果字段名/值。目标已完成时返回 false。
inline constexpr std::string_view kDeliveryResultScript = R"lua(
if redis.call('HEXISTS', KEYS[2], ARGV[1]) ~= 0 then return false end
local arguments = {'MAXLEN', '~', ARGV[2], '*'}
for index = 7, #ARGV do arguments[#arguments + 1] = ARGV[index] end
local id = redis.call('XADD', KEYS[1], unpack(arguments))
if ARGV[6] == '1' then
redis.call('HSET', KEYS[2], ARGV[1], '1')
redis.call('EXPIRE', KEYS[2], ARGV[3])
end
local wake = redis.call('XADD', KEYS[3], 'MAXLEN', '~', ARGV[4], '*', 'task', ARGV[5])
redis.call('PUBLISH', KEYS[4], id)
redis.call('PUBLISH', KEYS[5], wake)
return id
)lua";

RUVIA_DB_ENTITY(OpenAccessKeyEntity, "open_access_key", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }), RUVIA_DB_COLUMN(access_key_prefix, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 16 }), RUVIA_DB_COLUMN(access_key_hash, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }), RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::inferred, .enum_name_ = ruvia::fixed_string{ "status_enum" }, .default_expression_ = ruvia::fixed_string{ "'enabled'::status_enum" } }), RUVIA_DB_COLUMN(scopes, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }), RUVIA_DB_COLUMN(expires_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_used_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_used_ip, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(remark, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 200 }), RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }))

RUVIA_DB_ENTITY(OpenAccessKeyDeviceEntity, "open_access_key_device", RUVIA_DB_COLUMN(access_key_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }))

RUVIA_DB_ENTITY(OpenAccessLogEntity, "open_access_log", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(access_key_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(webhook_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(mqtt_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(direction, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20 }), RUVIA_DB_COLUMN(action, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 50 }), RUVIA_DB_COLUMN(event_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 100 }), RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20 }), RUVIA_DB_COLUMN(http_method, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 10 }), RUVIA_DB_COLUMN(target, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(request_ip, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(http_status, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .nullable_ = true }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(device_code, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 100 }), RUVIA_DB_COLUMN(message, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(request_payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }), RUVIA_DB_COLUMN(response_payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }))

RUVIA_DB_ENTITY(OpenWebhookEntity, "open_webhook", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(access_key_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }), RUVIA_DB_COLUMN(url, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::inferred, .enum_name_ = ruvia::fixed_string{ "status_enum" }, .default_expression_ = ruvia::fixed_string{ "'enabled'::status_enum" } }), RUVIA_DB_COLUMN(secret, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 255 }), RUVIA_DB_COLUMN(headers, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }), RUVIA_DB_COLUMN(event_types, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[\"device.data.reported\"]'::jsonb" } }), RUVIA_DB_COLUMN(timeout_seconds, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "5" } }), RUVIA_DB_COLUMN(last_triggered_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_success_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_failure_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_http_status, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .nullable_ = true }), RUVIA_DB_COLUMN(last_error, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(skip_tls_verify, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }))

RUVIA_DB_ENTITY(OpenMqttEntity, "open_mqtt", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(access_key_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }), RUVIA_DB_COLUMN(broker_url, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(username, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(password, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "'enabled'" } }), RUVIA_DB_COLUMN(event_types, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[\"device.data.reported\"]'::jsonb" } }), RUVIA_DB_COLUMN(timeout_seconds, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "5" } }), RUVIA_DB_COLUMN(last_triggered_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_success_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_failure_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_error, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }))

// 投递重试队列：Sorted Set（KEYS[1]）按下次投递毫秒时间排序重试 ID；条目 Hash 为 ARGV 前缀 + 重试 ID，
// 保存事件快照、目标与已尝试次数，自首次失败起按保留期 PEXPIREAT 过期，过期后由 Redis 丢弃。
// 入队：KEYS[1]=队列，KEYS[2]=条目；ARGV[1]=重试 ID，ARGV[2]=到期毫秒，ARGV[3]=过期毫秒，
// ARGV[4..]=条目字段名/值。条目已存在（同一事件目标重复失败）时不重置，返回 0。由入队的 Worker 按最近到期唤醒处理。
inline constexpr std::string_view kScheduleRetryScript = R"lua(
if redis.call('EXISTS', KEYS[2]) ~= 0 then return 0 end
local fields = {}
for index = 4, #ARGV do fields[#fields + 1] = ARGV[index] end
redis.call('HSET', KEYS[2], unpack(fields))
redis.call('PEXPIREAT', KEYS[2], ARGV[3])
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
return 1
)lua";

// 认领到期重试：KEYS[1]=队列；ARGV[1]=当前毫秒，ARGV[2]=认领租约到期毫秒，ARGV[3]=最多条数，ARGV[4]=条目键前缀。
// 已过期的条目从队列移除；认领的条目推迟到租约到期，认领者失联后由其他 Worker 接手。
// 返回 {{重试 ID, 条目字段数组}...}, 最近到期毫秒或 false。
inline constexpr std::string_view kClaimRetryScript = R"lua(
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[3]))
local claimed = {}
for _, id in ipairs(due) do
  local fields = redis.call('HGETALL', ARGV[4] .. id)
  if #fields == 0 then
    redis.call('ZREM', KEYS[1], id)
  else
    redis.call('ZADD', KEYS[1], ARGV[2], id)
    claimed[#claimed + 1] = {id, fields}
  end
end
local first = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
return {claimed, first[2] or false}
)lua";

// 重试结束：KEYS[1]=队列，KEYS[2]=条目；ARGV[1]=重试 ID，ARGV[2]=下次到期毫秒（空串表示完成并删除）。
// 重新排期时累加尝试次数；条目已过期则一并移出队列。返回尝试次数，删除时返回 0。
inline constexpr std::string_view kSettleRetryScript = R"lua(
if ARGV[2] == '' or redis.call('EXISTS', KEYS[2]) == 0 then
  redis.call('DEL', KEYS[2])
  redis.call('ZREM', KEYS[1], ARGV[1])
  return 0
end
local attempts = redis.call('HINCRBY', KEYS[2], 'attempts', 1)
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
return attempts
)lua";

} // namespace service::access::persistence

namespace service::access::delivery {

// Existing Hash stores completed target IDs as dynamic fields, with value 1.
// Ruvia Redis ORM cannot map this key format and dynamic fields; the result message
// and progress must be written atomically by the same Lua operation.
struct DeliveryProgressRecord final {
    std::set<std::string, std::less<>> completedTargets;

    static std::string key(std::string_view eventType, std::string_view eventId) {
        return "iot:open-access:delivery-progress:" + std::string(eventType) + ":" + std::string(eventId);
    }

    static DeliveryProgressRecord decode(const ruvia::redis_value& reply) {
        if (reply.kind() != ruvia::redis_value::kind_type::array) {
            throw std::runtime_error("read webhook delivery progress: expected array");
        }
        DeliveryProgressRecord record;
        for (const auto& value : reply.array()) {
            if (value.kind() != ruvia::redis_value::kind_type::string) {
                throw std::runtime_error("webhook delivery progress contains a non-string target");
            }
            record.completedTargets.emplace(value.string());
        }
        return record;
    }
};

// 投递重试条目：键与字段为固定契约，原子入队、认领与排期由 persistence 中的 Lua 维护。
struct DeliveryRetryRecord final {
    static constexpr std::string_view kScheduleKey{ "iot:open-access:retry:schedule" };
    static constexpr std::string_view kEntryPrefix{ "iot:open-access:retry:entry:" };

    std::string id;
    std::string targetId;
    std::int64_t attempts{ 0 };
    Delivery delivery;

    static std::string retryId(std::string_view eventType, std::string_view eventId, std::string_view targetId) {
        return std::string(eventType) + ":" + std::string(eventId) + ":" + std::string(targetId);
    }

    static std::string entryKey(std::string_view id) { return std::string(kEntryPrefix) + std::string(id); }

    static DeliveryRetryRecord decode(std::string id, const ruvia::redis_value& fields) {
        if (fields.kind() != ruvia::redis_value::kind_type::array || fields.array().size() % 2 != 0) {
            throw std::runtime_error("read delivery retry: expected field pairs");
        }
        DeliveryRetryRecord record;
        record.id = std::move(id);
        const auto& values = fields.array();
        for (std::size_t index = 0; index < values.size(); index += 2) {
            if (values[index].kind() != ruvia::redis_value::kind_type::string ||
                values[index + 1].kind() != ruvia::redis_value::kind_type::string) {
                throw std::runtime_error("read delivery retry: non-string field");
            }
            const auto name = values[index].string();
            std::string value(values[index + 1].string());
            if (name == "target_id") {
                record.targetId = std::move(value);
            } else if (name == "attempts") {
                record.attempts = service::utils::parseInt64(std::optional<std::string_view>(value)).value_or(0);
            } else if (name == "event_id") {
                record.delivery.id = std::move(value);
            } else if (name == "event_type") {
                record.delivery.eventType = std::move(value);
            } else if (name == "device_id") {
                record.delivery.deviceId = std::move(value);
            } else if (name == "device_code") {
                record.delivery.deviceCode = std::move(value);
            } else if (name == "occurred_at") {
                record.delivery.occurredAt = std::move(value);
            } else if (name == "body") {
                record.delivery.body = std::move(value);
            }
        }
        if (record.targetId.empty() || record.delivery.id.empty() || record.delivery.eventType.empty()) {
            throw std::runtime_error("read delivery retry: missing target or event");
        }
        return record;
    }
};

// Existing telemetry Hash uses dynamic point fields and JSON values. Redis ORM
// cannot map this fixed key format and heterogeneous fields. Preserve missing
// configuration, null values, and malformed-field handling when decoding.
struct LatestValuesRecord final {
    struct Point final {
        std::int64_t sort{ 0 };
        std::int64_t observedAt{ 0 };
        std::string id;
        std::string name;
        std::string value{ "null" };
        std::string unit;
        std::string dataType;
        std::string encode;
        std::string access{ "ro" };
    };

    std::set<std::string, std::less<>> configured;
    std::map<std::string, Point, std::less<>> latest;
    bool hasConfigured{};

    static LatestValuesRecord decode(const ruvia::redis_value& reply) {
        LatestValuesRecord record;
        auto& configured = record.configured;
        auto& latest = record.latest;
        auto& hasConfigured = record.hasConfigured;
        if (reply.kind() == ruvia::redis_value::kind_type::array) {
            const auto& entries = reply.array();
            for (std::size_t index = 0; index + 1 < entries.size(); index += 2) {
                if (entries[index].kind() != ruvia::redis_value::kind_type::string ||
                    entries[index + 1].kind() != ruvia::redis_value::kind_type::string) {
                    continue;
                }
                const auto field = entries[index].string();
                const auto raw = entries[index + 1].string();
                if (field == "_element_ids") {
                    hasConfigured = true;
                    const auto parsedValue = ruvia::json_value::parse(raw);
                    if (!parsedValue.has_value()) {
                        throw std::invalid_argument("invalid latest values configuration");
                    }
                    const auto& parsed = parsedValue.value();
                    if (parsed.is_object()) {
                        (void)parsed.for_each_field(
                            [&](std::string_view name, const ruvia::json_value&) {
                                if (!name.empty()) {
                                    configured.emplace(name);
                                }
                                return true;
                            }
                        );
                    }
                    continue;
                }
                if (field.empty() || field.front() == '_') {
                    continue;
                }
                const auto parsedValue = ruvia::json_value::parse(raw);
                if (!parsedValue.has_value()) {
                    throw std::invalid_argument("invalid latest point value");
                }
                const auto& parsed = parsedValue.value();
                if (!parsed.is_object()) {
                    continue;
                }
                Point point;
                point.id.assign(field);
                if (const auto value = parsed.get<ruvia::string>("id").take_value()) {
                    point.id.assign(value->view());
                }
                point.name = point.id;
                if (const auto value = parsed.get<ruvia::string>("name").take_value()) {
                    point.name.assign(value->view());
                }
                if (const auto value = parsed.get<ruvia::string>("unit").take_value()) {
                    point.unit.assign(value->view());
                }
                if (const auto value = parsed.get<ruvia::string>("dataType").take_value()) {
                    point.dataType.assign(value->view());
                }
                if (const auto value = parsed.get<ruvia::string>("encode").take_value()) {
                    point.encode.assign(value->view());
                }
                if (const auto value = parsed.get<std::int64_t>("sort").take_value()) {
                    point.sort = *value;
                }
                if (const auto value = parsed.get<std::int64_t>("observedAt").take_value()) {
                    point.observedAt = *value;
                }
                if (const auto value = parsed.get<ruvia::json_value>("value").take_value()) {
                    point.value = service::message::telemetry::canonicalPointJson(
                        value->view(),
                        point.dataType
                    );
                }
                if (const auto value = parsed.get<ruvia::string>("access").take_value(); value && value->view() == "rw") {
                    point.access = "rw";
                }
                latest.insert_or_assign(point.id, std::move(point));
            }
        }
        return record;
    }
};

} // namespace service::access::delivery
