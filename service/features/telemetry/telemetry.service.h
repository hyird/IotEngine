#pragma once
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_value.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/http.h"
#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/redis_scope.h"
#include "service/common/worker.h"
#include "service/features/access/access.service.h"
#include "service/features/configuration/configuration.entity.h"
#include "service/features/configuration/configuration.service.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/telemetry/latest/latest.entity.h"
#include "service/features/telemetry/latest/latest.service.h"
#include "service/features/telemetry/telemetry.entity.h"
#include "service/features/telemetry/telemetry.protocol.h"
#include "service/utils/json.h"

namespace service::telemetry {

// Dispatch 读取 parsedStream() 并复制到各消费者流；告警复制流由 alert 组件消费。
enum class Consumer { Dispatch,
                      History,
                      Latest,
                      Delivery };

inline std::string consumerStream(Consumer consumer) {
    switch (consumer) {
        case Consumer::History:
            return std::string(message::telemetry::kHistoryStream);
        case Consumer::Latest:
            return std::string(message::telemetry::kLatestStream);
        case Consumer::Delivery:
            return std::string(message::telemetry::kDeliveryStream);
        case Consumer::Dispatch:
            break;
    }
    return message::parsedStream();
}

// 一批遥测的复制回执与五份消费者副本在一个脚本内原子提交；消费者流从不修剪待确认条目，各消费者自行 XACK+XDEL。
// KEYS[1..5]: history、latest、alerts、delivery、sync 消费者流；KEYS[6]: 本实例共享唤醒流；KEYS[7..12]: 对应流的输入通知频道；KEYS[13..]: 每条遥测的复制回执键。
// ARGV[1]: 唤醒流容量；ARGV[2]: 告警消费者的唤醒任务名；之后按条目顺序依次为 <字段名值个数> <name> <value> ...
// 回执已存在时不重复复制；若重复投递携带原始帧身份（raw_packet_ids 非空），只向 history 追加以补记原始帧关联。
// 每条遥测只解析、规范化与修复 UTF-8 一次，整批一次 EVAL 复制到全部消费者流；每条受影响流在整批结束时至多 PUBLISH 一次最新条目 ID。
inline constexpr std::string_view kFanoutScript = R"lua(
for i=1,5 do
 local kind = redis.call('TYPE',KEYS[i]).ok
 if kind ~= 'none' and kind ~= 'stream' then
  return redis.error_reply('telemetry consumer key must be a stream')
 end
end
local copied = 0
local published = {}
local cursor = 3
for entry=13,#KEYS do
 local count = tonumber(ARGV[cursor])
 if not count then return redis.error_reply('telemetry fanout field count is missing') end
 local fields = {'*'}
 local replay = false
 local history_only = false
 for i=cursor+1,cursor+count,2 do
  fields[#fields+1]=ARGV[i]
  fields[#fields+1]=ARGV[i+1]
  if ARGV[i] == 'raw_packet_ids' and ARGV[i+1] ~= '[]' then replay = true end
  if ARGV[i] == 'history_only' and ARGV[i+1] == '1' then history_only = true end
 end
 cursor = cursor + count + 1
 if redis.call('EXISTS',KEYS[entry]) ~= 0 then
  if replay then
   published[1] = redis.call('XADD',KEYS[1],unpack(fields))
  end
 else
  local last = history_only and 1 or 5
  for i=1,last do
   published[i] = redis.call('XADD',KEYS[i],unpack(fields))
  end
  redis.call('SET',KEYS[entry],'1','EX',604800)
  copied = copied + 1
 end
end
for i=1,5 do
 if published[i] then
  redis.call('PUBLISH',KEYS[i+6],published[i])
 end
end
if copied > 0 then
 local id = redis.call('XADD',KEYS[6],'MAXLEN','~',ARGV[1],'*','task',ARGV[2])
 redis.call('PUBLISH',KEYS[12],id)
end
return copied
)lua";

// 每条遥测只解析、规范化与修复 UTF-8 一次，整批一次 EVAL 复制到全部消费者流。
template <class Redis>
ruvia::task<void> fanout(const Redis& redis, const service::message::RedisChannelScope& scope, const std::vector<message::StreamMessage>& messages, std::string_view instanceId) {
    if (messages.empty()) {
        co_return;
    }
    std::vector<std::string> receipts;
    std::vector<std::vector<message::StreamField>> entries;
    std::vector<std::string> counts;
    receipts.reserve(messages.size());
    entries.reserve(messages.size());
    counts.reserve(messages.size());
    std::size_t argumentCount = 0;
    for (const auto& input : messages) {
        auto parsed = message::parsedFrom(input);
        // Dispatch 读取 parsedStream 时带条目 ID；边缘原始遥测直接扇出，没有发布顺序。
        parsed.sequence = input.id.empty() ? std::string{} : message::streamSequence(input.id);
        contract::normalize(parsed);
        contract::repairInvalidUtf8(parsed);
        receipts.push_back(std::string(message::telemetry::kFanoutReceiptPrefix) + parsed.messageId);
        auto fields = message::parsedFields(parsed);
        counts.push_back(std::to_string(fields.size() * 2));
        argumentCount += 1 + fields.size() * 2;
        entries.push_back(std::move(fields));
    }
    const auto wakeStream = message::workerWakeStream(std::nullopt, instanceId);
    const std::string inputChannels[]{
        message::consumer::inputChannel(scope, message::telemetry::kHistoryStream),
        message::consumer::inputChannel(scope, message::telemetry::kLatestStream),
        message::consumer::inputChannel(scope, message::telemetry::kAlertsStream),
        message::consumer::inputChannel(scope, message::telemetry::kDeliveryStream),
        message::consumer::inputChannel(scope, message::telemetry::kSyncStream),
        message::consumer::inputChannel(scope, wakeStream)
    };
    std::vector<std::string_view> keys;
    keys.reserve(12 + receipts.size());
    keys.insert(keys.end(), { message::telemetry::kHistoryStream, message::telemetry::kLatestStream, message::telemetry::kAlertsStream, message::telemetry::kDeliveryStream, message::telemetry::kSyncStream, wakeStream });
    for (const auto& channel : inputChannels) {
        keys.push_back(channel);
    }
    for (const auto& receipt : receipts) {
        keys.push_back(receipt);
    }
    const auto wakeCapacity = std::to_string(message::kWorkerWakeCapacity);
    std::vector<std::string_view> arguments{ wakeCapacity, message::workerStreamTaskName(message::WorkerStreamTask::TelemetryAlerts) };
    arguments.reserve(2 + argumentCount);
    for (std::size_t index = 0; index < entries.size(); ++index) {
        arguments.push_back(counts[index]);
        for (const auto& field : entries[index]) {
            arguments.push_back(field.name);
            arguments.push_back(field.value);
        }
    }
    const auto reply = co_await redis.eval(kFanoutScript, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        utils::redis::throwValue("telemetry fanout", reply);
    }
}

class TelemetryService {
  public:
    template <typename Redis>
    static ruvia::task<std::optional<std::int64_t>> retireExpiredFreshness(const Redis& redis, const service::message::RedisChannelScope& scope) {
        co_await latest::expireStale(redis, scope);
        co_await latest::expireConnections(redis, scope);
        co_return co_await latest::nextDeadline(redis);
    }

    template <typename Context>
    static ruvia::task<void> initializeDevice(Context& context, std::string_view id, std::string_view deviceCode) {
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(10002, "Invalid telemetry object identifier", 400);
        }
        co_await latest::initializeDevice(
            ruvia::redis(context),
            context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels,
            id,
            deviceCode
        );
        co_await latest::projectDevice(context, id);
    }

    template <typename Context>
    static ruvia::task<void> projectDevice(Context& context, std::string_view id) {
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(10002, "Invalid telemetry object identifier", 400);
        }
        co_await latest::projectDevice(context, id);
    }

    template <typename Context>
    static ruvia::task<void> projectProtocol(Context& context, std::string_view id) {
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(10002, "Invalid telemetry object identifier", 400);
        }
        co_await latest::projectProtocol(context, id);
    }

    template <typename Context>
    static ruvia::task<void> eraseDevice(Context& context, std::string_view id) {
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(10002, "Invalid telemetry object identifier", 400);
        }
        co_await latest::eraseDevice(
            ruvia::redis(context),
            context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels,
            id
        );
    }

    static ruvia::task<void> ingest(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages) {
        co_await fanout(ruvia::redis(context), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, messages, context.worker_state<std::optional<common::WorkerIdentity>>().value().instanceId);
    }

    // 消费者副本已由 Dispatch 规范化并修复 UTF-8；这里只解码流字段，并对升级前未修复的副本按需修复（合法文本不复制）。
    static ruvia::task<void> apply(ruvia::web_worker_context& context, Consumer consumer, const std::vector<message::StreamMessage>& messages) {
        if (consumer == Consumer::Dispatch) {
            co_await ingest(context, messages);
            co_return;
        }
        std::vector<message::ParsedDeviceMessage> parsedMessages;
        parsedMessages.reserve(messages.size());
        for (const auto& message : messages) {
            auto parsed = message::parsedFrom(message);
            contract::repairInvalidUtf8(parsed);
            if (consumer != Consumer::Latest && contract::isSl651EmptyReport(parsed)) {
                continue;
            }
            parsedMessages.push_back(std::move(parsed));
        }
        if (parsedMessages.empty()) {
            co_return;
        }
        co_await service::configuration::fenceAcquisition(context, parsedMessages, [&context, &parsedMessages, consumer]() -> ruvia::task<void> {
            if (consumer != Consumer::History) {
                std::erase_if(parsedMessages, [](const auto& value) {
                    return value.historyOnly;
                });
            } else {
                std::erase_if(parsedMessages, [](const auto& value) {
                    return value.historyOnly && value.source == "derived" && !value.configurationDigest.empty();
                });
            }
            if (parsedMessages.empty()) {
                co_return;
            }
            const auto redis = ruvia::redis(context);
            const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
            switch (consumer) {
                case Consumer::History: {
                    co_await persist(context, parsedMessages);
                    std::vector<std::string> deviceIds;
                    deviceIds.reserve(parsedMessages.size());
                    for (const auto& parsed : parsedMessages) {
                        if (parsed.source != "derived" || parsed.configurationDigest.empty()) {
                            deviceIds.emplace_back(parsed.deviceId);
                        }
                    }
                    std::ranges::sort(deviceIds);
                    deviceIds.erase(std::unique(deviceIds.begin(), deviceIds.end()), deviceIds.end());
                    // Latest publishes device.realtime for the same samples; History
                    // only tells readers of persisted rows (open history stream).
                    if (!deviceIds.empty()) {
                        co_await service::live::publish(redis, scope, service::message::live::topic::kDeviceHistory, deviceIds);
                    }
                    break;
                }
                case Consumer::Latest:
                    co_await latest::update(redis, scope, parsedMessages, context.worker_state<std::optional<common::WorkerIdentity>>().value().instanceId);
                    break;
                case Consumer::Delivery:
                    co_await service::access::event::publishMany(redis, scope, parsedMessages, context.worker_state<std::optional<common::WorkerIdentity>>().value().instanceId);
                    break;
                case Consumer::Dispatch:
                    break;
            }
        });
    }

  protected:
    template <typename Database>
    static auto persistenceQuery(Database&& database, const std::vector<message::ParsedDeviceMessage>& messages, bool authoritativeDerivedHistory = false) {
        std::vector<std::string> rawPayloadArrays;
        rawPayloadArrays.reserve(messages.size());
        for (const auto& message : messages) {
            rawPayloadArrays.push_back(message::rawPayloadsJson(message.rawPayloads));
        }

        using Query = ruvia::db_query;
        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        const auto selectColumns = [](Query& query, std::initializer_list<std::string_view> columns, std::string_view table = {}) {
            for (const auto column : columns) {
                query.add_select(ruvia::db_expr::table_column(table, column));
            }
        };
        const auto emptyJson = ruvia::db_expr::value("{}").cast(Type::jsonb);
        const auto timestamp = [](Query& query, std::int64_t milliseconds) {
            return ruvia::db_expr::call("to_timestamp", { ruvia::db_expr::binary((ruvia::db_expr::value(milliseconds)).cast(Type::double_), Op::divide, ruvia::db_expr::value(1000.0)) });
        };
        ruvia::db_query incoming;
        for (std::size_t index = 0; index < messages.size(); ++index) {
            const auto& parsed = messages[index];
            incoming.values({ (ruvia::db_expr::value(static_cast<std::int64_t>(index))).cast(Type::big_int), timestamp(incoming, parsed.observedAtMs), (ruvia::db_expr::value(parsed.messageId)).cast(Type::uuid), (ruvia::db_expr::value(parsed.deviceId)).cast(Type::uuid), (ruvia::db_expr::value(parsed.linkId)).cast(Type::uuid), (ruvia::db_expr::value(parsed.connectionId)).cast(Type::uuid), (ruvia::db_expr::value(parsed.protocol)).cast(Type::text), (ruvia::db_expr::value(parsed.source)).cast(Type::text), timestamp(incoming, parsed.occurredAtMs), (ruvia::db_expr::value(parsed.valuesJson)).cast(Type::jsonb), (ruvia::db_expr::value(rawPayloadArrays[index])).cast(Type::jsonb), (ruvia::db_expr::value(parsed.storagePolicy)).cast(Type::text), (ruvia::db_expr::value(parsed.historyOnly)).cast(Type::boolean), parsed.configurationDigest.empty() ? (ruvia::db_expr::null()).cast(Type::text) : (ruvia::db_expr::value(parsed.configurationDigest)).cast(Type::text), (ruvia::db_expr::value(!authoritativeDerivedHistory && parsed.source == "derived" && !parsed.configurationDigest.empty())).cast(Type::boolean), (ruvia::db_expr::value(parsed.storageIntervalSeconds)).cast(Type::big_int), (ruvia::db_expr::value(parsed.sequence)).cast(Type::text) });
        }
        ruvia::db_query valid;
        valid.select(ruvia::db_expr::star("incoming")).from("incoming").join(ruvia::db_join_type::inner, service::configuration::persistence::DeviceEntity::table_name(), "current_device", ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::table_column("current_device", service::configuration::persistence::DeviceEntity::column<"id">().name()), Op::equal, ruvia::db_expr::table_column("incoming", "device_id")), Op::and_, ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::table_column("current_device", service::configuration::persistence::DeviceEntity::column<"link_id">().name()), Op::equal, ruvia::db_expr::table_column("incoming", "link_id")), Op::or_, ruvia::db_expr::table_column("incoming", "history_only"))));
        ruvia::db_query requested;
        requested.select(ruvia::db_expr::column("device_id")).distinct().from("valid_incoming");
        ruvia::db_query states;
        selectColumns(states, { "device_id", "last_observed_at", "last_observed_id", "last_data" }, "state");
        states.from(service::telemetry::persistence::DeviceDataIngestStateEntity::table_name(), "state").join(ruvia::db_join_type::inner, "requested", ruvia::db_expr::table_column("state", service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">().name()) == ruvia::db_expr::table_column("requested", "device_id"));
        ruvia::db_query ordered;
        ordered.select(ruvia::db_expr::star("incoming"))
            .from("valid_incoming", "incoming")
            .join(ruvia::db_join_type::inner, "states", ruvia::db_expr::table_column("incoming", "device_id") == ruvia::db_expr::table_column("states", "device_id"));
        const auto unpackValue = [](ruvia::db_expr value) {
            return ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { value }), Op::equal, ruvia::db_expr::value("object")), Op::and_, ruvia::pg_expr::json_has_key(value, "value")), ruvia::pg_expr::json_get(value, "value") } }, value);
        };
        ruvia::pg_query incomingPoints;
        incomingPoints.select({ ruvia::db_expr::table_column("ordered", "input_sequence"), ruvia::db_expr::table_column("ordered", "device_id"), ruvia::db_expr::table_column("ordered", "report_time"), (ruvia::db_expr::table_column("ordered", "id")).as("record_id"), (ruvia::db_expr::table_column("point", "key")).as("element_id"), unpackValue(ruvia::db_expr::table_column("point", "value")).as("point_value") })
            .from("ordered")
            .and_where(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::table_column("ordered", "history_only")))
            .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("ordered", "data"), "values"), emptyJson }) }), "point", {}, { .lateral_ = true });
        ruvia::db_query timeline;
        timeline.select({ ruvia::db_expr::column("input_sequence"), ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id"), (ruvia::db_expr::column("report_time")).as("observed_at"), ruvia::db_expr::column("record_id"), ruvia::db_expr::column("point_value"), ((ruvia::db_expr::value(false)).cast(Type::boolean)).as("baseline") }).from("incoming_points");
        ruvia::db_query baseline;
        baseline.select({ (ruvia::db_expr::null()).cast(Type::big_int), ruvia::db_expr::table_column("latest", service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"device_id">().name()), ruvia::db_expr::table_column("latest", service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"element_id">().name()), ruvia::db_expr::table_column("latest", service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">().name()), ruvia::db_expr::table_column("latest", service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"record_id">().name()), unpackValue(ruvia::db_expr::table_column("latest", service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">().name())), (ruvia::db_expr::value(true)).cast(Type::boolean) })
            .from(service::telemetry::latest::persistence::DeviceLatestValueEntity::table_name(), "latest")
            .join(ruvia::db_join_type::inner, "requested", ruvia::db_expr::table_column("latest", service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"device_id">().name()) == ruvia::db_expr::table_column("requested", "device_id"));
        timeline.combine(ruvia::db_set_operation::union_all, baseline);
        ruvia::db_query pointLagged;

        const std::array<ruvia::db_expr, 2> windowPartition1{ { ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id") } };
        const std::array<ruvia::db_order_term, 4> windowOrder2{ { { ruvia::db_expr::column("observed_at") }, { ruvia::db_expr::column("record_id") }, { ruvia::db_expr::column("baseline"), ruvia::order_direction::desc }, { ruvia::db_expr::column("input_sequence"), ruvia::order_direction::asc, ruvia::db_nulls_order::first } } };
        const ruvia::db_window_options pointOrder{ .partition_by_ = windowPartition1,
                                                   .order_by_ = windowOrder2 };
        pointLagged.select({ ruvia::db_expr::star("timeline"), ((ruvia::db_expr::call("lag", { ruvia::db_expr::column("point_value") })).over(pointOrder)).as("prior_value"), ((ruvia::db_expr::call("lag", { (ruvia::db_expr::value(true)).cast(Type::boolean) })).over(pointOrder)).as("prior_present") }).from("point_timeline", "timeline");
        ruvia::db_query changes;
        changes.select({ ruvia::db_expr::column("input_sequence"), (ruvia::pg_expr::bool_or(ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column("prior_present")), Op::or_, ruvia::db_expr::binary(ruvia::db_expr::column("point_value"), Op::is_distinct_from, ruvia::db_expr::column("prior_value"))))).as("changed") })
            .from("point_lagged")
            .and_where(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::column("baseline")))
            .group_by({ ruvia::db_expr::column("input_sequence") });
        // 存储策略：report 每条上报都是候选，change 只有任一点位与前一观测不同才是候选；history_only 另行处理。
        ruvia::db_query policy;
        const auto policyAccepted = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::table_column("ordered", "storage_policy"), Op::equal, ruvia::db_expr::value("report")), Op::or_, ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::table_column("ordered", "storage_policy"), Op::equal, ruvia::db_expr::value("change")), Op::and_, ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("point_changes", "changed"), ruvia::db_expr::value(false) })));
        // 存储流：平台派生样本为 derived，其余按样本模型（主协议或附加 ExternalIO 方案）区分，无模型为 device。
        const auto modelStream = ((ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(ruvia::db_expr::table_column("ordered", "data"), "model"), "id")).cast(Type::uuid)).cast(Type::text);
        const auto stream = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::table_column("ordered", "source"), Op::equal, ruvia::db_expr::value("derived")), (ruvia::db_expr::value("derived")).cast(Type::text) } }, ruvia::db_expr::coalesce({ modelStream, (ruvia::db_expr::value("device")).cast(Type::text) }));
        policy.select({ ruvia::db_expr::star("ordered"), (policyAccepted).as("policy_accepted"), (stream).as("stream") }).from("ordered").join(ruvia::db_join_type::left, "point_changes", ruvia::db_expr::table_column("ordered", "input_sequence") == ruvia::db_expr::table_column("point_changes", "input_sequence"));
        // 存储间隔：每个存储流的候选按观测时间、记录 ID、批内顺序编号，从持久锚点（该流最近落库的观测时间）开始逐条判定。
        using StorageState = service::telemetry::persistence::DeviceDataStorageStateEntity;
        ruvia::db_query candidates;
        const std::array<ruvia::db_expr, 2> streamPartition{ { ruvia::db_expr::table_column("policy", "device_id"), ruvia::db_expr::table_column("policy", "stream") } };
        const std::array<ruvia::db_order_term, 3> streamOrder{ { { ruvia::db_expr::table_column("policy", "report_time") }, { ruvia::db_expr::table_column("policy", "id") }, { ruvia::db_expr::table_column("policy", "input_sequence") } } };
        const ruvia::db_window_options streamWindow{ .partition_by_ = streamPartition,
                                                     .order_by_ = streamOrder };
        candidates.select({ ruvia::db_expr::table_column("policy", "input_sequence"), ruvia::db_expr::table_column("policy", "device_id"), ruvia::db_expr::table_column("policy", "stream"), ruvia::db_expr::table_column("policy", "report_time"), ruvia::db_expr::table_column("policy", "storage_interval"), ((ruvia::db_expr::call("row_number")).over(streamWindow)).as("position"), (ruvia::db_expr::table_column("anchor", StorageState::column<"last_stored_at">().name())).as("anchor") })
            .from("policy")
            .join(ruvia::db_join_type::left, StorageState::table_name(), "anchor", ruvia::db_expr::table_column("anchor", StorageState::column<"device_id">().name()) == ruvia::db_expr::table_column("policy", "device_id") && ruvia::db_expr::table_column("anchor", StorageState::column<"stream">().name()) == ruvia::db_expr::table_column("policy", "stream"))
            .and_where(ruvia::db_expr::table_column("policy", "policy_accepted"))
            .and_where(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::table_column("policy", "history_only")))
            .and_where(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::table_column("policy", "journal_derived")));
        // 间隔为 0、流无锚点，或观测时间不早于锚点加间隔时落库；落库样本把锚点推进到较晚的观测时间。
        const auto keeps = [](Query& query, std::string_view candidate, std::string_view previous) {
            const auto interval = ruvia::db_expr::table_column(candidate, "storage_interval");
            const auto anchor = ruvia::db_expr::table_column(previous, "anchor");
            const auto elapsed = ruvia::db_expr::binary(ruvia::db_expr::table_column(candidate, "report_time"), Op::greater_equal, ruvia::db_expr::binary(anchor, Op::add, ruvia::db_expr::binary(ruvia::pg_expr::interval("1 second"), Op::multiply, interval)));
            return ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::binary(interval, Op::equal, ruvia::db_expr::value(std::int64_t{ 0 })), Op::or_, ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, anchor)), Op::or_, elapsed);
        };
        const auto advance = [&keeps](Query& query, std::string_view candidate, std::string_view previous) {
            return ruvia::db_expr::case_when({ { keeps(query, candidate, previous), ruvia::db_expr::greatest({ ruvia::db_expr::table_column(previous, "anchor"), ruvia::db_expr::table_column(candidate, "report_time") }) } }, ruvia::db_expr::table_column(previous, "anchor"));
        };
        ruvia::db_query scan;
        scan.select({ ruvia::db_expr::table_column("head", "input_sequence"), ruvia::db_expr::table_column("head", "device_id"), ruvia::db_expr::table_column("head", "stream"), ruvia::db_expr::table_column("head", "position"), (keeps(scan, "head", "head")).as("kept"), (advance(scan, "head", "head")).as("anchor") })
            .from("storage_candidates", "head")
            .and_where(ruvia::db_expr::table_column("head", "position") == ruvia::db_expr::value(std::int64_t{ 1 }));
        ruvia::db_query scanStep;
        scanStep.select({ ruvia::db_expr::table_column("next", "input_sequence"), ruvia::db_expr::table_column("next", "device_id"), ruvia::db_expr::table_column("next", "stream"), ruvia::db_expr::table_column("next", "position"), (keeps(scanStep, "next", "scanned")).as("kept"), (advance(scanStep, "next", "scanned")).as("anchor") })
            .from("storage_scan", "scanned")
            .join(ruvia::db_join_type::inner, "storage_candidates", "next", ruvia::db_expr::table_column("next", "device_id") == ruvia::db_expr::table_column("scanned", "device_id") && ruvia::db_expr::table_column("next", "stream") == ruvia::db_expr::table_column("scanned", "stream") && ruvia::db_expr::table_column("next", "position") == ruvia::db_expr::binary(ruvia::db_expr::table_column("scanned", "position"), Op::add, ruvia::db_expr::value(std::int64_t{ 1 })));
        scan.combine(ruvia::db_set_operation::union_all, scanStep);
        // history_only（旧配置纪元样本与派生回放）保持原语义：不受存储策略与存储间隔约束，也不推进锚点。
        ruvia::db_query filtered;
        const auto accepted = ruvia::db_expr::binary(ruvia::db_expr::table_column("policy", "history_only"), Op::or_, ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("scan", "kept"), ruvia::db_expr::value(false) }));
        filtered.select({ ruvia::db_expr::star("policy"), (accepted).as("accepted") }).from("policy").join(ruvia::db_join_type::left, "storage_scan", "scan", ruvia::db_expr::table_column("policy", "input_sequence") == ruvia::db_expr::table_column("scan", "input_sequence"));
        using Acquisition = service::telemetry::persistence::DeviceDataAcquisitionEntity;
        using Data = service::telemetry::persistence::DeviceDataEntity;

        const auto model = ruvia::pg_expr::json_get(ruvia::db_expr::table_column("filtered", "data"), "model");
        const auto modelIdExpr = (ruvia::pg_expr::json_get_text(model, "id")).cast(Type::uuid);
        const auto functionCodeExpr = ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("filtered", "data"), "function_code");

        ruvia::db_query acquisitionRows;
        acquisitionRows
            .select({ ruvia::db_expr::table_column("filtered", "id"), ruvia::db_expr::table_column("filtered", "report_time"), ruvia::db_expr::table_column("filtered", "device_id"), ruvia::db_expr::table_column("filtered", "link_id"), ruvia::db_expr::table_column("filtered", "connection_id"), ruvia::db_expr::table_column("filtered", "protocol"), ruvia::db_expr::table_column("filtered", "source"), ruvia::db_expr::table_column("filtered", "occurred_at"), functionCodeExpr, ruvia::db_expr::table_column("filtered", "raw_payload_hex"), modelIdExpr, ruvia::db_expr::table_column("filtered", "configuration_digest") })
            .from("filtered")
            .and_where(ruvia::db_expr::table_column("filtered", "accepted"))
            .and_where(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::table_column("filtered", "journal_derived")));
        auto insertedAcqBuilder = database.template repository<Acquisition>().insert_builder();
        const std::array<std::string_view, 12> insertedAcqColumns{ Acquisition::column<"id">().name(), Acquisition::column<"report_time">().name(), Acquisition::column<"device_id">().name(), Acquisition::column<"link_id">().name(), Acquisition::column<"connection_id">().name(), Acquisition::column<"protocol">().name(), Acquisition::column<"source">().name(), Acquisition::column<"occurred_at">().name(), Acquisition::column<"function_code">().name(), Acquisition::column<"raw_payload_hex">().name(), Acquisition::column<"model_id">().name(), Acquisition::column<"configuration_digest">().name() };
        const std::array<ruvia::borrowed_text, 2> acqConflictTarget{ { Acquisition::column<"id">().name(), Acquisition::column<"report_time">().name() } };
        const std::array<ruvia::db_assignment, 1> acqConflictUpdates{ { { Acquisition::column<"raw_payload_hex">().name(), ruvia::db_expr::excluded(Acquisition::column<"raw_payload_hex">().name()) } } };
        const auto acqNeedsRawPayload = ruvia::db_expr::binary(
            ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_array_length", { Acquisition::column<"raw_payload_hex">().to_expr() }), Op::equal, ruvia::db_expr::value(std::int64_t{ 0 })),
            Op::and_,
            ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::excluded(Acquisition::column<"raw_payload_hex">().name()) }), Op::greater, ruvia::db_expr::value(std::int64_t{ 0 }))
        );
        insertedAcqBuilder.insert_from(insertedAcqColumns, acquisitionRows).on_conflict({ .conflict_target_ = acqConflictTarget, .update_set_ = acqConflictUpdates, .update_where_ = acqNeedsRawPayload.is_true() }).returning({ { "device_id", ruvia::db_expr::column(Acquisition::column<"device_id">().name()) } });

        const auto rawPoint = ruvia::db_expr::table_column("point", "value");
        const auto isPointObjectOnly = ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { rawPoint }), Op::equal, ruvia::db_expr::value("object"));
        const auto pointVal = unpackValue(rawPoint);
        const auto pointValText = ruvia::pg_expr::json_get_text(ruvia::pg_expr::jsonb_build_object({ ruvia::db_expr::value("v"), pointVal }), "v");
        const auto rawValueType = ruvia::db_expr::case_when({ { isPointObjectOnly, ruvia::pg_expr::json_get_text(rawPoint, "value_type") } }, (ruvia::db_expr::null()).cast(Type::text));
        const auto isImageType = ruvia::db_expr::binary(isPointObjectOnly, Op::and_, ruvia::db_expr::binary(ruvia::pg_expr::json_get_text(rawPoint, "type"), Op::equal, ruvia::db_expr::value("JPEG")));
        const auto valJsonType = ruvia::db_expr::call("jsonb_typeof", { pointVal });
        const auto inferredType = ruvia::db_expr::case_when(
            { { isImageType, ruvia::db_expr::value("media") },
              { ruvia::db_expr::binary(valJsonType, Op::equal, ruvia::db_expr::value("number")), ruvia::db_expr::value("number") },
              { ruvia::db_expr::binary(valJsonType, Op::equal, ruvia::db_expr::value("boolean")), ruvia::db_expr::value("boolean") },
              { ruvia::db_expr::binary(valJsonType, Op::equal, ruvia::db_expr::value("string")), ruvia::db_expr::value("string") },
              { ruvia::db_expr::binary(valJsonType, Op::equal, ruvia::db_expr::value("null")), ruvia::db_expr::value("null") } },
            ruvia::db_expr::value("json")
        );
        const auto valueType = ruvia::db_expr::coalesce({ rawValueType, inferredType });
        const auto pointName = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { isPointObjectOnly, ruvia::pg_expr::json_get_text(rawPoint, "name") } }, (ruvia::db_expr::null()).cast(Type::text)), ruvia::db_expr::table_column("point", "key") });
        const auto pointUnit = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { isPointObjectOnly, ruvia::pg_expr::json_get_text(rawPoint, "unit") } }, (ruvia::db_expr::null()).cast(Type::text)), ruvia::db_expr::value("") });
        const auto pointQuality = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { isPointObjectOnly, ruvia::pg_expr::json_get_text(rawPoint, "quality") } }, (ruvia::db_expr::null()).cast(Type::text)), ruvia::db_expr::case_when({ { ruvia::db_expr::binary(valueType, Op::equal, ruvia::db_expr::value("null")), ruvia::db_expr::value("missing") } }, ruvia::db_expr::value("good")) });

        const auto isNumber = ruvia::db_expr::binary(valueType, Op::equal, ruvia::db_expr::value("number"));
        const auto safeValText = ruvia::db_expr::coalesce({ pointValText, ruvia::db_expr::value("") });
        const auto fitsBigInt = ruvia::db_expr::case_when(
            { { ruvia::pg_expr::regex(safeValText, "^-?[0-9]{1,18}$"), ruvia::db_expr::value(true) },
              { ruvia::pg_expr::regex(safeValText, "^-?[0-9]{19}$"),
                ruvia::db_expr::binary(
                    ruvia::db_expr::binary((pointValText).cast(Type::numeric), Op::greater_equal, (ruvia::db_expr::value("-9223372036854775808")).cast(Type::numeric)),
                    Op::and_,
                    ruvia::db_expr::binary((pointValText).cast(Type::numeric), Op::less_equal, (ruvia::db_expr::value("9223372036854775807")).cast(Type::numeric))
                ) } },
            ruvia::db_expr::value(false)
        );
        const auto valueInt = ruvia::db_expr::case_when(
            { { ruvia::db_expr::binary(isNumber, Op::and_, ruvia::db_expr::binary(valJsonType, Op::equal, ruvia::db_expr::value("number"))),
                ruvia::db_expr::case_when({ { fitsBigInt, (pointValText).cast(Type::big_int) } }, (ruvia::db_expr::null()).cast(Type::big_int)) } },
            (ruvia::db_expr::null()).cast(Type::big_int)
        );
        const auto valueDouble = ruvia::db_expr::case_when(
            { { ruvia::db_expr::binary(isNumber, Op::and_, ruvia::db_expr::binary(valJsonType, Op::equal, ruvia::db_expr::value("number"))),
                (pointValText).cast(Type::double_) } },
            (ruvia::db_expr::null()).cast(Type::double_)
        );
        const auto valueBool = ruvia::db_expr::case_when(
            { { ruvia::db_expr::binary(ruvia::db_expr::binary(valueType, Op::equal, ruvia::db_expr::value("boolean")), Op::and_, ruvia::db_expr::binary(valJsonType, Op::equal, ruvia::db_expr::value("boolean"))),
                (pointValText).cast(Type::boolean) } },
            (ruvia::db_expr::null()).cast(Type::boolean)
        );
        const auto isHugeInteger = ruvia::pg_expr::regex(safeValText, "^-?[0-9]{19,}$");
        const auto valueText = ruvia::db_expr::case_when(
            { { ruvia::db_expr::binary(ruvia::db_expr::binary(valueType, Op::equal, ruvia::db_expr::value("string")), Op::or_, ruvia::db_expr::binary(valueType, Op::equal, ruvia::db_expr::value("media"))), pointValText },
              { ruvia::db_expr::binary(valueType, Op::equal, ruvia::db_expr::value("json")), (pointVal).cast(Type::text) },
              { ruvia::db_expr::binary(isNumber, Op::and_, ruvia::db_expr::binary(valJsonType, Op::equal, ruvia::db_expr::value("number"))),
                ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, fitsBigInt), Op::and_, isHugeInteger), pointValText } }, (ruvia::db_expr::null()).cast(Type::text)) } },
            (ruvia::db_expr::null()).cast(Type::text)
        );

        ruvia::pg_query pointRows;
        pointRows
            .select({ ruvia::db_expr::table_column("filtered", "report_time"), ruvia::db_expr::table_column("filtered", "id"), ruvia::db_expr::table_column("filtered", "device_id"), ruvia::db_expr::table_column("point", "key"), ruvia::db_expr::table_column("filtered", "link_id"), ruvia::db_expr::table_column("filtered", "connection_id"), ruvia::db_expr::table_column("filtered", "protocol"), ruvia::db_expr::table_column("filtered", "source"), ruvia::db_expr::table_column("filtered", "occurred_at"), modelIdExpr, ruvia::db_expr::table_column("filtered", "configuration_digest"), functionCodeExpr, pointName, pointUnit, valueType, pointQuality, valueInt, valueDouble, valueBool, valueText })
            .from("filtered")
            .and_where(ruvia::db_expr::table_column("filtered", "accepted"))
            .and_where(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::table_column("filtered", "journal_derived")))
            .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("filtered", "data"), "values"), emptyJson }) }), "point", {}, { .lateral_ = true });

        auto insertedBuilder = database.template repository<Data>().insert_builder();
        const std::array<std::string_view, 20> insertedColumns{ Data::column<"report_time">().name(), Data::column<"acquisition_id">().name(), Data::column<"device_id">().name(), Data::column<"point_id">().name(), Data::column<"link_id">().name(), Data::column<"connection_id">().name(), Data::column<"protocol">().name(), Data::column<"source">().name(), Data::column<"occurred_at">().name(), Data::column<"model_id">().name(), Data::column<"configuration_digest">().name(), Data::column<"function_code">().name(), Data::column<"point_name">().name(), Data::column<"unit">().name(), Data::column<"value_type">().name(), Data::column<"quality">().name(), Data::column<"value_int">().name(), Data::column<"value_double">().name(), Data::column<"value_bool">().name(), Data::column<"value_text">().name() };
        const std::array<ruvia::borrowed_text, 4> sourceColumns3{ { Data::column<"device_id">().name(), Data::column<"point_id">().name(), Data::column<"report_time">().name(), Data::column<"acquisition_id">().name() } };
        insertedBuilder.insert_from(insertedColumns, pointRows.query()).on_conflict({ .conflict_target_ = sourceColumns3, .do_nothing_ = true }).returning({ { "device_id", ruvia::db_expr::column(Data::column<"device_id">().name()) } });
        ruvia::db_query anchors;
        anchors.select({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("stream"), ruvia::db_expr::aggregate("max", { ruvia::db_expr::column("anchor") }) }).from("storage_scan").and_where(ruvia::db_expr::column("kept")).group_by({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("stream") });
        auto storedAnchorsBuilder = database.template repository<StorageState>().insert_builder();
        const std::array<std::string_view, 3> anchorColumns{ StorageState::column<"device_id">().name(), StorageState::column<"stream">().name(), StorageState::column<"last_stored_at">().name() };
        const std::array<ruvia::borrowed_text, 2> anchorKeys{ { StorageState::column<"device_id">().name(), StorageState::column<"stream">().name() } };
        const std::array<ruvia::db_assignment, 1> anchorUpdates{ { { StorageState::column<"last_stored_at">().name(), ruvia::db_expr::excluded(StorageState::column<"last_stored_at">().name()) } } };

        storedAnchorsBuilder.insert_from(anchorColumns, anchors).on_conflict({ .conflict_target_ = anchorKeys, .update_set_ = anchorUpdates, .update_where_ = ruvia::db_expr::excluded(StorageState::column<"last_stored_at">().name()) > StorageState::column<"last_stored_at">().to_expr() });
        ruvia::db_query newObserved;

        const std::array<ruvia::db_expr, 1> windowPartition4{ { ruvia::db_expr::table_column("incoming", "device_id") } };
        const std::array<ruvia::db_order_term, 2> windowOrder5{ { { ruvia::db_expr::table_column("incoming", "report_time"), ruvia::order_direction::desc }, { ruvia::db_expr::table_column("incoming", "id"), ruvia::order_direction::desc } } };
        const ruvia::db_window_options newestOrder{ .partition_by_ = windowPartition4,
                                                    .order_by_ = windowOrder5 };
        newObserved.select({ ruvia::db_expr::star("incoming"), ((ruvia::db_expr::call("row_number")).over(newestOrder)).as("newest") })
            .from("valid_incoming", "incoming")
            .and_where(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::table_column("incoming", "history_only")))
            .join(ruvia::db_join_type::inner, "states", ruvia::db_expr::table_column("incoming", "device_id") == ruvia::db_expr::table_column("states", "device_id"))
            .and_where(ruvia::db_expr::table_column("states", "last_observed_at").is_null() || ruvia::db_tuple({ ruvia::db_expr::table_column("incoming", "report_time"), ruvia::db_expr::table_column("incoming", "id") }) > ruvia::db_tuple({ ruvia::db_expr::table_column("states", "last_observed_at"), ruvia::db_expr::table_column("states", "last_observed_id") }));
        ruvia::db_query observed;
        observed.select({ ruvia::db_expr::table_column("newest", "device_id"), (ruvia::db_expr::table_column("newest", "report_time")).as("last_observed_at"), (ruvia::db_expr::table_column("newest", "id")).as("last_observed_id"), (ruvia::db_expr::table_column("newest", "data")).as("last_data"), (ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("previous", "data"), ruvia::db_expr::table_column("states", "last_data") })).as("previous_data") })
            .from("new_observed", "newest")
            .join(ruvia::db_join_type::inner, "states", ruvia::db_expr::table_column("newest", "device_id") == ruvia::db_expr::table_column("states", "device_id"))
            .join(ruvia::db_join_type::left, "new_observed", "previous", ruvia::db_expr::table_column("previous", "device_id") == ruvia::db_expr::table_column("newest", "device_id") && ruvia::db_expr::table_column("previous", "newest") == ruvia::db_expr::value(2))
            .and_where(ruvia::db_expr::table_column("newest", "newest") == ruvia::db_expr::value(1));
        ruvia::pg_query latestElements;
        latestElements.select({ ruvia::db_expr::table_column("incoming", "device_id"), (ruvia::db_expr::table_column("point", "key")).as("element_id"), ruvia::db_expr::table_column("point", "value"), (ruvia::db_expr::table_column("incoming", "report_time")).as("observed_at"), ruvia::db_expr::table_column("incoming", "sequence"), (ruvia::db_expr::table_column("incoming", "id")).as("record_id") })
            .distinct_on({ ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::table_column("point", "key") })
            .from("valid_incoming", "incoming")
            .and_where(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::table_column("incoming", "history_only")))
            .join(ruvia::db_join_type::inner, "states", ruvia::db_expr::table_column("incoming", "device_id") == ruvia::db_expr::table_column("states", "device_id"))
            .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("incoming", "data"), "values"), emptyJson }) }), "point", {}, { .lateral_ = true })
            .add_order_by(ruvia::db_expr::table_column("incoming", "device_id"))
            .add_order_by(ruvia::db_expr::table_column("point", "key"))
            .add_order_by(ruvia::db_expr::table_column("incoming", "report_time"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("incoming", "sequence"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("incoming", "id"), ruvia::order_direction::desc);
        ruvia::db_query latestRows;
        selectColumns(latestRows, { "device_id", "element_id", "value", "observed_at", "sequence", "record_id" });
        latestRows.add_select(ruvia::db_expr::call("now")).from("latest_elements");
        using Latest = service::telemetry::latest::persistence::DeviceLatestValueEntity;
        auto latestValuesBuilder = database.template repository<Latest>().insert_builder();
        const std::array<std::string_view, 7> latestValuesColumns{ Latest::column<"device_id">().name(), Latest::column<"element_id">().name(), Latest::column<"value">().name(), Latest::column<"observed_at">().name(), Latest::column<"sequence">().name(), Latest::column<"record_id">().name(), Latest::column<"updated_at">().name() };

        const std::array<ruvia::borrowed_text, 2> sourceColumns6{ { Latest::column<"device_id">().name(), Latest::column<"element_id">().name() } };
        const std::array<ruvia::db_assignment, 5> conflictUpdates7{ { { Latest::column<"value">().name(), ruvia::db_expr::excluded(Latest::column<"value">().name()) }, { Latest::column<"observed_at">().name(), ruvia::db_expr::excluded(Latest::column<"observed_at">().name()) }, { Latest::column<"sequence">().name(), ruvia::db_expr::excluded(Latest::column<"sequence">().name()) }, { Latest::column<"record_id">().name(), ruvia::db_expr::excluded(Latest::column<"record_id">().name()) }, { Latest::column<"updated_at">().name(), ruvia::db_expr::call("now") } } };

        latestValuesBuilder.insert_from(latestValuesColumns, latestRows).on_conflict({ .conflict_target_ = sourceColumns6, .update_set_ = conflictUpdates7, .update_where_ = ruvia::db_tuple({ ruvia::db_expr::excluded(Latest::column<"observed_at">().name()), ruvia::db_expr::excluded(Latest::column<"sequence">().name()), ruvia::db_expr::excluded(Latest::column<"record_id">().name()) }) > ruvia::db_tuple({ Latest::column<"observed_at">().to_expr(), Latest::column<"sequence">().to_expr(), Latest::column<"record_id">().to_expr() }) }).returning({ { "device_id", ruvia::db_expr::column(Latest::column<"device_id">().name()) } });
        const auto barrier = [&](std::string_view table, std::string_view countName) {
            ruvia::db_query query;
            query.select((ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })).as(countName)).from(table);
            return query;
        };
        auto acqBarrier = barrier("inserted_acquisitions", "acq_count");
        auto insertedBarrier = barrier("inserted", "inserted_count");
        auto stateUpdatedBuilder = database.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().update_builder("state");
        ruvia::pg_write_query_builder(stateUpdatedBuilder.set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_at">().set(ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("observed", "last_observed_at"), ruvia::db_expr::table_column("state", service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_at">().name()) }))).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_id">().set(ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("observed", "last_observed_id"), ruvia::db_expr::table_column("state", service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_id">().name()) }))).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_data">().set(ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("observed", "last_data"), ruvia::db_expr::table_column("state", service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_data">().name()) }))).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"previous_data">().set(ruvia::db_expr::case_when({ { ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::table_column("observed", "device_id")), ruvia::db_expr::table_column("state", service::telemetry::persistence::DeviceDataIngestStateEntity::column<"previous_data">().name()) } }, ruvia::db_expr::table_column("observed", "previous_data")))).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"updated_at">().set_now())).update_from_cte("requested", "storage").builder().join_cte(ruvia::db_join_type::left, "observed_summary", "observed", ruvia::db_expr::table_column("storage", "device_id") == ruvia::db_expr::table_column("observed", "device_id")).join(ruvia::db_join_type::cross, acqBarrier, "acq_barrier", {}).join(ruvia::db_join_type::cross, insertedBarrier, "inserted_barrier", {}).and_where(ruvia::db_expr::table_column("state", service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">().name()) == ruvia::db_expr::table_column("storage", "device_id")).and_where(ruvia::db_expr::table_column("acq_barrier", "acq_count") >= ruvia::db_expr::value(0)).and_where(ruvia::db_expr::table_column("inserted_barrier", "inserted_count") >= ruvia::db_expr::value(0)).returning({ { "device_id", ruvia::db_expr::table_column("state", service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">().name()) } });
        auto updateBarrier = barrier("state_updated", "updated_count");
        auto latestBarrier = barrier("latest_values", "latest_count");
        ruvia::db_query persisted;
        auto persistedBuilder = database.template repository<service::telemetry::persistence::DeviceDataEntity>().query_builder("update_barrier");
        const ruvia::pg_cte_options materialized{ .materialization_ = ruvia::pg_materialization::materialized };
        const ruvia::pg_cte_options recursive{ .recursive_ = true };

        const std::array<ruvia::borrowed_text, 17> sourceColumns8{ { "input_sequence", "report_time", "id", "device_id", "link_id", "connection_id", "protocol", "source", "occurred_at", "data", "raw_payload_hex", "storage_policy", "history_only", "configuration_digest", "journal_derived", "storage_interval", "sequence" } };
        ruvia::pg_query_builder(persistedBuilder).with("incoming", incoming, { .columns_ = sourceColumns8 }).with("valid_incoming", valid, materialized).with("requested", requested, materialized).with("states", states, materialized).with("ordered", ordered).with("incoming_points", incomingPoints.query(), materialized).with("point_timeline", timeline, materialized).with("point_lagged", pointLagged, materialized).with("point_changes", changes, materialized).with("policy", policy, materialized).with("storage_candidates", candidates, materialized).with("storage_scan", scan, recursive).with("filtered", filtered, materialized).with("inserted_acquisitions", insertedAcqBuilder.query()).with("inserted", insertedBuilder.query()).with("storage_anchors", storedAnchorsBuilder.query()).with("new_observed", newObserved, materialized).with("observed_summary", observed, materialized).with("latest_elements", latestElements.query(), materialized).with("latest_values", latestValuesBuilder.query()).with("state_updated", stateUpdatedBuilder.query()).builder().select({ { "updated_count", ruvia::db_expr::table_column("update_barrier", "updated_count") }, { "latest_count", ruvia::db_expr::table_column("latest_barrier", "latest_count") } }).with("update_barrier", updateBarrier).from_cte("update_barrier").join(ruvia::db_join_type::cross, latestBarrier, "latest_barrier", {});
        return persistedBuilder;
    }

    // 写入一批历史：按设备加锁并补齐写入状态后，在一条语句内写 device_data、device_data_storage_state、device_latest_value 与 device_data_ingest_state。
    static ruvia::task<void> persist(ruvia::web_worker_context& context, const std::vector<message::ParsedDeviceMessage>& messages) {
        if (messages.empty()) {
            co_return;
        }
        co_await ruvia::db(context, "background").in_transaction([&context, &messages](ruvia::db_transaction& transaction) {
            return persistTransaction(context, transaction, messages);
        });
    }

  public:
    static ruvia::task<void> persistSnapshotDerived(ruvia::web_worker_context& context, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view digest, std::string_view deviceId, const std::vector<message::ParsedDeviceMessage>& messages, bool replace = false) {
        using Data = persistence::DeviceDataEntity;
        using Acquisition = persistence::DeviceDataAcquisitionEntity;
        if (replace) {
            auto removeData = transaction.template repository<Data>().delete_builder();
            removeData.where(((Data::column<"connection_id">() == nodeId) && (Data::column<"device_id">() == deviceId) && (Data::column<"configuration_digest">() == digest) && (Data::column<"source">() == "derived")));
            (void)co_await removeData.execute();
            auto removeAcquisition = transaction.template repository<Acquisition>().delete_builder();
            removeAcquisition.where(((Acquisition::column<"connection_id">() == nodeId) && (Acquisition::column<"device_id">() == deviceId) && (Acquisition::column<"configuration_digest">() == digest) && (Acquisition::column<"source">() == "derived")));
            (void)co_await removeAcquisition.execute();
        }
        constexpr std::size_t batchSize = 128;
        for (std::size_t offset = 0; offset < messages.size(); offset += batchSize) {
            const auto count = (std::min)(batchSize, messages.size() - offset);
            std::vector<message::ParsedDeviceMessage> batch(messages.begin() + offset, messages.begin() + offset + count);
            co_await persistTransaction(context, transaction, batch, true);
        }
    }

  private:
    static ruvia::task<void> persistTransaction(ruvia::web_worker_context& context, ruvia::db_transaction& transaction, const std::vector<message::ParsedDeviceMessage>& messages, bool authoritativeDerivedHistory = false) {
        using Query = ruvia::db_query;
        using Type = ruvia::db_data_type;

        std::set<std::string_view> deviceIds;
        for (const auto& value : messages) {
            deviceIds.insert(value.deviceId);
        }
        ruvia::db_query requestedDevices;
        for (const auto deviceId : deviceIds) {
            requestedDevices.values({ (ruvia::db_expr::value(deviceId)).cast(Type::uuid) });
        }
        auto locksBuilder = transaction.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().query_builder("requested");

        const std::array<ruvia::borrowed_text, 1> sourceColumns9{ { "device_id" } };
        locksBuilder.with("requested", requestedDevices, { .columns_ = sourceColumns9 }).select({ { "acquired_lock", ruvia::db_expr::call("pg_advisory_xact_lock", { ruvia::db_expr::call("hashtextextended", { (ruvia::db_expr::column("device_id")).cast(Type::text), (ruvia::db_expr::value(service::message::lock::kTelemetryDeviceSeed)).cast(Type::big_int) }) }) } }).from_cte("requested").add_order_by(ruvia::db_expr::table_column("requested", "device_id"));
        (void)co_await locksBuilder.get_raw_many();
        ruvia::db_query deviceRows;
        deviceRows.select(ruvia::db_expr::column("device_id")).from("requested");
        const std::array<std::string_view, 1> seedColumns{ service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">().name() };
        auto seedBuilder = transaction.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().insert_builder();

        const std::array<ruvia::borrowed_text, 1> sourceColumns10{ { "device_id" } };
        const std::array<ruvia::borrowed_text, 1> conflictColumns11{ { service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">().name() } };
        seedBuilder.with("requested", requestedDevices, { .columns_ = sourceColumns10 }).insert_from(seedColumns, deviceRows).on_conflict({ .conflict_target_ = conflictColumns11, .do_nothing_ = true });
        (void)co_await seedBuilder.execute();
        auto persisted = persistenceQuery(transaction, messages, authoritativeDerivedHistory);
        (void)co_await persisted.get_raw_many();
    }
};

} // namespace service::telemetry
