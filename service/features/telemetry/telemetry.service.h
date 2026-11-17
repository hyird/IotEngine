#pragma once
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <db_executor.h>
#include <db_query.h>
#include <db_repository.h>
#include <memory_resource>
#include <optional>
#include <set>
#include <stdexcept>
#include <stop_token.h>
#include <string>
#include <string_view>
#include <task.h>
#include <tuple>
#include <utility>
#include <vector>
#include <web_worker.h>

#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/uuid.h"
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
// 每次实际追加后在同一脚本发布新条目 ID；无副本追加的重复投递不通知。返回新复制的条目数。
inline constexpr std::string_view kFanoutScript = R"lua(
for i=1,5 do
 local kind = redis.call('TYPE',KEYS[i]).ok
 if kind ~= 'none' and kind ~= 'stream' then
  return redis.error_reply('telemetry consumer key must be a stream')
 end
end
local copied = 0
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
   local id = redis.call('XADD',KEYS[1],unpack(fields))
   redis.call('PUBLISH',KEYS[7],id)
  end
 else
  local last = history_only and 1 or 5
  for i=1,last do
   local id = redis.call('XADD',KEYS[i],unpack(fields))
   redis.call('PUBLISH',KEYS[i+6],id)
  end
  redis.call('SET',KEYS[entry],'1','EX',604800)
  copied = copied + 1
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

    static ruvia::task<std::string> executeProjection(ruvia::web_worker_context& context, std::string_view operation, std::string_view payload, ruvia::stop_token stop) {
        if (stop.stop_requested()) {
            service::common::fail(10004, "Telemetry operation cancelled", 503);
        }
        const auto pair = service::message::rpc::decodeLinePair(payload);
        const auto id = pair ? pair->first : payload;
        if (!service::common::isUuid(id)) {
            service::common::fail(10002, "Invalid telemetry object identifier", 400);
        }
        if (operation == "initialize" && pair) {
            co_await latest::initializeDevice(context.redis(), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, id, pair->second);
            co_await latest::projectDevice(context, id);
        } else if (operation == "project-device") {
            co_await latest::projectDevice(context, id);
        } else if (operation == "project-protocol") {
            co_await latest::projectProtocol(context, id);
        } else if (operation == "erase-device") {
            co_await latest::eraseDevice(context.redis(), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, id);
        } else {
            service::common::fail(10002, "Unknown telemetry operation", 400);
        }
        co_return "{}";
    }

    static ruvia::task<void> ingest(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages) {
        co_await fanout(context.redis(), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, messages, context.worker_state<std::optional<common::WorkerIdentity>>().value().instanceId);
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
        auto fence = co_await service::configuration::fenceAcquisition(context, parsedMessages);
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
            if (fence) {
                co_await fence->commit();
            }
            co_return;
        }
        const auto redis = context.redis();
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
        if (fence) {
            co_await fence->commit();
        }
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
                query.add_select(ruvia::db_expr::column(column, table));
            }
        };
        const auto emptyJson = [](Query& query) {
            return (ruvia::db_expr::value("{}")).cast(Type::jsonb);
        };
        const auto timestamp = [](Query& query, std::int64_t milliseconds) {
            return ruvia::db_expr::call("to_timestamp", { ruvia::db_expr::binary((ruvia::db_expr::value(milliseconds)).cast(Type::double_), Op::divide, ruvia::db_expr::value(1000.0)) });
        };
        ruvia::db_query incoming;
        for (std::size_t index = 0; index < messages.size(); ++index) {
            const auto& parsed = messages[index];
            incoming.values({ (ruvia::db_expr::value(static_cast<std::int64_t>(index))).cast(Type::big_int), timestamp(incoming, parsed.observedAtMs), (ruvia::db_expr::value(parsed.messageId)).cast(Type::uuid), (ruvia::db_expr::value(parsed.deviceId)).cast(Type::uuid), (ruvia::db_expr::value(parsed.linkId)).cast(Type::uuid), (ruvia::db_expr::value(parsed.connectionId)).cast(Type::uuid), (ruvia::db_expr::value(parsed.protocol)).cast(Type::text), (ruvia::db_expr::value(parsed.source)).cast(Type::text), timestamp(incoming, parsed.occurredAtMs), (ruvia::db_expr::value(parsed.valuesJson)).cast(Type::jsonb), (ruvia::db_expr::value(rawPayloadArrays[index])).cast(Type::jsonb), (ruvia::db_expr::value(parsed.storagePolicy)).cast(Type::text), (ruvia::db_expr::value(parsed.historyOnly)).cast(Type::boolean), parsed.configurationDigest.empty() ? (ruvia::db_expr::null()).cast(Type::text) : (ruvia::db_expr::value(parsed.configurationDigest)).cast(Type::text), (ruvia::db_expr::value(!authoritativeDerivedHistory && parsed.source == "derived" && !parsed.configurationDigest.empty())).cast(Type::boolean), (ruvia::db_expr::value(parsed.storageIntervalSeconds)).cast(Type::big_int) });
        }
        ruvia::db_query valid;
        valid.select(ruvia::db_expr::star("incoming")).from("incoming").join(ruvia::db_join_type::inner, service::configuration::persistence::DeviceEntity::table_name(), ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name(), "current_device"), Op::equal, ruvia::db_expr::column("device_id", "incoming")), Op::and_, ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"link_id">().name(), "current_device"), Op::equal, ruvia::db_expr::column("link_id", "incoming")), Op::or_, ruvia::db_expr::column("history_only", "incoming")))).owned()), "current_device");
        ruvia::db_query requested;
        requested.select(ruvia::db_expr::column("device_id")).distinct().from("valid_incoming");
        ruvia::db_query states;
        selectColumns(states, { "device_id", "last_observed_at", "last_observed_id", "last_data" }, "state");
        states.from(service::telemetry::persistence::DeviceDataIngestStateEntity::table_name(), "state").join(ruvia::db_join_type::inner, "requested", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">().name(), "state"), Op::equal, ruvia::db_expr::column("device_id", "requested"))).owned()));
        ruvia::db_query ordered;
        ordered.select(ruvia::db_expr::star("incoming"))
            .from("valid_incoming", "incoming")
            .join(ruvia::db_join_type::inner, "states", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("device_id", "incoming"), Op::equal, ruvia::db_expr::column("device_id", "states"))).owned()));
        const auto unpackValue = [](Query& query, ruvia::db_expr value) {
            return ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { value }), Op::equal, ruvia::db_expr::value("object")), Op::and_, ruvia::db_expr::binary(value, Op::json_has_key, ruvia::db_expr::value("value"))), ruvia::db_expr::binary(value, Op::json_get, ruvia::db_expr::value("value")) } }, value);
        };
        ruvia::db_query incomingPoints;
        incomingPoints.select({ ruvia::db_expr::column("input_sequence", "ordered"), ruvia::db_expr::column("device_id", "ordered"), ruvia::db_expr::column("report_time", "ordered"), (ruvia::db_expr::column("id", "ordered")).as("record_id"), (ruvia::db_expr::column("key", "point")).as("element_id"), (unpackValue(incomingPoints, ruvia::db_expr::column("value", "point"))).as("point_value") })
            .from("ordered")
            .and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::column("history_only", "ordered"))).owned()))
            .join_function(ruvia::db_join_type::cross, ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ ruvia::db_expr::binary(ruvia::db_expr::column("data", "ordered"), Op::json_get, ruvia::db_expr::value("values")), emptyJson(incomingPoints) }) }), {}, "point", { .lateral_ = true });
        ruvia::db_query timeline;
        timeline.select({ ruvia::db_expr::column("input_sequence"), ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id"), (ruvia::db_expr::column("report_time")).as("observed_at"), ruvia::db_expr::column("record_id"), ruvia::db_expr::column("point_value"), ((ruvia::db_expr::value(false)).cast(Type::boolean)).as("baseline") }).from("incoming_points");
        ruvia::db_query baseline;
        baseline.select({ (ruvia::db_expr::null()).cast(Type::big_int), ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"device_id">().name(), "latest"), ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"element_id">().name(), "latest"), ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">().name(), "latest"), ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"record_id">().name(), "latest"), unpackValue(baseline, ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">().name(), "latest")), (ruvia::db_expr::value(true)).cast(Type::boolean) })
            .from(service::telemetry::latest::persistence::DeviceLatestValueEntity::table_name(), "latest")
            .join(ruvia::db_join_type::inner, "requested", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"device_id">().name(), "latest"), Op::equal, ruvia::db_expr::column("device_id", "requested"))).owned()));
        timeline.combine(ruvia::db_set_operation::union_all, baseline);
        ruvia::db_query pointLagged;

        const std::array<ruvia::db_expr, 2> windowPartition1{ { ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id") } };
        const std::array<ruvia::db_order_term, 4> windowOrder2{ { { ruvia::db_expr::column("observed_at") }, { ruvia::db_expr::column("record_id") }, { ruvia::db_expr::column("baseline"), ruvia::order_direction::desc }, { ruvia::db_expr::column("input_sequence"), ruvia::order_direction::asc, ruvia::db_nulls_order::first } } };
        const ruvia::db_window_options pointOrder{ .partition_by_ = windowPartition1,
                                                   .order_by_ = windowOrder2 };
        pointLagged.select({ ruvia::db_expr::star("timeline"), ((ruvia::db_expr::call("lag", { ruvia::db_expr::column("point_value") })).over(pointOrder)).as("prior_value"), ((ruvia::db_expr::call("lag", { (ruvia::db_expr::value(true)).cast(Type::boolean) })).over(pointOrder)).as("prior_present") }).from("point_timeline", "timeline");
        ruvia::db_query changes;
        changes.select({ ruvia::db_expr::column("input_sequence"), (ruvia::db_expr::aggregate("bool_or", { ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column("prior_present")), Op::or_, ruvia::db_expr::binary(ruvia::db_expr::column("point_value"), Op::is_distinct_from, ruvia::db_expr::column("prior_value"))) })).as("changed") })
            .from("point_lagged")
            .and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::column("baseline"))).owned()))
            .group_by({ ruvia::db_expr::column("input_sequence") });
        // 存储策略：report 每条上报都是候选，change 只有任一点位与前一观测不同才是候选；history_only 另行处理。
        ruvia::db_query policy;
        const auto policyAccepted = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column("storage_policy", "ordered"), Op::equal, ruvia::db_expr::value("report")), Op::or_, ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column("storage_policy", "ordered"), Op::equal, ruvia::db_expr::value("change")), Op::and_, ruvia::db_expr::coalesce({ ruvia::db_expr::column("changed", "point_changes"), ruvia::db_expr::value(false) })));
        // 存储流：平台派生样本为 derived，其余按样本模型（主协议或附加 ExternalIO 方案）区分，无模型为 device。
        const auto modelStream = ((ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column("data", "ordered"), Op::json_get, ruvia::db_expr::value("model")), Op::json_get_text, ruvia::db_expr::value("id"))).cast(Type::uuid)).cast(Type::text);
        const auto stream = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::column("source", "ordered"), Op::equal, ruvia::db_expr::value("derived")), (ruvia::db_expr::value("derived")).cast(Type::text) } }, ruvia::db_expr::coalesce({ modelStream, (ruvia::db_expr::value("device")).cast(Type::text) }));
        policy.select({ ruvia::db_expr::star("ordered"), (policyAccepted).as("policy_accepted"), (stream).as("stream") }).from("ordered").join(ruvia::db_join_type::left, "point_changes", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("input_sequence", "ordered"), Op::equal, ruvia::db_expr::column("input_sequence", "point_changes"))).owned()));
        // 存储间隔：每个存储流的候选按观测时间、记录 ID、批内顺序编号，从持久锚点（该流最近落库的观测时间）开始逐条判定。
        using StorageState = service::telemetry::persistence::DeviceDataStorageStateEntity;
        ruvia::db_query candidates;
        const std::array<ruvia::db_expr, 2> streamPartition{ { ruvia::db_expr::column("device_id", "policy"), ruvia::db_expr::column("stream", "policy") } };
        const std::array<ruvia::db_order_term, 3> streamOrder{ { { ruvia::db_expr::column("report_time", "policy") }, { ruvia::db_expr::column("id", "policy") }, { ruvia::db_expr::column("input_sequence", "policy") } } };
        const ruvia::db_window_options streamWindow{ .partition_by_ = streamPartition,
                                                     .order_by_ = streamOrder };
        candidates.select({ ruvia::db_expr::column("input_sequence", "policy"), ruvia::db_expr::column("device_id", "policy"), ruvia::db_expr::column("stream", "policy"), ruvia::db_expr::column("report_time", "policy"), ruvia::db_expr::column("storage_interval", "policy"), ((ruvia::db_expr::call("row_number")).over(streamWindow)).as("position"), (ruvia::db_expr::column(StorageState::column<"last_stored_at">().name(), "anchor")).as("anchor") })
            .from("policy")
            .join(ruvia::db_join_type::left, StorageState::table_name(), ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(StorageState::column<"device_id">().name(), "anchor"), Op::equal, ruvia::db_expr::column("device_id", "policy")), Op::and_, ruvia::db_expr::binary(ruvia::db_expr::column(StorageState::column<"stream">().name(), "anchor"), Op::equal, ruvia::db_expr::column("stream", "policy")))).owned()), "anchor")
            .and_where(ruvia::db_expr::column("policy_accepted", "policy"))
            .and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::column("history_only", "policy"))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::column("journal_derived", "policy"))).owned()));
        // 间隔为 0、流无锚点，或观测时间不早于锚点加间隔时落库；落库样本把锚点推进到较晚的观测时间。
        const auto keeps = [](Query& query, std::string_view candidate, std::string_view previous) {
            const auto interval = ruvia::db_expr::column("storage_interval", candidate);
            const auto anchor = ruvia::db_expr::column("anchor", previous);
            const auto elapsed = ruvia::db_expr::binary(ruvia::db_expr::column("report_time", candidate), Op::greater_equal, ruvia::db_expr::binary(anchor, Op::add, ruvia::db_expr::binary((ruvia::db_expr::value("1 second")).cast(Type::interval), Op::multiply, interval)));
            return ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::binary(interval, Op::equal, ruvia::db_expr::value(std::int64_t{ 0 })), Op::or_, ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, anchor)), Op::or_, elapsed);
        };
        const auto advance = [&keeps](Query& query, std::string_view candidate, std::string_view previous) {
            return ruvia::db_expr::case_when({ { keeps(query, candidate, previous), ruvia::db_expr::greatest({ ruvia::db_expr::column("anchor", previous), ruvia::db_expr::column("report_time", candidate) }) } }, ruvia::db_expr::column("anchor", previous));
        };
        ruvia::db_query scan;
        scan.select({ ruvia::db_expr::column("input_sequence", "head"), ruvia::db_expr::column("device_id", "head"), ruvia::db_expr::column("stream", "head"), ruvia::db_expr::column("position", "head"), (keeps(scan, "head", "head")).as("kept"), (advance(scan, "head", "head")).as("anchor") })
            .from("storage_candidates", "head")
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("position", "head"), Op::equal, ruvia::db_expr::value(std::int64_t{ 1 }))).owned()));
        ruvia::db_query scanStep;
        scanStep.select({ ruvia::db_expr::column("input_sequence", "next"), ruvia::db_expr::column("device_id", "next"), ruvia::db_expr::column("stream", "next"), ruvia::db_expr::column("position", "next"), (keeps(scanStep, "next", "scanned")).as("kept"), (advance(scanStep, "next", "scanned")).as("anchor") })
            .from("storage_scan", "scanned")
            .join(ruvia::db_join_type::inner, "storage_candidates", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column("device_id", "next"), Op::equal, ruvia::db_expr::column("device_id", "scanned")), Op::and_, ruvia::db_expr::binary(ruvia::db_expr::column("stream", "next"), Op::equal, ruvia::db_expr::column("stream", "scanned"))), Op::and_, ruvia::db_expr::binary(ruvia::db_expr::column("position", "next"), Op::equal, ruvia::db_expr::binary(ruvia::db_expr::column("position", "scanned"), Op::add, ruvia::db_expr::value(std::int64_t{ 1 }))))).owned()), "next");
        scan.combine(ruvia::db_set_operation::union_all, scanStep);
        // history_only（旧配置纪元样本与派生回放）保持原语义：不受存储策略与存储间隔约束，也不推进锚点。
        ruvia::db_query filtered;
        const auto accepted = ruvia::db_expr::binary(ruvia::db_expr::column("history_only", "policy"), Op::or_, ruvia::db_expr::coalesce({ ruvia::db_expr::column("kept", "scan"), ruvia::db_expr::value(false) }));
        filtered.select({ ruvia::db_expr::star("policy"), (accepted).as("accepted") }).from("policy").join(ruvia::db_join_type::left, "storage_scan", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("input_sequence", "policy"), Op::equal, ruvia::db_expr::column("input_sequence", "scan"))).owned()), "scan");
        ruvia::db_query records;
        selectColumns(records, { "report_time", "id", "device_id", "link_id", "connection_id", "protocol", "source", "occurred_at", "data", "raw_payload_hex" });
        const auto model = ruvia::db_expr::binary(ruvia::db_expr::column("data"), Op::json_get, ruvia::db_expr::value("model"));
        records.add_select((ruvia::db_expr::binary(model, Op::json_get_text, ruvia::db_expr::value("id"))).cast(Type::uuid)).add_select(ruvia::db_expr::column("configuration_digest")).from("filtered").and_where(ruvia::db_expr::column("accepted")).and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::column("journal_derived"))).owned()));
        using Data = service::telemetry::persistence::DeviceDataEntity;
        ruvia::db_query inserted;
        auto insertedBuilder = database.template repository<service::telemetry::persistence::DeviceDataEntity>().insert_builder();
        const std::array<std::string_view, 12> insertedColumns{ Data::column<"report_time">().name(), Data::column<"id">().name(), Data::column<"device_id">().name(), Data::column<"link_id">().name(), Data::column<"connection_id">().name(), Data::column<"protocol">().name(), Data::column<"source">().name(), Data::column<"occurred_at">().name(), Data::column<"data">().name(), Data::column<"raw_payload_hex">().name(), Data::column<"model_id">().name(), Data::column<"configuration_digest">().name() };
        const std::array<ruvia::borrowed_text, 2> sourceColumns3{ { Data::column<"id">().name(), Data::column<"report_time">().name() } };
        insertedBuilder.insert_from(insertedColumns, records).on_conflict({ .conflict_target_ = sourceColumns3, .do_nothing_ = true }).returning({ { "device_id", ruvia::db_expr::column(Data::column<"device_id">().name()) } });
        ruvia::db_query anchors;
        anchors.select({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("stream"), ruvia::db_expr::aggregate("max", { ruvia::db_expr::column("anchor") }) }).from("storage_scan").and_where(ruvia::db_expr::column("kept")).group_by({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("stream") });
        ruvia::db_query storedAnchors;
        auto storedAnchorsBuilder = database.template repository<StorageState>().insert_builder();
        const std::array<std::string_view, 3> anchorColumns{ StorageState::column<"device_id">().name(), StorageState::column<"stream">().name(), StorageState::column<"last_stored_at">().name() };
        const std::array<ruvia::borrowed_text, 2> anchorKeys{ { StorageState::column<"device_id">().name(), StorageState::column<"stream">().name() } };
        const std::array<ruvia::db_assignment, 1> anchorUpdates{ { { StorageState::column<"last_stored_at">().name(), ruvia::db_expr::excluded(StorageState::column<"last_stored_at">().name()) } } };

        storedAnchorsBuilder.insert_from(anchorColumns, anchors).on_conflict({ .conflict_target_ = anchorKeys, .update_set_ = anchorUpdates, .update_where_ = ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::excluded(StorageState::column<"last_stored_at">().name()), Op::greater, StorageState::column<"last_stored_at">().to_expr())).owned()) });
        ruvia::db_query newObserved;

        const std::array<ruvia::db_expr, 1> windowPartition4{ { ruvia::db_expr::column("device_id", "incoming") } };
        const std::array<ruvia::db_order_term, 2> windowOrder5{ { { ruvia::db_expr::column("report_time", "incoming"), ruvia::order_direction::desc }, { ruvia::db_expr::column("id", "incoming"), ruvia::order_direction::desc } } };
        const ruvia::db_window_options newestOrder{ .partition_by_ = windowPartition4,
                                                    .order_by_ = windowOrder5 };
        newObserved.select({ ruvia::db_expr::star("incoming"), ((ruvia::db_expr::call("row_number")).over(newestOrder)).as("newest") })
            .from("valid_incoming", "incoming")
            .and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::column("history_only", "incoming"))).owned()))
            .join(ruvia::db_join_type::inner, "states", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("device_id", "incoming"), Op::equal, ruvia::db_expr::column("device_id", "states"))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column("last_observed_at", "states")), Op::or_, ruvia::db_expr::binary(ruvia::db_tuple({ ruvia::db_expr::column("report_time", "incoming"), ruvia::db_expr::column("id", "incoming") }), Op::greater, ruvia::db_tuple({ ruvia::db_expr::column("last_observed_at", "states"), ruvia::db_expr::column("last_observed_id", "states") })))).owned()));
        ruvia::db_query observed;
        observed.select({ ruvia::db_expr::column("device_id", "newest"), (ruvia::db_expr::column("report_time", "newest")).as("last_observed_at"), (ruvia::db_expr::column("id", "newest")).as("last_observed_id"), (ruvia::db_expr::column("data", "newest")).as("last_data"), (ruvia::db_expr::coalesce({ ruvia::db_expr::column("data", "previous"), ruvia::db_expr::column("last_data", "states") })).as("previous_data") })
            .from("new_observed", "newest")
            .join(ruvia::db_join_type::inner, "states", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("device_id", "newest"), Op::equal, ruvia::db_expr::column("device_id", "states"))).owned()))
            .join(ruvia::db_join_type::left, "new_observed", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column("device_id", "previous"), Op::equal, ruvia::db_expr::column("device_id", "newest")), Op::and_, ruvia::db_expr::binary(ruvia::db_expr::column("newest", "previous"), Op::equal, ruvia::db_expr::value(2)))).owned()), "previous")
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("newest", "newest"), Op::equal, ruvia::db_expr::value(1))).owned()));
        ruvia::db_query latestElements;
        latestElements.select({ ruvia::db_expr::column("device_id", "incoming"), (ruvia::db_expr::column("key", "point")).as("element_id"), ruvia::db_expr::column("value", "point"), (ruvia::db_expr::column("report_time", "incoming")).as("observed_at"), (ruvia::db_expr::column("id", "incoming")).as("record_id") })
            .distinct_on({ ruvia::db_expr::column("device_id", "incoming"), ruvia::db_expr::column("key", "point") })
            .from("valid_incoming", "incoming")
            .and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::column("history_only", "incoming"))).owned()))
            .join(ruvia::db_join_type::inner, "states", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("device_id", "incoming"), Op::equal, ruvia::db_expr::column("device_id", "states"))).owned()))
            .join_function(ruvia::db_join_type::cross, ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ ruvia::db_expr::binary(ruvia::db_expr::column("data", "incoming"), Op::json_get, ruvia::db_expr::value("values")), emptyJson(latestElements) }) }), {}, "point", { .lateral_ = true })
            .add_order_by(ruvia::db_expr::column("device_id", "incoming"))
            .add_order_by(ruvia::db_expr::column("key", "point"))
            .add_order_by(ruvia::db_expr::column("report_time", "incoming"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column("id", "incoming"), ruvia::order_direction::desc);
        ruvia::db_query latestRows;
        selectColumns(latestRows, { "device_id", "element_id", "value", "observed_at", "record_id" });
        latestRows.add_select(ruvia::db_expr::call("now")).from("latest_elements");
        using Latest = service::telemetry::latest::persistence::DeviceLatestValueEntity;
        ruvia::db_query latestValues;
        auto latestValuesBuilder = database.template repository<Latest>().insert_builder();
        const std::array<std::string_view, 6> latestValuesColumns{ Latest::column<"device_id">().name(), Latest::column<"element_id">().name(), Latest::column<"value">().name(), Latest::column<"observed_at">().name(), Latest::column<"record_id">().name(), Latest::column<"updated_at">().name() };

        const std::array<ruvia::borrowed_text, 2> sourceColumns6{ { Latest::column<"device_id">().name(), Latest::column<"element_id">().name() } };
        const std::array<ruvia::db_assignment, 4> conflictUpdates7{ { { Latest::column<"value">().name(), ruvia::db_expr::excluded(Latest::column<"value">().name()) }, { Latest::column<"observed_at">().name(), ruvia::db_expr::excluded(Latest::column<"observed_at">().name()) }, { Latest::column<"record_id">().name(), ruvia::db_expr::excluded(Latest::column<"record_id">().name()) }, { Latest::column<"updated_at">().name(), ruvia::db_expr::call("now") } } };

        latestValuesBuilder.insert_from(latestValuesColumns, latestRows).on_conflict({ .conflict_target_ = sourceColumns6, .update_set_ = conflictUpdates7, .update_where_ = ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_tuple({ ruvia::db_expr::excluded(Latest::column<"observed_at">().name()), ruvia::db_expr::excluded(Latest::column<"record_id">().name()) }), Op::greater, ruvia::db_tuple({ Latest::column<"observed_at">().to_expr(), Latest::column<"record_id">().to_expr() }))).owned()) }).returning({ { "device_id", ruvia::db_expr::column(Latest::column<"device_id">().name()) } });
        const auto barrier = [&](std::string_view table, std::string_view countName) {
            ruvia::db_query query;
            query.select((ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })).as(countName)).from(table);
            return query;
        };
        auto insertedBarrier = barrier("inserted", "inserted_count");
        ruvia::db_query stateUpdated;
        auto stateUpdatedBuilder = database.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().update_builder("state");
        stateUpdatedBuilder.set({ service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_at">().name(), ruvia::db_expr::coalesce({ ruvia::db_expr::column("last_observed_at", "observed"), ruvia::db_expr::column(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_at">().name(), "state") }) }).set({ service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_id">().name(), ruvia::db_expr::coalesce({ ruvia::db_expr::column("last_observed_id", "observed"), ruvia::db_expr::column(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_id">().name(), "state") }) }).set({ service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_data">().name(), ruvia::db_expr::coalesce({ ruvia::db_expr::column("last_data", "observed"), ruvia::db_expr::column(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_data">().name(), "state") }) }).set({ service::telemetry::persistence::DeviceDataIngestStateEntity::column<"previous_data">().name(), ruvia::db_expr::case_when({ { ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column("device_id", "observed")), ruvia::db_expr::column(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"previous_data">().name(), "state") } }, ruvia::db_expr::column("previous_data", "observed")) }).set({ service::telemetry::persistence::DeviceDataIngestStateEntity::column<"updated_at">().name(), ruvia::db_expr::call("now") }).update_from_cte("requested", "storage").join_cte(ruvia::db_join_type::left, "observed_summary", "observed", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("device_id", "storage"), Op::equal, ruvia::db_expr::column("device_id", "observed"))).owned())).join(ruvia::db_join_type::cross, insertedBarrier, "inserted_barrier", {}).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">().name(), "state"), Op::equal, ruvia::db_expr::column("device_id", "storage"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("inserted_count", "inserted_barrier"), Op::greater_equal, ruvia::db_expr::value(0))).owned())).returning({ { "device_id", ruvia::db_expr::column(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">().name(), "state") } });
        auto updateBarrier = barrier("state_updated", "updated_count");
        auto latestBarrier = barrier("latest_values", "latest_count");
        ruvia::db_query persisted;
        auto persistedBuilder = database.template repository<service::telemetry::persistence::DeviceDataEntity>().query_builder("update_barrier");
        const ruvia::db_cte_options materialized{ .materialization_ = ruvia::db_materialization::materialized };
        const ruvia::db_cte_options recursive{ .recursive_ = true };

        const std::array<ruvia::borrowed_text, 16> sourceColumns8{ { "input_sequence", "report_time", "id", "device_id", "link_id", "connection_id", "protocol", "source", "occurred_at", "data", "raw_payload_hex", "storage_policy", "history_only", "configuration_digest", "journal_derived", "storage_interval" } };
        persistedBuilder.with("incoming", incoming, { .columns_ = sourceColumns8 }).with("valid_incoming", valid, materialized).with("requested", requested, materialized).with("states", states, materialized).with("ordered", ordered).with("incoming_points", incomingPoints, materialized).with("point_timeline", timeline, materialized).with("point_lagged", pointLagged, materialized).with("point_changes", changes, materialized).with("policy", policy, materialized).with("storage_candidates", candidates, materialized).with("storage_scan", scan, recursive).with("filtered", filtered, materialized).with("inserted", insertedBuilder.query()).with("storage_anchors", storedAnchorsBuilder.query()).with("new_observed", newObserved, materialized).with("observed_summary", observed, materialized).with("latest_elements", latestElements, materialized).with("latest_values", latestValuesBuilder.query()).with("state_updated", stateUpdatedBuilder.query()).select({ { "updated_count", ruvia::db_expr::column("updated_count", "update_barrier") }, { "latest_count", ruvia::db_expr::column("latest_count", "latest_barrier") } }).with("update_barrier", updateBarrier).from_cte("update_barrier").join(ruvia::db_join_type::cross, latestBarrier, "latest_barrier", {});
        return persistedBuilder;
    }

    // 写入一批历史：按设备加锁并补齐写入状态后，在一条语句内写 device_data、device_data_storage_state、device_latest_value 与 device_data_ingest_state。
    static ruvia::task<void> persist(ruvia::web_worker_context& context, const std::vector<message::ParsedDeviceMessage>& messages) {
        if (messages.empty()) {
            co_return;
        }
        auto transaction = co_await context.db("telemetry-history").begin_transaction();
        co_await persistTransaction(context, transaction, messages);
        co_await transaction.commit();
    }

  public:
    static ruvia::task<void> persistSnapshotDerived(ruvia::web_worker_context& context, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view digest, std::string_view deviceId, const std::vector<message::ParsedDeviceMessage>& messages, bool replace = false) {
        using Data = persistence::DeviceDataEntity;
        if (replace) {
            ruvia::db_query q;
            auto remove = transaction.template repository<Data>().delete_builder();
            remove.where(((Data::column<"connection_id">() == nodeId) && (Data::column<"device_id">() == deviceId) && (Data::column<"configuration_digest">() == digest) && (Data::column<"source">() == "derived")));
            (void)co_await remove.execute();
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
        ruvia::db_query locks;
        auto locksBuilder = transaction.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().query_builder("requested");

        const std::array<ruvia::borrowed_text, 1> sourceColumns9{ { "device_id" } };
        locksBuilder.with("requested", requestedDevices, { .columns_ = sourceColumns9 }).select({ { "acquired_lock", ruvia::db_expr::call("pg_advisory_xact_lock", { ruvia::db_expr::call("hashtextextended", { (ruvia::db_expr::column("device_id")).cast(Type::text), (ruvia::db_expr::value(service::message::lock::kTelemetryDeviceSeed)).cast(Type::big_int) }) }) } }).from_cte("requested").add_order_by(ruvia::db_expr::column("device_id", "requested"));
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
