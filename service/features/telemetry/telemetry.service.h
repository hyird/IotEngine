#pragma once
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/core/stop_token.h>
#include <ruvia/core/task.h>
#include <ruvia/web/db/db.h>
#include <ruvia/web/db/db_query.h>
#include <ruvia/web/db/db_repository.h>
#include <ruvia/web/web_worker.h>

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
    static auto persistenceQuery(Database&& database, std::pmr::memory_resource* resource, const std::vector<message::ParsedDeviceMessage>& messages, bool authoritativeDerivedHistory = false) {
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
                query.add_select(query.column(column, table));
            }
        };
        const auto emptyJson = [](Query& query) {
            return query.cast(query.value("{}"), Type::jsonb);
        };
        const auto timestamp = [](Query& query, std::int64_t milliseconds) {
            return query.call("to_timestamp", { query.binary(query.cast(query.value(milliseconds), Type::double_value), Op::divide, query.value(1000.0)) });
        };
        ruvia::db_query incoming(resource);
        for (std::size_t index = 0; index < messages.size(); ++index) {
            const auto& parsed = messages[index];
            incoming.values({ incoming.cast(incoming.value(static_cast<std::int64_t>(index)), Type::big_int), timestamp(incoming, parsed.observedAtMs), incoming.cast(incoming.value(parsed.messageId), Type::uuid), incoming.cast(incoming.value(parsed.deviceId), Type::uuid), incoming.cast(incoming.value(parsed.linkId), Type::uuid), incoming.cast(incoming.value(parsed.connectionId), Type::uuid), incoming.cast(incoming.value(parsed.protocol), Type::text), incoming.cast(incoming.value(parsed.source), Type::text), timestamp(incoming, parsed.occurredAtMs), incoming.cast(incoming.value(parsed.valuesJson), Type::jsonb), incoming.cast(incoming.value(rawPayloadArrays[index]), Type::jsonb), incoming.cast(incoming.value(parsed.storagePolicy), Type::text), incoming.cast(incoming.value(parsed.historyOnly), Type::boolean), parsed.configurationDigest.empty() ? incoming.cast(incoming.null_value(), Type::text) : incoming.cast(incoming.value(parsed.configurationDigest), Type::text), incoming.cast(incoming.value(!authoritativeDerivedHistory && parsed.source == "derived" && !parsed.configurationDigest.empty()), Type::boolean), incoming.cast(incoming.value(parsed.storageIntervalSeconds), Type::big_int) });
        }
        ruvia::db_query valid(resource);
        valid.select(valid.star("incoming")).from("incoming").join(ruvia::db_join_type::inner, service::configuration::persistence::DeviceEntity::table_name(), valid.binary(valid.binary(valid.column(service::configuration::persistence::DeviceEntity::column_name<"id">(), "current_device"), Op::equal, valid.column("device_id", "incoming")), Op::and_value, valid.binary(valid.binary(valid.column(service::configuration::persistence::DeviceEntity::column_name<"link_id">(), "current_device"), Op::equal, valid.column("link_id", "incoming")), Op::or_value, valid.column("history_only", "incoming"))), "current_device");
        ruvia::db_query requested(resource);
        requested.select(requested.column("device_id")).distinct().from("valid_incoming");
        ruvia::db_query states(resource);
        selectColumns(states, { "device_id", "last_observed_at", "last_observed_id", "last_data" }, "state");
        states.from(service::telemetry::persistence::DeviceDataIngestStateEntity::table_name(), "state").join(ruvia::db_join_type::inner, "requested", states.binary(states.column(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"device_id">(), "state"), Op::equal, states.column("device_id", "requested")));
        ruvia::db_query ordered(resource);
        ordered.select(ordered.star("incoming"))
            .from("valid_incoming", "incoming")
            .join(ruvia::db_join_type::inner, "states", ordered.binary(ordered.column("device_id", "incoming"), Op::equal, ordered.column("device_id", "states")));
        const auto unpackValue = [](Query& query, ruvia::db_expression value) {
            return query.case_when({ { query.binary(query.binary(query.call("jsonb_typeof", { value }), Op::equal, query.value("object")), Op::and_value, query.binary(value, Op::json_has_key, query.value("value"))), query.binary(value, Op::json_get, query.value("value")) } }, value);
        };
        ruvia::db_query incomingPoints(resource);
        incomingPoints.select({ incomingPoints.column("input_sequence", "ordered"), incomingPoints.column("device_id", "ordered"), incomingPoints.column("report_time", "ordered"), incomingPoints.alias(incomingPoints.column("id", "ordered"), "record_id"), incomingPoints.alias(incomingPoints.column("key", "point"), "element_id"), incomingPoints.alias(unpackValue(incomingPoints, incomingPoints.column("value", "point")), "point_value") })
            .from("ordered")
            .and_where(incomingPoints.unary(ruvia::db_unary_operator::not_value, incomingPoints.column("history_only", "ordered")))
            .join_function(ruvia::db_join_type::cross, incomingPoints.call("jsonb_each", { incomingPoints.coalesce({ incomingPoints.binary(incomingPoints.column("data", "ordered"), Op::json_get, incomingPoints.value("values")), emptyJson(incomingPoints) }) }), {}, "point", { .lateral_ = true });
        ruvia::db_query timeline(resource);
        timeline.select({ timeline.column("input_sequence"), timeline.column("device_id"), timeline.column("element_id"), timeline.alias(timeline.column("report_time"), "observed_at"), timeline.column("record_id"), timeline.column("point_value"), timeline.alias(timeline.cast(timeline.value(false), Type::boolean), "baseline") }).from("incoming_points");
        ruvia::db_query baseline(resource);
        baseline.select({ baseline.cast(baseline.null_value(), Type::big_int), baseline.column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column_name<"device_id">(), "latest"), baseline.column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column_name<"element_id">(), "latest"), baseline.column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column_name<"observed_at">(), "latest"), baseline.column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column_name<"record_id">(), "latest"), unpackValue(baseline, baseline.column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column_name<"value">(), "latest")), baseline.cast(baseline.value(true), Type::boolean) })
            .from(service::telemetry::latest::persistence::DeviceLatestValueEntity::table_name(), "latest")
            .join(ruvia::db_join_type::inner, "requested", baseline.binary(baseline.column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column_name<"device_id">(), "latest"), Op::equal, baseline.column("device_id", "requested")));
        timeline.combine(ruvia::db_set_operation::union_all, baseline);
        ruvia::db_query pointLagged(resource);

        const std::array<ruvia::db_expr, 2> windowPartition1{ { pointLagged.column("device_id"), pointLagged.column("element_id") } };
        const std::array<ruvia::db_order_term, 4> windowOrder2{ { { pointLagged.column("observed_at") }, { pointLagged.column("record_id") }, { pointLagged.column("baseline"), ruvia::db_order_direction::desc }, { pointLagged.column("input_sequence"), ruvia::db_order_direction::asc, ruvia::db_nulls_order::first } } };
        const ruvia::db_window_options pointOrder{ .partition_by_ = windowPartition1,
                                                   .order_by_ = windowOrder2 };
        pointLagged.select({ pointLagged.star("timeline"), pointLagged.alias(pointLagged.over(pointLagged.call("lag", { pointLagged.column("point_value") }), pointOrder), "prior_value"), pointLagged.alias(pointLagged.over(pointLagged.call("lag", { pointLagged.cast(pointLagged.value(true), Type::boolean) }), pointOrder), "prior_present") }).from("point_timeline", "timeline");
        ruvia::db_query changes(resource);
        changes.select({ changes.column("input_sequence"), changes.alias(changes.aggregate("bool_or", { changes.binary(changes.unary(ruvia::db_unary_operator::is_null, changes.column("prior_present")), Op::or_value, changes.binary(changes.column("point_value"), Op::is_distinct_from, changes.column("prior_value"))) }), "changed") })
            .from("point_lagged")
            .and_where(changes.unary(ruvia::db_unary_operator::not_value, changes.column("baseline")))
            .group_by({ changes.column("input_sequence") });
        // 存储策略：report 每条上报都是候选，change 只有任一点位与前一观测不同才是候选；history_only 另行处理。
        ruvia::db_query policy(resource);
        const auto policyAccepted = policy.binary(policy.binary(policy.column("storage_policy", "ordered"), Op::equal, policy.value("report")), Op::or_value, policy.binary(policy.binary(policy.column("storage_policy", "ordered"), Op::equal, policy.value("change")), Op::and_value, policy.coalesce({ policy.column("changed", "point_changes"), policy.value(false) })));
        // 存储流：平台派生样本为 derived，其余按样本模型（主协议或附加 ExternalIO 方案）区分，无模型为 device。
        const auto modelStream = policy.cast(policy.cast(policy.binary(policy.binary(policy.column("data", "ordered"), Op::json_get, policy.value("model")), Op::json_get_text, policy.value("id")), Type::uuid), Type::text);
        const auto stream = policy.case_when({ { policy.binary(policy.column("source", "ordered"), Op::equal, policy.value("derived")), policy.cast(policy.value("derived"), Type::text) } }, policy.coalesce({ modelStream, policy.cast(policy.value("device"), Type::text) }));
        policy.select({ policy.star("ordered"), policy.alias(policyAccepted, "policy_accepted"), policy.alias(stream, "stream") }).from("ordered").join(ruvia::db_join_type::left, "point_changes", policy.binary(policy.column("input_sequence", "ordered"), Op::equal, policy.column("input_sequence", "point_changes")));
        // 存储间隔：每个存储流的候选按观测时间、记录 ID、批内顺序编号，从持久锚点（该流最近落库的观测时间）开始逐条判定。
        using StorageState = service::telemetry::persistence::DeviceDataStorageStateEntity;
        ruvia::db_query candidates(resource);
        const std::array<ruvia::db_expr, 2> streamPartition{ { candidates.column("device_id", "policy"), candidates.column("stream", "policy") } };
        const std::array<ruvia::db_order_term, 3> streamOrder{ { { candidates.column("report_time", "policy") }, { candidates.column("id", "policy") }, { candidates.column("input_sequence", "policy") } } };
        const ruvia::db_window_options streamWindow{ .partition_by_ = streamPartition,
                                                     .order_by_ = streamOrder };
        candidates.select({ candidates.column("input_sequence", "policy"), candidates.column("device_id", "policy"), candidates.column("stream", "policy"), candidates.column("report_time", "policy"), candidates.column("storage_interval", "policy"), candidates.alias(candidates.over(candidates.call("row_number"), streamWindow), "position"), candidates.alias(candidates.column(StorageState::column_name<"last_stored_at">(), "anchor"), "anchor") })
            .from("policy")
            .join(ruvia::db_join_type::left, StorageState::table_name(), candidates.binary(candidates.binary(candidates.column(StorageState::column_name<"device_id">(), "anchor"), Op::equal, candidates.column("device_id", "policy")), Op::and_value, candidates.binary(candidates.column(StorageState::column_name<"stream">(), "anchor"), Op::equal, candidates.column("stream", "policy"))), "anchor")
            .and_where(candidates.column("policy_accepted", "policy"))
            .and_where(candidates.unary(ruvia::db_unary_operator::not_value, candidates.column("history_only", "policy")))
            .and_where(candidates.unary(ruvia::db_unary_operator::not_value, candidates.column("journal_derived", "policy")));
        // 间隔为 0、流无锚点，或观测时间不早于锚点加间隔时落库；落库样本把锚点推进到较晚的观测时间。
        const auto keeps = [](Query& query, std::string_view candidate, std::string_view previous) {
            const auto interval = query.column("storage_interval", candidate);
            const auto anchor = query.column("anchor", previous);
            const auto elapsed = query.binary(query.column("report_time", candidate), Op::greater_equal, query.binary(anchor, Op::add, query.binary(query.cast(query.value("1 second"), Type::interval), Op::multiply, interval)));
            return query.binary(query.binary(query.binary(interval, Op::equal, query.value(std::int64_t{ 0 })), Op::or_value, query.unary(ruvia::db_unary_operator::is_null, anchor)), Op::or_value, elapsed);
        };
        const auto advance = [&keeps](Query& query, std::string_view candidate, std::string_view previous) {
            return query.case_when({ { keeps(query, candidate, previous), query.greatest({ query.column("anchor", previous), query.column("report_time", candidate) }) } }, query.column("anchor", previous));
        };
        ruvia::db_query scan(resource);
        scan.select({ scan.column("input_sequence", "head"), scan.column("device_id", "head"), scan.column("stream", "head"), scan.column("position", "head"), scan.alias(keeps(scan, "head", "head"), "kept"), scan.alias(advance(scan, "head", "head"), "anchor") })
            .from("storage_candidates", "head")
            .and_where(scan.binary(scan.column("position", "head"), Op::equal, scan.value(std::int64_t{ 1 })));
        ruvia::db_query scanStep(resource);
        scanStep.select({ scanStep.column("input_sequence", "next"), scanStep.column("device_id", "next"), scanStep.column("stream", "next"), scanStep.column("position", "next"), scanStep.alias(keeps(scanStep, "next", "scanned"), "kept"), scanStep.alias(advance(scanStep, "next", "scanned"), "anchor") })
            .from("storage_scan", "scanned")
            .join(ruvia::db_join_type::inner, "storage_candidates", scanStep.binary(scanStep.binary(scanStep.binary(scanStep.column("device_id", "next"), Op::equal, scanStep.column("device_id", "scanned")), Op::and_value, scanStep.binary(scanStep.column("stream", "next"), Op::equal, scanStep.column("stream", "scanned"))), Op::and_value, scanStep.binary(scanStep.column("position", "next"), Op::equal, scanStep.binary(scanStep.column("position", "scanned"), Op::add, scanStep.value(std::int64_t{ 1 })))), "next");
        scan.combine(ruvia::db_set_operation::union_all, scanStep);
        // history_only（旧配置纪元样本与派生回放）保持原语义：不受存储策略与存储间隔约束，也不推进锚点。
        ruvia::db_query filtered(resource);
        const auto accepted = filtered.binary(filtered.column("history_only", "policy"), Op::or_value, filtered.coalesce({ filtered.column("kept", "scan"), filtered.value(false) }));
        filtered.select({ filtered.star("policy"), filtered.alias(accepted, "accepted") }).from("policy").join(ruvia::db_join_type::left, "storage_scan", filtered.binary(filtered.column("input_sequence", "policy"), Op::equal, filtered.column("input_sequence", "scan")), "scan");
        ruvia::db_query records(resource);
        selectColumns(records, { "report_time", "id", "device_id", "link_id", "connection_id", "protocol", "source", "occurred_at", "data", "raw_payload_hex" });
        const auto model = records.binary(records.column("data"), Op::json_get, records.value("model"));
        records.add_select(records.cast(records.binary(model, Op::json_get_text, records.value("id")), Type::uuid)).add_select(records.column("configuration_digest")).from("filtered").and_where(records.column("accepted")).and_where(records.unary(ruvia::db_unary_operator::not_value, records.column("journal_derived")));
        using Data = service::telemetry::persistence::DeviceDataEntity;
        ruvia::db_query inserted(resource);
        auto insertedBuilder = database.template repository<service::telemetry::persistence::DeviceDataEntity>().insert_builder();
        const std::array<std::string_view, 12> insertedColumns{ Data::column_name<"report_time">(), Data::column_name<"id">(), Data::column_name<"device_id">(), Data::column_name<"link_id">(), Data::column_name<"connection_id">(), Data::column_name<"protocol">(), Data::column_name<"source">(), Data::column_name<"occurred_at">(), Data::column_name<"data">(), Data::column_name<"raw_payload_hex">(), Data::column_name<"model_id">(), Data::column_name<"configuration_digest">() };
        const std::array<ruvia::borrowed_text, 2> sourceColumns3{ { Data::column_name<"id">(), Data::column_name<"report_time">() } };
        insertedBuilder.insert_from(insertedColumns, records).on_conflict({ .conflict_paths_ = sourceColumns3, .do_nothing_ = true }).returning({ { "device_id", inserted.column(Data::column_name<"device_id">()) } });
        ruvia::db_query anchors(resource);
        anchors.select({ anchors.column("device_id"), anchors.column("stream"), anchors.aggregate("max", { anchors.column("anchor") }) }).from("storage_scan").and_where(anchors.column("kept")).group_by({ anchors.column("device_id"), anchors.column("stream") });
        ruvia::db_query storedAnchors(resource);
        auto storedAnchorsBuilder = database.template repository<StorageState>().insert_builder();
        const std::array<std::string_view, 3> anchorColumns{ StorageState::column_name<"device_id">(), StorageState::column_name<"stream">(), StorageState::column_name<"last_stored_at">() };
        const std::array<ruvia::borrowed_text, 2> anchorKeys{ { StorageState::column_name<"device_id">(), StorageState::column_name<"stream">() } };
        const std::array<ruvia::db_assignment, 1> anchorUpdates{ { { StorageState::column_name<"last_stored_at">(), storedAnchors.excluded(StorageState::column_name<"last_stored_at">()) } } };
        const std::array<ruvia::borrowed_text, 1> anchorUpdateColumns{ { StorageState::column_name<"last_stored_at">() } };
        storedAnchorsBuilder.insert_from(anchorColumns, anchors).on_conflict({ .conflict_paths_ = anchorKeys, .update_columns_ = anchorUpdateColumns, .update_expressions_ = anchorUpdates, .update_where_ = storedAnchors.binary(storedAnchors.excluded(StorageState::column_name<"last_stored_at">()), Op::greater, StorageState::column<"last_stored_at">().expression(storedAnchors)) });
        ruvia::db_query newObserved(resource);

        const std::array<ruvia::db_expr, 1> windowPartition4{ { newObserved.column("device_id", "incoming") } };
        const std::array<ruvia::db_order_term, 2> windowOrder5{ { { newObserved.column("report_time", "incoming"), ruvia::db_order_direction::desc }, { newObserved.column("id", "incoming"), ruvia::db_order_direction::desc } } };
        const ruvia::db_window_options newestOrder{ .partition_by_ = windowPartition4,
                                                    .order_by_ = windowOrder5 };
        newObserved.select({ newObserved.star("incoming"), newObserved.alias(newObserved.over(newObserved.call("row_number"), newestOrder), "newest") })
            .from("valid_incoming", "incoming")
            .and_where(newObserved.unary(ruvia::db_unary_operator::not_value, newObserved.column("history_only", "incoming")))
            .join(ruvia::db_join_type::inner, "states", newObserved.binary(newObserved.column("device_id", "incoming"), Op::equal, newObserved.column("device_id", "states")))
            .and_where(newObserved.binary(newObserved.unary(ruvia::db_unary_operator::is_null, newObserved.column("last_observed_at", "states")), Op::or_value, newObserved.binary(newObserved.tuple({ newObserved.column("report_time", "incoming"), newObserved.column("id", "incoming") }), Op::greater, newObserved.tuple({ newObserved.column("last_observed_at", "states"), newObserved.column("last_observed_id", "states") }))));
        ruvia::db_query observed(resource);
        observed.select({ observed.column("device_id", "newest"), observed.alias(observed.column("report_time", "newest"), "last_observed_at"), observed.alias(observed.column("id", "newest"), "last_observed_id"), observed.alias(observed.column("data", "newest"), "last_data"), observed.alias(observed.coalesce({ observed.column("data", "previous"), observed.column("last_data", "states") }), "previous_data") })
            .from("new_observed", "newest")
            .join(ruvia::db_join_type::inner, "states", observed.binary(observed.column("device_id", "newest"), Op::equal, observed.column("device_id", "states")))
            .join(ruvia::db_join_type::left, "new_observed", observed.binary(observed.binary(observed.column("device_id", "previous"), Op::equal, observed.column("device_id", "newest")), Op::and_value, observed.binary(observed.column("newest", "previous"), Op::equal, observed.value(2))), "previous")
            .and_where(observed.binary(observed.column("newest", "newest"), Op::equal, observed.value(1)));
        ruvia::db_query latestElements(resource);
        latestElements.select({ latestElements.column("device_id", "incoming"), latestElements.alias(latestElements.column("key", "point"), "element_id"), latestElements.column("value", "point"), latestElements.alias(latestElements.column("report_time", "incoming"), "observed_at"), latestElements.alias(latestElements.column("id", "incoming"), "record_id") })
            .distinct_on({ latestElements.column("device_id", "incoming"), latestElements.column("key", "point") })
            .from("valid_incoming", "incoming")
            .and_where(latestElements.unary(ruvia::db_unary_operator::not_value, latestElements.column("history_only", "incoming")))
            .join(ruvia::db_join_type::inner, "states", latestElements.binary(latestElements.column("device_id", "incoming"), Op::equal, latestElements.column("device_id", "states")))
            .join_function(ruvia::db_join_type::cross, latestElements.call("jsonb_each", { latestElements.coalesce({ latestElements.binary(latestElements.column("data", "incoming"), Op::json_get, latestElements.value("values")), emptyJson(latestElements) }) }), {}, "point", { .lateral_ = true })
            .add_order_by(latestElements.column("device_id", "incoming"))
            .add_order_by(latestElements.column("key", "point"))
            .add_order_by(latestElements.column("report_time", "incoming"), ruvia::db_order_direction::desc)
            .add_order_by(latestElements.column("id", "incoming"), ruvia::db_order_direction::desc);
        ruvia::db_query latestRows(resource);
        selectColumns(latestRows, { "device_id", "element_id", "value", "observed_at", "record_id" });
        latestRows.add_select(latestRows.call("now")).from("latest_elements");
        using Latest = service::telemetry::latest::persistence::DeviceLatestValueEntity;
        ruvia::db_query latestValues(resource);
        auto latestValuesBuilder = database.template repository<Latest>().insert_builder();
        const std::array<std::string_view, 6> latestValuesColumns{ Latest::column_name<"device_id">(), Latest::column_name<"element_id">(), Latest::column_name<"value">(), Latest::column_name<"observed_at">(), Latest::column_name<"record_id">(), Latest::column_name<"updated_at">() };

        const std::array<ruvia::borrowed_text, 2> sourceColumns6{ { Latest::column_name<"device_id">(), Latest::column_name<"element_id">() } };
        const std::array<ruvia::db_assignment, 4> conflictUpdates7{ { { Latest::column_name<"value">(), latestValues.excluded(Latest::column_name<"value">()) }, { Latest::column_name<"observed_at">(), latestValues.excluded(Latest::column_name<"observed_at">()) }, { Latest::column_name<"record_id">(), latestValues.excluded(Latest::column_name<"record_id">()) }, { Latest::column_name<"updated_at">(), latestValues.call("now") } } };
        std::vector<ruvia::borrowed_text> latestValuesUpdateColumns;
        for (const auto& item : conflictUpdates7) {
            latestValuesUpdateColumns.emplace_back(item.column_);
        }
        latestValuesBuilder.insert_from(latestValuesColumns, latestRows).on_conflict({ .conflict_paths_ = sourceColumns6, .update_columns_ = latestValuesUpdateColumns, .update_expressions_ = conflictUpdates7, .update_where_ = latestValues.binary(latestValues.tuple({ latestValues.excluded(Latest::column_name<"observed_at">()), latestValues.excluded(Latest::column_name<"record_id">()) }), Op::greater, latestValues.tuple({ Latest::column<"observed_at">().expression(latestValues), Latest::column<"record_id">().expression(latestValues) })) }).returning({ { "device_id", latestValues.column(Latest::column_name<"device_id">()) } });
        const auto barrier = [&](std::string_view table, std::string_view countName) {
            ruvia::db_query query(resource);
            query.select(query.alias(query.aggregate("count", { query.star() }), countName)).from(table);
            return query;
        };
        auto insertedBarrier = barrier("inserted", "inserted_count");
        ruvia::db_query stateUpdated(resource);
        auto stateUpdatedBuilder = database.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().update_builder("state");
        stateUpdatedBuilder.set(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"last_observed_at">(), stateUpdated.coalesce({ stateUpdated.column("last_observed_at", "observed"), stateUpdated.column(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"last_observed_at">(), "state") })).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"last_observed_id">(), stateUpdated.coalesce({ stateUpdated.column("last_observed_id", "observed"), stateUpdated.column(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"last_observed_id">(), "state") })).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"last_data">(), stateUpdated.coalesce({ stateUpdated.column("last_data", "observed"), stateUpdated.column(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"last_data">(), "state") })).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"previous_data">(), stateUpdated.case_when({ { stateUpdated.unary(ruvia::db_unary_operator::is_null, stateUpdated.column("device_id", "observed")), stateUpdated.column(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"previous_data">(), "state") } }, stateUpdated.column("previous_data", "observed"))).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"updated_at">(), stateUpdated.call("now")).update_from_cte("requested", "storage").join_cte(ruvia::db_join_type::left, "observed_summary", "observed", stateUpdated.binary(stateUpdated.column("device_id", "storage"), Op::equal, stateUpdated.column("device_id", "observed"))).join(ruvia::db_join_type::cross, insertedBarrier, "inserted_barrier", {}).and_where(stateUpdated.binary(stateUpdated.column(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"device_id">(), "state"), Op::equal, stateUpdated.column("device_id", "storage"))).and_where(stateUpdated.binary(stateUpdated.column("inserted_count", "inserted_barrier"), Op::greater_equal, stateUpdated.value(0))).returning({ { "device_id", stateUpdated.column(service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"device_id">(), "state") } });
        auto updateBarrier = barrier("state_updated", "updated_count");
        auto latestBarrier = barrier("latest_values", "latest_count");
        ruvia::db_query persisted(resource);
        auto persistedBuilder = database.template repository<service::telemetry::persistence::DeviceDataEntity>().query_builder("update_barrier");
        const ruvia::db_cte_options materialized{ .materialization_ = ruvia::db_materialization::materialized };
        const ruvia::db_cte_options recursive{ .recursive_ = true };

        const std::array<ruvia::borrowed_text, 16> sourceColumns8{ { "input_sequence", "report_time", "id", "device_id", "link_id", "connection_id", "protocol", "source", "occurred_at", "data", "raw_payload_hex", "storage_policy", "history_only", "configuration_digest", "journal_derived", "storage_interval" } };
        persistedBuilder.with("incoming", incoming, { .columns_ = sourceColumns8 }).with("valid_incoming", valid, materialized).with("requested", requested, materialized).with("states", states, materialized).with("ordered", ordered).with("incoming_points", incomingPoints, materialized).with("point_timeline", timeline, materialized).with("point_lagged", pointLagged, materialized).with("point_changes", changes, materialized).with("policy", policy, materialized).with("storage_candidates", candidates, materialized).with("storage_scan", scan, recursive).with("filtered", filtered, materialized).with("inserted", insertedBuilder.query()).with("storage_anchors", storedAnchorsBuilder.query()).with("new_observed", newObserved, materialized).with("observed_summary", observed, materialized).with("latest_elements", latestElements, materialized).with("latest_values", latestValuesBuilder.query()).with("state_updated", stateUpdatedBuilder.query()).select({ { "updated_count", persisted.column("updated_count", "update_barrier") }, { "latest_count", persisted.column("latest_count", "latest_barrier") } }).with("update_barrier", updateBarrier).from_cte("update_barrier").join(ruvia::db_join_type::cross, latestBarrier, "latest_barrier", {});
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
            ruvia::db_query q(ruvia::process_resource());
            auto remove = transaction.template repository<Data>().delete_builder();
            remove.where(((Data::column<"connection_id">() == nodeId) && (Data::column<"device_id">() == deviceId) && (Data::column<"configuration_digest">() == digest) && (Data::column<"source">() == "derived")).expression(q));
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
        ruvia::db_query requestedDevices(ruvia::process_resource());
        for (const auto deviceId : deviceIds) {
            requestedDevices.values({ requestedDevices.cast(requestedDevices.value(deviceId), Type::uuid) });
        }
        ruvia::db_query locks(ruvia::process_resource());
        auto locksBuilder = transaction.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().query_builder("requested");

        const std::array<ruvia::borrowed_text, 1> sourceColumns9{ { "device_id" } };
        locksBuilder.with("requested", requestedDevices, { .columns_ = sourceColumns9 }).select({ { "acquired_lock", locks.call("pg_advisory_xact_lock", { locks.call("hashtextextended", { locks.cast(locks.column("device_id"), Type::text), locks.cast(locks.value(service::message::lock::kTelemetryDeviceSeed), Type::big_int) }) }) } }).from_cte("requested").add_order_by(locks.column("device_id", "requested"));
        (void)co_await locksBuilder.get_raw_many();
        ruvia::db_query deviceRows(ruvia::process_resource());
        deviceRows.select(deviceRows.column("device_id")).from("requested");
        const std::array<std::string_view, 1> seedColumns{ service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"device_id">() };
        auto seedBuilder = transaction.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().insert_builder();

        const std::array<ruvia::borrowed_text, 1> sourceColumns10{ { "device_id" } };
        const std::array<ruvia::borrowed_text, 1> conflictColumns11{ { service::telemetry::persistence::DeviceDataIngestStateEntity::column_name<"device_id">() } };
        seedBuilder.with("requested", requestedDevices, { .columns_ = sourceColumns10 }).insert_from(seedColumns, deviceRows).on_conflict({ .conflict_paths_ = conflictColumns11, .do_nothing_ = true });
        (void)co_await seedBuilder.execute();
        auto persisted = persistenceQuery(transaction, ruvia::process_resource(), messages, authoritativeDerivedHistory);
        (void)co_await persisted.get_raw_many();
    }
};

} // namespace service::telemetry
