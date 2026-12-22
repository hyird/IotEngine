#pragma once
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_scalars.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/http/http.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/worker/identity.h"
#include "service/features/telemetry/latest/latest.entity.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/features/telemetry/telemetry.entity.h"
#include "service/features/telemetry/telemetry.protocol.h"
#include "service/infra/redis/commands.h"
#include "service/modules/device/device.tables.entity.h"

namespace service::telemetry {

// Dispatch 读取 parsedStream() 并复制到各消费者流；告警复制流由 alert 组件消费。
enum class Consumer { Dispatch,
                      History,
                      Latest,
                      Delivery };

std::string consumerStream(Consumer consumer);

// 一批遥测的复制回执与五份消费者副本在一个脚本内原子提交；消费者流从不修剪待确认条目，各消费者自行 XACK+XDEL。
// KEYS[1..5]: history、latest、alerts、delivery、sync 消费者流；KEYS[6..10]: 对应流的输入通知频道；KEYS[11..]: 每条遥测的复制回执键。
// ARGV: 按条目顺序依次为 <字段名值个数> <name> <value> ...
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
local cursor = 1
for entry=11,#KEYS do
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
  redis.call('PUBLISH',KEYS[i+5],published[i])
 end
end
return copied
)lua";

// 每条遥测只解析、规范化与修复 UTF-8 一次，整批一次 EVAL 复制到全部消费者流。
template <class Redis>
ruvia::task<void> fanout(const Redis& redis, const service::message::RedisChannelScope& scope, const std::vector<message::StreamMessage>& messages) {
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
        parsed.sequence = input.id.empty() ? std::string{} : contract::streamSequence(input.id);
        contract::normalize(parsed);
        contract::repairInvalidUtf8(parsed);
        receipts.push_back(std::string(message::telemetry::kFanoutReceiptPrefix) + parsed.messageId);
        auto fields = message::parsedFields(parsed);
        counts.push_back(std::to_string(fields.size() * 2));
        argumentCount += 1 + fields.size() * 2;
        entries.push_back(std::move(fields));
    }
    const std::string inputChannels[]{
        message::consumer::inputChannel(scope, message::telemetry::kHistoryStream),
        message::consumer::inputChannel(scope, message::telemetry::kLatestStream),
        message::consumer::inputChannel(scope, message::telemetry::kAlertsStream),
        message::consumer::inputChannel(scope, message::telemetry::kDeliveryStream),
        message::consumer::inputChannel(scope, message::telemetry::kSyncStream)
    };
    std::vector<std::string_view> keys;
    keys.reserve(10 + receipts.size());
    keys.insert(keys.end(), { message::telemetry::kHistoryStream, message::telemetry::kLatestStream, message::telemetry::kAlertsStream, message::telemetry::kDeliveryStream, message::telemetry::kSyncStream });
    for (const auto& channel : inputChannels) {
        keys.push_back(channel);
    }
    for (const auto& receipt : receipts) {
        keys.push_back(receipt);
    }
    std::vector<std::string_view> arguments;
    arguments.reserve(argumentCount);
    for (std::size_t index = 0; index < entries.size(); ++index) {
        arguments.push_back(counts[index]);
        for (const auto& field : entries[index]) {
            arguments.push_back(field.name);
            arguments.push_back(field.value);
        }
    }
    static const ruvia::redis_script script{ kFanoutScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        infra::redis::throwReplyError("telemetry fanout", reply);
    }
}

class TelemetryProcessor {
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

    static ruvia::task<void> ingest(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages);

    // 消费者副本已由 Dispatch 规范化并修复 UTF-8；这里只解码流字段，并对升级前未修复的副本按需修复（合法文本不复制）。
    static ruvia::task<void> apply(ruvia::web_worker_context& context, Consumer consumer, const std::vector<message::StreamMessage>& messages);

  protected:
    template <typename Database>
    static auto persistenceQuery(Database&& database, std::span<const message::ParsedDeviceMessage> messages, bool authoritativeDerivedHistory = false) {
        const auto emptyJson = ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb);
        auto persistedBuilder = database.template repository<service::device::entities::DeviceDataEntity>().query_builder("update_barrier");
        appendStoragePolicy(persistedBuilder, messages, authoritativeDerivedHistory, emptyJson);

        auto insertedAcqBuilder = database.template repository<service::device::entities::DeviceDataAcquisitionEntity>().insert_builder();
        auto insertedBuilder = database.template repository<service::device::entities::DeviceDataEntity>().insert_builder();
        auto storedAnchorsBuilder = database.template repository<persistence::DeviceDataStorageStateEntity>().insert_builder();
        appendHistoryWrites(persistedBuilder, insertedAcqBuilder, insertedBuilder, storedAnchorsBuilder, emptyJson);

        auto latestValuesBuilder = database.template repository<latest::persistence::DeviceLatestValueEntity>().insert_builder();
        auto stateUpdatedBuilder = database.template repository<persistence::DeviceDataIngestStateEntity>().update_builder("state");
        appendLatestWrites(persistedBuilder, latestValuesBuilder, stateUpdatedBuilder, emptyJson);
        return persistedBuilder;
    }

    // 写入一批历史：按设备加锁并补齐写入状态后，在一条语句内写 device_data、device_data_storage_state、device_latest_value 与 device_data_ingest_state。
    static ruvia::task<void> persist(ruvia::web_worker_context& context, const std::vector<message::ParsedDeviceMessage>& messages);

  public:
    static ruvia::task<void> persistSnapshotDerived(ruvia::web_worker_context&, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view digest, std::string_view deviceId, const std::vector<message::ParsedDeviceMessage>& messages, bool replace = false);

  private:
    static void appendStoragePolicy(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, std::span<const message::ParsedDeviceMessage> messages, bool authoritativeDerivedHistory, const ruvia::db_expr& emptyJson);

    static void appendHistoryWrites(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, ruvia::db_write_query_builder<service::device::entities::DeviceDataAcquisitionEntity>& insertedAcqBuilder, ruvia::db_write_query_builder<service::device::entities::DeviceDataEntity>& insertedBuilder, ruvia::db_write_query_builder<persistence::DeviceDataStorageStateEntity>& storedAnchorsBuilder, const ruvia::db_expr& emptyJson);

    static void appendLatestWrites(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, ruvia::db_write_query_builder<latest::persistence::DeviceLatestValueEntity>& latestValuesBuilder, ruvia::db_write_query_builder<persistence::DeviceDataIngestStateEntity>& stateUpdatedBuilder, const ruvia::db_expr& emptyJson);

    static ruvia::task<void> persistTransaction(ruvia::db_transaction& transaction, std::span<const message::ParsedDeviceMessage> messages, bool authoritativeDerivedHistory = false);
};

[[nodiscard]] common::TelemetryPort projectionPort();

} // namespace service::telemetry
