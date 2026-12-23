#pragma once

#include <cstddef>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/features/messaging/messaging.types.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/streams.h"

namespace service::messaging::stream {

// 开放接入事件发布契约（Webhook/开放 MQTT 消费 event() 流）：同一 eventType + eventId 只写入一次，
// 幂等键保留 kEventPublicationTtlSeconds；写入后发布流输入通知唤醒消费者。
// KEYS：1=事件流，2=幂等键，3=事件输入频道；
// ARGV：1=事件流长度上限，2=幂等键 TTL 秒，3.. 为事件字段名/值。已发布时返回 false。
inline constexpr std::string_view kPublishEventScript = R"lua(
if redis.call('EXISTS', KEYS[2]) ~= 0 then return false end
-- 消费者确认后会 XDEL。满时保留 Outbox 待办，不能裁掉尚未投递的事件。
if redis.call('XLEN', KEYS[1]) >= tonumber(ARGV[1]) then return 0 end
local arguments = {'*'}
for index = 3, #ARGV do arguments[#arguments + 1] = ARGV[index] end
local id = redis.call('XADD', KEYS[1], unpack(arguments))
redis.call('SET', KEYS[2], '1', 'EX', ARGV[2])
redis.call('PUBLISH', KEYS[3], id)
return id
)lua";

inline const ruvia::redis_script& publishEventScript() {
    static const ruvia::redis_script script(kPublishEventScript);
    return script;
}

inline const ruvia::redis_script kAddStreamScript{ service::infra::redis::kAddStreamScript };

// Ruvia 在返回任务或加入管道前同步编码所有视图。
template <typename Encode>
auto encodeAdd(const service::message::RedisChannelScope& scope, std::string_view stream, std::span<const service::message::StreamField> fields, std::size_t maxLength, Encode encode) {
    if (fields.empty()) {
        throw std::invalid_argument("Redis Stream message must contain fields");
    }
    const auto streamChannel = service::message::consumer::inputChannel(scope, stream);
    const auto maxLengthText = std::to_string(maxLength == 0 ? 10000 : maxLength);
    const std::string_view keys[]{ stream, streamChannel };
    std::vector<std::string_view> arguments;
    arguments.reserve(1 + fields.size() * 2);
    arguments.push_back(maxLengthText);
    for (const auto& field : fields) {
        arguments.push_back(field.name);
        arguments.push_back(field.value);
    }
    return encode(keys, arguments);
}

template <typename Redis>
ruvia::task<void> publishWake(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view topic) {
    (void)co_await redis.publish(service::message::wake::channel(scope, topic), "1");
}

template <typename Redis>
ruvia::task<bool> publishAllAndAcknowledge(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    std::span<const StreamPublication> publications,
    std::string_view inputStream,
    std::string_view inputGroup,
    std::string_view inputConsumer,
    std::string_view inputId
) {
    if (publications.empty()) {
        throw std::invalid_argument("Redis Stream transaction must contain publications");
    }
    for (const auto& publication : publications) {
        if (publication.fields.empty()) {
            throw std::invalid_argument("Redis Stream message must contain fields");
        }
    }
    static constexpr std::string_view kPublishAllAndAcknowledgeScript = R"lua(
local input_key = KEYS[#KEYS - 2]
local pending = redis.call('XPENDING', input_key, ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then return 0 end
local output_count = (#KEYS - 3) / 2
local deadline_type = redis.call('TYPE', KEYS[#KEYS - 1]).ok
if deadline_type ~= 'none' and deadline_type ~= 'zset' then
  return redis.error_reply('pending deadline key is not a sorted set')
end
for output = 1, output_count do
  local output_key = KEYS[(output - 1) * 2 + 1]
  local output_type = redis.call('TYPE', output_key).ok
  if output_type ~= 'none' and output_type ~= 'stream' then
    return redis.error_reply('output key is not a stream')
  end
end

local argument = 4
for output = 1, output_count do
  local maximum = ARGV[argument]
  local field_count = tonumber(ARGV[argument + 1])
  argument = argument + 2
  local fields = {}
  for field = 1, field_count do
    fields[#fields + 1] = ARGV[argument]
    fields[#fields + 1] = ARGV[argument + 1]
    argument = argument + 2
  end
  local id = redis.call('XADD', KEYS[(output - 1) * 2 + 1],
             'MAXLEN', '~', maximum, '*', unpack(fields))
  redis.call('PUBLISH', KEYS[(output - 1) * 2 + 2], id)
end

local acknowledged = redis.call('XACK', input_key, ARGV[1], ARGV[2])
if acknowledged ~= 1 then
  return redis.error_reply('input stream entry was not pending')
end
redis.call('XDEL', input_key, ARGV[2])
if redis.call('ZREM', KEYS[#KEYS - 1], ARGV[2]) > 0 then
  redis.call('PUBLISH', KEYS[#KEYS], ARGV[2])
end
return 1
)lua";

    std::vector<std::string> ownedKeys;
    ownedKeys.reserve(publications.size() * 2 + 3);
    for (const auto& publication : publications) {
        ownedKeys.emplace_back(publication.stream);
        ownedKeys.push_back(service::message::consumer::inputChannel(scope, publication.stream));
    }
    ownedKeys.emplace_back(inputStream);
    ownedKeys.push_back(service::message::consumer::deadlineKey(inputStream, inputGroup));
    ownedKeys.push_back(service::message::consumer::deadlineChannel(scope, inputStream, inputGroup));
    const std::vector<std::string_view> keys(ownedKeys.begin(), ownedKeys.end());

    std::size_t argumentCount = 3;
    for (const auto& publication : publications) {
        argumentCount += 2 + publication.fields.size() * 2;
    }
    std::vector<std::string> numberStore;
    numberStore.reserve(publications.size() * 2);
    std::vector<std::string_view> arguments;
    arguments.reserve(argumentCount);
    arguments.push_back(inputGroup);
    arguments.push_back(inputId);
    arguments.push_back(inputConsumer);
    for (const auto& publication : publications) {
        numberStore.push_back(
            std::to_string(publication.maxLength == 0 ? 10000 : publication.maxLength)
        );
        arguments.push_back(numberStore.back());
        numberStore.push_back(std::to_string(publication.fields.size()));
        arguments.push_back(numberStore.back());
        for (const auto& field : publication.fields) {
            arguments.push_back(field.name);
            arguments.push_back(field.value);
        }
    }
    static const ruvia::redis_script script{ kPublishAllAndAcknowledgeScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("atomic XPENDING/XADD/XACK/XDEL", reply);
    }
    co_return reply.integer() == 1;
}

template <typename Redis>
ruvia::task<bool> publishAndAcknowledge(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view outputStream,
    const std::vector<service::message::StreamField>& outputFields,
    std::size_t outputMaxLength,
    std::string_view inputStream,
    std::string_view inputGroup,
    std::string_view inputConsumer,
    std::string_view inputId
) {
    const StreamPublication publication{ outputStream, outputFields, outputMaxLength };
    co_return co_await publishAllAndAcknowledge(
        redis,
        scope,
        std::span<const StreamPublication>(&publication, 1),
        inputStream,
        inputGroup,
        inputConsumer,
        inputId
    );
}

} // namespace service::messaging::stream
