#pragma once

#include <cstddef>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>

#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::live {

template <typename Redis>
ruvia::task<void> publishOutboxNotify(const Redis& redis, const service::message::RedisChannelScope& scope) {
    try {
        (void)co_await redis.publish(service::message::live::outboxNotifyChannel(scope), "1");
    } catch (const std::exception& error) {
        // Outbox rows are durable in PostgreSQL and recovered by the coordinator's
        // bounded poll if a wakeup notification cannot be published.
        LOG_WARN << "publish outbox notify failed: " << error.what();
    }
}

template <typename Context>
ruvia::task<void> notifyOutboxIfWorker(Context& context) {
    if constexpr (requires {
                      context.template worker_state<std::optional<service::common::WorkerIdentity>>();
                      ruvia::redis(context);
                  }) {
        try {
            if (const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>()) {
                co_await publishOutboxNotify(ruvia::redis(context), identity->channels);
            }
        } catch (const std::logic_error&) {
        }
    }
    co_return;
}

template <typename Redis>
ruvia::task<void> publishAuthRevoke(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view kind,
    std::string_view targetId = {}
) {
    try {
        const auto payload = service::message::live::encodeAuthRevoke(kind, targetId);
        (void)co_await redis.publish(service::message::live::authRevokeChannel(scope), payload);
    } catch (const std::exception& error) {
        LOG_WARN << "publish auth revocation failed: " << error.what();
    }
}

// UI notifications are ephemeral. Runtime configuration additionally keeps its
// durable relay entry so every instance can notify its Collector Workers.
inline constexpr std::string_view kPublishChangeScript = R"lua(
local id = redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[3], '*',
           'schema_version', '2', 'topic', ARGV[1], 'ids', ARGV[2])
redis.call('PUBLISH', KEYS[3], id)
return redis.call('PUBLISH', KEYS[1], ARGV[2])
)lua";

// Publishes only committed changes; subscribers query authorized persisted data.
template <typename Redis>
ruvia::task<void> publish(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view topic, std::span<const std::string> ids = {}) {
    const auto channel = service::message::live::channel(scope, topic);
    const auto joined = service::message::live::joinIds(ids);
    if (topic != service::message::live::topic::kRuntimeConfig) {
        (void)co_await redis.publish(channel, joined);
        co_return;
    }
    const auto inputChannel = service::message::consumer::inputChannel(scope, service::message::live::kChanges);
    const std::string_view keys[]{ channel, service::message::live::kChanges, inputChannel };
    const std::string_view args[]{ topic, joined, service::message::live::kChangesCapacity };
    static const ruvia::redis_script script{ kPublishChangeScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("publish live change", reply);
    }
}

// Claim and fanout are one transaction: losing the command reply cannot leave
// only some Collector Workers notified, and every append wakes its consumer.
inline constexpr std::string_view kRelayConfigurationScript = R"lua(
for key = 2, #KEYS, 2 do
  local kind = redis.call('TYPE', KEYS[key]).ok
  if kind ~= 'none' and kind ~= 'stream' then
    return redis.error_reply('collector configuration key is not a stream')
  end
end
if not redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) then return 0 end
for key = 2, #KEYS, 2 do
  local argument = ((key - 2) / 2) * 2 + 3
  local id = redis.call('XADD', KEYS[key], 'MAXLEN', '~', '10000', '*',
    'message_id', ARGV[argument], 'worker_id', ARGV[argument + 1], 'created_at_ms', ARGV[2])
  redis.call('PUBLISH', KEYS[key + 1], id)
end
return 1
)lua";

template <typename Context>
ruvia::task<void> relayConfiguration(Context& context, std::string_view entryId, std::size_t collectorCount) {
    const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value();
    std::vector<std::string> keys{ "iot:live:relay:" + identity.instanceId + ":" + std::string(entryId) };
    std::vector<std::string> args{ "60", std::to_string(service::message::utcNowMilliseconds()) };
    keys.reserve(1 + collectorCount * 2);
    args.reserve(2 + collectorCount * 2);
    for (std::size_t index = 0; index < collectorCount; ++index) {
        auto stream = service::message::configStream(index, identity.instanceId);
        keys.push_back(stream);
        keys.push_back(service::message::consumer::inputChannel(identity.channels, stream));
        args.push_back(service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>()));
        args.push_back(std::to_string(index));
    }
    const std::vector<std::string_view> keyViews(keys.begin(), keys.end());
    const std::vector<std::string_view> argViews(args.begin(), args.end());
    static const ruvia::redis_script script{ kRelayConfigurationScript };
    const auto reply = co_await redis(context).eval_script(script, keyViews, argViews);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("relay collector configuration", reply);
    }
}

} // namespace service::live
