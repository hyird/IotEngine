#include "service/features/collector/state/state.processor.h"

#include "service/common/collector/collector.message.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/collector/state/state.entity.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/infra/redis/commands.h"

namespace service::collector {

namespace {

ruvia::task<void> retainSnapshot(const ruvia::redis_executor& redis, const std::string& key, std::string_view workerInstanceId, const std::vector<message::StreamField>& fields) {
    const auto ttl = std::to_string(message::collector::kConnectionTtlMilliseconds);
    std::vector<std::string_view> views;
    views.reserve(2 + fields.size() * 2);
    views.push_back(ttl);
    views.push_back(workerInstanceId);
    for (const auto& field : fields) {
        views.push_back(field.name);
        views.push_back(field.value);
    }
    const std::string_view keys[]{ key };
    static const ruvia::redis_script script{ CollectorWorkerRecord::retainScript };
    const auto reply = co_await redis.eval_script(script, keys, views);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        infra::redis::throwReplyError("retain collector snapshot", reply);
    }
}

ruvia::task<void> eraseSnapshot(const ruvia::redis_executor& redis, const std::string& key, std::string_view workerInstanceId) {
    const std::string_view keys[]{ key };
    const std::string_view args[]{ workerInstanceId };
    static const ruvia::redis_script script{ CollectorWorkerRecord::eraseScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        infra::redis::throwReplyError("erase collector snapshot", reply);
    }
}

ruvia::task<void> storeSnapshot(const ruvia::redis_executor& redis, const std::string& key, const std::vector<message::StreamField>& fields) {
    const auto ttl = std::to_string(message::collector::kConnectionTtlMilliseconds);
    std::vector<std::string_view> views;
    views.reserve(1 + fields.size() * 2);
    views.push_back(ttl);
    for (const auto& field : fields) {
        views.push_back(field.name);
        views.push_back(field.value);
    }
    const std::string_view keys[]{ key };
    static const ruvia::redis_script script{ CollectorWorkerRecord::storeScript };
    const auto reply = co_await redis.eval_script(script, keys, views);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        infra::redis::throwReplyError("store collector snapshot", reply);
    }
}

} // namespace

ruvia::task<DeviceRouteOwner> CollectorStateProcessor::bindRoute(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, const ProtocolAction& action, std::uint64_t sessionEpoch, std::size_t workerIndex, std::string_view workerInstanceId, std::string linkId, std::string_view instanceId) {
    const auto key = message::collector::connectionKey(action.deviceId);
    const auto runtimeKey = service::message::telemetry::runtimeKey(action.deviceId);
    const auto ownerKey = message::collector::linkOwnerKey(linkId);
    const auto revisionKey = message::live::channel(scope, message::live::topic::kDeviceState);
    const auto worker = std::to_string(workerIndex);
    const auto epoch = std::to_string(sessionEpoch);
    const auto now = std::to_string(message::utcNowMilliseconds());
    const auto ttl = std::to_string(message::collector::kConnectionTtlMilliseconds);
    const std::string_view keys[]{ key, runtimeKey, revisionKey, ownerKey, message::collector::kConnectionDeadlinesKey };
    const std::string_view args[]{
        action.deviceId,
        action.deviceCode,
        worker,
        action.connectionId,
        epoch,
        now,
        instanceId,
        linkId,
        workerInstanceId,
        ttl
    };
    static const ruvia::redis_script script{ CollectorDeviceRouteRecord::bindScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 3) {
        infra::redis::throwReplyError("bind device route", reply);
    }
    const auto oldWorker = reply.array()[0].is_string()
        ? std::string(reply.array()[0].string())
        : std::string{};
    const auto oldConnection = reply.array()[1].is_string()
        ? std::string(reply.array()[1].string())
        : std::string{};
    const auto oldInstance = std::string(reply.array()[2].string());
    co_await service::messaging::stream::publishWake(redis, scope, message::wake::kFreshness);
    co_return DeviceRouteOwner{ oldWorker, oldConnection, oldInstance };
}

ruvia::task<void> CollectorStateProcessor::markDeviceOffline(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::string_view deviceId, std::string_view connectionId, std::uint64_t sessionEpoch, std::size_t workerIndex, std::string_view workerInstanceId, std::string_view reason, std::string_view instanceId) {
    const auto key = message::collector::connectionKey(deviceId);
    const auto runtimeKey = service::message::telemetry::runtimeKey(deviceId);
    const auto revisionKey = message::live::channel(scope, message::live::topic::kDeviceState);
    const auto now = std::to_string(message::utcNowMilliseconds());
    const auto worker = std::to_string(workerIndex);
    const auto epoch = std::to_string(sessionEpoch);
    const std::string_view keys[]{ key, runtimeKey, revisionKey, message::collector::kConnectionDeadlinesKey };
    const std::string_view args[]{ instanceId, worker, workerInstanceId, connectionId, epoch, reason, now, deviceId };
    static const ruvia::redis_script script{ CollectorDeviceRouteRecord::eraseScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        infra::redis::throwReplyError("erase device route", reply);
    }
}

ruvia::task<bool> CollectorStateProcessor::renewRoute(const ruvia::redis_executor& redis, std::string_view deviceId, std::string_view connectionId, std::uint64_t sessionEpoch, std::size_t workerIndex, std::string_view workerInstanceId, std::string_view instanceId) {
    const auto key = message::collector::connectionKey(deviceId);
    const auto worker = std::to_string(workerIndex);
    const auto epoch = std::to_string(sessionEpoch);
    const auto ttl = std::to_string(message::collector::kConnectionTtlMilliseconds);
    const std::string_view keys[]{ key, message::collector::kConnectionDeadlinesKey };
    const std::string_view args[]{ instanceId, worker, workerInstanceId, connectionId, epoch, ttl, message::collector::kLinkOwnerPrefix, deviceId };
    static const ruvia::redis_script script{ CollectorDeviceRouteRecord::renewScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        infra::redis::throwReplyError("renew device route", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<void> CollectorStateProcessor::storeLinkEvent(const ruvia::redis_executor& redis, const message::StreamMessage& event, std::size_t workerIndex, std::string_view instanceId) {
    const auto record = CollectorLinkRecord::fromEvent(event, message::utcNowMilliseconds());
    const auto key =
        CollectorLinkRecord::key(event.get("link_id"), workerIndex, instanceId);
    co_await storeSnapshot(redis, key, record.fields);
}

ruvia::task<void> CollectorStateProcessor::publishWorker(const ruvia::redis_executor& redis, std::size_t workerIndex, std::string_view workerInstanceId, std::string_view version, std::string_view instanceId) {
    const CollectorWorkerRecord record{
        workerIndex,
        std::string(version),
        "applied",
        message::utcNowMilliseconds(),
        std::string(workerInstanceId)
    };
    co_await storeSnapshot(redis, CollectorWorkerRecord::key(workerIndex, instanceId), record.fields());
}

ruvia::task<void> CollectorStateProcessor::renewWorkerSnapshot(const ruvia::redis_executor& redis, std::size_t workerIndex, std::string_view workerInstanceId, std::string_view version, std::string_view instanceId) {
    const CollectorWorkerRecord record{ workerIndex, std::string(version), "applied", message::utcNowMilliseconds(), std::string(workerInstanceId) };
    const auto key = CollectorWorkerRecord::key(workerIndex, instanceId);
    co_await retainSnapshot(redis, key, workerInstanceId, record.fields());
}

ruvia::task<void> CollectorStateProcessor::retainLinkSnapshot(const ruvia::redis_executor& redis, const message::StreamMessage& event, std::size_t workerIndex, std::string_view instanceId) {
    const auto record = CollectorLinkRecord::fromEvent(event, message::utcNowMilliseconds());
    const auto key = CollectorLinkRecord::key(event.get("link_id"), workerIndex, instanceId);
    co_await retainSnapshot(redis, key, event.get("worker_instance_id"), record.fields);
}

ruvia::task<void> CollectorStateProcessor::retainLinkSnapshotsBatch(const ruvia::redis_executor& redis, const std::vector<message::StreamMessage>& events, std::size_t workerIndex, std::string_view instanceId) {
    if (events.empty()) {
        co_return;
    }
    const auto now = message::utcNowMilliseconds();
    const auto ttl = std::to_string(message::collector::kConnectionTtlMilliseconds);

    static const ruvia::redis_script script{ CollectorWorkerRecord::retainScript };
    std::vector<std::string_view> args;
    const auto replies = co_await infra::redis::evalShaPipeline(
        redis,
        script,
        "retain collector link snapshots",
        events.size(),
        [&](auto& batch, std::string_view sha, std::size_t index) {
            const auto& event = events[index];
            const auto key = CollectorLinkRecord::key(event.get("link_id"), workerIndex, instanceId);
            const auto record = CollectorLinkRecord::fromEvent(event, now);
            const std::string_view keys[]{ key };
            args.clear();
            args.reserve(2 + record.fields.size() * 2);
            args.push_back(ttl);
            args.push_back(event.get("worker_instance_id"));
            for (const auto& field : record.fields) {
                args.push_back(field.name);
                args.push_back(field.value);
            }
            batch.eval_sha(sha, keys, args);
        }
    );
    for (const auto& reply : replies) {
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            infra::redis::throwReplyError("retain collector snapshot batch", reply);
        }
    }
}

ruvia::task<std::vector<bool>> CollectorStateProcessor::renewRoutesBatch(
    const ruvia::redis_executor& redis,
    const std::vector<std::tuple<std::string, std::string, std::uint64_t>>& items,
    std::size_t workerIndex,
    std::string_view workerInstanceId,
    std::string_view instanceId
) {
    if (items.empty()) {
        co_return std::vector<bool>{};
    }
    const auto worker = std::to_string(workerIndex);
    const auto ttl = std::to_string(message::collector::kConnectionTtlMilliseconds);

    static const ruvia::redis_script script{ CollectorDeviceRouteRecord::renewScript };
    const auto replies = co_await infra::redis::evalShaPipeline(
        redis,
        script,
        "renew device routes batch",
        items.size(),
        [&](auto& batch, std::string_view sha, std::size_t index) {
            const auto& [connectionId, deviceId, epoch] = items[index];
            const auto key = message::collector::connectionKey(deviceId);
            const auto epochText = std::to_string(epoch);
            const std::string_view keys[]{ key, message::collector::kConnectionDeadlinesKey };
            const std::string_view args[]{ instanceId, worker, workerInstanceId, connectionId, epochText, ttl, message::collector::kLinkOwnerPrefix, deviceId };
            batch.eval_sha(sha, keys, args);
        }
    );
    std::vector<bool> results;
    results.reserve(replies.size());
    for (const auto& reply : replies) {
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            infra::redis::throwReplyError("renew device routes batch", reply);
        }
        results.push_back(reply.integer() == 1);
    }
    co_return results;
}

ruvia::task<void> CollectorStateProcessor::eraseWorker(const ruvia::redis_executor& redis, std::size_t index, std::string_view workerInstanceId, std::string_view instanceId) {
    const auto keys = co_await infra::redis::scanMatchingKeys(
        redis,
        CollectorLinkRecord::key("*", index, instanceId)
    );
    for (const auto& key : keys) {
        co_await eraseSnapshot(redis, key, workerInstanceId);
    }
    co_await eraseSnapshot(redis, CollectorWorkerRecord::key(index, instanceId), workerInstanceId);
}

ruvia::task<void> CollectorStateProcessor::eraseLink(const ruvia::redis_executor& redis, std::string_view id, std::size_t index, std::string_view workerInstanceId, std::string_view instanceId) {
    co_await eraseSnapshot(redis, CollectorLinkRecord::key(id, index, instanceId), workerInstanceId);
}

} // namespace service::collector
