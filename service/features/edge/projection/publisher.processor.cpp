#include "service/features/edge/projection/publisher.processor.h"

#include <span>
#include <string>
#include <vector>

#include "service/features/edge/projection/projection.entity.h"
#include "service/features/edge/stream.protocol.h"
#include "service/infra/redis/commands.h"

namespace service::edge {

namespace {

inline constexpr std::string_view kMaximumLength{ "100000" };

// Appends `fields` (name/value pairs) to the projector Stream of one Worker.
// Returns false when the lease token is not current or the Stream is full.
ruvia::task<bool> publishFenced(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, std::size_t workerIndex, std::string_view instance, std::span<const std::string_view> fields, std::string_view operation) {
    const auto lease = service::edge::projector_stream::leaseKey(workerIndex, instance);
    const auto streamName = service::edge::projector_stream::stream(workerIndex, instance);
    constexpr auto registry = service::edge::projector_stream::kStreamRegistry;
    const auto token = service::edge::projector_stream::ownerToken(workerIndex, instance);
    const auto inputChannel = service::message::consumer::inputChannel(scope, streamName);
    const std::string_view keys[]{ lease, streamName, registry, inputChannel };
    std::vector<std::string_view> arguments;
    arguments.reserve(2 + fields.size());
    arguments.insert(arguments.end(), { token, kMaximumLength });
    arguments.insert(arguments.end(), fields.begin(), fields.end());
    static const ruvia::redis_script script{ projector_stream::kFencedPublishScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() == ruvia::redis_value::kind_type::integer && reply.integer() == 0) {
        co_return false;
    }
    if (!reply.is_string()) {
        service::infra::redis::throwReplyError(operation, reply);
    }
    co_return true;
}

} // namespace

ruvia::task<bool> ProjectionPublisher::publishIngress(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, std::size_t workerIndex, std::string_view wire, std::int64_t receivedAtMs, std::string_view instanceId) {
    const auto receivedAt = std::to_string(receivedAtMs);
    const std::string_view fields[]{ "kind", service::edge::projector_stream::kIngressKind, "wire", wire, "received_at_ms", receivedAt };
    co_return co_await publishFenced(redis, scope, workerIndex, instanceId, fields, "fenced edge ingress");
}

ruvia::task<bool> ProjectionPublisher::publishMetadata(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, std::size_t workerIndex, std::string_view nodeId, std::string_view instance) {
    const std::string_view fields[]{ "kind", service::edge::projector_stream::kMetadataKind, "node_id", nodeId };
    co_return co_await publishFenced(redis, scope, workerIndex, instance, fields, "fenced edge metadata");
}

} // namespace service::edge
