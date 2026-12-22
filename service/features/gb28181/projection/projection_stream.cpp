#include "service/features/gb28181/projection/projection_stream.h"

#include <array>
#include <chrono>
#include <exception>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>

#include <ruvia/model_scalars.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/worker_timer.h>

#include "service/features/gb28181/gb28181.protocol.h"
#include "service/features/gb28181/gb28181.types.h"
#include "service/features/gb28181/projection/device_projection.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/wake.h"

namespace service::gb28181 {

namespace {

// The first stream ID is the actor's ordering cursor.  A later repair may need
// a new Redis entry after the old one has been acknowledged/deleted, but it
// must carry this original order so a retry cannot move the DB cursor backwards
// or reapply an older event over a newer one.  Every new entry publishes its
// stream input notification.
// KEYS[1]=projection stream, KEYS[2]=sent marker, KEYS[3]=projection input channel.
// ARGV[1]=local order ID, ARGV[2]=local entry ID, ARGV[3..]=projection fields.
constexpr std::string_view kPublishProjectionScript = R"lua(
local function valid_id(id)
  return id ~= nil and string.match(id, '^%d+%-%d+$') ~= nil
end

local marker = redis.call('GET', KEYS[2])
local order = ARGV[1]
local current = ARGV[2]
if order ~= '' and not valid_id(order) then
  return redis.error_reply('invalid local GB28181 projection order')
end
if current ~= '' and not valid_id(current) then
  return redis.error_reply('invalid local GB28181 projection entry')
end

if marker then
  local separator = string.find(marker, '|', 1, true)
  if not separator or string.find(marker, '|', separator + 1, true) then
    return redis.error_reply('invalid GB28181 projection sent marker')
  end
  local marker_order = string.sub(marker, 1, separator - 1)
  local marker_current = string.sub(marker, separator + 1)
  if not valid_id(marker_order) or not valid_id(marker_current) then
    return redis.error_reply('invalid GB28181 projection sent marker IDs')
  end
  if order ~= '' and order ~= marker_order then
    return redis.error_reply('GB28181 projection order changed')
  end
  order = marker_order
  -- If the previous XADD succeeded but its reply was lost, the marker's
  -- current ID is authoritative and avoids a duplicate repair entry.
  current = marker_current
end

if current ~= '' then
  local existing = redis.call('XRANGE', KEYS[1], current, current)
  if #existing > 0 then
    -- A marker may have expired while this coroutine was waiting.  Restore
    -- it once, without refreshing an existing marker on every attempt.
    if not marker then
      redis.call('SET', KEYS[2], order .. '|' .. current, 'EX', 86400)
    end
    return { order, current }
  end
end

local values = {}
for index = 3, #ARGV do
  values[#values + 1] = ARGV[index]
end
if order ~= '' then
  values[#values + 1] = 'projection_order'
  values[#values + 1] = order
end
local id = redis.call('XADD', KEYS[1], '*', unpack(values))
if order == '' then
  order = id
end
redis.call('SET', KEYS[2], order .. '|' .. id, 'EX', 86400)
redis.call('PUBLISH', KEYS[3], id)
return { order, id }
)lua";

// Durable receipt write, PEL removal and the direct Pub/Sub notification to the
// publishing Collector Worker are one Redis transaction. The receipt key remains
// authoritative when the Collector misses the notification.
// KEYS[1]=receipt key, KEYS[2]=projection stream, KEYS[3]=Collector receipt topic,
// KEYS[4]=projection pending deadlines, KEYS[5]=projection deadline change channel.
// ARGV[1]=applied (0/1), ARGV[2]=receipt TTL seconds, ARGV[3]=group,
// ARGV[4]=entry ID, ARGV[5]=projection ID.
constexpr std::string_view kMarkProjectionDoneScript = R"lua(
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
local acknowledged = redis.call('XACK', KEYS[2], ARGV[3], ARGV[4])
redis.call('XDEL', KEYS[2], ARGV[4])
if redis.call('ZREM', KEYS[4], ARGV[4]) > 0 then
  redis.call('PUBLISH', KEYS[5], ARGV[4])
end
if KEYS[3] ~= '' then
  redis.call('PUBLISH', KEYS[3], ARGV[5])
end
return acknowledged
)lua";

// The publishing Collector Worker is encoded in the owner token; its receipt
// topic belongs to that worker's process incarnation.
std::string receiptTopicFor(const service::message::RedisChannelScope& scope, std::string_view ownerToken) {
    const auto owner = control_protocol::stream::ownerIndex(ownerToken);
    const auto instance = control_protocol::stream::ownerInstance(ownerToken);
    if (!owner || !instance) {
        throw std::runtime_error("GB28181 projection owner token has no Collector Worker");
    }
    return control_protocol::stream::projectionReceipts(scope, *owner, *instance);
}

ProjectionPublishResult parsePublishResult(const ruvia::redis_value& reply) {
    if (reply.kind() != ruvia::redis_value::kind_type::array ||
        reply.array().size() != 2 ||
        !reply.array()[0].is_string() ||
        !reply.array()[1].is_string()) {
        service::infra::redis::throwReplyError("GB28181 projection publish result", reply);
    }
    ProjectionPublishResult result{
        std::string(reply.array()[0].string()),
        std::string(reply.array()[1].string())
    };
    if (!control_protocol::validProjectionStreamId(result.order) ||
        !control_protocol::validProjectionStreamId(result.current)) {
        throw std::runtime_error("GB28181 projection publish returned invalid stream ID");
    }
    return result;
}

// A repair may change the transport ID but never the database ordering cursor.
struct Publication final {
    const ruvia::redis_executor& redis;
    const service::message::RedisChannelScope& scope;
    const std::string& projectionId;
    std::span<const service::message::StreamField> fields;
    ProjectionPublishResult cursor{};

    [[nodiscard]] ruvia::task<void> publish() {
        const auto sentKey = control_protocol::stream::projectionSent(projectionId);
        const auto inputChannel = service::message::consumer::inputChannel(scope, control_protocol::stream::kProjection);
        const std::string_view keys[]{ control_protocol::stream::kProjection, sentKey, inputChannel };
        std::vector<std::string_view> args;
        args.reserve(2 + fields.size() * 2);
        args.push_back(cursor.order);
        args.push_back(cursor.current);
        for (const auto& field : fields) {
            args.push_back(field.name);
            args.push_back(field.value);
        }
        static const ruvia::redis_script script{ kPublishProjectionScript };
        const auto published = co_await redis.eval_script(script, keys, args);
        auto next = parsePublishResult(published);
        if (!cursor.order.empty() && cursor.order != next.order) {
            throw std::runtime_error("GB28181 projection ordering ID changed during repair");
        }
        cursor = std::move(next);
    }
};

ruvia::task<std::optional<bool>> receipt(
    const ruvia::redis_executor& redis,
    std::string_view projectionId
) {
    const auto done = co_await redis.get(control_protocol::stream::projectionDone(projectionId));
    if (!done) {
        co_return std::nullopt;
    }
    if (*done != "0" && *done != "1") {
        throw std::runtime_error("invalid GB28181 projection receipt");
    }
    co_return std::string_view(*done) == "1";
}

ruvia::task<void> complete(
    const ruvia::redis_executor& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view stream,
    std::string_view group,
    std::string_view messageId,
    std::string_view projectionId,
    std::string_view receiptTopic,
    bool applied
) {
    if (projectionId.empty()) {
        throw std::runtime_error("GB28181 projection has no projection_id");
    }
    const auto doneKey = control_protocol::stream::projectionDone(projectionId);
    const std::string_view appliedValue{ applied ? "1" : "0" };
    const std::string_view ttl{ "600" };
    const auto deadlines = service::message::consumer::deadlineKey(stream, group);
    const auto deadlineChannel = service::message::consumer::deadlineChannel(scope, stream, group);
    const std::string_view keys[]{ doneKey, stream, receiptTopic, deadlines, deadlineChannel };
    const std::string_view arguments[]{ appliedValue, ttl, group, messageId, projectionId };
    static const ruvia::redis_script script{ kMarkProjectionDoneScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("GB28181 projection done", reply);
    }
    co_return;
}

} // namespace

ruvia::task<bool> ProjectionStream::persist(
    const ruvia::redis_executor& connection,
    const common::WorkerIdentity& identity,
    const ruvia::worker_ref& worker,
    const std::shared_ptr<common::LivePort>& hub,
    ruvia::stop_token stop,
    std::vector<service::message::StreamField> fields,
    const std::string& projectionId
) {
    fields.push_back({ "projection_id", projectionId });

    const auto redis = connection.with_options({ .timeout_ = std::chrono::seconds(3), .stop_token_ = stop });
    const auto topic = control_protocol::stream::projectionReceipts(identity.channels, identity.index, identity.instanceId);
    Publication pending{ redis, identity.channels, projectionId, fields };
    if (hub) {
        service::infra::WakeLatch wake(worker);
        service::infra::WakeLatch confirmWake(worker);
        const auto watcher = hub->watch(
            std::vector<std::string>{ topic },
            [&wake](std::string_view, std::string_view) {
                wake.notify();
            },
            [&wake, &confirmWake](bool) {
                confirmWake.notify();
                wake.notify();
            }
        );
        while (!stop.stop_requested()) {
            std::string failure;
            try {
                while (!watcher->confirmed() && !stop.stop_requested()) {
                    const auto status = co_await confirmWake.wait({ .stop_token_ = stop });
                    if (status != ruvia::wait_status::value) {
                        co_return false;
                    }
                }
                if (stop.stop_requested()) {
                    break;
                }
                // Reconnecting performs one durable recovery read and repairs
                // the projection entry if needed before waiting on the mux.
                if (const auto done = co_await receipt(redis, projectionId)) {
                    co_return *done;
                }
                co_await pending.publish();
                while (!stop.stop_requested() && watcher->confirmed()) {
                    if (const auto done = co_await receipt(redis, projectionId)) {
                        co_return *done;
                    }
                    const auto status = co_await wake.wait({ .stop_token_ = stop });
                    if (status != ruvia::wait_status::value) {
                        break;
                    }
                }
                if (!watcher->confirmed() && !stop.stop_requested()) {
                    throw std::runtime_error("GB28181 projection receipt subscription disconnected");
                }
            } catch (const std::exception& error) {
                failure = error.what();
            }
            if (!stop.stop_requested()) {
                LOG_WARN << "[GB28181] projection awaits durable storage: " << failure;
                (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(250), stop);
            }
        }
        co_return false;
    }
    while (!stop.stop_requested()) {
        std::string failure;
        try {
            // The dedicated connection has no read timeout. Confirm subscription
            // before inspecting durable state or publishing a projection.
            auto subscription = connection.with_options({ .stop_token_ = stop }).subscription();
            const std::array<std::string_view, 1> topics{ topic };
            co_await subscription.subscribe(topics);
            while (!stop.stop_requested()) {
                const auto event = co_await subscription.read();
                if (!event) {
                    throw std::runtime_error("GB28181 projection receipt subscription closed");
                }
                if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed) {
                    break;
                }
            }
            if (stop.stop_requested()) {
                break;
            }
            // Reconnecting performs one durable recovery read. It cannot lose a
            // completion between this read and the following subscribed wait.
            if (const auto done = co_await receipt(redis, projectionId)) {
                co_return *done;
            }
            co_await pending.publish();
            while (!stop.stop_requested()) {
                const auto event = co_await subscription.read();
                if (!event) {
                    throw std::runtime_error("GB28181 projection receipt subscription disconnected");
                }
                if (!event->message()) {
                    continue;
                }
                if (const auto done = co_await receipt(redis, projectionId)) {
                    co_return *done;
                }
            }
        } catch (const std::exception& error) {
            failure = error.what();
        }
        if (!stop.stop_requested()) {
            LOG_WARN << "[GB28181] projection awaits durable storage: " << failure;
            (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(250), stop);
        }
    }
    co_return false;
}

ruvia::task<void> ProjectionStream::consume(
    ruvia::web_worker_context& context,
    const ruvia::redis_executor& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view stream,
    const service::message::StreamMessage& message
) {
    const auto group = control_protocol::stream::kProjectionGroup;
    const auto projectionId = message.get("projection_id");
    const auto ownerToken = message.get("owner_token");
    if (!ruvia::uuid::try_parse(projectionId) || !control_protocol::stream::completeOwnerToken(ownerToken)) {
        LOG_WARN << "[GB28181] invalid projection identity: " << message.id;
        co_await service::infra::redis::acknowledgeAndDelete(redis, scope, stream, group, message.id);
        co_return;
    }
    const auto receiptTopic = receiptTopicFor(scope, ownerToken);
    const auto projectionOrder = message.get("projection_order");
    std::string_view cursorId(message.id);
    if (!projectionOrder.empty()) {
        if (!control_protocol::validProjectionStreamId(projectionOrder)) {
            LOG_WARN << "[GB28181] invalid projection order: " << message.id;
            co_await complete(redis, scope, stream, group, message.id, projectionId, receiptTopic, false);
            co_return;
        }
        cursorId = projectionOrder;
    } else if (!control_protocol::validProjectionStreamId(cursorId)) {
        LOG_WARN << "[GB28181] invalid projection stream ID: " << message.id;
        co_await service::infra::redis::acknowledgeAndDelete(redis, scope, stream, group, message.id);
        co_return;
    }
    const auto eventType = message.get("event_type");
    std::optional<device::Device> device;
    std::optional<media::StreamStatus> streamStatus;
    std::optional<device::DeviceChangeSet> deviceChanges;
    std::string parseError;
    try {
        if (eventType == "gb28181.device") {
            deviceChanges = projection_protocol::projectionDeviceChanges(message.get("change"));
            if (!deviceChanges) {
                throw std::runtime_error("GB28181 device projection has no valid change");
            }
            device = projection_protocol::deviceFromProjection(message);
        } else if (eventType == "gb28181.stream") {
            streamStatus = projection_protocol::streamFromProjection(message);
        } else {
            throw std::runtime_error("unsupported GB28181 projection event type");
        }
    } catch (const std::exception& error) {
        parseError = error.what();
    }
    if (!parseError.empty()) {
        LOG_WARN << "[GB28181][ProjectionStream] dropping malformed projection: " << parseError;
        co_await complete(redis, scope, stream, group, message.id, projectionId, receiptTopic, false);
        co_return;
    }
    bool applied = false;
    if (device) {
        applied = co_await DeviceProjector::applyDevice(context, *device, *deviceChanges, ownerToken, cursorId);
    } else if (streamStatus) {
        applied = co_await DeviceProjector::applyStream(context, *streamStatus, ownerToken, cursorId);
    }
    co_await complete(redis, scope, stream, group, message.id, projectionId, receiptTopic, applied);
}

} // namespace service::gb28181
