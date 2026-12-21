#pragma once

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/operation_options.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_timer.h>

#include "service/common/live_hub.h"
#include "service/common/message_envelope.h"
#include "service/common/redis_scope.h"
#include "service/utils/log.h"
#include "service/utils/worker_task.h"

namespace service::utils::redis {

[[noreturn]] inline void throwValue(std::string_view operation, const ruvia::redis_value& value) {
    std::string message(operation);
    message += " failed";
    if (value.is_error()) {
        message += ": ";
        message.append(value.error());
        throw ruvia::redis_error(ruvia::backend_error_code::command_failed, message);
    }
    throw std::runtime_error(message);
}

// ---- 消费组 / 读取 ----

inline constexpr std::string_view kEnsureGroupScript = R"lua(
local result = redis.pcall('XGROUP', 'CREATE', KEYS[1], ARGV[1], '0', 'MKSTREAM')
local created = 1
if type(result) == 'table' and result.err then
  if string.sub(result.err, 1, 9) ~= 'BUSYGROUP' then return redis.error_reply(result.err) end
  created = 0
end
if ARGV[2] ~= '' and redis.call('EXPIRE', KEYS[1], ARGV[2]) ~= 1 then
  return redis.error_reply('consumer stream expiry was not applied')
end
return created
)lua";

inline constexpr std::string_view kEnsurePresentGroupScript = R"lua(
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
local result = redis.pcall('XGROUP', 'CREATE', KEYS[1], ARGV[1], '0')
if type(result) == 'table' and result.err then
  if string.sub(result.err, 1, 9) == 'BUSYGROUP' then return 1 end
  return redis.error_reply(result.err)
end
return 1
)lua";

template <typename Redis>
ruvia::task<void> ensureGroup(const Redis& redis, std::string_view stream, std::string_view group, std::optional<std::chrono::seconds> streamTtl = std::nullopt) {
    if (streamTtl && streamTtl->count() <= 0) {
        throw std::invalid_argument("consumer stream expiry must be positive");
    }
    const auto ttl = streamTtl ? std::to_string(streamTtl->count()) : std::string{};
    const std::string_view keys[]{ stream };
    const std::string_view arguments[]{ group, ttl };
    static const ruvia::redis_script script{ kEnsureGroupScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        throwValue("XGROUP CREATE", reply);
    }
}

// A discovered stream may disappear while recovery is being prepared.  Create
// its consumer group only when the stream still exists; this keeps recovery
// from resurrecting a stream that was already drained and removed.
template <typename Redis>
ruvia::task<bool> ensureGroupIfPresent(const Redis& redis, std::string_view stream, std::string_view group) {
    const std::string_view keys[]{ stream };
    const std::string_view arguments[]{ group };
    static const ruvia::redis_script script{ kEnsurePresentGroupScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        throwValue("XGROUP CREATE discovered stream", reply);
    }
    co_return reply.integer() != 0;
}

struct StreamBatch final {
    std::string stream;
    std::vector<service::message::StreamMessage> messages;
};

// Parses an XREAD/XREADGROUP array reply; a null reply is an empty batch list.
inline std::vector<StreamBatch> parseStreamBatches(std::string_view operation, const ruvia::redis_value& reply) {
    std::vector<StreamBatch> batches;
    if (reply.is_null()) {
        return batches;
    }
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        throwValue(operation, reply);
    }
    for (const auto& streamReply : reply.array()) {
        if (streamReply.kind() != ruvia::redis_value::kind_type::array ||
            streamReply.array().size() != 2) {
            continue;
        }
        const auto& streamName = streamReply.array()[0];
        const auto& entries = streamReply.array()[1];
        if (!streamName.is_string() ||
            entries.kind() != ruvia::redis_value::kind_type::array) {
            continue;
        }
        StreamBatch batch;
        batch.stream.assign(streamName.string());
        batch.messages.reserve(entries.array().size());
        for (const auto& entry : entries.array()) {
            if (entry.kind() != ruvia::redis_value::kind_type::array || entry.array().size() != 2) {
                continue;
            }
            const auto& entryId = entry.array()[0];
            const auto& fieldArray = entry.array()[1];
            if (!entryId.is_string() ||
                fieldArray.kind() != ruvia::redis_value::kind_type::array) {
                continue;
            }
            service::message::StreamMessage message;
            message.id.assign(entryId.string());
            const auto fieldValues = fieldArray.array();
            for (std::size_t index = 0; index + 1 < fieldValues.size(); index += 2) {
                const auto& name = fieldValues[index];
                const auto& value = fieldValues[index + 1];
                if (!name.is_string() ||
                    !value.is_string()) {
                    continue;
                }
                message.fields.push_back(
                    { std::string(name.string()), std::string(value.string()) }
                );
            }
            batch.messages.push_back(std::move(message));
        }
        if (!batch.messages.empty()) {
            batches.push_back(std::move(batch));
        }
    }
    return batches;
}

// Redis deadlines and their comparison clock are both in integral milliseconds.
inline ruvia::task<std::int64_t> clockMilliseconds(const ruvia::redis_executor& redis) {
    const auto [seconds, micros] = co_await redis.command<std::pair<std::int64_t, std::int64_t>>("TIME");
    if (seconds < 0 || micros < 0 || micros >= 1000000 || seconds > ((std::numeric_limits<std::int64_t>::max)() - micros / 1000) / 1000) {
        throw std::runtime_error("invalid Redis clock");
    }
    co_return seconds * 1000 + micros / 1000;
}

[[nodiscard]] inline std::int64_t deadlineScore(double score) {
    if (!(score >= -0x1p63 && score < 0x1p63) || std::trunc(score) != score) {
        throw std::runtime_error("invalid Redis deadline score");
    }
    return static_cast<std::int64_t>(score);
}

// Id of the newest entry of a stream, or "0-0" when it is empty or absent.
template <typename Redis>
ruvia::task<std::string> lastEntryId(const Redis& redis, std::string_view stream) {
    const auto reply = co_await redis.command("XREVRANGE", stream, "+", "-", "COUNT", "1");
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        throwValue("XREVRANGE", reply);
    }
    if (reply.array().empty()) {
        co_return "0-0";
    }
    const auto& entry = reply.array().front();
    if (entry.kind() != ruvia::redis_value::kind_type::array || entry.array().empty() ||
        !entry.array().front().is_string()) {
        throwValue("XREVRANGE", reply);
    }
    co_return std::string(entry.array().front().string());
}

inline constexpr std::string_view kConsumeGroupScript = R"lua(
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local idle = tonumber(ARGV[4])
local count = tonumber(ARGV[3])
local batches = {}
local function record(offset, entries)
  local previous = redis.call('ZRANGE', KEYS[offset + 1], 0, 0, 'WITHSCORES')
  local kept = {}
  for _, entry in ipairs(entries) do
    if type(entry[2]) == 'table' then
      redis.call('ZADD', KEYS[offset + 1], now + idle, entry[1])
      kept[#kept + 1] = entry
    else
      redis.call('XACK', KEYS[offset], ARGV[1], entry[1])
      redis.call('ZREM', KEYS[offset + 1], entry[1])
    end
  end
  if #kept > 0 then
    local current = redis.call('ZRANGE', KEYS[offset + 1], 0, 0, 'WITHSCORES')
    if #current == 2 and (#previous == 0 or current[1] ~= previous[1] or tonumber(current[2]) < tonumber(previous[2])) then
      redis.call('PUBLISH', KEYS[offset + 2], current[2])
    end
    batches[#batches + 1] = {KEYS[offset], kept}
  end
end
if ARGV[6] ~= '1' then
for offset = 1, #KEYS, 3 do
  if ARGV[5] == '1' then
    local cursor = '-'
    repeat
      local pending = redis.call('XPENDING', KEYS[offset], ARGV[1], cursor, '+', 128)
      for _, entry in ipairs(pending) do
        redis.call('ZADD', KEYS[offset + 1], now + math.max(0, idle - tonumber(entry[3])), entry[1])
        cursor = '(' .. entry[1]
      end
    until #pending < 128
  end
  local owned = redis.call('XREADGROUP', 'GROUP', ARGV[1], ARGV[2], 'COUNT', count, 'STREAMS', KEYS[offset], '0')
  if owned then record(offset, owned[1][2]) end
end
if #batches == 0 then
  for offset = 1, #KEYS, 3 do
    local due = redis.call('ZRANGEBYSCORE', KEYS[offset + 1], '-inf', now, 'LIMIT', 0, count)
    local recovered = {}
    for _, id in ipairs(due) do
      local claimed = redis.call('XCLAIM', KEYS[offset], ARGV[1], ARGV[2], idle, id)
      if #claimed > 0 then
        for _, entry in ipairs(claimed) do recovered[#recovered + 1] = entry end
      else
        local pending = redis.call('XPENDING', KEYS[offset], ARGV[1], id, id, 1)
        if #pending == 0 then
          redis.call('ZREM', KEYS[offset + 1], id)
        else
          redis.call('ZADD', KEYS[offset + 1], now + math.max(1, idle - tonumber(pending[1][3])), id)
        end
      end
    end
    record(offset, recovered)
  end
end
end
if #batches == 0 then
  for offset = 1, #KEYS, 3 do
    local incoming = redis.call('XREADGROUP', 'GROUP', ARGV[1], ARGV[2], 'COUNT', count, 'STREAMS', KEYS[offset], '>')
    if incoming then record(offset, incoming[1][2]) end
  end
end
local nearest = false
for offset = 1, #KEYS, 3 do
  local ttl = redis.call('PTTL', KEYS[offset])
  if ttl > 0 then
    redis.call('PEXPIRE', KEYS[offset + 1], ttl)
  elseif ttl == -1 then
    redis.call('PERSIST', KEYS[offset + 1])
  end
  local first = redis.call('ZRANGE', KEYS[offset + 1], 0, 0, 'WITHSCORES')
  if #first == 2 and (not nearest or tonumber(first[2]) < nearest) then nearest = tonumber(first[2]) end
end
return {batches, nearest, now}
)lua";

template <typename Redis>
ruvia::task<void> pumpPubSubControlWrites(
    std::shared_ptr<service::common::LiveHub> hub,
    ruvia::redis_subscription& subscription,
    WorkerWake& controlWake,
    std::exception_ptr& writerFailure,
    ruvia::stop_token token
) {
    std::vector<std::string> toSub;
    std::vector<std::string> toUnsub;
    try {
        while (!token.stop_requested()) {
            hub->takePendingControl(toSub, toUnsub);
            if (!toSub.empty()) {
                std::vector<std::string_view> views;
                views.reserve(toSub.size());
                for (const auto& name : toSub) {
                    views.emplace_back(name);
                }
                co_await subscription.subscribe(views);
            }
            if (!toUnsub.empty()) {
                std::vector<std::string_view> views;
                views.reserve(toUnsub.size());
                for (const auto& name : toUnsub) {
                    views.emplace_back(name);
                }
                co_await subscription.unsubscribe(views);
            }
            if (toSub.empty() && toUnsub.empty()) {
                (void)co_await controlWake.wait({ .stop_token_ = token });
            }
        }
    } catch (...) {
        if (!token.stop_requested()) {
            writerFailure = std::current_exception();
        }
        subscription.abort();
    }
}

// Drives one Worker-local LiveHub over a single Redis Pub/Sub TCP connection
// with dynamic SUBSCRIBE/UNSUBSCRIBE multiplexing and automatic reconnect.
// Shared by Service Workers (with optional session pattern) and Collector
// Workers (no pattern).
template <typename Redis>
ruvia::task<void> runPubSubMux(
    Redis redis,
    ruvia::worker_ref worker,
    std::shared_ptr<service::common::LiveHub> hub,
    std::vector<std::string> staticChannels,
    std::optional<std::string> sessionPattern,
    std::function<void()> onInitialReady,
    ruvia::stop_token stop
) {
    if (!hub) {
        if (onInitialReady) {
            onInitialReady();
            onInitialReady = {};
        }
        co_return;
    }
    const auto notifyInitialReady = [&onInitialReady] {
        if (onInitialReady) {
            auto callback = std::move(onInitialReady);
            onInitialReady = {};
            callback();
        }
    };

    bool connectedOnce = false;
    while (!stop.stop_requested()) {
        bool interrupted = false;
        try {
            auto subscription = redis.with_options({ .stop_token_ = stop }).subscription();
            auto initialChannels = staticChannels;
            auto dynamicChannels = hub->beginConnection();
            initialChannels.insert(initialChannels.end(), std::make_move_iterator(dynamicChannels.begin()), std::make_move_iterator(dynamicChannels.end()));
            if (!initialChannels.empty()) {
                std::vector<std::string_view> channelViews;
                channelViews.reserve(initialChannels.size());
                for (const auto& name : initialChannels) {
                    channelViews.emplace_back(name);
                }
                co_await subscription.subscribe(channelViews);
            }
            if (sessionPattern && !sessionPattern->empty()) {
                const std::string_view patterns[]{ *sessionPattern };
                co_await subscription.psubscribe(patterns);
            }

            ruvia::task_group writers(worker);
            const ruvia::stop_group writerStop({ stop, writers.token() });
            WorkerWake controlWake(worker);
            std::exception_ptr writerFailure;

            struct ControlGuard final {
                service::common::LiveHub* hub;

                ~ControlGuard() {
                    if (hub) {
                        hub->setControlNotify({});
                    }
                }
            } controlGuard{ hub.get() };

            hub->setControlNotify([&controlWake] {
                controlWake.notify();
            });
            writers.spawn(pumpPubSubControlWrites<Redis>(hub, subscription, controlWake, writerFailure, writerStop.token()));

            std::set<std::string, std::less<>> pendingStatic(staticChannels.begin(), staticChannels.end());
            bool patternConfirmed = !sessionPattern || sessionPattern->empty();
            bool readyMarked = false;
            if (pendingStatic.empty() && patternConfirmed) {
                readyMarked = true;
                const bool recovered = connectedOnce;
                connectedOnce = true;
                hub->onSubscriptionReady(recovered);
                notifyInitialReady();
            }
            std::exception_ptr readFailure;
            try {
                while (const auto event = co_await subscription.read()) {
                    if (const auto* conf = event->confirmation()) {
                        if (conf->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed && conf->name()) {
                            const auto name = *conf->name();
                            if (!readyMarked) {
                                if (const auto it = pendingStatic.find(name); it != pendingStatic.end()) {
                                    pendingStatic.erase(it);
                                }
                            }
                            hub->onChannelConfirmed(name);
                            if (!readyMarked && pendingStatic.empty() && patternConfirmed) {
                                readyMarked = true;
                                const bool recovered = connectedOnce;
                                connectedOnce = true;
                                hub->onSubscriptionReady(recovered);
                                notifyInitialReady();
                            }
                        } else if (conf->kind() == ruvia::redis_pubsub_confirmation_kind::pattern_subscribed && conf->name() && sessionPattern && *conf->name() == *sessionPattern) {
                            patternConfirmed = true;
                            if (!readyMarked && pendingStatic.empty()) {
                                readyMarked = true;
                                const bool recovered = connectedOnce;
                                connectedOnce = true;
                                hub->onSubscriptionReady(recovered);
                                notifyInitialReady();
                            }
                        } else if (conf->kind() == ruvia::redis_pubsub_confirmation_kind::unsubscribed && conf->name()) {
                            hub->onChannelUnsubscribed(*conf->name());
                        }
                    } else if (const auto* msg = event->message()) {
                        hub->dispatch(msg->channel(), msg->payload());
                    }
                }
            } catch (...) {
                readFailure = std::current_exception();
            }

            hub->setControlNotify({});
            writers.request_stop();
            subscription.abort();
            co_await writers.join();
            if (readFailure) {
                std::rethrow_exception(readFailure);
            }
            if (writerFailure) {
                std::rethrow_exception(writerFailure);
            }
            if (!stop.stop_requested()) {
                throw std::runtime_error("Pub/Sub multiplexer subscription ended");
            }
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_WARN << "Redis Pub/Sub multiplexer interrupted: " << error.what();
            hub->onSubscriptionLost();
            notifyInitialReady();
            interrupted = true;
        }
        if (interrupted) {
            (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(200), stop);
        }
    }
    hub->onSubscriptionLost();
}

template <typename Redis>
ruvia::task<void> forwardConsumerNotifications(
    Redis redis,
    const ruvia::worker_ref& worker,
    std::vector<std::string> channels,
    std::size_t extraStart,
    bool* externalWake,
    WorkerWake& wake,
    WorkerCompletionSender<std::exception_ptr> ready,
    ruvia::stop_token stop
) {
    bool initialized = false;
    auto backoff = std::chrono::milliseconds(250);
    while (!stop.stop_requested()) {
        bool failed = false;
        try {
            auto subscription = redis.with_options({ .stop_token_ = stop }).subscription();
            std::vector<std::string_view> views(channels.begin(), channels.end());
            co_await subscription.subscribe(views);
            std::size_t confirmed = 0;
            while (confirmed < channels.size()) {
                const auto event = co_await subscription.read();
                if (!event) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    throw std::runtime_error("consumer subscription closed before confirmation");
                }
                if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed) {
                    ++confirmed;
                }
            }
            if (stop.stop_requested()) {
                break;
            }
            if (!initialized) {
                initialized = true;
                (void)ready.complete(nullptr);
            }
            if (externalWake) {
                *externalWake = true;
            }
            wake.notify(); // Reconnect always drains durable state once.
            backoff = std::chrono::milliseconds(250);
            while (!stop.stop_requested()) {
                const auto event = co_await subscription.read();
                if (!event) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    throw std::runtime_error("consumer subscription disconnected");
                }
                if (const auto* message = event->message()) {
                    if (externalWake && extraStart < channels.size()) {
                        const auto channel = message->channel();
                        for (std::size_t index = extraStart; index < channels.size(); ++index) {
                            if (channels[index] == channel) {
                                *externalWake = true;
                                break;
                            }
                        }
                    }
                    wake.notify(); // Coalesces notifications, not data.
                }
            }
        } catch (...) {
            if (!initialized) {
                (void)ready.complete(std::current_exception());
                wake.close();
                co_return;
            }
            if (!stop.stop_requested()) {
                try {
                    throw;
                } catch (const std::exception& error) {
                    LOG_WARN << "consumer subscription failed: " << error.what();
                } catch (...) {
                    LOG_WARN << "consumer subscription failed: unknown exception";
                }
                failed = true;
            }
        }
        if (failed) {
            (void)co_await ruvia::sleep_for(worker, backoff, stop);
            backoff = std::min(backoff * 2, std::chrono::milliseconds(5000));
        }
    }
    if (!initialized) {
        (void)ready.complete(std::make_exception_ptr(std::runtime_error("consumer subscription startup cancelled")));
    }
    wake.close();
}

// One runtime invocation owns this structured notification scope. When a
// Worker-local LiveHub is supplied (all Service Workers), channels are
// multiplexed onto the Worker's single Pub/Sub connection with zero extra TCP
// connections or background tasks. Standalone loops (Collector / tests) keep a
// direct subscription.
template <typename Redis, typename Operation>
ruvia::task<void> withConsumerNotifications(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    const ruvia::worker_ref& worker,
    const std::shared_ptr<service::common::LiveHub>& hub,
    std::span<const std::string> streams,
    std::string_view group,
    ruvia::stop_token stop,
    Operation operation,
    std::span<const std::string> extraChannels = {},
    bool* externalWake = nullptr
) {
    std::vector<std::string> channels;
    channels.reserve(streams.size() * 2 + extraChannels.size());
    for (const auto& stream : streams) {
        channels.push_back(service::message::consumer::inputChannel(scope, stream));
        channels.push_back(service::message::consumer::deadlineChannel(scope, stream, group));
    }
    const auto extraStart = channels.size();
    for (const auto& channel : extraChannels) {
        channels.push_back(channel);
    }
    if (hub) {
        WorkerWake wake(worker);
        WorkerWake confirmWake(worker);
        std::vector<std::string> extras(extraChannels.begin(), extraChannels.end());
        service::common::LiveHub::ChannelWatcher watcher(
            hub,
            std::move(channels),
            [&wake, externalWake, extras = std::move(extras)](std::string_view channel, std::string_view) {
                if (externalWake) {
                    for (const auto& extra : extras) {
                        if (extra == channel) {
                            *externalWake = true;
                            break;
                        }
                    }
                }
                wake.notify();
            },
            [&wake, &confirmWake, externalWake](bool ready) {
                confirmWake.notify();
                if (ready) {
                    if (externalWake) {
                        *externalWake = true;
                    }
                    wake.notify();
                }
            }
        );
        while (!watcher.confirmed()) {
            if (stop.stop_requested()) {
                throw std::runtime_error("consumer subscription startup interrupted");
            }
            const auto status = co_await confirmWake.wait({ .stop_token_ = stop });
            if (status != ruvia::wait_status::value) {
                throw std::runtime_error("consumer subscription startup interrupted");
            }
        }
        if (externalWake) {
            *externalWake = true;
        }
        wake.notify();
        co_await operation(wake);
        co_return;
    }

    WorkerWake wake(worker);
    auto [ready, initialized] = makeWorkerCompletion<std::exception_ptr>(worker);
    ruvia::task_group tasks(worker);
    const ruvia::stop_group combined({ stop, tasks.token() });
    tasks.spawn(forwardConsumerNotifications(redis, worker, std::move(channels), extraStart, externalWake, wake, std::move(ready), combined.token()));
    std::exception_ptr failure;
    try {
        auto result = co_await initialized.wait({ .stop_token_ = combined.token() });
        if (!result.has_value()) {
            throw std::runtime_error("consumer subscription startup interrupted");
        }
        if (auto error = std::move(result).take_value()) {
            std::rethrow_exception(error);
        }
        co_await operation(wake);
    } catch (...) {
        failure = std::current_exception();
    }
    tasks.request_stop();
    co_await tasks.join();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

template <typename Redis, typename Operation>
ruvia::task<void> withConsumerNotifications(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    const ruvia::worker_ref& worker,
    std::span<const std::string> streams,
    std::string_view group,
    ruvia::stop_token stop,
    Operation operation
) {
    static const std::shared_ptr<service::common::LiveHub> kNoHub;
    return withConsumerNotifications(redis, scope, worker, kNoHub, streams, group, std::move(stop), std::move(operation));
}

template <typename Redis>
ruvia::task<std::vector<StreamBatch>> consumeGroup(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    std::span<const std::string> streams,
    std::string_view group,
    std::string_view consumer,
    bool& recovering,
    WorkerWake& notifications,
    ruvia::stop_token stop,
    std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt,
    std::size_t count = 256,
    std::chrono::milliseconds minIdle = std::chrono::minutes(1),
    bool newOnly = false,
    std::optional<std::chrono::seconds> streamTtl = std::nullopt,
    const bool* externalWake = nullptr
) {
    const auto businessDeadline = deadline ? ruvia::operation_deadline(*deadline) : ruvia::operation_deadline{};
    std::vector<std::string> storage;
    storage.reserve(streams.size() * 2);
    for (const auto& stream : streams) {
        storage.push_back(service::message::consumer::deadlineKey(stream, group));
        storage.push_back(service::message::consumer::deadlineChannel(scope, stream, group));
    }
    std::vector<std::string_view> keys;
    keys.reserve(streams.size() * 3);
    for (std::size_t index = 0; index < streams.size(); ++index) {
        keys.push_back(streams[index]);
        keys.push_back(storage[index * 2]);
        keys.push_back(storage[index * 2 + 1]);
    }
    const auto countText = std::to_string(count);
    const auto idleText = std::to_string(std::max<std::int64_t>(0, minIdle.count()));
    std::string firstFailure;
    bool retried = false;
    while (!stop.stop_requested()) {
        bool restoreGroups = false;
        try {
            const std::string_view arguments[]{ group, consumer, countText, idleText, recovering ? "1" : "0", newOnly ? "1" : "0" };
            static const ruvia::redis_script script{ kConsumeGroupScript };
            const auto reply = co_await redis.eval_script(script, keys, arguments);
            if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 3) {
                throwValue("consumer claim/read", reply);
            }
            auto batches = parseStreamBatches("consumer claim/read entries", reply.array()[0]);
            recovering = false;
            if (!batches.empty()) {
                co_return batches;
            }
            std::optional<std::chrono::milliseconds> wait;
            if (!newOnly && !reply.array()[1].is_null()) {
                if (reply.array()[1].kind() != ruvia::redis_value::kind_type::integer ||
                    reply.array()[2].kind() != ruvia::redis_value::kind_type::integer) {
                    throwValue("consumer pending deadline", reply);
                }
                wait = std::chrono::milliseconds(std::max<std::int64_t>(0, reply.array()[1].integer() - reply.array()[2].integer()));
            }
            if (businessDeadline.expired() || (externalWake && *externalWake)) {
                co_return batches;
            }
            if (wait && *wait <= std::chrono::milliseconds(0)) {
                continue;
            }
            const auto wakeStatus = co_await notifications.wait({ .timeout_ = businessDeadline.constrained_by(wait).timeout(), .stop_token_ = stop });
            if (wakeStatus != ruvia::wait_status::value && !stop.stop_requested() &&
                wakeStatus != ruvia::wait_status::timed_out) {
                throw std::runtime_error("consumer notification reader closed");
            }
            if (externalWake && *externalWake) {
                co_return batches;
            }
        } catch (const ruvia::redis_error& error) {
            recovering = true;
            if (retried || error.code() != ruvia::backend_error_code::command_failed || stop.stop_requested()) {
                if (!firstFailure.empty()) {
                    LOG_WARN << "Redis consumer retry failed after: " << firstFailure << "; retry: " << error.what();
                }
                throw;
            }
            firstFailure = error.what();
            LOG_WARN << "Redis consumer command failed before group recovery: " << firstFailure;
            retried = true;
            restoreGroups = true;
        }
        if (restoreGroups) {
            try {
                for (const auto& stream : streams) {
                    co_await ensureGroup(redis, stream, group, streamTtl);
                }
            } catch (const std::exception& error) {
                LOG_WARN << "Redis consumer group recovery failed after: " << firstFailure << "; recovery: " << error.what();
                throw;
            }
        }
    }
    co_return std::vector<StreamBatch>{};
}

inline constexpr std::string_view kAcknowledgeScript = R"lua(
local before = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
local acknowledged = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
if redis.call('ZREM', KEYS[2], ARGV[2]) > 0 and #before == 2 then
  local after = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
  if #after == 0 or before[1] ~= after[1] or before[2] ~= after[2] then
    redis.call('PUBLISH', KEYS[3], after[2] or '')
  end
end
return acknowledged
)lua";

template <typename Redis>
ruvia::task<void> acknowledge(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view stream, std::string_view group, std::string_view id) {
    const auto pending = service::message::consumer::deadlineKey(stream, group);
    const auto channel = service::message::consumer::deadlineChannel(scope, stream, group);
    const std::string_view keys[]{ stream, pending, channel };
    const std::string_view arguments[]{ group, id };
    static const ruvia::redis_script script{ kAcknowledgeScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        throwValue("XACK", reply);
    }
}

template <typename Replies>
void requirePipelineSuccess(std::string_view operation, const Replies& replies) {
    for (const auto& reply : replies) {
        if (reply.is_error()) {
            throwValue(operation, reply);
        }
    }
}

using ruvia::redis_value;

inline constexpr std::string_view kAddStreamScript = R"lua(
local fields = {'MAXLEN', '~', ARGV[1], '*'}
for index = 2, #ARGV do fields[#fields + 1] = ARGV[index] end
local id = redis.call('XADD', KEYS[1], unpack(fields))
redis.call('PUBLISH', KEYS[2], id)
return id
)lua";

template <typename Redis>
ruvia::task<std::string> add(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view stream, const std::vector<service::message::StreamField>& fields, std::size_t maxLength = 100000) {
    if (fields.empty()) {
        throw std::invalid_argument("Redis Stream message must contain fields");
    }
    const auto length = std::to_string(maxLength);
    const auto channel = service::message::consumer::inputChannel(scope, stream);
    const std::string_view keys[]{ stream, channel };
    std::vector<std::string_view> arguments{ length };
    arguments.reserve(1 + fields.size() * 2);
    for (const auto& field : fields) {
        arguments.push_back(field.name);
        arguments.push_back(field.value);
    }
    static const ruvia::redis_script script{ kAddStreamScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (!reply.is_string()) {
        throwValue("XADD", reply);
    }
    co_return std::string(reply.string());
}

inline constexpr std::string_view kAcknowledgeDeleteScript = R"lua(
local before = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
local acknowledged = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('XDEL', KEYS[1], ARGV[2])
if redis.call('ZREM', KEYS[2], ARGV[2]) > 0 and #before == 2 then
  local after = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
  if #after == 0 or before[1] ~= after[1] or before[2] ~= after[2] then
    redis.call('PUBLISH', KEYS[3], after[2] or '')
  end
end
return acknowledged
)lua";

template <typename Redis>
ruvia::task<void> acknowledgeAndDelete(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view stream, std::string_view group, std::string_view id) {
    const auto pending = service::message::consumer::deadlineKey(stream, group);
    const auto channel = service::message::consumer::deadlineChannel(scope, stream, group);
    const std::string_view keys[]{ stream, pending, channel };
    const std::string_view arguments[]{ group, id };
    static const ruvia::redis_script script{ kAcknowledgeDeleteScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != redis_value::kind_type::integer) {
        throwValue("XACK/XDEL", reply);
    }
}

inline constexpr std::string_view kAcknowledgeDeleteManyScript = R"lua(
local before = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
local ids = {}
for index = 2, #ARGV do ids[#ids + 1] = ARGV[index] end
local acknowledged = redis.call('XACK', KEYS[1], ARGV[1], unpack(ids))
redis.call('XDEL', KEYS[1], unpack(ids))
if redis.call('ZREM', KEYS[2], unpack(ids)) > 0 and #before == 2 then
  local after = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
  if #after == 0 or before[1] ~= after[1] or before[2] ~= after[2] then
    redis.call('PUBLISH', KEYS[3], after[2] or '')
  end
end
return acknowledged
)lua";

template <typename Redis>
ruvia::task<void> acknowledgeAndDeleteMany(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view stream,
    std::string_view group,
    const std::vector<service::message::StreamMessage>& messages
) {
    if (messages.empty()) {
        co_return;
    }
    const auto pending = service::message::consumer::deadlineKey(stream, group);
    const auto channel = service::message::consumer::deadlineChannel(scope, stream, group);
    const std::string_view keys[]{ stream, pending, channel };
    std::vector<std::string_view> arguments;
    arguments.reserve(messages.size() + 1);
    arguments.push_back(group);
    for (const auto& message : messages) {
        arguments.push_back(message.id);
    }
    static const ruvia::redis_script script{ kAcknowledgeDeleteManyScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != redis_value::kind_type::integer) {
        throwValue("batch XACK/XDEL", reply);
    }
}

// ---- Hash 状态 ----

template <typename Redis>
ruvia::task<void> setHash(const Redis& redis, std::string_view key, const std::vector<service::message::StreamField>& fields) {
    if (fields.empty()) {
        co_return;
    }
    std::vector<std::pair<std::string_view, std::string_view>> entries;
    entries.reserve(fields.size());
    for (const auto& field : fields) {
        entries.emplace_back(field.name, field.value);
    }
    (void)co_await redis.hset(key, entries);
}

template <typename Redis>
ruvia::task<std::vector<service::message::StreamField>> hashEntries(const Redis& redis, std::string_view key) {
    auto entries = co_await redis.hget_all(key);
    std::vector<service::message::StreamField> result;
    result.reserve(entries.size());
    for (auto& entry : entries) {
        result.push_back({ std::move(entry).take_key(), std::move(entry).take_value() });
    }
    co_return result;
}

// ---- SCAN ----

template <typename Redis>
ruvia::task<std::vector<std::string>> keysMatching(const Redis& redis, std::string_view pattern) {
    std::vector<std::string> result;
    ruvia::redis_scan_options options{ .match_ = pattern, .count_ = 100 };
    do {
        const auto page = co_await redis.scan(options);
        const auto entries = page.entries();
        result.insert(result.end(), entries.begin(), entries.end());
        options.cursor_ = page.next_cursor();
    } while (options.cursor_);
    co_return result;
}

// ---- Reusable EVALSHA Pipeline, ZSET Deadline Scheduler & Lease Set ----

// queue synchronously encodes one stable call per index. Only a NOSCRIPT slot
// is known not to have executed; a transport failure must never replay a batch.
template <typename Queue>
ruvia::task<std::vector<redis_value>> evalShaPipeline(
    const ruvia::redis_executor& redis,
    const ruvia::redis_script& script,
    std::string_view operation,
    std::size_t count,
    Queue queue
) {
    if (count == 0) {
        co_return std::vector<redis_value>{};
    }
    auto batch = redis.pipeline();
    for (std::size_t index = 0; index < count; ++index) {
        queue(batch, script.sha1(), index);
    }
    auto replies = co_await std::move(batch).exec();
    std::vector<std::size_t> missing;
    for (std::size_t index = 0; index < replies.size(); ++index) {
        const auto& reply = replies[index];
        if (reply.is_error()) {
            if (reply.error() != "NOSCRIPT" && !reply.error().starts_with("NOSCRIPT ")) {
                throwValue(operation, reply);
            }
            missing.push_back(index);
        }
    }
    if (!missing.empty()) {
        (void)co_await redis.script_load(script.body());
        auto retry = redis.pipeline();
        for (const auto index : missing) {
            queue(retry, script.sha1(), index);
        }
        auto recovered = co_await std::move(retry).exec();
        requirePipelineSuccess(operation, recovered);
        for (std::size_t slot = 0; slot < missing.size(); ++slot) {
            replies[missing[slot]] = std::move(recovered[slot]);
        }
    }
    co_return replies;
}

class RedisLeaseSet final {
  public:
    static inline constexpr std::string_view kRenewIfOwnedScript = R"lua(
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
)lua";

    static inline constexpr std::string_view kReleaseIfOwnedScript = R"lua(
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
)lua";

    template <typename Redis>
    static ruvia::task<bool> acquire(
        const Redis& redis,
        std::string_view key,
        std::string_view ownerToken,
        std::chrono::milliseconds ttl
    ) {
        const auto status = co_await redis.set(
            key,
            ownerToken,
            {
                .condition_ = ruvia::redis_set_condition::if_absent,
                .expiration_ = ruvia::redis_set_expiration::expires_after(ttl),
            }
        );
        co_return status.applied();
    }

    template <typename Redis>
    static ruvia::task<bool> renewIfOwned(
        const Redis& redis,
        std::string_view key,
        std::string_view ownerToken,
        std::chrono::milliseconds ttl
    ) {
        const auto ttlText = std::to_string(std::max<std::int64_t>(1, ttl.count()));
        const std::string_view keys[]{ key };
        const std::string_view args[]{ ownerToken, ttlText };
        static const ruvia::redis_script script{ kRenewIfOwnedScript };
        const auto reply = co_await redis.eval_script(script, keys, args);
        if (reply.kind() != redis_value::kind_type::integer) {
            throwValue("lease renew", reply);
        }
        co_return reply.integer() != 0;
    }

    template <typename Redis>
    static ruvia::task<bool> releaseIfOwned(const Redis& redis, std::string_view key, std::string_view ownerToken) {
        const std::string_view keys[]{ key };
        const std::string_view args[]{ ownerToken };
        static const ruvia::redis_script script{ kReleaseIfOwnedScript };
        const auto reply = co_await redis.eval_script(script, keys, args);
        if (reply.kind() != redis_value::kind_type::integer) {
            throwValue("lease release", reply);
        }
        co_return reply.integer() != 0;
    }
};

} // namespace service::utils::redis
