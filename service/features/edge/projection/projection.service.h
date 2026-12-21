#pragma once
#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <google/protobuf/util/json_util.h>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/database.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/message_rpc.h"
#include "service/common/message_vpn.h"
#include "service/common/redis_scope.h"
#include "service/common/uuid.h"
#include "service/common/wireguard.h"
#include "service/common/worker.h"
#include "service/features/command/command.entity.h"
#include "service/features/edge/acquisition/acquisition.protocol.h"
#include "service/features/edge/edge.entity.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/edge.service.h"
#include "service/features/edge/gateway/gateway.entity.h"
#include "service/features/edge/gateway/gateway.types.h"
#include "service/features/edge/projection/projection.entity.h"
#include "service/features/edge/projection/projection.types.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.entity.h"
#include "service/features/observability/observability.service.h"
#include "service/features/telemetry/derived/derived.service.h"
#include "service/features/telemetry/latest/latest.service.h"
#include "service/features/telemetry/telemetry.service.h"
#include "service/features/vpn/vpn.entity.h"
#include "service/utils/expression.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/network.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/startup.h"
#include "service/utils/uuid.h"

namespace service::edge::projection {
inline constexpr std::string_view kIngressGroup{ "iot-engine:edge-projector" };
inline constexpr auto kLeaseTtl = std::chrono::milliseconds(15000);

// SET NX: establishes a Worker lease or a recovery lease of an expired owner.
inline constexpr std::string_view kClaimLeaseScript = R"lua(
if not redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2], 'NX') then return 0 end
local now = redis.call('TIME')
redis.call('ZADD', KEYS[2], now[1] * 1000 + math.floor(now[2] / 1000) + tonumber(ARGV[2]), ARGV[3])
return 1
)lua";

// Token-checked renewal; never recreates an expired lease.
inline constexpr std::string_view kRenewLeaseScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
local now = redis.call('TIME')
redis.call('ZADD', KEYS[2], now[1] * 1000 + math.floor(now[2] / 1000) + tonumber(ARGV[2]), ARGV[3])
return 1
)lua";

inline constexpr std::string_view kReleaseLeaseScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])
)lua";

// Deletes a recovered Stream only after it is empty and has no pending entries.
inline constexpr std::string_view kEraseDeadStreamScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if redis.call('EXISTS', KEYS[2]) ~= 0 then
  if redis.call('XLEN', KEYS[2]) ~= 0 then return 0 end
  local groups = redis.call('XINFO', 'GROUPS', KEYS[2])
  for _, group in ipairs(groups) do
    for index = 1, #group, 2 do
      if group[index] == 'pending' and tonumber(group[index + 1]) > 0 then
        return 0
      end
    end
  end
  redis.call('DEL', KEYS[2])
end
redis.call('DEL', KEYS[1])
redis.call('SREM', KEYS[3], KEYS[2])
redis.call('ZREM', KEYS[4], KEYS[2])
return 1
)lua";

// Acknowledges projected entries only while the consuming lease is still owned.
inline constexpr std::string_view kAcknowledgeFencedScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
local group = ARGV[2]
local removed = 0
for index = 3, #ARGV do
  redis.call('XACK', KEYS[2], group, ARGV[index])
  redis.call('XDEL', KEYS[2], ARGV[index])
  removed = removed + redis.call('ZREM', KEYS[3], ARGV[index])
end
if removed > 0 then redis.call('PUBLISH', KEYS[4], 'changed') end
return 1
)lua";

// Bootstraps existing registered Streams once on startup, preserving live leases.
inline constexpr std::string_view kSeedRecoveryDeadlineScript = R"lua(
if redis.call('EXISTS', KEYS[2]) == 0 then
  redis.call('SREM', KEYS[1], KEYS[2])
  redis.call('ZREM', KEYS[4], KEYS[2])
  return 0
end
local now = redis.call('TIME')
local ttl = math.max(0, redis.call('PTTL', KEYS[3]))
return redis.call('ZADD', KEYS[4], 'NX', now[1] * 1000 + math.floor(now[2] / 1000) + ttl, KEYS[2])
)lua";

inline constexpr std::string_view kDueRecoveryStreamsScript = R"lua(
local now = redis.call('TIME')
return redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now[1] * 1000 + math.floor(now[2] / 1000), 'LIMIT', 0, 128)
)lua";

inline constexpr std::string_view kNextRecoveryDeadlineScript = R"lua(
local first = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
if #first == 0 then return 0 end
local now = redis.call('TIME')
return math.max(1, tonumber(first[2]) - now[1] * 1000 - math.floor(now[2] / 1000))
)lua";

// Lease, fencing and dead-Stream recovery of the projector Streams in Redis.
class ProjectorStreams final {
  public:
    static ProjectorStreamOwner current(std::size_t workerIndex, std::string_view instance) {
        return { service::message::edge::projector_stream::stream(workerIndex, instance),
                 service::message::edge::projector_stream::leaseKey(workerIndex, instance),
                 service::message::edge::projector_stream::ownerToken(workerIndex, instance) };
    }

    template <typename Redis>
    static ruvia::task<bool> claimLease(const Redis& redis, std::string_view key, std::string_view token) {
        static const ruvia::redis_script script{ kClaimLeaseScript };
        return leaseScript(redis, script, key, token, "claim edge projector lease");
    }

    template <typename Redis>
    static ruvia::task<bool> renewLease(const Redis& redis, std::string_view key, std::string_view token) {
        static const ruvia::redis_script script{ kRenewLeaseScript };
        return leaseScript(redis, script, key, token, "renew edge projector lease");
    }

    template <typename Redis>
    static ruvia::task<bool> leaseOwned(const Redis& redis, std::string_view key, std::string_view token) {
        const auto owner = co_await redis.get(key);
        co_return owner && *owner == token;
    }

    template <typename Redis>
    static ruvia::task<bool> releaseLease(const Redis& redis, std::string_view key, std::string_view token) {
        static const ruvia::redis_script script{ kReleaseLeaseScript };
        const std::string_view keys[]{ key };
        const std::string_view arguments[]{ token };
        const auto reply = co_await redis.eval_script(script, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("release edge projector lease", reply);
        }
        co_return reply.integer() == 1;
    }

    template <typename Redis>
    static ruvia::task<void> registerStream(const Redis& redis, std::string_view streamName) {
        (void)co_await redis.sadd(service::message::edge::projector_stream::kStreamRegistry, streamName);
    }

    // Drops registry members whose Stream no longer exists.
    template <typename Redis>
    static ruvia::task<void> cleanupRegistry(const Redis& redis) {
        constexpr auto registry = service::message::edge::projector_stream::kStreamRegistry;
        const auto streams = co_await redis.smembers(registry);
        for (const auto& streamName : streams) {
            const auto owner = ownerFromStream(streamName);
            if (!owner) {
                throw std::runtime_error("invalid registered edge projector stream");
            }
            const auto lease = service::message::edge::projector_stream::leaseKey(owner->second, owner->first);
            const std::string_view keys[]{ registry, streamName, lease, service::message::edge::projector_stream::kRecoveryDeadlines };
            static const ruvia::redis_script script{ kSeedRecoveryDeadlineScript };
            const auto removed = co_await redis.eval_script(script, keys);
            if (removed.kind() != ruvia::redis_value::kind_type::integer) {
                service::utils::redis::throwValue("clean edge projector registry", removed);
            }
        }
    }

    // Owner (instance, Worker index) encoded in a projector Stream name.
    static std::optional<std::pair<std::string, std::size_t>> ownerFromStream(std::string_view streamName) {
        if (!streamName.starts_with(service::message::edge::projector_stream::kStreamPrefix)) {
            return std::nullopt;
        }
        const auto suffix = streamName.substr(service::message::edge::projector_stream::kStreamPrefix.size());
        const auto separator = suffix.rfind(':');
        if (separator == std::string_view::npos || separator == 0 || separator + 1 >= suffix.size()) {
            return std::nullopt;
        }
        const auto instance = suffix.substr(0, separator);
        if (instance.find(':') != std::string_view::npos) {
            return std::nullopt;
        }
        const auto index = ruvia::parse_integer<std::size_t>(suffix.substr(separator + 1));
        if (!index) {
            return std::nullopt;
        }
        return std::pair{ std::string(instance), *index };
    }

    static std::string recoveryToken(std::size_t workerIndex, std::string_view instance, const std::pair<std::string, std::size_t>& owner) {
        return std::string(instance) + ":recovery:" + std::to_string(workerIndex) + ":" +
            owner.first + ":" + std::to_string(owner.second);
    }

    // Streams of expired owners whose recovery lease this Worker now holds.
    template <typename Redis>
    static ruvia::task<std::vector<ProjectorStreamOwner>> discoverDeadStreams(const Redis& redis, std::string_view currentStream, std::size_t workerIndex, std::string_view instance) {
        std::map<std::string, ProjectorStreamOwner, std::less<>> dead;
        const std::string_view keys[]{ service::message::edge::projector_stream::kRecoveryDeadlines };
        static const ruvia::redis_script script{ kDueRecoveryStreamsScript };
        const auto due = co_await redis.eval_script(script, keys);
        if (due.kind() != ruvia::redis_value::kind_type::array) {
            service::utils::redis::throwValue("find due edge projector recovery", due);
        }
        for (const auto& entry : due.array()) {
            if (!entry.is_string()) {
                throw std::runtime_error("invalid edge projector recovery deadline");
            }
            const std::string candidate(entry.string());
            if (candidate == currentStream) {
                continue;
            }
            const auto owner = ownerFromStream(candidate);
            if (!owner) {
                continue;
            }
            const auto lease = service::message::edge::projector_stream::leaseKey(owner->second, owner->first);
            const auto token = recoveryToken(workerIndex, instance, *owner);
            const auto current = co_await redis.get(lease);
            if (current) {
                // A non-expired owner or another recovery Worker still owns this
                // Stream; neither case is safe to steal. Seeing our own recovery
                // token is not enough either: the lease may expire before the
                // first read, so it must be renewed (token-checked) first.
                if (*current != token ||
                    !co_await renewLease(redis, lease, token)) {
                    continue;
                }
            } else if (!co_await claimLease(redis, lease, token)) {
                continue;
            }
            dead.emplace(candidate, ProjectorStreamOwner{ candidate, lease, token });
        }
        std::vector<ProjectorStreamOwner> result;
        result.reserve(dead.size());
        for (auto& [streamName, owner] : dead) {
            result.push_back(std::move(owner));
        }
        co_return result;
    }

    template <typename Redis>
    static ruvia::task<bool> eraseDeadStream(const Redis& redis, const ProjectorStreamOwner& deadStream) {
        const std::string_view keys[]{ deadStream.lease, deadStream.stream, service::message::edge::projector_stream::kStreamRegistry, service::message::edge::projector_stream::kRecoveryDeadlines };
        const std::string_view arguments[]{ deadStream.token };
        static const ruvia::redis_script script{ kEraseDeadStreamScript };
        const auto reply = co_await redis.eval_script(script, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("erase dead edge projector stream", reply);
        }
        co_return reply.integer() == 1;
    }

    template <typename Redis>
    static ruvia::task<bool> acknowledgeFenced(const Redis& redis, const service::message::RedisChannelScope& scope, const ProjectorStreamOwner& owner, const std::vector<service::message::StreamMessage>& messages) {
        if (messages.empty()) {
            co_return true;
        }
        const auto deadline = service::message::consumer::deadlineKey(owner.stream, kIngressGroup);
        const auto channel = service::message::consumer::deadlineChannel(scope, owner.stream, kIngressGroup);
        const std::string_view keys[]{ owner.lease, owner.stream, deadline, channel };
        std::vector<std::string_view> arguments;
        arguments.reserve(messages.size() + 2);
        arguments.push_back(owner.token);
        arguments.push_back(kIngressGroup);
        for (const auto& message : messages) {
            arguments.push_back(message.id);
        }
        static const ruvia::redis_script script{ kAcknowledgeFencedScript };
        const auto reply = co_await redis.eval_script(script, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("fenced edge projector acknowledgement", reply);
        }
        co_return reply.integer() == 1;
    }

    template <typename Redis>
    static ruvia::task<std::chrono::milliseconds> nextRecoveryDelay(const Redis& redis) {
        const std::string_view keys[]{ service::message::edge::projector_stream::kRecoveryDeadlines };
        static const ruvia::redis_script script{ kNextRecoveryDeadlineScript };
        const auto reply = co_await redis.eval_script(script, keys);
        if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() <= 0) {
            throw std::runtime_error("edge projector recovery deadline missing");
        }
        co_return std::chrono::milliseconds(reply.integer());
    }

  private:
    template <typename Redis>
    static ruvia::task<bool> leaseScript(const Redis& redis, const ruvia::redis_script& script, std::string_view key, std::string_view token, std::string_view operation) {
        static const auto ttl = std::to_string(kLeaseTtl.count());
        std::string stream(service::message::edge::projector_stream::kStreamPrefix);
        stream.append(key.substr(service::message::edge::projector_stream::kLeasePrefix.size()));
        const std::string_view keys[]{ key, service::message::edge::projector_stream::kRecoveryDeadlines };
        const std::string_view arguments[]{ token, ttl, stream };
        const auto reply = co_await redis.eval_script(script, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue(operation, reply);
        }
        co_return reply.integer() == 1;
    }
};

// Persists EdgeNode protocol messages taken from a Worker's projector Stream.
// Stateless; the Worker-local catalog and caches live in ProjectionState.
class ProjectionService final {
  public:
    static ruvia::task<void> initialize(ruvia::web_worker_context& context, ProjectionState& state) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        co_await service::utils::initializeOnce(
            context,
            service::message::edge::projector_stream::kStartupLock,
            service::message::edge::projector_stream::startupKey(identity.instanceId),
            [](ruvia::web_worker_context& owner) -> ruvia::task<void> {
                co_await ProjectorStreams::cleanupRegistry(ruvia::redis(owner));
                co_await hydrateAuth(owner);
                (void)co_await metadata::hydrate(owner);
            }
        );
        // Every Worker starts with an empty local cache and loads only the node
        // named by its first ingress/metadata entry from the completed snapshot.
        state = {};
    }

    static service::message::ParsedDeviceMessage decodeAcquisitionSample(const service::edge::persistence::AcquisitionSampleEntity& row, const service::message::ParsedDeviceMessage& prototype) {
        const auto parsedDocument = ruvia::parse_json<AcquisitionSampleDocument>(row.get<"payload">());
        if (!parsedDocument.has_value()) {
            throw std::runtime_error("invalid acquisition sample document");
        }
        const auto& document = parsedDocument.value();
        auto input = prototype;
        input.messageId = input.acquisitionId = row.get<"record_id">();
        input.linkId = document.get<"linkId">().view();
        input.modelId = document.get<"modelId">().view();
        input.protocol = document.get<"protocol">().view();
        input.occurredAtMs = document.get<"occurredAtMs">();
        input.observedAtMs = row.get<"observed_at_ms">();
        input.valuesJson = document.get<"valuesJson">().view();
        input.storagePolicy = document.get<"storagePolicy">().view();
        return input;
    }

    static ruvia::task<std::vector<service::message::ParsedDeviceMessage>> loadHistoricalPage(ruvia::db_transaction& transaction, const service::message::ParsedDeviceMessage& prototype, const std::optional<std::pair<std::int64_t, std::string>>& cursor) {
        using Entity = service::edge::persistence::AcquisitionSampleEntity;
        ruvia::db_find_options options;
        options.where_ = Entity::column<"node_id">() == std::string_view(prototype.connectionId) && Entity::column<"digest">() == std::string_view(prototype.configurationDigest) && Entity::column<"device_id">() == std::string_view(prototype.deviceId);
        if (cursor) {
            options.where_ = options.where_ && ((Entity::column<"observed_at_ms">() > cursor->first) || ((Entity::column<"observed_at_ms">() == cursor->first) && (Entity::column<"record_id">() > std::string_view(cursor->second))));
        }
        const std::array<ruvia::db_order_term, 2> order{ { { Entity::column<"observed_at_ms">().to_expr() }, { Entity::column<"record_id">().to_expr() } } };
        options.order_ = order;
        options.limit_ = 256;
        const auto rows = co_await transaction.repository<Entity>().find(options);
        std::vector<service::message::ParsedDeviceMessage> inputs;
        inputs.reserve(rows.size());
        for (const auto& row : rows) {
            inputs.push_back(decodeAcquisitionSample(row, prototype));
        }
        co_return inputs;
    }

    // Journal, calculation checkpoint and derived history commit before ingress ACK.
    // Ordered samples advance a durable checkpoint. Late samples rebuild in bounded
    // pages, independent of arrival order, Redis state and PostgreSQL parameter limits.
    static ruvia::task<void> recomputeHistoricalDerived(ruvia::web_worker_context& context, const ProjectionBatch& batch) {
        using Entity = service::edge::persistence::AcquisitionSampleEntity;
        using Checkpoint = service::edge::persistence::AcquisitionCalculationEntity;
        using Derived = service::telemetry::derived::DerivedService;
        using Key = std::tuple<std::string, std::string, std::string>;
        std::map<Key, std::vector<const service::message::ParsedDeviceMessage*>> groups;
        for (const auto& sample : batch.telemetry) {
            if (!sample.configurationDigest.empty() && batch.rawCalculations.contains(sample.messageId)) {
                groups[{ sample.connectionId, sample.configurationDigest, sample.deviceId }].push_back(&sample);
            }
        }
        for (const auto& [key, samples] : groups) {
            const auto& [nodeId, digest, deviceId] = key;
            const auto& config = batch.rawCalculations.at(samples.front()->messageId);
            const auto sourceViews = config.sourceViews();
            const auto prepared = Derived::prepare(deviceId, config.config, sourceViews, digest);
            if (!prepared) {
                continue;
            }
            const bool changed = co_await ruvia::db(context, "background").in_transaction([&context, &nodeId, &digest, &deviceId, &samples, &prepared](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
                co_await ruvia::pg_transaction(transaction).advisory_lock(deviceId, service::message::lock::kTelemetryDeviceSeed);
                std::vector<service::message::ParsedDeviceMessage> insertedInputs;
                for (const auto* sample : samples) {
                    AcquisitionSampleDocument document;
                    document.set<"linkId">(sample->linkId).set<"modelId">(sample->modelId).set<"protocol">(sample->protocol).set<"occurredAtMs">(sample->occurredAtMs).set<"valuesJson">(sample->valuesJson).set<"storagePolicy">(sample->storagePolicy);
                    const auto payload = ruvia::to_json(document);
                    Entity row;
                    row.set<"node_id">(nodeId).set<"digest">(digest).set<"device_id">(deviceId).set<"record_id">(sample->messageId).set<"observed_at_ms">(sample->observedAtMs).set<"payload">(std::string_view(payload.data(), payload.size()));
                    const auto inserted = co_await transaction.repository<Entity>().upsert(row, { .do_nothing_ = true });
                    if (inserted.affected_rows() != 0) {
                        insertedInputs.push_back(*sample);
                    } else {
                        ruvia::db_find_options existing;
                        existing.where_ = Entity::column<"node_id">() == std::string_view(nodeId) && Entity::column<"digest">() == std::string_view(digest) && Entity::column<"device_id">() == std::string_view(deviceId) && Entity::column<"record_id">() == std::string_view(sample->messageId);
                        const auto previous = co_await transaction.repository<Entity>().find_first(existing);
                        if (!previous) {
                            throw std::runtime_error("acquisition sample was not persisted");
                        }
                        auto parsedPrevious = ruvia::parse_json<AcquisitionSampleDocument>(previous->get<"payload">());
                        if (!parsedPrevious.has_value()) {
                            throw std::runtime_error("invalid persisted acquisition sample document");
                        }
                        auto previousDocument = std::move(parsedPrevious).value();
                        previousDocument.set<"occurredAtMs">(sample->occurredAtMs);
                        if (ruvia::to_json(previousDocument) != payload || previous->get<"observed_at_ms">() != sample->observedAtMs) {
                            throw std::runtime_error("replayed acquisition sample changed its protected payload");
                        }
                    }
                }
                bool historyChanged = false;
                if (!insertedInputs.empty()) {
                    std::ranges::sort(insertedInputs, {}, [](const auto& value) {
                        return std::tie(value.observedAtMs, value.messageId);
                    });
                    ruvia::db_find_options current;
                    current.where_ = Checkpoint::column<"node_id">() == std::string_view(nodeId) && Checkpoint::column<"digest">() == std::string_view(digest) && Checkpoint::column<"device_id">() == std::string_view(deviceId);
                    const auto checkpoint = co_await transaction.repository<Checkpoint>().find_first(current);
                    const bool append = checkpoint && std::tie(insertedInputs.front().observedAtMs, insertedInputs.front().messageId) > std::tuple{ checkpoint->get<"observed_at_ms">(), std::string(checkpoint->get<"record_id">()) };
                    service::telemetry::derived::State state;
                    std::optional<service::message::ParsedDeviceMessage> previous;
                    if (append) {
                        state = service::telemetry::derived::StateRecord::decode(checkpoint->get<"state">());
                        ruvia::db_find_options last;
                        last.where_ = Entity::column<"node_id">() == std::string_view(nodeId) && Entity::column<"digest">() == std::string_view(digest) && Entity::column<"device_id">() == std::string_view(deviceId) && Entity::column<"record_id">() == std::string_view(checkpoint->get<"record_id">());
                        const auto row = co_await transaction.repository<Entity>().find_first(last);
                        if (!row) {
                            throw std::runtime_error("historical calculation checkpoint lost its input");
                        }
                        previous = decodeAcquisitionSample(*row, *samples.front());
                        const auto output = Derived::replayHistory(*prepared, insertedInputs, &state, &*previous);
                        co_await service::telemetry::TelemetryService::persistSnapshotDerived(context, transaction, nodeId, digest, deviceId, output);
                        historyChanged = !output.empty();
                        previous = insertedInputs.back();
                    } else {
                        co_await service::telemetry::TelemetryService::persistSnapshotDerived(context, transaction, nodeId, digest, deviceId, {}, true);
                        std::optional<std::pair<std::int64_t, std::string>> cursor;
                        for (;;) {
                            auto inputs = co_await loadHistoricalPage(transaction, *samples.front(), cursor);
                            if (inputs.empty()) {
                                break;
                            }
                            const auto output = Derived::replayHistory(*prepared, inputs, &state, previous ? &*previous : nullptr);
                            co_await service::telemetry::TelemetryService::persistSnapshotDerived(context, transaction, nodeId, digest, deviceId, output);
                            previous = std::move(inputs.back());
                            cursor.emplace(previous->observedAtMs, previous->messageId);
                        }
                        historyChanged = true;
                    }
                    Checkpoint next;
                    next.set<"node_id">(nodeId).set<"digest">(digest).set<"device_id">(deviceId).set<"record_id">(previous->messageId).set<"observed_at_ms">(previous->observedAtMs).set<"state">(service::telemetry::derived::StateRecord::encode(state));
                    const std::array<ruvia::borrowed_text, 3> conflictColumns{ Checkpoint::column<"node_id">().name(), Checkpoint::column<"digest">().name(), Checkpoint::column<"device_id">().name() };
                    (void)co_await transaction.repository<Checkpoint>().upsert(next, { .conflict_target_ = conflictColumns });
                }
                co_return historyChanged;
            });
            if (changed) {
                co_await service::live::publish(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kDeviceHistory, std::vector<std::string>{ deviceId });
            }
        }
    }

    static ruvia::task<std::vector<DerivedDeadline>> publishTelemetry(ruvia::web_worker_context& context, ProjectionBatch& projected) {
        std::vector<DerivedDeadline> deadlines;
        co_await recomputeHistoricalDerived(context, projected);
        co_await service::configuration::fenceAcquisition(context, projected.telemetry, [&context, &projected, &deadlines]() -> ruvia::task<void> {
            std::vector<service::message::StreamMessage> messages;
            messages.reserve(projected.telemetry.size());
            for (auto& parsed : projected.telemetry) {
                const auto calculation = projected.rawCalculations.find(parsed.messageId);
                if (!parsed.historyOnly && calculation != projected.rawCalculations.end()) {
                    const auto sourceViews = calculation->second.sourceViews();
                    const auto prepared = service::telemetry::derived::DerivedService::prepare(parsed.deviceId, calculation->second.config, sourceViews, calculation->second.snapshotDigest);
                    std::optional<std::int64_t> next;
                    bool published = false;
                    if (prepared) {
                        const auto result = co_await service::telemetry::derived::DerivedService::append(
                            ruvia::redis(context),
                            context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                            *prepared,
                            parsed,
                            context.worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId,
                            false,
                            true
                        );
                        next = result.nextDeadline;
                        published = result.published;
                    }
                    deadlines.push_back({ parsed, calculation->second, next });
                    if (published) {
                        continue;
                    }
                }
                service::message::StreamMessage message;
                message.fields = service::message::parsedFields(parsed);
                messages.push_back(std::move(message));
            }
            co_await service::telemetry::TelemetryService::ingest(context, messages);
        });
        co_await finishTelemetryUploads(ruvia::redis(context), projected.completedUploads);
        co_return deadlines;
    }

    static ruvia::task<std::optional<std::int64_t>> expireDerived(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage& parsed, const service::configuration::DerivedConfiguration& config) {
        if (config.snapshotDigest.empty()) {
            return appendDerivedExpiry(context, parsed, config);
        }
        return service::configuration::lockAcquisition(context, [&context, &parsed, &config](ruvia::db_transaction& fence) -> ruvia::task<std::optional<std::int64_t>> {
            if (parsed.configurationEpoch < 0 || parsed.configurationEpoch != co_await service::configuration::acquisitionEpoch(fence, parsed.connectionId)) {
                co_return std::nullopt;
            }
            const auto snapshot = co_await ConfigService::loadSnapshotByDigest(fence, parsed.connectionId, config.snapshotDigest);
            if (!snapshot) {
                throw std::runtime_error("edge acquisition snapshot is unavailable");
            }
            std::map<std::string, service::configuration::DerivedConfiguration> calculations;
            const auto items = co_await ConfigService::loadItems(fence, parsed.connectionId, &calculations);
            if (!ConfigService::snapshotMatches(*snapshot, items, calculations)) {
                co_return std::nullopt;
            }
            co_return co_await appendDerivedExpiry(context, parsed, config);
        });
    }

    static ruvia::task<std::optional<std::int64_t>> appendDerivedExpiry(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage& parsed, const service::configuration::DerivedConfiguration& config) {
        parsed.messageId = service::utils::nextUuid(context.worker_state<service::common::UuidV7State>());
        parsed.acquisitionId = parsed.causationId = parsed.messageId;
        parsed.source = "derived";
        parsed.rawPayloads.clear();
        parsed.rawPacketIds.clear();
        parsed.observedAtMs = parsed.occurredAtMs = service::message::utcNowMilliseconds();
        parsed.valuesJson = "{\"values\":{}}";
        if (!config.snapshotDigest.empty()) {
            ProjectionBatch history;
            history.telemetry.push_back(parsed);
            history.rawCalculations.emplace(parsed.messageId, config);
            co_await recomputeHistoricalDerived(context, history);
        }
        const auto sourceViews = config.sourceViews();
        const auto prepared = service::telemetry::derived::DerivedService::prepare(parsed.deviceId, config.config, sourceViews, config.snapshotDigest);
        if (!prepared) {
            co_return std::nullopt;
        }
        const auto result = (co_await service::telemetry::derived::DerivedService::append(
                                 ruvia::redis(context),
                                 context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                                 *prepared,
                                 parsed,
                                 context.worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId,
                                 true
                             ))
                                .nextDeadline;
        co_return result;
    }

    static void failWorker(ruvia::web_worker_context& context, observability::RuntimeDiagnostics& diagnostics) {
        try {
            diagnostics.setComponentStatus("edge-projector", observability::ComponentState::Failed, "worker lease lost");
        } catch (const std::exception& error) {
            LOG_ERROR << "edge projector status update failed: " << error.what();
        } catch (...) {
            LOG_ERROR << "edge projector status update failed: unknown error";
        }
        context.worker_state<SessionDispatcher>().failSessions("worker lease lost");
    }

    static ruvia::task<void> hydrateAuth(ruvia::web_worker_context& context) {
        using Node = persistence::EdgeNodeEntity;
        auto queryBuilder = ruvia::db(context).repository<Node>().query_builder();
        queryBuilder.select({ Node::column<"imei">().select(), Node::column<"id">().to_expr().cast(ruvia::db_data_type::text).as("id"), Node::column<"enrollment_status">().select() });
        const auto rows = co_await queryBuilder.get_many<persistence::EdgeAuthorization>();
        if (rows.empty()) {
            co_return;
        }
        auto pipeline = ruvia::redis(context).pipeline();
        for (const auto& row : rows) {
            const auto key = service::message::edge::authKey(row.get<"imei">());
            const auto value = row.get<"id">() + "|" + row.get<"enrollment_status">();
            pipeline.set(key, value);
        }
        (void)co_await std::move(pipeline).exec_each<ruvia::redis_set_result>();
    }

    // Projects one ingress entry. Telemetry, completed uploads and raw-acquisition
    // calculations are collected in `batch` and applied once per Stream batch.
    static ruvia::task<void> project(ruvia::web_worker_context& context, ProjectionState& state, std::string_view wire, std::string_view receivedAtText, ProjectionBatch& batch) {
        auto& catalog = state.catalog;
        pb::Envelope envelope;
        if (!protocol::decode(wire, envelope)) {
            co_return;
        }
        const auto receivedAt = service::utils::parseInt64(
            receivedAtText.empty() ? std::nullopt
                                   : std::optional<std::string_view>(receivedAtText)
        );
        const auto receivedAtMs = receivedAt.value_or(service::message::utcNowMilliseconds());
        if (envelope.payload_case() == pb::Envelope::kHello) {
            co_await saveHello(context, envelope.hello(), receivedAtMs);
            co_return;
        }
        if (envelope.node_id().size() != 16) {
            co_return;
        }
        const auto nodeId = service::common::uuidText(envelope.node_id());
        // Only replaceable snapshots belong to the current connection. Historical
        // telemetry and command results must survive reconnects and stream adoption.
        if (envelope.has_heartbeat() || envelope.has_capability_report()) {
            const auto lease = co_await ruvia::redis(context).get(service::message::edge::sessionKey(nodeId));
            if (lease) {
                const auto session = session_state::parse(*lease);
                if (!session || session->epoch != envelope.session_epoch()) {
                    co_return;
                }
            }
        }
        if (!catalog.contains(nodeId) && (envelope.has_telemetry_batch() || envelope.has_command_result())) {
            if (auto snapshot = co_await metadata::loadNode(ruvia::redis(context), nodeId)) {
                catalog[nodeId] = std::move(*snapshot);
            }
        }
        switch (envelope.payload_case()) {
            case pb::Envelope::kHeartbeat:
                co_await saveHeartbeat(context, nodeId, envelope.heartbeat(), receivedAtMs);
                break;
            case pb::Envelope::kDtuStatus:
                co_await saveDtuStatus(context, nodeId, envelope.dtu_status());
                break;
            case pb::Envelope::kCapabilityReport:
                co_await saveCapabilities(context, nodeId, envelope, receivedAtMs);
                break;
            case pb::Envelope::kExternalIoStatus:
                co_await saveIoState(context, nodeId, envelope.session_epoch(), envelope.sequence(), envelope.external_io_status());
                break;
            case pb::Envelope::kNetworkConfigResult:
                co_await saveNetworkResult(context, nodeId, envelope.network_config_result());
                break;
            case pb::Envelope::kVpnConfigResult:
                co_await saveVpnResult(context, nodeId, envelope.vpn_config_result());
                break;
            case pb::Envelope::kFirmwareUpdateResult:
                co_await saveFirmwareResult(context, nodeId, envelope.firmware_update_result());
                break;
            case pb::Envelope::kModemControlResult:
                co_await saveModemResult(context, nodeId, envelope.modem_control_result());
                break;
            case pb::Envelope::kPlatformConfigResult:
                co_await savePlatformResult(context, nodeId, envelope.platform_config_result());
                break;
            case pb::Envelope::kConfigApplied:
                co_await saveConfigApplied(context, nodeId, envelope.config_applied());
                break;
            case pb::Envelope::kConfigRejected:
                co_await saveConfigRejected(context, nodeId, envelope.config_rejected());
                break;
            case pb::Envelope::kTelemetryBatch: {
                for (const auto& record : envelope.telemetry_batch().records()) {
                    if (record.configuration_sha256().empty() && record.has_device_status() &&
                        record.device_status().device_id() == record.device_id()) {
                        pb::DeviceStatusReport report;
                        *report.add_devices() = record.device_status();
                        co_await saveDeviceStatus(context, nodeId, report);
                    }
                }
                std::vector<std::string> deviceIds;
                for (const auto& record : envelope.telemetry_batch().records()) {
                    if (record.device_id().size() == 16) {
                        deviceIds.push_back(service::common::uuidText(record.device_id()));
                    }
                }
                co_await ensureMetadata(context, catalog, nodeId, deviceIds);
                pb::TelemetryBatch assembled;
                for (const auto& record : envelope.telemetry_batch().records()) {
                    if (record.part_count() == 0 && record.part_index() == 0 && record.report_id().empty()) {
                        *assembled.add_records() = record;
                        continue;
                    }
                    const auto complete = co_await storeTelemetryPart(ruvia::redis(context), nodeId, record);
                    if (complete) {
                        *assembled.add_records() = *complete;
                        batch.completedUploads.push_back({ nodeId, service::common::uuidText(record.device_id()), service::common::uuidText(record.report_id()) });
                    }
                }
                const bool versioned = std::any_of(assembled.records().begin(), assembled.records().end(), [](const auto& record) {
                    return !record.configuration_sha256().empty();
                });
                auto projectRecords = [&context, &state, &catalog, &nodeId, &assembled, &batch, receivedAtMs, versioned](auto& database) -> ruvia::task<void> {
                    std::int64_t epoch = -1;
                    if (versioned) {
                        epoch = co_await service::configuration::acquisitionEpoch(database, nodeId);
                        // The configuration notification and telemetry use independent streams.
                        // Re-read once per incoming batch to account for committed configuration
                        // changes that have not yet reached the notification stream.
                        AcquisitionConfiguration current;
                        current.items = co_await ConfigService::loadItems(database, nodeId, &current.calculations);
                        state.acquisitionConfigurations.insert_or_assign(nodeId, std::move(current));
                    } else if (std::any_of(assembled.records().begin(), assembled.records().end(), [](const auto& record) {
                                   return record.raw_requests_size() != 0 || record.protocol() == pb::PROTOCOL_EXTERNAL_IO || !record.configuration_sha256().empty();
                               }) &&
                               !state.acquisitionConfigurations.contains(nodeId)) {
                        AcquisitionConfiguration configuration;
                        configuration.items = co_await ConfigService::loadItems(database, nodeId, &configuration.calculations);
                        state.acquisitionConfigurations.emplace(nodeId, std::move(configuration));
                    }
                    const auto configuration = state.acquisitionConfigurations.find(nodeId);
                    for (const auto& record : assembled.records()) {
                        pb::TelemetryBatch one;
                        *one.add_records() = record;
                        const std::vector<pb::ConfigItem> emptyItems;
                        const std::map<std::string, service::configuration::DerivedConfiguration> emptyCalculations;
                        const auto& items = configuration == state.acquisitionConfigurations.end() ? emptyItems : configuration->second.items;
                        const auto& calculations = configuration == state.acquisitionConfigurations.end() ? emptyCalculations : configuration->second.calculations;
                        if (record.configuration_sha256().empty()) {
                            collectTelemetry(catalog, nodeId, receivedAtMs, one, batch.telemetry, items, calculations);
                            if ((record.raw_requests_size() || record.protocol() == pb::PROTOCOL_EXTERNAL_IO) && record.device_id().size() == 16 && record.record_id().size() == 16) {
                                const auto calculation = calculations.find(service::common::uuidText(record.device_id()));
                                if (calculation != calculations.end()) {
                                    batch.rawCalculations[service::common::uuidText(record.record_id())] = calculation->second;
                                }
                            }
                            continue;
                        }
                        if (record.configuration_sha256().size() != 32 || record.device_id().size() != 16 || record.record_id().size() != 16) {
                            throw std::runtime_error("invalid edge acquisition snapshot identity");
                        }
                        const auto digest = ruvia::encode_lower_hex(record.configuration_sha256());
                        const auto key = nodeId + ':' + digest;
                        auto snapshot = state.acquisitionSnapshots.find(key);
                        if (snapshot == state.acquisitionSnapshots.end()) {
                            auto loaded = co_await ConfigService::loadSnapshotByDigest(database, nodeId, digest);
                            if (!loaded) {
                                throw std::runtime_error("edge acquisition snapshot is unavailable");
                            }
                            if (state.acquisitionSnapshots.size() >= 16) {
                                state.acquisitionSnapshots.erase(state.acquisitionSnapshots.begin());
                            }
                            snapshot = state.acquisitionSnapshots.emplace(key, std::move(*loaded)).first;
                        }
                        const bool current = snapshot->second.epoch >= 0 && snapshot->second.epoch == epoch && ConfigService::snapshotMatches(snapshot->second, items, calculations);
                        if (current && record.has_device_status() && record.device_status().device_id() == record.device_id()) {
                            pb::DeviceStatusReport report;
                            *report.add_devices() = record.device_status();
                            co_await saveDeviceStatus(context, nodeId, report);
                        }
                        metadata::Catalog recordedCatalog;
                        recordedCatalog.emplace(nodeId, ConfigService::snapshotCatalog(snapshot->second));
                        const auto before = batch.telemetry.size();
                        collectTelemetry(recordedCatalog, nodeId, receivedAtMs, one, batch.telemetry, snapshot->second.items, snapshot->second.calculations);
                        if (batch.telemetry.size() != before + 1) {
                            throw std::runtime_error("snapshot does not own the reported device");
                        }
                        auto& parsed = batch.telemetry.back();
                        parsed.historyOnly = !current;
                        parsed.configurationDigest = digest;
                        parsed.configurationEpoch = snapshot->second.epoch;
                        if (record.raw_requests_size() || record.protocol() == pb::PROTOCOL_EXTERNAL_IO) {
                            const auto calculation = snapshot->second.calculations.find(parsed.deviceId);
                            if (calculation != snapshot->second.calculations.end()) {
                                auto value = calculation->second;
                                value.snapshotDigest = digest;
                                batch.rawCalculations[parsed.messageId] = std::move(value);
                            }
                        }
                    }
                };
                if (versioned) {
                    co_await service::configuration::lockAcquisition(context, std::move(projectRecords));
                } else {
                    auto database = ruvia::db(context, "coordination");
                    co_await projectRecords(database);
                }
                break;
            }
            case pb::Envelope::kCommandResult:
                if (!envelope.command_result().node_io_channel().empty()) {
                    co_await saveIoResult(context, nodeId, envelope.command_result());
                    break;
                }
                if (envelope.command_result().device_id().size() == 16) {
                    const std::string deviceIds[]{ service::common::uuidText(envelope.command_result().device_id()) };
                    co_await ensureMetadata(context, catalog, nodeId, deviceIds);
                }
                co_await saveCommandResult(context, catalog, nodeId, receivedAtMs, envelope.command_result(), envelope.message_id(), batch.telemetry);
                break;
            case pb::Envelope::kDeviceStatusReport:
                co_await saveDeviceStatus(context, nodeId, envelope.device_status_report());
                break;
            default:
                break;
        }
    }

    // Applies a metadata change event: the publisher has already stored the
    // node's Redis snapshot, so the database is read only when that hash is absent.
    static ruvia::task<void> refreshMetadata(ruvia::web_worker_context& context, ProjectionState& state, std::string_view nodeId) {
        state.acquisitionConfigurations.erase(std::string(nodeId));
        auto snapshot = co_await metadata::loadNode(ruvia::redis(context), nodeId);
        if (!snapshot) {
            snapshot = co_await metadata::loadNodeFromDatabase(context, nodeId);
            co_await metadata::storeNode(ruvia::redis(context), nodeId, *snapshot);
        }
        state.catalog[std::string(nodeId)] = std::move(*snapshot);
    }

  private:
    // Makes `catalog` cover `deviceIds` of the node: in-memory first, then the
    // shared Redis snapshot, then the database (which refreshes Redis).
    static ruvia::task<void> ensureMetadata(ruvia::web_worker_context& context, metadata::Catalog& catalog, std::string_view nodeId, std::span<const std::string> deviceIds) {
        const auto containsAll = [deviceIds](const metadata::NodeSnapshot& snapshot) {
            return std::all_of(deviceIds.begin(), deviceIds.end(), [&snapshot](const std::string& id) {
                return snapshot.contains(id);
            });
        };
        const auto existingNode = catalog.find(std::string(nodeId));
        if (existingNode != catalog.end() && containsAll(existingNode->second)) {
            co_return;
        }
        auto snapshot = co_await metadata::loadNode(ruvia::redis(context), nodeId);
        if (!snapshot || !containsAll(*snapshot)) {
            snapshot = co_await metadata::loadNodeFromDatabase(context, nodeId);
            co_await metadata::storeNode(ruvia::redis(context), nodeId, *snapshot);
        }
        catalog[std::string(nodeId)] = std::move(*snapshot);
    }

    static std::string_view simState(pb::ModemSimState state) {
        switch (state) {
            case pb::MODEM_SIM_READY:
                return "ready";
            case pb::MODEM_SIM_NOT_INSERTED:
                return "not_inserted";
            case pb::MODEM_SIM_PIN_REQUIRED:
                return "pin_required";
            case pb::MODEM_SIM_PUK_REQUIRED:
                return "puk_required";
            case pb::MODEM_SIM_BLOCKED:
                return "blocked";
            default:
                return "unknown";
        }
    }

    static auto dtuStatusUpdate(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        std::string_view channelId,
        std::string_view json,
        std::string_view statusOnly
    ) {
        const auto projected = ruvia::db_expr::case_when(
            { { ruvia::pg_column<persistence::EdgeDtuEntity, "config">().json_text_equals("debugEnabled", "true"), ruvia::db_expr::value(json).cast(ruvia::db_data_type::jsonb) } },
            ruvia::db_expr::value(statusOnly).cast(ruvia::db_data_type::jsonb)
        );
        auto updateBuilder = ruvia::db(context).template repository<persistence::EdgeDtuEntity>().update_builder();
        updateBuilder
            .set(persistence::EdgeDtuEntity::column<"status">().set(projected))
            .where(ruvia::db_expr::column(persistence::EdgeDtuEntity::column<"node_id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(persistence::EdgeDtuEntity::column<"channel_id">().name()) == ruvia::db_expr::value(channelId).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(persistence::EdgeDtuEntity::column<"status">().name()) != projected);
        return updateBuilder;
    }

    static ruvia::task<void> saveDtuStatus(ruvia::web_worker_context& context, std::string_view nodeId, const pb::DtuStatus& status) {
        if (status.channel_id().size() != 16) {
            co_return;
        }
        std::string json;
        if (!google::protobuf::util::MessageToJsonString(status, &json).ok()) {
            co_return;
        }
        auto withoutDebug = status;
        withoutDebug.clear_traces();
        withoutDebug.clear_omitted_traces();
        std::string statusOnly;
        if (!google::protobuf::util::MessageToJsonString(withoutDebug, &statusOnly).ok()) {
            co_return;
        }
        auto updateBuilder = dtuStatusUpdate(context, nodeId, service::common::uuidText(status.channel_id()), json, statusOnly);
        if ((co_await updateBuilder.execute()).affected_rows() > 0) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
    }

    static ruvia::db_expr receivedTimestamp(std::int64_t milliseconds) {
        return ruvia::db_expr::call("to_timestamp", { ruvia::db_expr::value(milliseconds).cast(ruvia::db_data_type::double_) / 1000.0 });
    }

    static ruvia::task<void> saveHello(ruvia::web_worker_context& context, const pb::Hello& hello, std::int64_t receivedAtMs) {
        using Node = persistence::EdgeNodeEntity;
        if (!protocol::validImei(hello.imei())) {
            co_return;
        }
        const auto candidate = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
        using service::common::database::boolean;
        using service::common::database::text;
        using service::common::database::uuid;
        const auto integer = [](auto value) {
            return ruvia::db_expr::value(static_cast<std::int64_t>(value)).cast(ruvia::db_data_type::big_int);
        };
        const auto vpn = ruvia::pg_expr::jsonb_build_object({ text("supportsVpn"), boolean(false), text("wireguardVersion"), text(std::string_view{}), text("agentVersion"), text(std::string_view{}), text("publicKey"), text(std::string_view{}) });
        const auto capability = ruvia::pg_expr::jsonb_build_object({ text("derivedOutputTypes"), boolean(hello.supports_derived_output_types()), text("modbusGatewayConfig"), boolean(hello.supports_modbus_gateway_config()), text("modbusGatewayOrder"), boolean(hello.supports_modbus_gateway_order()), text("modbusGateway"), boolean(hello.supports_modbus_gateway()), text("nodeIoControl"), boolean(hello.supports_node_io() && hello.supports_external_io() && hello.supports_external_io_milliamps() && hello.supports_raw_telemetry()), text("networkConfig"), boolean(hello.supports_network_config()), text("firmwareUpdate"), boolean(hello.supports_firmware_update()), text("firmwareStream"), boolean(hello.supports_firmware_stream()), text("platformConfig"), boolean(hello.supports_platform_config()), text("deviceConfig"), boolean(hello.supports_device_config()), text("networkConfigVersion"), integer(hello.network_config_version()), text("modemControl"), boolean(hello.supports_modem_control()), text("commandStartBefore"), boolean(hello.supports_command_start_before()), text("supportsExternalIo"), boolean(hello.supports_external_io() && hello.supports_external_io_milliamps() && hello.supports_raw_telemetry()), text("externalIo"), ruvia::db_expr::value(R"({"supported":false,"channels":[]})").cast(ruvia::db_data_type::jsonb), text("logs"), boolean(hello.supports_logs()), text("terminal"), boolean(false), text("serialDebug"), boolean(false), text("vpn"), vpn });
        const auto signal = ruvia::pg_expr::jsonb_build_object({ text("csq"), integer(hello.signal_csq()), text("rssiDbm"), integer(hello.signal_rssi_dbm()), text("percent"), integer(hello.signal_percent()) });
        const auto mobile = ruvia::pg_expr::jsonb_build_object({ text("available"), boolean(hello.modem_available()), text("simState"), text(simState(hello.sim_state())), text("iccid"), text(hello.iccid()), text("signal"), signal, text("registered"), boolean(hello.mobile_registered()), text("registrationStatus"), integer(hello.mobile_registration_status()), text("apn"), text(hello.apn()), text("operator"), text(hello.mobile_operator()), text("connected"), boolean(hello.mobile_connected()), text("ipv4"), text(hello.mobile_ipv4()) });
        const auto config = ruvia::pg_expr::jsonb_build_object({ text("activeVersion"), integer(hello.last_applied_config_version()), text("desiredVersion"), integer(0), text("state"), text("idle"), text("message"), text(std::string_view{}) });
        const auto outbox = ruvia::pg_expr::jsonb_build_object({ text("records"), integer(0), text("bytes"), integer(0) });
        const auto log = ruvia::pg_expr::jsonb_build_object({ text("level"), config::detail::textDefault(text(hello.log_level()), "info") });
        const auto status = ruvia::pg_expr::jsonb_build_object({ text("config"), config, text("outbox"), outbox, text("log"), log });
        const std::array<std::string_view, 13> queryColumns{ Node::column<"id">().name(), Node::column<"platform_id">().name(), Node::column<"imei">().name(), Node::column<"model">().name(), Node::column<"software_version">().name(), Node::column<"hostname">().name(), Node::column<"architecture">().name(), Node::column<"openwrt_release">().name(), Node::column<"capability">().name(), Node::column<"mobile">().name(), Node::column<"status">().name(), Node::column<"last_seen_at">().name(), Node::column<"updated_at">().name() };
        auto queryBuilder = ruvia::db(context).template repository<Node>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ uuid(std::string_view(candidate)), uuid(context.template worker_state<service::edge::config::PlatformIdentity>().id), ruvia::db_expr::value(std::string_view(hello.imei())), ruvia::db_expr::value(std::string_view(hello.model())), ruvia::db_expr::value(std::string_view(hello.software_version())), ruvia::db_expr::value(std::string_view(hello.hostname())), ruvia::db_expr::value(std::string_view(hello.architecture())), ruvia::db_expr::value(std::string_view(hello.openwrt_release())), capability, mobile, status, receivedTimestamp(receivedAtMs), ruvia::db_expr::now() });

        const auto existingCapability = Node::column<"capability">("edge_node").to_expr();
        const auto existingMobile = Node::column<"mobile">("edge_node").to_expr();
        const auto existingStatus = Node::column<"status">("edge_node").to_expr();
        const auto excludedMobile = Node::column<"mobile">().excluded();
        const auto apn = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(excludedMobile, "apn"), ruvia::db_expr::value(std::string_view{})), ruvia::pg_expr::json_get_text(existingMobile, "apn"), ruvia::db_expr::value(std::string_view{}) });
        const auto operatorName = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(excludedMobile, "operator"), ruvia::db_expr::value(std::string_view{})), ruvia::pg_expr::json_get_text(existingMobile, "operator"), ruvia::db_expr::value(std::string_view{}) });
        const auto mobileWithApn = ruvia::pg_expr::jsonb_set(excludedMobile, { "apn" }, ruvia::db_expr::call("to_jsonb", { apn.cast(ruvia::db_data_type::text) }));
        const auto mobileUpdate = ruvia::pg_expr::jsonb_set(mobileWithApn, { "operator" }, ruvia::db_expr::call("to_jsonb", { operatorName.cast(ruvia::db_data_type::text) }));
        const auto reportedCapabilities = ruvia::pg_expr::json_concat(
            service::edge::persistence::EdgeNodeEntity::column<"capability">().excluded(),
            ruvia::pg_expr::jsonb_build_object({ text("terminal"), config::detail::booleanText(ruvia::pg_expr::json_get_text(existingCapability, "terminal")), text("serialDebug"), config::detail::booleanText(ruvia::pg_expr::json_get_text(existingCapability, "serialDebug")), text("vpn"), ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(existingCapability, "vpn"), ruvia::pg_expr::json_get(Node::column<"capability">().excluded(), "vpn") }) })
        );
        const auto currentCapabilities =
            hello.supports_network_config() && hello.network_config_version() >= service::message::edge::managed_network::kConfigVersion
            ? existingCapability
            : existingCapability - text("managedNetwork");
        const auto capabilityUpdate = ruvia::pg_expr::json_concat(currentCapabilities, reportedCapabilities);
        const auto statusWithLog = ruvia::pg_expr::jsonb_set(existingStatus, { "log" }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(existingStatus, "log"), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }));
        const auto statusWithLevel = ruvia::pg_expr::jsonb_set(statusWithLog, { "log", "level" }, ruvia::db_expr::call("to_jsonb", { config::detail::textDefault(text(hello.log_level()), "info") }));
        const auto statusUpdate = ruvia::pg_expr::jsonb_set(statusWithLevel, { "config", "activeVersion" }, ruvia::db_expr::call("to_jsonb", { integer(hello.last_applied_config_version()) }));
        ruvia::db_conflict_options conflict;

        const std::array<ruvia::borrowed_text, 2> conflictColumns1{ { Node::column<"platform_id">().name(), Node::column<"imei">().name() } };
        conflict.conflict_target_ = conflictColumns1;
        const std::array<ruvia::db_assignment, 10> conflictUpdates2{ { Node::column<"model">().set_excluded(),
                                                                       Node::column<"software_version">().set_excluded(),
                                                                       Node::column<"hostname">().set_excluded(),
                                                                       Node::column<"architecture">().set_excluded(),
                                                                       Node::column<"openwrt_release">().set_excluded(),
                                                                       Node::column<"capability">().set(capabilityUpdate),
                                                                       Node::column<"mobile">().set(mobileUpdate),
                                                                       Node::column<"status">().set(statusUpdate),
                                                                       Node::column<"last_seen_at">().set_excluded(),
                                                                       Node::column<"updated_at">().set_now() } };
        const std::array<ruvia::borrowed_text, 10> updatedColumns3{ { Node::column<"model">().name(), Node::column<"software_version">().name(), Node::column<"hostname">().name(), Node::column<"architecture">().name(), Node::column<"openwrt_release">().name(), Node::column<"capability">().name(), Node::column<"mobile">().name(), Node::column<"status">().name(), Node::column<"last_seen_at">().name(), Node::column<"updated_at">().name() } };
        conflict.update_columns_ = updatedColumns3;
        conflict.update_set_ = conflictUpdates2;
        const auto lastSeen = Node::column<"last_seen_at">("edge_node");
        conflict.update_where_ = lastSeen.is_null() || lastSeen.to_expr() <= Node::column<"last_seen_at">().excluded();

        queryBuilder.insert_from(queryColumns, queryValues.query()).on_conflict(conflict).returning({ Node::column<"id">().to_expr().cast(ruvia::db_data_type::text).as("id"), Node::column<"enrollment_status">().select() });
        const auto authorization = co_await queryBuilder.get_first<persistence::EdgeAuthorization>();
        if (!authorization) {
            co_return;
        }
        const auto key = service::message::edge::authKey(hello.imei());
        const auto& nodeId = authorization.value().get<"id">();
        const auto& enrollmentStatus = authorization->get<"enrollment_status">();
        const auto value = nodeId + "|" + enrollmentStatus;
        (void)co_await ruvia::redis(context).set(key, value);
        if (enrollmentStatus == "approved") {
            // Configuration restoration follows the capability report so a
            // changed firmware is validated against its current protocol set.
            ruvia::db_query target;
            target
                .select({ service::edge::persistence::EdgeTaskEntity::column<"id">("task").as("task_id"), service::edge::persistence::EdgeFirmwareEntity::column<"id">("firmware").as("firmware_id") })
                .from(service::edge::persistence::EdgeTaskEntity::table_name(), "task")
                .join(ruvia::db_join_type::inner, service::edge::persistence::EdgeFirmwareEntity::table_name(), "firmware", service::edge::persistence::EdgeFirmwareEntity::column<"id">("firmware").to_expr().cast(ruvia::db_data_type::text) == ruvia::pg_expr::json_get_text(service::edge::persistence::EdgeTaskEntity::column<"request">("task").to_expr(), "firmware_id"))
                .where(service::edge::persistence::EdgeTaskEntity::column<"node_id">("task").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
                .and_where(service::edge::persistence::EdgeTaskEntity::column<"task_type">("task").to_expr() == ruvia::db_expr::value(std::string_view{ "firmware" }))
                .and_where(service::edge::persistence::EdgeTaskEntity::column<"status">("task").to_expr() == ruvia::db_expr::value(std::string_view{ "running" }))
                .and_where(ruvia::pg_column<persistence::EdgeTaskEntity, "result">("task").json_text_equals("state", "flashing"))
                .order_by(service::edge::persistence::EdgeTaskEntity::column<"created_at">("task").to_expr(), ruvia::order_direction::desc)
                .limit(1);

            ruvia::pg_query completed;
            const auto rebootedResult = ruvia::pg_expr::json_concat(
                service::edge::persistence::EdgeTaskEntity::column<"result">("task").to_expr(),
                ruvia::pg_expr::jsonb_build_object({ text("state"), text("rebooted"), text("message"), text("firmware reboot confirmed"), text("softwareVersion"), text(hello.software_version()) })
            );
            completed.update(service::edge::persistence::EdgeTaskEntity::table_name(), "task")
                .set(service::edge::persistence::EdgeTaskEntity::column<"status">().set(std::string_view{ "succeeded" }))
                .set(service::edge::persistence::EdgeTaskEntity::column<"result">().set(rebootedResult))
                .set(service::edge::persistence::EdgeTaskEntity::column<"updated_at">().set_now())
                .set(service::edge::persistence::EdgeTaskEntity::column<"completed_at">().set_now())
                .update_from("target")
                .where(service::edge::persistence::EdgeTaskEntity::column<"id">("task").to_expr() == ruvia::db_expr::table_column("target", "task_id"))
                .returning({ ruvia::db_expr::table_column("target", "firmware_id") });

            auto recoveryBuilder = ruvia::db(context).template repository<service::edge::persistence::EdgeFirmwareEntity>().update_builder("firmware");
            ruvia::pg_write_query_builder(recoveryBuilder.with("target", target).with("completed", completed.query()).set(persistence::EdgeFirmwareEntity::column<"version">().set(ruvia::db_expr::value(std::string_view(hello.software_version())).cast(ruvia::db_data_type::text)))).update_from_cte("completed").builder().where(persistence::EdgeFirmwareEntity::column<"id">("firmware").to_expr() == ruvia::db_expr::table_column("completed", "firmware_id"));
            if ((co_await recoveryBuilder.execute()).affected_rows() > 0) {
                scheduleFirmwareCleanup(context);
            }
        }
        co_await service::live::notifyOutboxIfWorker(context);
    }

    static ruvia::task<void> saveHeartbeat(ruvia::web_worker_context& context, std::string_view nodeId, const pb::Heartbeat& heartbeat, std::int64_t receivedAtMs) {
        using Node = service::edge::persistence::EdgeNodeEntity;
        using service::common::database::boolean;
        using service::common::database::text;
        using service::common::database::uuid;
        const auto integer = [](auto value) {
            return ruvia::db_expr::value(static_cast<std::int64_t>(value)).cast(ruvia::db_data_type::big_int);
        };
        const auto status = Node::column<"status">().to_expr();
        const auto desiredVersion = config::detail::configVersion(status, "desiredVersion");
        const auto receivedVersion = integer(heartbeat.active_config_version());
        const auto applied = (desiredVersion == receivedVersion) && (receivedVersion > integer(0));
        const auto config = ruvia::pg_expr::jsonb_build_object({ text("activeVersion"), receivedVersion, text("desiredVersion"), desiredVersion, text("state"), ruvia::db_expr::case_when({ { applied, text("applied") } }, config::detail::configState(status)), text("message"), ruvia::db_expr::case_when({ { applied, text(std::string_view{}) } }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), ruvia::db_expr::value(std::string_view{}) })) });
        const auto signal = ruvia::pg_expr::jsonb_build_object({ text("csq"), integer(heartbeat.signal_csq()), text("rssiDbm"), integer(heartbeat.signal_rssi_dbm()), text("percent"), integer(heartbeat.signal_percent()) });
        const auto existingMobile = Node::column<"mobile">().to_expr();
        const auto apn = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(text(heartbeat.apn()), ruvia::db_expr::value(std::string_view{})), ruvia::pg_expr::json_get_text(existingMobile, "apn"), ruvia::db_expr::value(std::string_view{}) });
        const auto operatorName = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(text(heartbeat.mobile_operator()), ruvia::db_expr::value(std::string_view{})), ruvia::pg_expr::json_get_text(existingMobile, "operator"), ruvia::db_expr::value(std::string_view{}) });
        const auto mobile = ruvia::pg_expr::jsonb_build_object({ text("available"), boolean(heartbeat.modem_available()), text("simState"), text(simState(heartbeat.sim_state())), text("iccid"), text(heartbeat.iccid()), text("signal"), signal, text("registered"), boolean(heartbeat.mobile_registered()), text("registrationStatus"), integer(heartbeat.mobile_registration_status()), text("apn"), apn, text("operator"), operatorName, text("connected"), boolean(heartbeat.mobile_connected()), text("ipv4"), text(heartbeat.mobile_ipv4()) });
        const auto receivedAt = receivedTimestamp(receivedAtMs);
        const auto utcReceived = ruvia::db_expr::call("timezone", { text("UTC"), receivedAt });
        const auto currentMonth = ruvia::db_expr::call("to_char", { utcReceived, text("YYYY-MM") });
        const auto currentDay = ruvia::db_expr::call("to_char", { utcReceived, text("YYYY-MM-DD") });
        const auto buildTraffic = [&](std::string_view fieldName, bool hasSample, const auto& sample) {
            auto existingTraffic = ruvia::pg_expr::json_get(status, fieldName);
            if (!hasSample) {
                return existingTraffic;
            }
            const auto trafficText = [&existingTraffic](std::string_view key) {
                return ruvia::pg_expr::json_get_text(existingTraffic, key);
            };
            const auto sameSample = trafficText("sampleId") == text(std::to_string(sample.sample_id()));
            const auto sameMonth = trafficText("month") == currentMonth;
            const auto monthMissing = ruvia::db_expr::null_if(trafficText("month"), ruvia::db_expr::value(std::string_view{})).is_null();
            const auto continueMonth = sameMonth || monthMissing;
            const auto sameDay = trafficText("day") == currentDay;
            const auto dayMissing = ruvia::db_expr::null_if(trafficText("day"), ruvia::db_expr::value(std::string_view{})).is_null();
            const auto continueDay = sameDay || dayMissing;
            const auto periodTotal = [&](std::string_view key, const auto& continuePeriod, std::uint64_t bytes) {
                const auto kept = ruvia::db_expr::coalesce({ (ruvia::db_expr::null_if(trafficText(key), ruvia::db_expr::value(std::string_view{}))).cast(ruvia::db_data_type::big_int), integer(0) });
                const auto added = kept + integer(bytes);
                return (ruvia::db_expr::case_when(
                            { { sameSample, kept },
                              { continuePeriod, added } },
                            integer(bytes)
                        ))
                    .cast(ruvia::db_data_type::text);
            };
            const auto monthValue = ruvia::db_expr::case_when(
                { { sameSample, ruvia::db_expr::coalesce({ trafficText("month"), currentMonth }) } },
                currentMonth
            );
            const auto dayValue = ruvia::db_expr::case_when(
                { { sameSample, ruvia::db_expr::coalesce({ trafficText("day"), currentDay }) } },
                currentDay
            );
            return ruvia::pg_expr::jsonb_build_object({ text("uploadBytes"), text(std::to_string(sample.upload_bytes())), text("downloadBytes"), text(std::to_string(sample.download_bytes())), text("intervalMs"), text(std::to_string(sample.interval_ms())), text("sampleId"), text(std::to_string(sample.sample_id())), text("month"), monthValue, text("monthlyUploadBytes"), periodTotal("monthlyUploadBytes", continueMonth, sample.upload_bytes()), text("monthlyDownloadBytes"), periodTotal("monthlyDownloadBytes", continueMonth, sample.download_bytes()), text("day"), dayValue, text("dailyUploadBytes"), periodTotal("dailyUploadBytes", continueDay, sample.upload_bytes()), text("dailyDownloadBytes"), periodTotal("dailyDownloadBytes", continueDay, sample.download_bytes()) });
        };
        const auto tcpTraffic = buildTraffic("tcpTraffic", heartbeat.has_tcp_traffic(), heartbeat.tcp_traffic());
        const auto vpnTraffic = buildTraffic("vpnTraffic", heartbeat.has_vpn_traffic(), heartbeat.vpn_traffic());
        auto queryBuilder = ruvia::db(context).template repository<service::edge::persistence::EdgeNodeEntity>().update_builder();
        queryBuilder.set(Node::column<"status">().set(ruvia::pg_expr::jsonb_build_object({ text("config"), config, text("outbox"), ruvia::pg_expr::jsonb_build_object({ text("records"), integer(heartbeat.outbox_records()), text("bytes"), integer(heartbeat.outbox_bytes()) }), text("tcpTraffic"), tcpTraffic, text("vpnTraffic"), vpnTraffic, text("log"), ruvia::pg_expr::jsonb_build_object({ text("level"), config::detail::textDefault(text(heartbeat.log_level()), "info") }) })))
            .set(Node::column<"mobile">().set(mobile))
            .set(Node::column<"capability">().set(ruvia::pg_expr::jsonb_set(Node::column<"capability">().to_expr(), { "modemControl" }, ruvia::db_expr::call("to_jsonb", { boolean(heartbeat.supports_modem_control()) }))))
            .set(Node::column<"last_seen_at">().set(receivedAt))
            .set(Node::column<"updated_at">().set_now())
            .where(Node::column<"id">().to_expr() == uuid(nodeId))
            .and_where(Node::column<"last_seen_at">().is_null() || Node::column<"last_seen_at">().to_expr() <= receivedAt);
        if ((co_await queryBuilder.execute()).affected_rows() == 0) {
            co_return;
        }
        if (heartbeat.active_config_version() != 0) {
            using Revision = service::edge::persistence::EdgeConfigRevisionEntity;
            auto revisionBuilder = ruvia::db(context).template repository<Revision>().update_builder("revision");
            ruvia::pg_write_query_builder(revisionBuilder.set(Revision::column<"status">().set(std::string_view{ "applied" }))
                                              .set(Revision::column<"message">().set(std::string_view{}))
                                              .set(Revision::column<"completed_at">().set(ruvia::db_expr::coalesce({ Revision::column<"completed_at">("revision").to_expr(), ruvia::db_expr::now() }))))
                .template update_from<Node>("node")
                .builder()
                .where(Revision::column<"node_id">("revision") == Node::column<"id">("node"))
                .and_where(Node::column<"id">("node").to_expr() == uuid(nodeId))
                .and_where(Revision::column<"revision">("revision").to_expr() == receivedVersion)
                .and_where(config::detail::configVersion(Node::column<"status">("node"), "desiredVersion") == receivedVersion);
            (void)co_await revisionBuilder.execute();
        }
        co_await service::live::notifyOutboxIfWorker(context);
    }

    static std::string mac(const pb::InterfaceCapability& item) {
        if (item.mac().size() != 6) {
            return {};
        }
        std::string output;
        output.reserve(17);
        for (std::size_t index = 0; index < 6; ++index) {
            if (index != 0) {
                output.push_back(':');
            }
            const auto byte = static_cast<std::uint8_t>(item.mac()[index]);
            output.push_back(ruvia::lower_hex_digit(byte >> 4U));
            output.push_back(ruvia::lower_hex_digit(byte));
        }
        return output;
    }

    template <typename Strings>
    static std::string jsonArray(const Strings& bridgePorts) {
        std::string output{ "[" };
        bool first = true;
        for (const auto& port : bridgePorts) {
            if (!first) {
                output.push_back(',');
            }
            output.push_back('"');
            output += service::utils::jsonEscape(port);
            output.push_back('"');
            first = false;
        }
        output.push_back(']');
        return output;
    }

    static ruvia::db_expr reportedPrefix(std::uint32_t prefix) {
        // The network snapshot remains useful even if its prefix cannot be mapped.
        return prefix <= 32 ? ruvia::db_expr::value(prefix) : ruvia::db_expr::null().cast(ruvia::db_data_type::integer);
    }

    static std::string_view addressMode(pb::NetworkAddressMode mode) {
        switch (mode) {
            case pb::NETWORK_ADDRESS_DHCP:
                return "dhcp";
            case pb::NETWORK_ADDRESS_STATIC:
                return "static";
            default:
                return "none";
        }
    }

    static std::optional<service::message::edge::managed_network::Capability> managedNetwork(const pb::ManagedNetworkCapability& report) {
        service::message::edge::managed_network::Capability capability;
        switch (report.uplink_preference()) {
            case pb::NETWORK_UPLINK_4G_FIRST:
                capability.set<"uplinkPreference">(service::message::edge::managed_network::k4gFirst);
                break;
            case pb::NETWORK_UPLINK_WIRED_FIRST:
                capability.set<"uplinkPreference">(service::message::edge::managed_network::kWiredFirst);
                break;
            case pb::NETWORK_UPLINK_UNSPECIFIED:
                break;
            default:
                return std::nullopt;
        }
        if (report.switch_ports_size() > 8) {
            return std::nullopt;
        }
        ruvia::model_array<ruvia::model_string> ports;
        std::array<std::string_view, 8> seen;
        std::size_t count = 0;
        for (const auto& port : report.switch_ports()) {
            if (port.empty() || port.size() > 32 || !std::all_of(port.begin(), port.end(), [](char value) {
                    return (value >= 'a' && value <= 'z') || (value >= 'A' && value <= 'Z') ||
                        (value >= '0' && value <= '9') || value == '_' || value == '-' || value == '.' || value == ':';
                }) ||
                std::find(seen.begin(), seen.begin() + count, port) != seen.begin() + count) {
                return std::nullopt;
            }
            seen[count++] = port;
            ports.emplace_back(port);
        }
        capability.set<"switchPorts">(std::move(ports)).set<"switchModeActive">(report.switch_mode_active());
        return capability;
    }

    // The node lock covers all three inventories. Only missing keys are removed;
    // the ORM compares inserted fields with IS DISTINCT FROM before stamping updated_at.
    template <typename Entity, ruvia::fixed_string Key, typename Items, typename Append>
    static ruvia::task<bool> syncInventory(ruvia::db_transaction& transaction, std::string_view nodeId, const Items& items, std::span<const std::string_view> columns, Append append) {
        const auto key = Entity::template column<Key>();
        const auto node = Entity::template column<"node_id">();
        auto remove = transaction.repository<Entity>().delete_builder();
        remove.where(node == nodeId);
        if (items.empty()) {
            co_return (co_await remove.execute()).affected_rows() != 0;
        }
        std::vector<std::string_view> keys;
        keys.reserve(items.size());
        ruvia::db_values_builder values(columns);
        for (const auto& item : items) {
            keys.push_back(append(values, item));
        }
        remove.and_where(key.not_in(keys));
        const auto removed = (co_await remove.execute()).affected_rows();
        const std::array<ruvia::borrowed_text, 2> target{ node.name(), key.name() };
        auto insert = transaction.repository<Entity>().insert_builder();
        insert.insert_from(columns, values.query()).on_conflict({ .conflict_target_ = target, .skip_update_if_no_values_changed_ = true });
        const auto written = (co_await insert.execute()).affected_rows();
        co_return removed != 0 || written != 0;
    }

    static ruvia::task<bool> vpnNeedsRetry(ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view epoch, std::string_view publicKey) {
        using Peer = service::vpn::persistence::VpnPeerEntity;
        using Task = persistence::EdgeTaskEntity;
        using Event = service::messaging::persistence::OutboxEventEntity;
        using service::common::database::text;
        // An old failure is not a reason to replay the peer's newer configuration.
        const auto request = Task::column<"request">("task").to_expr();
        const auto status = Task::column<"status">("task");
        const auto expired = Task::column<"updated_at">("task").to_expr() <= ruvia::pg_expr::clock_timestamp() - ruvia::pg_expr::interval("60 seconds");
        auto tasks = transaction.repository<Task>().query_builder("task");
        tasks.join<Peer>(ruvia::db_join_type::inner, "peer", Peer::column<"edge_node_id">("peer") == Task::column<"node_id">("task"))
            .where(Task::column<"node_id">("task") == nodeId)
            .and_where(Task::column<"task_type">("task") == "vpn")
            .and_where(Peer::column<"status">("peer") != "revoked")
            .and_where(ruvia::pg_expr::json_get_text(request, "peerId") == text(Peer::column<"id">("peer").to_expr()))
            .and_where(ruvia::pg_expr::json_get_text(request, "configVersion") == text(Peer::column<"config_revision">("peer").to_expr()))
            .and_where((status == "failed") || (status.in({ "pending", "running" }) && expired));
        if (!co_await tasks.get_exists()) {
            co_return false;
        }
        // A committed retry already owns delivery even while its next attempt is delayed.
        auto pending = transaction.repository<Event>().query_builder();
        const auto payload = Event::column<"payload">().to_expr();
        pending.where(Event::column<"event_type">() == service::message::vpn::kEdgeCapabilityOperation)
            .and_where(Event::column<"aggregate_id">() == nodeId)
            .and_where(Event::column<"published_at">().is_null())
            .and_where(Event::column<"dead_lettered_at">().is_null())
            .and_where(ruvia::pg_expr::json_path_text_equals(payload, { "data", "sessionEpoch" }, epoch))
            .and_where(ruvia::pg_expr::json_path_text_equals(payload, { "data", "publicKey" }, publicKey));
        co_return !co_await pending.get_exists();
    }

    static ruvia::task<void> saveCapabilities(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::Envelope& envelope,
        std::int64_t receivedAtMs
    ) {
        using Node = persistence::EdgeNodeEntity;
        using Interface = persistence::EdgeNodeInterfaceEntity;
        using Network = persistence::EdgeNodeNetworkEntity;
        using Serial = persistence::EdgeNodeSerialEntity;
        const auto& report = envelope.capability_report();
        const auto vpnPublicKey = report.has_vpn() && service::common::wireguard::validManagedKey(report.vpn().public_key())
            ? std::string_view(report.vpn().public_key())
            : std::string_view{};
        enum class Result { Stale,
                            Unchanged,
                            Changed };
        const auto saved = co_await ruvia::db(context).in_transaction([&context, nodeId, &report, &envelope, receivedAtMs, vpnPublicKey](ruvia::db_transaction& transaction) -> ruvia::task<Result> {
            using ruvia::db_expr;
            using ruvia::db_data_type;
            using service::common::database::boolean;
            using service::common::database::uuid;
            const auto capabilityColumn = Node::column<"capability">().to_expr();
            const auto epoch = std::to_string(envelope.session_epoch());
            const auto sequence = std::to_string(envelope.sequence());
            std::vector<std::string> supported;
            for (const auto protocol : report.supported_protocols()) {
                const auto name = protocol::TelemetryValues::protocolName(static_cast<pb::Protocol>(protocol));
                if (!name.empty()) {
                    supported.push_back(name);
                }
            }
            const auto protocols = jsonArray(supported);
            // Firmware without the level field reports 0: derived support means level 1.
            const std::int64_t derivedLevel = report.supports_derived_points() ? (std::max)(report.derived_function_level(), std::uint32_t{ service::utils::Expression::kBasicFunctionLevel }) : 0;
            ExternalIoCapability io;
            ruvia::model_array<ExternalIoChannelCapability> channels;
            std::set<std::string> channelNames;
            if (report.external_io_channels_size() > 15) {
                throw std::runtime_error("too many external IO channels");
            }
            for (const auto& source : report.external_io_channels()) {
                const std::string kind = source.kind() == pb::EXTERNAL_IO_DI ? "DI" : source.kind() == pb::EXTERNAL_IO_DO ? "DO"
                    : source.kind() == pb::EXTERNAL_IO_AI                                                                 ? "AI"
                                                                                                                          : "";
                const std::string prefix = kind == "DI" ? "di" : kind == "DO" ? "do"
                                                                              : "AI";
                if (kind.empty() || !source.channel().starts_with(prefix) || source.channel().size() <= prefix.size() || source.channel().size() > 16 ||
                    !std::all_of(source.channel().begin() + static_cast<std::ptrdiff_t>(prefix.size()), source.channel().end(), [](char value) {
                        return value >= '0' && value <= '9';
                    }) ||
                    !channelNames.insert(source.channel()).second || (kind != "DO" && source.controllable())) {
                    throw std::runtime_error("invalid external IO capability");
                }
                auto& channel = channels.emplace_back();
                channel.set<"channel">(source.channel()).set<"kind">(kind).set<"available">(source.available()).set<"controllable">(source.controllable());
            }
            io.set<"supported">(report.supports_external_io()).set<"channels">(std::move(channels));
            const auto ioJson = ruvia::to_json(io);
            using service::common::database::text;
            const auto negotiated = ruvia::pg_expr::json_text_equals(capabilityColumn, "supportsExternalIo", "true");
            const auto ioValue = ruvia::db_expr::case_when({ { negotiated, (ruvia::db_expr::value(std::string_view(ioJson.data(), ioJson.size()))).cast(ruvia::db_data_type::jsonb) } }, (ruvia::db_expr::value("{\"supported\":false,\"channels\":[]}")).cast(ruvia::db_data_type::jsonb));
            std::vector<ruvia::db_expr> capabilityFields{
                text("protocols"),
                (ruvia::db_expr::value(std::string_view(protocols))).cast(ruvia::db_data_type::jsonb),
                text("terminal"),
                (ruvia::db_expr::value(report.ttyd_available())).cast(ruvia::db_data_type::boolean),
                text("serialDebug"),
                (ruvia::db_expr::value(report.supports_serial_debug())).cast(ruvia::db_data_type::boolean),
                text("dtu"),
                (ruvia::db_expr::value(report.supports_dtu())).cast(ruvia::db_data_type::boolean),
                text("derivedPoints"),
                (ruvia::db_expr::value(report.supports_derived_points())).cast(ruvia::db_data_type::boolean),
                text("derivedFunctionLevel"),
                (ruvia::db_expr::value(derivedLevel)).cast(ruvia::db_data_type::integer),
                text("externalIo"),
                ioValue,
            };
            if (report.has_vpn()) {
                capabilityFields.push_back(text("vpn"));
                capabilityFields.push_back(ruvia::pg_expr::jsonb_build_object({ text("supportsVpn"), ruvia::db_expr::value(report.vpn().supports_vpn()).cast(ruvia::db_data_type::boolean), text("wireguardVersion"), text(report.vpn().wireguard_version()), text("agentVersion"), text(report.vpn().agent_version()), text("publicKey"), text(vpnPublicKey) }));
            }
            // The report replaces this section in full. Missing or invalid data no longer authorizes network presets.
            const auto withoutManagedNetwork = capabilityColumn - text("managedNetwork");
            auto updatedCapability = withoutManagedNetwork;
            if (const auto reported = report.has_managed_network() ? managedNetwork(report.managed_network()) : std::nullopt) {
                using Type = ruvia::db_data_type;
                const auto version = ruvia::pg_expr::json_get(capabilityColumn, "networkConfigVersion");
                const auto minimum = ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::value(service::message::edge::managed_network::kConfigVersion).cast(Type::big_int) });
                const auto negotiatedManagedNetwork = ruvia::pg_expr::json_text_equals(capabilityColumn, "networkConfig", "true") &&
                    (ruvia::db_expr::call("jsonb_typeof", { version }) == "number") && (version >= minimum);
                const auto managed = ruvia::pg_expr::jsonb_build_object({
                    text("managedNetwork"),
                    ruvia::db_expr::value(ruvia::to_json(*reported)).cast(Type::jsonb),
                });
                updatedCapability = ruvia::db_expr::case_when(
                    { { negotiatedManagedNetwork, ruvia::pg_expr::json_concat(withoutManagedNetwork, managed) } },
                    withoutManagedNetwork
                );
            }
            const auto proposed = ruvia::pg_expr::json_concat(updatedCapability, ruvia::pg_expr::jsonb_build_object(capabilityFields));
            const auto lastReport = ruvia::pg_expr::json_get_text(capabilityColumn, "reportReceivedAtMs").cast(db_data_type::big_int);
            const auto newSession = ruvia::pg_expr::json_get_text(capabilityColumn, "reportEpoch").is_distinct_from(text(epoch));
            const auto lastSequence = ruvia::pg_expr::json_get_text(capabilityColumn, "reportSequence").cast(db_data_type::numeric);
            const auto incoming = db_expr::value(sequence).cast(db_data_type::numeric);
            const auto vpnChanged = newSession || ruvia::pg_expr::json_path_text(capabilityColumn, { "vpn", "supportsVpn" }).is_distinct_from(text("true")) ||
                ruvia::pg_expr::json_path_text(capabilityColumn, { "vpn", "publicKey" }).is_distinct_from(text(vpnPublicKey));
            // A later receive timestamp cannot supersede a higher sequence from
            // the same session. Compare the business fields before merging the cursor.
            auto current = transaction.repository<Node>().query_builder();
            current.select({
                               { "replay", !newSession && lastSequence.is_not_distinct_from(incoming) },
                               { "changed", capabilityColumn.is_distinct_from(proposed) },
                               { "vpn_changed", vpnChanged },
                           })
                .where(Node::column<"id">() == nodeId)
                .and_where(Node::column<"last_seen_at">().is_null() || Node::column<"last_seen_at">().to_expr() <= receivedTimestamp(receivedAtMs))
                .and_where(lastReport.is_null() || lastReport <= receivedAtMs)
                .and_where(newSession || lastSequence.is_null() || lastSequence <= incoming)
                .lock({ .mode_ = ruvia::db_row_lock::update });
            const auto delta = co_await current.get_first<persistence::CapabilityDelta>();
            if (!delta) {
                co_return Result::Stale;
            }
            if (delta->get<"replay">()) {
                // A crash after commit may still have interrupted config restoration.
                co_return Result::Unchanged;
            }

            const auto node = uuid(nodeId);
            const auto nullable = [](std::string_view value) {
                return db_expr::null_if(db_expr::value(value), db_expr::value(""));
            };
            const std::array interfaceColumns{ Interface::column<"node_id">().name(), Interface::column<"name">().name(), Interface::column<"display_name">().name(), Interface::column<"mac">().name(), Interface::column<"is_up">().name(), Interface::column<"is_bridge">().name(), Interface::column<"ipv4">().name(), Interface::column<"prefix_length">().name(), Interface::column<"gateway">().name(), Interface::column<"bridge_ports">().name() };
            const bool interfacesChanged = co_await syncInventory<Interface, "name">(transaction, nodeId, report.interfaces(), interfaceColumns, [&node, nullable](ruvia::db_values_builder& values, const pb::InterfaceCapability& item) -> std::string_view {
                values.row({
                    node,
                    db_expr::value(item.name()),
                    db_expr::value(item.display_name()),
                    db_expr::null_if(db_expr::value(mac(item)), db_expr::value("")),
                    boolean(item.up()),
                    boolean(item.bridge()),
                    nullable(item.ipv4()),
                    reportedPrefix(item.prefix_length()),
                    nullable(item.gateway()),
                    db_expr::value(jsonArray(item.bridge_ports())).cast(db_data_type::jsonb),
                });
                return item.name();
            });
            const std::array networkColumns{ Network::column<"node_id">().name(), Network::column<"name">().name(), Network::column<"address_mode">().name(), Network::column<"device">().name(), Network::column<"is_up">().name(), Network::column<"is_bridge">().name(), Network::column<"ipv4">().name(), Network::column<"prefix_length">().name(), Network::column<"gateway">().name(), Network::column<"bridge_ports">().name(), Network::column<"dhcp_server">().name() };
            const bool networksChanged = co_await syncInventory<Network, "name">(transaction, nodeId, report.networks(), networkColumns, [&node, nodeId, nullable](ruvia::db_values_builder& values, const pb::NetworkCapability& item) -> std::string_view {
                if (item.mode() == pb::NETWORK_ADDRESS_STATIC && !service::utils::network::networkCidr(item.ipv4(), item.prefix_length())) {
                    LOG_WARN << "invalid static IPv4 report from EdgeNode " << nodeId << " on " << item.name();
                }
                values.row({
                    node,
                    db_expr::value(item.name()),
                    db_expr::value(addressMode(item.mode())),
                    db_expr::value(item.device()),
                    boolean(item.up()),
                    boolean(item.bridge()),
                    nullable(item.ipv4()),
                    reportedPrefix(item.prefix_length()),
                    nullable(item.gateway()),
                    db_expr::value(jsonArray(item.bridge_ports())).cast(db_data_type::jsonb),
                    (item.has_dhcp_server() ? db_expr::value(item.dhcp_server()) : db_expr::null()).cast(db_data_type::boolean),
                });
                return item.name();
            });
            const std::array serialColumns{ Serial::column<"node_id">().name(), Serial::column<"path">().name(), Serial::column<"display_name">().name(), Serial::column<"available">().name(), Serial::column<"rs485">().name() };
            const bool serialChanged = co_await syncInventory<Serial, "path">(transaction, nodeId, report.serial_ports(), serialColumns, [&node](ruvia::db_values_builder& values, const pb::SerialCapability& item) -> std::string_view {
                values.row({ node, db_expr::value(item.path()), db_expr::value(item.display_name()), boolean(item.available()), boolean(item.rs485()) });
                return item.path();
            });

            const auto cursor = ruvia::pg_expr::jsonb_build_object({
                text("reportReceivedAtMs"),
                db_expr::value(receivedAtMs).cast(db_data_type::big_int),
                text("reportEpoch"),
                text(epoch),
                text("reportSequence"),
                text(sequence),
            });
            const bool changed = delta->get<"changed">();
            auto capabilityBuilder = transaction.repository<Node>().update_builder();
            capabilityBuilder.set(Node::column<"capability">().set(ruvia::pg_expr::json_concat(changed ? proposed : capabilityColumn, cursor)))
                .where(Node::column<"id">() == nodeId);
            if (changed) {
                capabilityBuilder.set(Node::column<"updated_at">().set_now());
            }
            (void)co_await capabilityBuilder.execute();
            const bool notifyVpn = report.has_vpn() && report.vpn().supports_vpn() && !vpnPublicKey.empty() &&
                (networksChanged || delta->get<"vpn_changed">() || co_await vpnNeedsRetry(transaction, nodeId, epoch, vpnPublicKey));
            if (notifyVpn) {
                service::message::vpn::EdgeCapability capability;
                capability.set<"nodeId">(nodeId).set<"publicKey">(vpnPublicKey).set<"sessionEpoch">(epoch);
                co_await enqueueVpn(context, transaction, nodeId, service::message::vpn::kEdgeCapabilityOperation, service::message::rpc::encode(capability));
            }
            co_return changed || interfacesChanged || networksChanged || serialChanged || notifyVpn ? Result::Changed : Result::Unchanged;
        });
        if (saved == Result::Changed) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
        if (saved != Result::Stale) {
            (void)co_await ConfigService::requeueIfStale(context, nodeId);
        }
    }

    static ruvia::task<void> saveNetworkResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::NetworkConfigResult& result
    ) {
        if (result.request_id().size() != 16) {
            co_return;
        }
        const auto id = service::common::uuidText(result.request_id());
        const std::string status = result.success() ? "succeeded" : "failed";
        const std::string json = "{\"message\":" + service::utils::jsonQuoted(result.message()) +
            ",\"rolled_back\":" +
            (result.rolled_back() ? "true" : "false") + "}";
        auto queryBuilder = ruvia::db(context).template repository<service::edge::persistence::EdgeTaskEntity>().update_builder();
        queryBuilder.set(service::edge::persistence::EdgeTaskEntity::column<"status">().set(std::string_view(status))).set(service::edge::persistence::EdgeTaskEntity::column<"result">().set((ruvia::db_expr::value(std::string_view(json))).cast(ruvia::db_data_type::jsonb))).set(service::edge::persistence::EdgeTaskEntity::column<"updated_at">().set_now()).set(service::edge::persistence::EdgeTaskEntity::column<"completed_at">().set_now()).where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"id">().name()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"node_id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"task_type">().name()) == ruvia::db_expr::value(std::string_view{ "network" })).and_where(service::edge::persistence::EdgeTaskEntity::column<"status">().not_in({ "succeeded", "failed" }));
        if ((co_await queryBuilder.execute()).affected_rows() > 0) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
    }

    // Completes the VPN edge_task; the VPN feature projects the result onto vpn_route.
    static ruvia::task<void> saveVpnResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::VpnConfigResult& result
    ) {
        if (result.request_id().size() != 16) {
            co_return;
        }
        const auto id = service::common::uuidText(result.request_id());
        const bool applied = result.applied();
        const std::string status = applied ? "succeeded" : "failed";
        const std::string json = "{\"configVersion\":" +
            std::to_string(result.config_version()) +
            ",\"errorCode\":" + service::utils::jsonQuoted(result.error_code()) +
            ",\"errorMessage\":" + service::utils::jsonQuoted(result.error_message()) + "}";
        co_await ruvia::db(context).in_transaction([&context, nodeId, &id, &status, &json, applied, &result](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            using Task = service::edge::persistence::EdgeTaskEntity;
            using service::common::database::uuid;
            auto transition = transaction.repository<Task>().update_builder();
            transition.set(Task::column<"status">().set(std::string_view(status)))
                .set(Task::column<"result">().set(ruvia::db_expr::value(json).cast(ruvia::db_data_type::jsonb)))
                .set(Task::column<"updated_at">().set_now())
                .set(Task::column<"completed_at">().set_now())
                .where(Task::column<"id">().to_expr() == uuid(id))
                .and_where(Task::column<"node_id">().to_expr() == uuid(nodeId))
                .and_where(Task::column<"task_type">() == "vpn")
                .and_where(Task::column<"status">().not_in({ "succeeded", "failed" }));
            (void)co_await transition.execute();
            const auto request = Task::column<"request">().to_expr();
            auto completedBuilder = transaction.repository<Task>().query_builder();
            completedBuilder.select({ { "peer_id", ruvia::pg_expr::json_get_text(request, "peerId") }, { "enabled", ruvia::pg_expr::json_get_text(request, "enabled") }, { "config_version", ruvia::pg_expr::json_get_text(request, "configVersion") } })
                .where(Task::column<"id">().to_expr() == uuid(id))
                .and_where(Task::column<"node_id">().to_expr() == uuid(nodeId))
                .and_where(Task::column<"task_type">() == "vpn")
                .and_where(Task::column<"status">() == std::string_view(status));
            // Legacy requests without a valid revision are ignored before decoding
            // enabled. For a valid revision malformed booleans must still fail.
            const auto rows = co_await completedBuilder.get_raw_many();
            for (const auto& row : rows) {
                const auto configVersion = row.at("config_version").try_as<std::int64_t>().value_or(std::nullopt);
                if (!configVersion) {
                    continue;
                }
                service::message::vpn::EdgeConfigResult event;
                event.set<"peerId">(row.at("peer_id").as<std::string_view>().value_or(std::string_view{}))
                    .set<"configVersion">(*configVersion)
                    .set<"enabled">(row.at("enabled").as<bool>().value_or(true))
                    .set<"applied">(applied)
                    .set<"errorMessage">(std::string_view(result.error_message()));
                co_await enqueueVpn(context, transaction, nodeId, service::message::vpn::kEdgeConfigResultOperation, service::message::rpc::encode(event));
            }
        });
        co_await service::live::notifyOutboxIfWorker(context);
    }

    static ruvia::task<void> saveFirmwareResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::FirmwareUpdateResult& result
    ) {
        if (result.request_id().size() != 16) {
            co_return;
        }
        const auto id = service::common::uuidText(result.request_id());
        std::string status = "running";
        bool completed = false;
        if (result.state() == pb::FIRMWARE_UPDATE_ACCEPTED) {
            status = "accepted";
        } else if (result.state() == pb::FIRMWARE_UPDATE_FAILED) {
            status = "failed";
            completed = true;
        }
        std::string state = "running";
        if (result.state() == pb::FIRMWARE_UPDATE_ACCEPTED) {
            state = "accepted";
        } else if (result.state() == pb::FIRMWARE_UPDATE_DOWNLOADING) {
            state = "downloading";
        } else if (result.state() == pb::FIRMWARE_UPDATE_VERIFYING) {
            state = "verifying";
        } else if (result.state() == pb::FIRMWARE_UPDATE_FLASHING) {
            state = "flashing";
        } else if (result.state() == pb::FIRMWARE_UPDATE_FAILED) {
            state = "failed";
        }
        const std::string json =
            "{\"state\":\"" + state + "\",\"message\":\"" +
            service::utils::jsonEscape(result.message()) +
            "\",\"progressPercent\":" + std::to_string(result.progress_percent()) +
            ",\"downloadedBytes\":" + std::to_string(result.downloaded_bytes()) +
            ",\"totalBytes\":" + std::to_string(result.total_bytes()) + "}";
        auto queryBuilder = ruvia::db(context).template repository<service::edge::persistence::EdgeTaskEntity>().update_builder();
        queryBuilder.set(service::edge::persistence::EdgeTaskEntity::column<"status">().set(std::string_view(status))).set(service::edge::persistence::EdgeTaskEntity::column<"result">().set((ruvia::db_expr::value(std::string_view(json))).cast(ruvia::db_data_type::jsonb))).set(service::edge::persistence::EdgeTaskEntity::column<"updated_at">().set_now()).set(service::edge::persistence::EdgeTaskEntity::column<"completed_at">().set(ruvia::db_expr::case_when({ { (ruvia::db_expr::value(completed)).cast(ruvia::db_data_type::boolean), ruvia::db_expr::now() } }, ruvia::db_expr::null()))).where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"id">().name()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"node_id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"task_type">().name()) == ruvia::db_expr::value(std::string_view{ "firmware" })).and_where(service::edge::persistence::EdgeTaskEntity::column<"status">().not_in({ "succeeded", "failed" }));
        const auto updated = co_await queryBuilder.execute();
        if (updated.affected_rows() != 0) {
            co_await service::live::notifyOutboxIfWorker(context);
            if (completed) {
                scheduleFirmwareCleanup(context);
            }
        }
    }

    static ruvia::task<void> saveModemResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::ModemControlResult& result
    ) {
        if (result.request_id().size() != 16) {
            co_return;
        }
        const auto id = service::common::uuidText(result.request_id());
        std::string status = "running";
        bool completed = false;
        if (result.state() == pb::MODEM_CONTROL_ACCEPTED) {
            status = "accepted";
        } else if (result.state() == pb::MODEM_CONTROL_SUCCEEDED) {
            status = "succeeded";
            completed = true;
        } else if (result.state() == pb::MODEM_CONTROL_FAILED) {
            status = "failed";
            completed = true;
        }
        const std::string json = "{\"message\":" + service::utils::jsonQuoted(result.message()) +
            ",\"apn\":" + service::utils::jsonQuoted(result.apn()) + "}";
        auto queryBuilder = ruvia::db(context).template repository<service::edge::persistence::EdgeTaskEntity>().update_builder();
        queryBuilder.set(service::edge::persistence::EdgeTaskEntity::column<"status">().set(std::string_view(status))).set(service::edge::persistence::EdgeTaskEntity::column<"result">().set((ruvia::db_expr::value(std::string_view(json))).cast(ruvia::db_data_type::jsonb))).set(service::edge::persistence::EdgeTaskEntity::column<"updated_at">().set_now()).set(service::edge::persistence::EdgeTaskEntity::column<"completed_at">().set(ruvia::db_expr::case_when({ { (ruvia::db_expr::value(completed)).cast(ruvia::db_data_type::boolean), ruvia::db_expr::now() } }, ruvia::db_expr::null()))).where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"id">().name()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"node_id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"task_type">().name()) == ruvia::db_expr::value(std::string_view{ "modem" })).and_where(service::edge::persistence::EdgeTaskEntity::column<"status">().not_in({ "succeeded", "failed" }));
        if ((co_await queryBuilder.execute()).affected_rows() > 0) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
    }

    static ruvia::task<void> savePlatformResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::PlatformConfigResult& result
    ) {
        if (result.request_id().size() != 16) {
            co_return;
        }
        const auto id = service::common::uuidText(result.request_id());
        const std::string status = result.success() ? "succeeded" : "failed";
        const std::string json = "{\"message\":" + service::utils::jsonQuoted(result.message()) + "}";
        ruvia::db_query transitioned;
        transitioned.update(service::edge::persistence::EdgeTaskEntity::table_name())
            .set(service::edge::persistence::EdgeTaskEntity::column<"status">().set(std::string_view(status)))
            .set(service::edge::persistence::EdgeTaskEntity::column<"result">().set((ruvia::db_expr::value(std::string_view(json))).cast(ruvia::db_data_type::jsonb)))
            .set(service::edge::persistence::EdgeTaskEntity::column<"updated_at">().set_now())
            .set(service::edge::persistence::EdgeTaskEntity::column<"completed_at">().set_now())
            .where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"id">().name()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"node_id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
            .and_where(service::edge::persistence::EdgeTaskEntity::column<"task_type">().in({ "platform_upsert", "platform_delete" }))
            .and_where(service::edge::persistence::EdgeTaskEntity::column<"status">().not_in({ "succeeded", "failed" }))
            .returning({ ruvia::pg_expr::json_get_text(service::edge::persistence::EdgeTaskEntity::column<"request">().to_expr(), "platform_id").cast(ruvia::db_data_type::uuid).as("platform_id"), ruvia::db_expr::column(service::edge::persistence::EdgeTaskEntity::column<"task_type">().name()) });

        ruvia::pg_query updated;
        const auto removePlatform = ruvia::db_expr::value(result.success()).cast(ruvia::db_data_type::boolean).is_true() &&
            (ruvia::db_expr::table_column("task", "task_type") == ruvia::db_expr::value("platform_delete"));
        updated.update(service::edge::persistence::EdgeNodePlatformEntity::table_name(), "target")
            .set(service::edge::persistence::EdgeNodePlatformEntity::column<"status">().set(ruvia::pg_expr::jsonb_build_object({ service::common::database::text("state"), service::common::database::text(result.success() ? "applied" : "failed"), service::common::database::text("message"), service::common::database::text(result.message()) })))
            .set(service::edge::persistence::EdgeNodePlatformEntity::column<"updated_at">().set_now())
            .update_from("transitioned", "task")
            .where(service::edge::persistence::EdgeNodePlatformEntity::column<"node_id">("target").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
            .and_where(service::edge::persistence::EdgeNodePlatformEntity::column<"platform_id">("target").to_expr() == ruvia::db_expr::table_column("task", "platform_id"))
            .and_where(!removePlatform)
            .returning({ service::edge::persistence::EdgeNodePlatformEntity::column<"platform_id">("target").to_expr() });

        auto cleanupBuilder = ruvia::db(context).template repository<service::edge::persistence::EdgeNodePlatformEntity>().delete_builder("target");
        ruvia::pg_write_query_builder(cleanupBuilder.with("transitioned", transitioned).with("updated", updated.query())).delete_using_cte("transitioned", "task").builder().where(removePlatform).and_where(service::edge::persistence::EdgeNodePlatformEntity::column<"node_id">("target").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).and_where(service::edge::persistence::EdgeNodePlatformEntity::column<"platform_id">("target").to_expr() == ruvia::db_expr::table_column("task", "platform_id"));
        (void)co_await cleanupBuilder.execute();
        co_await service::live::notifyOutboxIfWorker(context);
    }

    static ruvia::task<void> saveConfigApplied(ruvia::web_worker_context& context, std::string_view nodeId, const pb::ConfigApplied& result) {
        if (result.revision() == 0 || result.revision() > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) ||
            result.sha256().size() != ruvia::sha256_digest_size) {
            co_return;
        }
        using Node = service::edge::persistence::EdgeNodeEntity;
        using Revision = service::edge::persistence::EdgeConfigRevisionEntity;
        using ruvia::db_data_type;
        using ruvia::db_expr;
        using service::common::database::uuid;
        const auto digest = ruvia::encode_lower_hex(result.sha256());
        const auto revisionValue = db_expr::value(static_cast<std::int64_t>(result.revision())).cast(db_data_type::big_int);
        ruvia::db_query applied;
        applied.update(Revision::table_name())
            .set(Revision::column<"status">().set("applied"))
            .set(Revision::column<"message">().set(""))
            .set(Revision::column<"completed_at">().set_now())
            .where(Revision::column<"node_id">().to_expr() == uuid(nodeId))
            .and_where(Revision::column<"revision">().to_expr() == revisionValue)
            .and_where(Revision::column<"sha256">().to_expr() == std::string_view(digest))
            .returning({ Revision::column<"node_id">().to_expr() });

        const auto status = Node::column<"status">().to_expr();
        const auto desired = config::detail::configVersion(status, "desiredVersion");
        const auto matches = desired == revisionValue;
        const auto configWithActive = ruvia::pg_expr::jsonb_set(status, { "config", "activeVersion" }, ruvia::db_expr::call("to_jsonb", { revisionValue }));
        const auto configWithState = ruvia::pg_expr::jsonb_set(configWithActive, { "config", "state" }, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::case_when({ { matches, service::common::database::text("applied") } }, config::detail::configState(status)) }));
        const auto configWithMessage = ruvia::pg_expr::jsonb_set(configWithState, { "config", "message" }, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::case_when({ { matches, service::common::database::text("") } }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), ruvia::db_expr::value(std::string_view{}) })) }));
        // A receipt can affect node state only if the revision update matched.
        auto nodeBuilder = ruvia::db(context).template repository<Node>().update_builder();
        ruvia::pg_write_query_builder(nodeBuilder.with("applied", applied)
                                          .set(Node::column<"status">().set(configWithMessage))
                                          .set(Node::column<"updated_at">().set_now()))
            .update_from_cte("applied")
            .builder()
            .where(Node::column<"id">().to_expr() == db_expr::table_column("applied", "node_id"))
            .and_where(config::detail::configVersion(status, "activeVersion") <= revisionValue);
        (void)co_await nodeBuilder.execute();
        co_await service::live::notifyOutboxIfWorker(context);
    }

    static ruvia::task<void> saveConfigRejected(ruvia::web_worker_context& context, std::string_view nodeId, const pb::ConfigRejected& result) {
        if (result.revision() == 0) {
            co_return;
        }
        const std::string message = result.code() + ": " + result.message();
        auto revisionBuilder = ruvia::db(context).template repository<service::edge::persistence::EdgeConfigRevisionEntity>().update_builder();
        revisionBuilder.set(service::edge::persistence::EdgeConfigRevisionEntity::column<"status">().set(std::string_view{ "rejected" })).set(service::edge::persistence::EdgeConfigRevisionEntity::column<"message">().set(std::string_view(message))).set(service::edge::persistence::EdgeConfigRevisionEntity::column<"completed_at">().set_now()).where(ruvia::db_expr::column(service::edge::persistence::EdgeConfigRevisionEntity::column<"node_id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::edge::persistence::EdgeConfigRevisionEntity::column<"revision">().name()) == ruvia::db_expr::value(static_cast<std::int64_t>(result.revision())).cast(ruvia::db_data_type::big_int));
        (void)co_await revisionBuilder.execute();

        const auto status = ruvia::db_expr::column(service::edge::persistence::EdgeNodeEntity::column<"status">().name());
        const auto revisionValue = (ruvia::db_expr::value(static_cast<std::int64_t>(result.revision()))).cast(ruvia::db_data_type::big_int);
        const auto matches = config::detail::configVersion(status, "desiredVersion") == revisionValue;
        const auto state = ruvia::db_expr::case_when(
            { { matches, (ruvia::db_expr::value(std::string_view{ "rejected" })).cast(ruvia::db_data_type::text) } },
            config::detail::configState(status)
        );
        const auto messageValue = ruvia::db_expr::case_when(
            { { matches, (ruvia::db_expr::value(std::string_view(message))).cast(ruvia::db_data_type::text) } },
            ruvia::db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), ruvia::db_expr::value(std::string_view{}) })
        );
        const auto statusWithState = ruvia::pg_expr::jsonb_set(status, { "config", "state" }, ruvia::db_expr::call("to_jsonb", { state }));
        auto nodeBuilder = ruvia::db(context).template repository<service::edge::persistence::EdgeNodeEntity>().update_builder();
        nodeBuilder.set(service::edge::persistence::EdgeNodeEntity::column<"status">().set(ruvia::pg_expr::jsonb_set(statusWithState, { "config", "message" }, ruvia::db_expr::call("to_jsonb", { messageValue })))).set(service::edge::persistence::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::edge::persistence::EdgeNodeEntity::column<"id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
        (void)co_await nodeBuilder.execute();
        co_await service::live::notifyOutboxIfWorker(context);
    }

  public:
    static pb::TelemetryRecord assembleTelemetryParts(const std::vector<pb::TelemetryRecord>& parts) {
        if (parts.empty() || parts.size() > 256) {
            throw std::runtime_error("invalid telemetry upload part count");
        }
        auto result = parts.front();
        result.set_record_id(result.report_id());
        result.clear_values();
        result.clear_raw_payloads();
        result.clear_raw_requests();
        result.clear_raw_packet_ids();
        std::set<std::string> elements;
        std::size_t rawBytes = 0;
        for (std::size_t index = 0; index < parts.size(); ++index) {
            const auto& part = parts[index];
            if (part.part_index() != index || part.part_count() != parts.size() ||
                part.report_id() != result.report_id() || part.device_id() != result.device_id() ||
                part.endpoint_id() != result.endpoint_id() || part.protocol() != result.protocol() ||
                part.observed_at_ms() != result.observed_at_ms() ||
                part.function_code() != result.function_code() || part.function_name() != result.function_name() ||
                part.direction() != result.direction() || part.model_id() != result.model_id() ||
                part.configuration_sha256() != result.configuration_sha256()) {
                throw std::runtime_error("inconsistent telemetry upload parts");
            }
            for (const auto& value : part.values()) {
                if (!elements.insert(value.element_id()).second) {
                    throw std::runtime_error("duplicate element in telemetry upload");
                }
                *result.add_values() = value;
            }
            for (const auto& raw : part.raw_payloads()) {
                rawBytes += raw.size();
                if (raw.empty() || raw.size() > 4112 || rawBytes > 147456 ||
                    result.raw_payloads_size() >= 4095) {
                    throw std::runtime_error("invalid telemetry original frame array");
                }
                result.add_raw_payloads(raw);
            }
            if ((parts.front().raw_requests_size() != 0) != (part.raw_requests_size() != 0) ||
                (part.raw_requests_size() != 0 &&
                 (part.raw_requests_size() != part.raw_payloads_size() || part.values_size() != 0))) {
                throw std::runtime_error("inconsistent telemetry business exchange parts");
            }
            for (const auto& request : part.raw_requests()) {
                rawBytes += request.size();
                if (request.size() > 4096 || rawBytes > 147456) {
                    throw std::runtime_error("invalid telemetry business request");
                }
                result.add_raw_requests(request);
            }
            if (part.raw_packet_ids_size() != 0 && part.raw_packet_ids_size() != part.raw_payloads_size()) {
                throw std::runtime_error("original packet ID count mismatch");
            }
            for (const auto& id : part.raw_packet_ids()) {
                if (id.size() != 16) {
                    throw std::runtime_error("invalid original packet ID");
                }
                result.add_raw_packet_ids(id);
            }
        }
        if (result.raw_payloads().empty()) {
            throw std::runtime_error("telemetry upload has no original frames");
        }
        result.clear_report_id();
        result.clear_part_count();
        result.clear_part_index();
        return result;
    }

    template <typename Redis>
    static ruvia::task<std::optional<pb::TelemetryRecord>> storeTelemetryPart(
        const Redis& redis,
        std::string_view nodeId,
        const pb::TelemetryRecord& record
    ) {
        if (record.report_id().size() != 16 || record.record_id().size() != 16 ||
            record.device_id().size() != 16 || record.part_count() == 0 ||
            record.part_count() > 256 || record.part_index() >= record.part_count() ||
            (record.protocol() != pb::PROTOCOL_SL651 && record.protocol() != pb::PROTOCOL_MODBUS &&
             record.protocol() != pb::PROTOCOL_S7 && record.protocol() != pb::PROTOCOL_MC &&
             record.protocol() != pb::PROTOCOL_FINS && record.protocol() != pb::PROTOCOL_DLT645 && record.protocol() != pb::PROTOCOL_EXTERNAL_IO) ||
            record.ByteSizeLong() > 14000) {
            throw std::runtime_error("invalid telemetry upload part");
        }
        const persistence::TelemetryUploadRecord stored{ std::string(nodeId),
                                                         service::common::uuidText(record.device_id()),
                                                         service::common::uuidText(record.report_id()) };
        auto metadata = record;
        metadata.clear_record_id();
        metadata.clear_values();
        metadata.clear_raw_payloads();
        metadata.clear_raw_requests();
        metadata.clear_raw_packet_ids();
        metadata.clear_part_index();
        const auto signature = metadata.SerializeAsString();
        const auto wire = record.SerializeAsString();
        const auto index = std::to_string(record.part_index());
        const auto count = std::to_string(record.part_count());
        const auto key = stored.key();
        const std::string_view keys[]{ key };
        const std::string_view args[]{ signature, index, count, wire };
        static const ruvia::redis_script script{ persistence::kStoreTelemetryPartScript };
        const auto reply = co_await redis.eval_script(script, keys, args);
        if (reply.kind() == ruvia::redis_value::kind_type::integer && reply.integer() == 0) {
            co_return std::nullopt;
        }
        if (reply.kind() != ruvia::redis_value::kind_type::array) {
            service::utils::redis::throwValue("store telemetry upload", reply);
        }
        std::vector<pb::TelemetryRecord> parts;
        for (const auto& item : reply.array()) {
            if (!item.is_string()) {
                throw std::runtime_error("invalid stored telemetry part");
            }
            auto& part = parts.emplace_back();
            if (!part.ParseFromString(std::string(item.string()))) {
                throw std::runtime_error("corrupt stored telemetry part");
            }
        }
        co_return assembleTelemetryParts(parts);
    }

    template <typename Redis>
    static ruvia::task<void> finishTelemetryUploads(
        const Redis& redis,
        const std::vector<persistence::TelemetryUploadRecord>& uploads
    ) {
        for (const auto& upload : uploads) {
            const auto key = upload.key();
            const std::string_view keys[]{ key };
            static const ruvia::redis_script script{ persistence::kFinishTelemetryUploadScript };
            const auto reply = co_await redis.eval_script(script, keys);
            if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() != 1) {
                service::utils::redis::throwValue("finish telemetry upload", reply);
            }
        }
    }

    static void collectTelemetry(const metadata::Catalog& catalog, std::string_view nodeId, std::int64_t receivedAtMs, const pb::TelemetryBatch& batch, std::vector<service::message::ParsedDeviceMessage>& messages, const std::vector<pb::ConfigItem>& parsingItems = {}, const std::map<std::string, service::configuration::DerivedConfiguration>& calculations = {}) {
        const auto node = catalog.find(std::string(nodeId));
        if (node == catalog.end()) {
            return;
        }
        for (const auto& record : batch.records()) {
            if (record.record_id().size() != 16 || record.device_id().size() != 16) {
                continue;
            }
            const auto deviceId = service::common::uuidText(record.device_id());
            const auto device = node->second.find(deviceId);
            if (device == node->second.end()) {
                continue;
            }
            message::ParsedDeviceMessage parsed;
            if (record.model_id().size() == 16) {
                parsed.modelId = service::common::uuidText(record.model_id());
            } else if (!record.model_id().empty()) {
                throw std::runtime_error("invalid edge telemetry model reference");
            }
            parsed.messageId = service::common::uuidText(record.record_id());
            parsed.acquisitionId = parsed.messageId;
            parsed.causationId = parsed.messageId;
            parsed.linkId = device->second.linkId;
            parsed.deviceId = deviceId;
            parsed.deviceCode = device->second.deviceCode;
            parsed.protocol = protocol::TelemetryValues::protocolName(record.protocol());
            if (parsed.protocol.empty()) {
                parsed.protocol = device->second.protocol;
            }
            parsed.connectionId = std::string(nodeId);
            parsed.occurredAtMs = receivedAtMs;
            parsed.observedAtMs = record.observed_at_ms();
            parsed.storagePolicy = device->second.storagePolicy;
            parsed.storageIntervalSeconds = device->second.storageIntervalSeconds;
            parsed.onlineWindowMs = device->second.onlineWindowMs;
            parsed.source = record.derived_update() ? "derived" : "edge";
            if (record.protocol() == pb::PROTOCOL_EXTERNAL_IO) {
                if (record.values_size() > 15 || record.raw_requests_size() || record.raw_payloads_size() || record.derived_update() || record.model_id().size() != 16 || record.observed_at_ms() <= 0) {
                    throw std::runtime_error("invalid external IO telemetry");
                }
                const auto calculation = calculations.find(deviceId);
                const std::size_t expectedSources = device->second.protocol == "ExternalIO" ? 1 : 2;
                if (calculation == calculations.end() || calculation->second.sources.size() != expectedSources) {
                    throw std::runtime_error("external IO configuration is unavailable");
                }
                const auto parsedIoConfig = ruvia::json_value::parse(calculation->second.sources.back());
                if (!parsedIoConfig.has_value()) {
                    throw std::runtime_error("invalid external IO configuration");
                }
                const auto& ioConfig = parsedIoConfig.value();
                const auto policy = ioConfig.get<ruvia::model_string>("storagePolicy").take_value();
                if (!policy || (policy->view() != "report" && policy->view() != "change")) {
                    throw std::runtime_error("invalid external IO storage policy");
                }
                parsed.storagePolicy = policy->view();
                parsed.storageIntervalSeconds = metadata::storageIntervalSeconds(ioConfig);
                std::map<std::string, std::string, std::less<>> units;
                const auto configuredPoints = ioConfig.get<ruvia::json_value>("points").take_value();
                if (!configuredPoints) {
                    throw std::runtime_error("external IO points are unavailable");
                }
                (void)configuredPoints->for_each_element([&](const ruvia::json_value& configuredPoint) {
                    const auto id = configuredPoint.get<ruvia::model_string>("id").take_value();
                    const auto kind = configuredPoint.get<ruvia::model_string>("kind").take_value();
                    if (id && kind && kind->view() == "AI") {
                        const auto unit = configuredPoint.get<ruvia::model_string>("unit").take_value();
                        units.emplace(std::string(id->view()), unit && !unit->view().empty() ? std::string(unit->view()) : "uA");
                    }
                    return true;
                });
                auto verified = record;
                std::set<std::string> seen;
                for (auto& point : *verified.mutable_values()) {
                    const auto binding = std::find_if(parsingItems.begin(), parsingItems.end(), [&](const pb::ConfigItem& item) {
                        return item.has_external_io() && item.external_io().device_id() == record.device_id() && item.external_io().model_id() == record.model_id() && item.external_io().point_id() == point.element_id();
                    });
                    if (binding == parsingItems.end() || !seen.insert(point.element_id()).second || point.derived()) {
                        throw std::runtime_error("external IO point is not bound to this device and node");
                    }
                    const auto& config = binding->external_io();
                    if (config.kind() == pb::EXTERNAL_IO_AI) {
                        const auto desired = units.find(point.element_id());
                        if (desired == units.end() || (desired->second != "uA" && desired->second != "mA") || config.unit() != "mA") {
                            throw std::runtime_error("external IO current unit mismatch");
                        }
                        if (point.has_value()) {
                            if (point.value().kind() != pb::VALUE_DOUBLE || point.value().value_case() != pb::ScalarValue::kDoubleValue || !std::isfinite(point.value().double_value())) {
                                throw std::runtime_error("external IO scalar type mismatch");
                            }
                            if (desired->second == "uA") {
                                const double scaled = point.value().double_value() * 1000.0;
                                const double rounded = std::round(scaled);
                                if (!std::isfinite(scaled) || std::abs(scaled - rounded) > 0.000001 ||
                                    rounded <= static_cast<double>(std::numeric_limits<std::int64_t>::min()) ||
                                    rounded >= static_cast<double>(std::numeric_limits<std::int64_t>::max())) {
                                    throw std::runtime_error("external IO current cannot be represented in the configured unit");
                                }
                                auto* value = point.mutable_value();
                                value->set_kind(pb::VALUE_SIGNED);
                                value->set_signed_value(static_cast<std::int64_t>(rounded));
                            }
                        }
                        point.set_unit(desired->second);
                    } else {
                        if (point.has_value() && (point.value().kind() != pb::VALUE_BOOL || point.value().value_case() != pb::ScalarValue::kBoolValue)) {
                            throw std::runtime_error("external IO scalar type mismatch");
                        }
                        point.set_unit(config.unit());
                    }
                    point.set_name(config.name());
                    point.set_hidden(config.hidden());
                }
                parsed.valuesJson = protocol::TelemetryValues::telemetryJson(verified);
            } else if (record.raw_requests_size() != 0) {
                const auto configured = acquisition::RawAcquisition::device(parsingItems, record.device_id());
                if (configured.linkId != device->second.linkId ||
                    (record.endpoint_id().size() == 16 && service::common::uuidText(record.endpoint_id()) != configured.linkId)) {
                    throw std::runtime_error("edge acquisition endpoint mismatch");
                }
                const auto decoded = acquisition::RawAcquisition::decode(record, configured);
                parsed.valuesJson = decoded.valuesJson;
                parsed.observedAtMs = decoded.observedAtMs;
            } else {
                parsed.valuesJson = protocol::TelemetryValues::telemetryJson(record);
            }
            if (record.raw_packet_ids_size() != 0 &&
                record.raw_packet_ids_size() != record.raw_payloads_size()) {
                throw std::runtime_error("original packet ID count mismatch");
            }
            for (int index = 0; index < record.raw_payloads_size(); ++index) {
                std::string packetId;
                if (record.raw_packet_ids_size()) {
                    const auto& id = record.raw_packet_ids(index);
                    if (id.size() != 16) {
                        throw std::runtime_error("invalid original packet ID");
                    }
                    packetId = std::string(nodeId) + ':' + service::common::uuidText(id);
                } else {
                    packetId = std::string(nodeId) + ":legacy-history:" + parsed.messageId + ':' + std::to_string(index);
                }
                if (record.raw_requests_size() && !record.raw_requests(index).empty()) {
                    const auto& request = record.raw_requests(index);
                    parsed.rawPayloads.emplace_back(request.begin(), request.end());
                    parsed.rawPacketIds.push_back(packetId + ":request");
                }
                const auto& response = record.raw_payloads(index);
                parsed.rawPayloads.emplace_back(response.begin(), response.end());
                parsed.rawPacketIds.push_back(std::move(packetId));
            }
            messages.push_back(std::move(parsed));
        }
    }

  private:
    static ruvia::task<void> saveIoState(ruvia::web_worker_context& context, std::string_view nodeId, std::uint64_t epoch, std::uint64_t sequence, const pb::ExternalIoStatus& status) {
        if (status.channels_size() > 15 || status.observed_at_ms() <= 0) {
            throw std::runtime_error("invalid IO status");
        }
        const auto lease = co_await ruvia::redis(context).get(service::message::edge::sessionKey(nodeId));
        const auto session = lease ? session_state::parse(*lease) : std::nullopt;
        if (!session || session->epoch != epoch) {
            co_return;
        }
        service::message::edge::IoSnapshot snapshot;
        ruvia::model_array<service::message::edge::IoChannelState> channels;
        std::set<std::string> names;
        for (const auto& channel : status.channels()) {
            const auto kind = channel.kind() == pb::EXTERNAL_IO_DI ? "DI" : channel.kind() == pb::EXTERNAL_IO_DO ? "DO"
                : channel.kind() == pb::EXTERNAL_IO_AI                                                           ? "AI"
                                                                                                                 : "";
            if (!*kind || channel.channel().empty() || channel.channel().size() > 16 || !names.insert(channel.channel()).second) {
                throw std::runtime_error("invalid IO channel");
            }
            auto& row = channels.emplace_back();
            row.set<"channel">(channel.channel()).set<"kind">(kind).set<"available">(channel.available()).set<"controllable">(channel.controllable() && channel.kind() == pb::EXTERNAL_IO_DO);
            if (channel.available()) {
                if (channel.kind() == pb::EXTERNAL_IO_AI) {
                    if (channel.value_case() != pb::ExternalIoChannel::kMilliamps || !std::isfinite(channel.milliamps())) {
                        throw std::runtime_error("invalid IO current");
                    }
                    char buffer[64];
                    const auto result = std::to_chars(buffer, buffer + sizeof(buffer), channel.milliamps());
                    if (result.ec != std::errc{}) {
                        throw std::runtime_error("cannot encode IO current");
                    }
                    row.set<"value">(std::string_view(buffer, result.ptr - buffer));
                } else {
                    if (channel.value_case() != pb::ExternalIoChannel::kDigitalValue) {
                        throw std::runtime_error("invalid IO digital state");
                    }
                    row.set<"value">(channel.digital_value() ? "1" : "0");
                }
            } else if (channel.value_case() != pb::ExternalIoChannel::VALUE_NOT_SET) {
                throw std::runtime_error("unavailable IO channel has a value");
            }
        }
        snapshot.set<"channels">(std::move(channels));
        const auto json = ruvia::to_json(snapshot);
        const auto key = service::message::edge::ioStateKey(nodeId);
        const auto leaseKey = service::message::edge::sessionKey(nodeId);
        const auto topic = service::message::live::channel(context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kEdgeIo);
        const auto timestamp = std::to_string(status.observed_at_ms());
        persistence::IoStateEntity stored;
        stored.set<"sequence">(std::to_string(sequence)).set<"node_id">(nodeId).set<"session">(*lease).set<"observed_at_ms">(status.observed_at_ms()).set<"snapshot">(std::string_view(json.data(), json.size()));
        const auto document = ruvia::to_json(stored);
        const std::string_view keys[]{ key, leaseKey, topic };
        const auto order = std::to_string(sequence);
        const std::string_view args[]{ nodeId, *lease, timestamp, std::string_view(json.data(), json.size()), std::string_view(document.data(), document.size()), order };
        static const ruvia::redis_script script{ persistence::kSaveIoStateScript };
        (void)co_await ruvia::redis(context).eval_script(script, keys, args);
    }

    static ruvia::task<void> saveIoResult(ruvia::web_worker_context& context, std::string_view nodeId, const pb::CommandResult& result) {
        if (result.command_id().size() != 16 || !result.device_id().empty() || !protocol::persistableCommandResult(result.state(), result.write_ack_missing())) {
            throw std::runtime_error("invalid node IO result");
        }
        using Task = persistence::EdgeTaskEntity;
        const auto id = service::common::uuidText(result.command_id());
        std::string json;
        if (!google::protobuf::util::MessageToJsonString(result, &json).ok()) {
            throw std::runtime_error("cannot encode IO result");
        }
        auto update = ruvia::db(context).repository<Task>().update_builder();
        const auto state = protocol::commandResultDomainState(result.state(), result.write_ack_missing(), result.message());
        update.set(Task::column<"status">().set(result.write_ack_missing() ? "running" : state == "SUCCEEDED" ? "succeeded"
                                                                                                              : "failed"))
            .set(Task::column<"result">().set((ruvia::db_expr::value(json)).cast(ruvia::db_data_type::jsonb)))
            .set(Task::column<"updated_at">().set_now())
            .set(Task::column<"completed_at">().set(result.write_ack_missing() ? ruvia::db_expr::null() : ruvia::db_expr::now()))
            .where((Task::column<"id">() == id && Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() != std::string_view("succeeded") && Task::column<"status">() != std::string_view("failed")))
            .and_where(ruvia::pg_column<Task, "request">().json_text_equals("channel", result.node_io_channel()))
            .and_where(Task::column<"result">().to_expr() != ruvia::db_expr::value(json).cast(ruvia::db_data_type::jsonb));
        const auto changed = co_await update.execute();
        if (changed.affected_rows() > 0) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
    }

    static ruvia::task<void> saveCommandResult(ruvia::web_worker_context& context, const metadata::Catalog& catalog, std::string_view nodeId, std::int64_t receivedAtMs, const pb::CommandResult& result, std::string_view readbackIdBytes, std::vector<message::ParsedDeviceMessage>& telemetry) {
        if (result.command_id().size() != 16 || result.device_id().size() != 16) {
            co_return;
        }
        if (!protocol::persistableCommandResult(result.state(), result.write_ack_missing())) {
            co_return;
        }
        const auto commandId = service::common::uuidText(result.command_id());
        const auto deviceId = service::common::uuidText(result.device_id());
        const auto node = catalog.find(std::string(nodeId));
        if (node == catalog.end()) {
            co_return;
        }
        const auto device = node->second.find(deviceId);
        if (device == node->second.end()) {
            co_return;
        }
        using Operation = service::command::persistence::CommandOperationEntity;
        using Attempt = service::command::persistence::CommandAttemptEntity;
        auto operationBuilder = ruvia::db(context).template repository<Operation>().query_builder("o");
        using Model = service::configuration::persistence::ProtocolConfigEntity;
        const auto modelConfig = Model::column<"config">("m").to_expr();
        operationBuilder.select({ Operation::column<"protocol">("o").select(), { "elements", (Operation::column<"elements">("o").to_expr()).cast(ruvia::db_data_type::text) }, { "model_id", (Model::column<"id">("m").to_expr()).cast(ruvia::db_data_type::text) }, { "storage_policy", config::detail::textDefault(ruvia::pg_expr::json_get_text(modelConfig, "storagePolicy"), "report") } })
            .template join<Model>(ruvia::db_join_type::left, "m", Model::column<"id">("m") == Operation::column<"model_id">("o"))
            .template join<Attempt>(ruvia::db_join_type::inner, "a", Attempt::column<"operation_id">("a") == Operation::column<"id">("o"))
            .where(((Operation::column<"id">("o").to_expr() == ruvia::db_expr::value(commandId).cast(ruvia::db_data_type::uuid)) && (Operation::column<"device_id">("o").to_expr() == ruvia::db_expr::value(deviceId).cast(ruvia::db_data_type::uuid))) && (Attempt::column<"node_id">("a").to_expr() == ruvia::db_expr::value(nodeId)));
        operationBuilder.add_select({ { "storage_interval", config::detail::textDefault(ruvia::pg_expr::json_get_text(modelConfig, "storageIntervalSeconds"), "0") } });
        const auto operation = co_await operationBuilder.get_first<persistence::CommandReadback>();
        if (!operation) {
            co_return;
        }
        const auto& commandProtocol = operation->get<"protocol">();
        const auto domainState = protocol::commandResultDomainState(
            result.state(),
            result.write_ack_missing(),
            result.message()
        );
        const bool success = domainState == "SUCCEEDED";
        const std::string state(domainState);
        std::string reason = result.message();
        if (result.write_ack_missing()) {
            reason = "write_ack_missing";
            if (!result.message().empty()) {
                reason += ": " + result.message();
            }
        }
        const auto completedAtMs = message::effectiveObservedAt(
            result.completed_at_ms(),
            receivedAtMs
        );
        // Command status and device state are separate projections. Publish only
        // observed readback scalars through the normal telemetry consumers, also
        // for UNKNOWN/FAILED/READBACK_MISMATCH and late terminal outcomes.
        // Only readings for the submitted command may enter device telemetry.
        // Envelope decoding bounds UUID bytes but does not require exactly 16.
        pb::CommandResult verified;
        if (readbackIdBytes.size() == 16) {
            const auto parsedSubmitted = ruvia::json_value::parse(operation->get<"elements">());
            if (!parsedSubmitted.has_value()) {
                throw std::runtime_error("invalid submitted command elements");
            }
            const auto& submitted = parsedSubmitted.value();
            std::set<std::string, std::less<>> allowed;
            (void)submitted.for_each_element([&](const ruvia::json_value& element) {
                if (const auto id = element.get<ruvia::model_string>("elementId").take_value()) {
                    allowed.emplace(id->view());
                }
                return true;
            });
            for (const auto& actual : result.actual_values()) {
                if (!allowed.erase(actual.element_id()) || actual.derived() ||
                    (actual.has_value() && actual.value().value_case() == pb::ScalarValue::kDoubleValue && !std::isfinite(actual.value().double_value())) ||
                    (commandProtocol == "ExternalIO" && actual.has_value() && (actual.value().kind() != pb::VALUE_BOOL || actual.value().value_case() != pb::ScalarValue::kBoolValue))) {
                    continue;
                }
                *verified.add_actual_values() = actual;
            }
        }
        const auto modelId = operation->is_null<"model_id">() ? std::string_view{} : std::string_view(operation->get<"model_id">());
        const std::string_view modelPolicy = operation->get<"storage_policy">();
        auto readback = protocol::TelemetryValues::commandReadbackJson(verified, commandProtocol == "ExternalIO");
        if (commandProtocol == "ExternalIO" && (modelId.empty() || (modelPolicy != "report" && modelPolicy != "change"))) {
            readback.clear();
        }
        if (!readback.empty()) {
            message::ParsedDeviceMessage parsed;
            parsed.messageId = service::common::uuidText(readbackIdBytes);
            parsed.acquisitionId = parsed.messageId;
            parsed.causationId = commandId;
            parsed.linkId = device->second.linkId;
            parsed.modelId = modelId;
            parsed.deviceId = deviceId;
            parsed.deviceCode = device->second.deviceCode;
            parsed.protocol = commandProtocol;
            parsed.connectionId = nodeId;
            parsed.occurredAtMs = receivedAtMs;
            parsed.observedAtMs = completedAtMs;
            parsed.storagePolicy = commandProtocol == "ExternalIO" ? modelPolicy : std::string_view(device->second.storagePolicy);
            parsed.storageIntervalSeconds = commandProtocol == "ExternalIO" ? metadata::storageIntervalSeconds(operation->get<"storage_interval">()) : device->second.storageIntervalSeconds;
            parsed.onlineWindowMs = device->second.onlineWindowMs;
            parsed.source = "edge";
            parsed.valuesJson = std::move(readback);
            telemetry.push_back(std::move(parsed));
        }
        std::vector<message::StreamField> fields{
            { "message_id", service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()) },
            { "causation_id", commandId },
            { "command_id", commandId },
            { "device_id", deviceId },
            { "device_code", device->second.deviceCode },
            { "protocol", commandProtocol },
            { "attempt", "1" },
            { "success", success ? "1" : "0" },
            { "result_state", state },
            { "reason", reason },
            { "worker_id", "0" },
            { "created_at_ms", std::to_string(message::utcNowMilliseconds()) },
            { "completed_at_ms", std::to_string(completedAtMs) },
            { "actual_value_count", std::to_string(result.actual_values_size()) }
        };
        for (int index = 0; index < result.actual_values_size(); ++index) {
            const auto& actual = result.actual_values(index);
            const auto prefix = "actual_value_" + std::to_string(index) + "_";
            fields.push_back({ prefix + "element_id", actual.element_id() });
            fields.push_back({ prefix + "name", actual.name() });
            fields.push_back({ prefix + "kind", actual.has_value() ? protocol::TelemetryValues::scalarKind(actual.value()) : "UNSPECIFIED" });
            fields.push_back({ prefix + "value", actual.has_value() ? protocol::TelemetryValues::scalarText(actual.value()) : std::string{} });
            fields.push_back({ prefix + "unit", actual.unit() });
        }
        (void)co_await service::messaging::stream::publishAndWake(
            ruvia::redis(context),
            context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
            message::commandResultStream(),
            fields,
            std::nullopt,
            service::message::WorkerStreamTask::CommandResult,
            10000,
            context.worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId
        );
    }

    static ruvia::task<void> saveDeviceStatus(ruvia::web_worker_context& context, std::string_view nodeId, const pb::DeviceStatusReport& report) {
        std::vector<std::string> updated;
        for (const auto& status : report.devices()) {
            if (status.device_id().size() != 16) {
                continue;
            }
            const auto deviceId = service::common::uuidText(status.device_id());
            std::string clients;
            for (const auto& client : status.clients()) {
                if (!clients.empty()) {
                    clients.push_back(',');
                }
                clients += client;
            }
            const auto key = service::message::edge::deviceStatusKey(nodeId, deviceId);
            const std::vector<message::StreamField> fields{
                { "node_id", std::string(nodeId) },
                { "device_id", deviceId },
                { "state", status.state() },
                { "reason", status.reason() },
                { "client_count", std::to_string(status.client_count()) },
                { "clients", clients },
                { "last_activity_at_ms", std::to_string(status.last_activity_at_ms()) },
                { "updated_at_ms", std::to_string(service::message::utcNowMilliseconds()) }
            };
            co_await service::utils::redis::setHash(ruvia::redis(context), key, fields);
            (void)co_await ruvia::redis(context).persist(key);
            updated.push_back(deviceId);
        }
        if (!updated.empty()) {
            co_await service::telemetry::latest::publishRealtimeChange(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, updated);
        }
    }

    static ruvia::task<void> enqueueVpn(ruvia::web_worker_context& context, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view operation, std::string payload) {
        using Event = service::messaging::persistence::OutboxEventEntity;
        using service::common::database::text;
        const auto id = service::utils::nextUuid(context.worker_state<service::common::UuidV7State>());
        const std::array<std::string_view, 7> columns{ Event::column<"id">().name(), Event::column<"event_type">().name(), Event::column<"aggregate_type">().name(), Event::column<"aggregate_id">().name(), Event::column<"action">().name(), Event::column<"schema_version">().name(), Event::column<"payload">().name() };
        ruvia::db_values_builder values(columns);
        values.row({ service::common::database::uuid(id), text(operation), text(service::message::vpn::kRpcComponent), text(nodeId), text("notify"), ruvia::db_expr::value(1), ruvia::pg_expr::jsonb_build_object({ text("data"), ruvia::db_expr::value(payload).cast(ruvia::db_data_type::jsonb) }) });
        auto insert = transaction.repository<Event>().insert_builder();
        insert.insert_from(columns, values.query());
        (void)co_await insert.execute();
    }

    // A firmware task reached a terminal state: its image may expire in an hour.
    // The wakeup is recorded in this Worker's memory, so it cannot fail after the
    // commit; a restart recomputes every deadline anyway.
    static void scheduleFirmwareCleanup(ruvia::web_worker_context& context) {
        context.worker_state<gateway::FirmwareCleanupSignal>().request();
    }
};

} // namespace service::edge::projection
