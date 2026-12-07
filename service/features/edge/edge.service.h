#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <functional>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/crypto.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/database.h"
#include "service/common/derived_point.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/message_rpc.h"
#include "service/common/redis_scope.h"
#include "service/common/uuid.h"
#include "service/features/configuration/configuration.service.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.entity.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/edge.types.h"
#include "service/features/edge/projection/projection.entity.h"
#include "service/features/edge/session/session.service.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/packet_log/packet_log.service.h"
#include "service/utils/base64.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"

namespace service::edge {

// Worker-local socket targets. Redis consumption is driven by the runtime.
class SessionDispatcher final {
  public:
    using SessionWake = std::function<void()>;
    using SessionFailure = std::function<void(std::string_view)>;

    void activate(std::size_t index) {
        if (running_) {
            throw std::runtime_error("edge dispatcher is already running");
        }
        workerIndex_ = index;
        failed_ = false;
        running_ = true;
    }

    void clear() noexcept {
        running_ = false;
        sessions_.clear();
    }

    [[nodiscard]] std::size_t workerIndex() const {
        if (!workerIndex_) {
            throw std::runtime_error("edge dispatcher is not ready");
        }
        return *workerIndex_;
    }

    void registerSession(std::string nodeId, std::uint64_t epoch, SessionWake wake, SessionFailure failure = {}) {
        if (!running_ || failed_ || !wake) {
            throw std::runtime_error("edge dispatcher is not ready");
        }
        sessions_.insert_or_assign(std::move(nodeId), SessionTarget{ epoch, std::move(wake), std::move(failure) });
    }

    void unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept {
        const auto current = sessions_.find(nodeId);
        if (current != sessions_.end() && current->second.epoch == epoch) {
            sessions_.erase(current);
        }
    }

    [[nodiscard]] bool failed() const noexcept { return failed_; }

    void failSessions(std::string_view reason) noexcept {
        failed_ = true;
        for (auto& [nodeId, target] : sessions_) {
            (void)nodeId;
            try {
                if (target.failure) {
                    target.failure(reason);
                }
            } catch (const std::exception& error) {
                LOG_WARN << "edge session failure notification failed: " << error.what();
            } catch (...) {
                LOG_WARN << "edge session failure notification failed: unknown error";
            }
        }
    }

    bool deliver(std::string_view nodeId) {
        const auto current = sessions_.find(nodeId);
        if (current == sessions_.end()) {
            return true;
        }
        try {
            current->second.wake();
            return true;
        } catch (const std::exception& error) {
            LOG_WARN << "edge dispatch worker " << workerIndex() << " wake failed: " << error.what();
        } catch (...) {
            LOG_WARN << "edge dispatch worker " << workerIndex() << " wake failed: unknown error";
        }
        return false;
    }

  private:
    struct SessionTarget final {
        std::uint64_t epoch;
        SessionWake wake;
        SessionFailure failure;
    };

    std::map<std::string, SessionTarget, std::less<>> sessions_;
    std::optional<std::size_t> workerIndex_;
    bool running_ = false;
    bool failed_ = false;
};

namespace config::detail {

inline constexpr std::string_view kReplaceQueueScript = R"lua(
local incoming = tonumber(ARGV[1]) or 0
local current = tonumber(redis.call('GET', KEYS[2]) or '0') or 0
if current > incoming then return 0 end
redis.call('DEL', KEYS[1])
for index = 2, #ARGV do redis.call('RPUSH', KEYS[1], ARGV[index]) end
redis.call('EXPIRE', KEYS[1], 604800)
redis.call('SETEX', KEYS[2], 604800, ARGV[1])
return #ARGV - 1
)lua";

// Keep each JSONB update path bound as one text[] parameter rather than a bound array element per key.
inline ruvia::db_expr jsonPath(std::string_view path) {
    return ruvia::db_expr::value(path).cast(ruvia::db_type_definition{ .data_type_ = ruvia::db_data_type::text, .array_ = true });
}

inline ruvia::db_expr textDefault(ruvia::db_expr value, std::string_view fallback) {
    return ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(std::move(value), ruvia::db_expr::value(std::string_view{})), (ruvia::db_expr::value(fallback)).cast(ruvia::db_data_type::text) });
}

inline ruvia::db_expr booleanText(ruvia::db_expr value) {
    const auto lower = ruvia::db_expr::call(
        "lower",
        { ruvia::db_expr::coalesce({ std::move(value), (ruvia::db_expr::value(std::string_view{})).cast(ruvia::db_data_type::text) }) }
    );
    return ruvia::db_expr::case_when(
        { { lower == ruvia::db_expr::value("true").cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) },
          { lower == ruvia::db_expr::value("t").cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) },
          { lower == ruvia::db_expr::value("1").cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) } },
        (ruvia::db_expr::value(false)).cast(ruvia::db_data_type::boolean)
    );
}

inline ruvia::db_expr configVersion(const ruvia::db_expr& status, std::string_view key) {
    const auto text = ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(status, "config"), key);
    const auto valid = ruvia::db_expr::binary(
        text,
        ruvia::db_binary_operator::regex,
        ruvia::db_expr::value("^-?[0-9]{1,18}$").cast(ruvia::db_data_type::text)
    );
    return ruvia::db_expr::coalesce(
        { ruvia::db_expr::case_when({ { valid, (text).cast(ruvia::db_data_type::big_int) } }),
          ruvia::db_expr::value(std::int64_t{ 0 }) }
    );
}

inline ruvia::db_expr configState(const ruvia::db_expr& status) {
    return ruvia::db_expr::coalesce(
        { ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(status, "config"), "state"),
          (ruvia::db_expr::value(std::string_view{ "idle" })).cast(ruvia::db_data_type::text) }
    );
}

inline constexpr std::string_view kMissingProtocolMessage = "边缘固件尚未声明支持协议 ";
inline constexpr std::string_view kMissingProtocolCode = "missing_protocol:";

inline bool needsConfigurationReplay(std::uint64_t desiredRevision, std::uint64_t activeRevision, std::string_view state, std::string_view message) {
    if (desiredRevision == 0 || desiredRevision <= activeRevision) {
        return false;
    }
    if (state != "rejected") {
        return true;
    }
    std::string_view protocol;
    if (message.starts_with(kMissingProtocolCode)) {
        protocol = message.substr(kMissingProtocolCode.size());
    } else if (message.starts_with(kMissingProtocolMessage)) {
        protocol = message.substr(kMissingProtocolMessage.size());
    } else {
        return false;
    }
    return protocol == "MC" || protocol == "FINS" || protocol == "DLT645" || protocol == "ExternalIO";
}

inline ruvia::db_predicate capabilityEnabled() {
    return booleanText(ruvia::pg_expr::json_get_text(persistence::EdgeNodeEntity::column<"capability">().to_expr(), "deviceConfig")).is_true();
}

inline ruvia::db_expr snapshotEpochIsStale() {
    using Snapshot = persistence::EdgeAcquisitionSnapshotEntity;
    using Epoch = service::configuration::persistence::AcquisitionEpochEntity;
    using ruvia::db_expr;
    const auto snapshotEpoch = db_expr::coalesce({
        ruvia::pg_expr::json_get_text(Snapshot::column<"payload">("snapshot").to_expr(), "epoch").cast(ruvia::db_data_type::big_int),
        db_expr::value(std::int64_t{ -1 }),
    });
    return db_expr::binary(snapshotEpoch, ruvia::db_binary_operator::less, Epoch::column<"epoch">("epoch").to_expr());
}

template <typename Database>
auto queueSnapshotQuery(Database&& database, std::string_view nodeId, std::optional<std::uint64_t> observedDesired) {
    using Node = persistence::EdgeNodeEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::text;

    const auto status = Node::column<"status">().to_expr();
    const auto desired = configVersion(status, "desiredVersion");
    const auto active = configVersion(status, "activeVersion");
    const auto nowMilliseconds = db_expr::binary(ruvia::pg_expr::clock_timestamp().extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, db_expr::value(std::int64_t{ 1000 })).cast(db_data_type::big_int);
    const auto increment = db_expr::value(std::int64_t{ 1 });
    const auto revision = db_expr::greatest({
        nowMilliseconds,
        db_expr::binary(desired, ruvia::db_binary_operator::add, increment),
        db_expr::binary(active, ruvia::db_binary_operator::add, increment),
    });

    const auto config = db_expr::coalesce({ ruvia::pg_expr::json_get(status, "config"), db_expr::value("{}").cast(db_data_type::jsonb) });
    const auto pending = ruvia::pg_expr::jsonb_build_object({
        text("desiredVersion"),
        revision,
        text("state"),
        text("pending"),
        text("message"),
        text(""),
    });
    auto updateBuilder = database.template repository<Node>().update_builder();
    updateBuilder.set({ Node::column<"status">().name(), db_expr::call("jsonb_set", {
                                                                                        status,
                                                                                        jsonPath("{config}"),
                                                                                        ruvia::pg_expr::json_concat(config, pending),
                                                                                        db_expr::value(true).cast(db_data_type::boolean),
                                                                                    }) })
        .set({ Node::column<"updated_at">().name(), db_expr::call("now") })
        .where(Node::column<"id">().to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Node::column<"enrollment_status">() == "approved")
        .and_where(capabilityEnabled())
        .returning({ { "revision", desired } });
    if (observedDesired) {
        using Snapshot = persistence::EdgeAcquisitionSnapshotEntity;
        using Epoch = service::configuration::persistence::AcquisitionEpochEntity;
        const auto expected = db_expr::value(static_cast<std::int64_t>(*observedDesired)).cast(db_data_type::big_int);
        const auto snapshotNode = Snapshot::column<"node_id">("snapshot").to_expr();
        ruvia::db_query staleSnapshot;
        staleSnapshot.select(snapshotNode)
            .from(Snapshot::table_name(), "snapshot")
            .join(ruvia::db_join_type::inner, Epoch::table_name(), Epoch::column<"node_id">("epoch").to_expr() == snapshotNode, "epoch")
            .where(snapshotNode == db_expr::value(nodeId).cast(db_data_type::uuid))
            .and_where(Snapshot::column<"revision">("snapshot").to_expr() == expected)
            .and_where(snapshotEpochIsStale());
        // Claim the observed revision once, even after rejection, only if its
        // snapshot predates the current epoch under the acquisition fence.
        updateBuilder.and_where(desired == expected)
            .and_where(active <= desired)
            .and_where(ruvia::db_predicate::exists(staleSnapshot));
    }
    return updateBuilder;
}

template <typename Database>
auto requeueDesiredQuery(Database&& database, std::string_view nodeId) {
    using Node = persistence::EdgeNodeEntity;
    using Snapshot = persistence::EdgeAcquisitionSnapshotEntity;
    using Epoch = service::configuration::persistence::AcquisitionEpochEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    const auto status = Node::column<"status">("node").to_expr();
    const auto node = Node::column<"id">("node").to_expr();
    const auto desired = configVersion(status, "desiredVersion");
    const auto hasSnapshot = Snapshot::column<"revision">("snapshot").is_not_null();
    auto queryBuilder = database.template repository<Node>().query_builder("node");
    queryBuilder.select({
                            { "status", desired },
                            { "value1", configState(status) },
                            { "value2", configVersion(status, "activeVersion") },
                            { "value3", db_expr::coalesce({ ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(status, "config"), "message"), db_expr::value(std::string_view{}) }) },
                            { "value4", db_expr::case_when({
                                                               { hasSnapshot, snapshotEpochIsStale() },
                                                           },
                                                           db_expr::value(false).cast(db_data_type::boolean)) },
                            { "value5", hasSnapshot },
                        })
        .template join<Snapshot>(ruvia::db_join_type::left, "snapshot", (Snapshot::column<"node_id">("snapshot").to_expr() == node) && (Snapshot::column<"revision">("snapshot").to_expr() == desired))
        .template join<Epoch>(ruvia::db_join_type::left, "epoch", Epoch::column<"node_id">("epoch").to_expr() == node)
        .where(node == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Node::column<"enrollment_status">("node") == "approved")
        .and_where(capabilityEnabled());
    return queryBuilder;
}

template <typename Database>
auto requeuePendingQuery(Database&& database, std::string_view nodeId, std::uint64_t revision, std::string_view expectedState, std::string_view expectedMessage) {
    using Node = persistence::EdgeNodeEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::text;
    const auto status = Node::column<"status">().to_expr();
    const auto statusWithState = ruvia::db_expr::call(
        "jsonb_set",
        { status, jsonPath("{config,state}"), db_expr::call("to_jsonb", { text("pending") }), db_expr::value(true).cast(db_data_type::boolean) }
    );
    auto queryBuilder = database.template repository<Node>().update_builder();
    queryBuilder.set({ Node::column<"status">().name(), db_expr::call("jsonb_set", { statusWithState, jsonPath("{config,message}"), db_expr::call("to_jsonb", { text("") }), db_expr::value(true).cast(db_data_type::boolean) }) })
        .set({ Node::column<"updated_at">().name(), db_expr::call("now") })
        .where(Node::column<"id">().to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Node::column<"enrollment_status">() == "approved")
        .and_where(capabilityEnabled())
        .and_where(configVersion(status, "desiredVersion") == db_expr::value(static_cast<std::int64_t>(revision)).cast(db_data_type::big_int))
        .and_where(configState(status) == expectedState)
        .and_where(db_expr::coalesce({ ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(status, "config"), "message"), db_expr::value(std::string_view{}) }) == expectedMessage);
    return queryBuilder;
}

template <typename Database>
auto rejectBuildQuery(Database&& database, std::string_view message, std::string_view nodeId, std::uint64_t revision) {
    using Node = persistence::EdgeNodeEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::text;
    const auto status = Node::column<"status">().to_expr();
    const auto statusWithState = ruvia::db_expr::call(
        "jsonb_set",
        { status, jsonPath("{config,state}"), db_expr::call("to_jsonb", { text("rejected") }), db_expr::value(true).cast(db_data_type::boolean) }
    );
    auto queryBuilder = database.template repository<Node>().update_builder();
    queryBuilder.set({ Node::column<"status">().name(), db_expr::call("jsonb_set", { statusWithState, jsonPath("{config,message}"), db_expr::call("to_jsonb", { text(message) }), db_expr::value(true).cast(db_data_type::boolean) }) })
        .set({ Node::column<"updated_at">().name(), db_expr::call("now") })
        .where(Node::column<"id">().to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(configVersion(status, "desiredVersion") == db_expr::value(static_cast<std::int64_t>(revision)).cast(db_data_type::big_int));
    return queryBuilder;
}

} // namespace config::detail

} // namespace service::edge

// Projector Stream entries are written only while the receiving Worker's
// projector lease token is current (fencing); the projection runtime owns the
// lease lifecycle and recovery of dead Streams.
namespace service::edge::projector_stream {

// KEYS[1]=lease, KEYS[2]=data stream, KEYS[3]=registry, KEYS[4]=task wake stream,
// KEYS[5]=data input channel, KEYS[6]=task wake input channel.
inline constexpr std::string_view kFencedPublishScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
-- Data entries may not be trimmed before the projector persists them.  A full
-- queue rejects the device message atomically; the caller then withholds its
-- protocol acknowledgement and retries after reconnecting.
if redis.call('XLEN', KEYS[2]) >= tonumber(ARGV[2]) then return 0 end
local arguments = {'*'}
for index = 5, #ARGV do arguments[#arguments + 1] = ARGV[index] end
local id = redis.call('XADD', KEYS[2], unpack(arguments))
redis.call('SADD', KEYS[3], KEYS[2])
local wake = redis.call('XADD', KEYS[4], 'MAXLEN', '~', ARGV[3], '*', 'task', ARGV[4])
redis.call('PUBLISH', KEYS[5], id)
redis.call('PUBLISH', KEYS[6], wake)
return id
)lua";

inline constexpr std::string_view kMaximumLength{ "100000" };

// Appends `fields` (name/value pairs) to the projector Stream of one Worker.
// Returns false when the lease token is not current or the Stream is full.
template <typename Redis>
ruvia::task<bool> publishFenced(const Redis& redis, const service::message::RedisChannelScope& scope, std::size_t workerIndex, std::string_view instance, std::span<const std::string_view> fields, std::string_view operation) {
    const auto lease = service::message::edge::projector_stream::leaseKey(workerIndex, instance);
    const auto streamName = service::message::edge::projector_stream::stream(workerIndex, instance);
    const std::string registry(service::message::edge::projector_stream::kStreamRegistry);
    const auto wake = service::message::workerWakeStream(workerIndex, instance);
    const auto wakeCapacity = std::to_string(service::message::kWorkerWakeCapacity);
    const auto task = service::message::workerStreamTaskName(service::message::WorkerStreamTask::EdgeProjector);
    const auto token = service::message::edge::projector_stream::ownerToken(workerIndex, instance);
    const auto inputChannel = service::message::consumer::inputChannel(scope, streamName);
    const auto wakeChannel = service::message::consumer::inputChannel(scope, wake);
    const std::string_view keys[]{ lease, streamName, registry, wake, inputChannel, wakeChannel };
    std::vector<std::string_view> arguments{ token, kMaximumLength, wakeCapacity, task };
    arguments.insert(arguments.end(), fields.begin(), fields.end());
    const auto reply = co_await redis.eval(kFencedPublishScript, keys, std::span<const std::string_view>(arguments));
    if (reply.kind() == ruvia::redis_value::kind_type::integer && reply.integer() == 0) {
        co_return false;
    }
    if (reply.kind() != ruvia::redis_value::kind_type::string) {
        service::utils::redis::throwValue(operation, reply);
    }
    co_return true;
}

template <typename Redis>
ruvia::task<bool> publishIngress(const Redis& redis, const service::message::RedisChannelScope& scope, std::size_t workerIndex, std::string_view wire, std::int64_t receivedAtMs, std::string_view instanceId) {
    const auto receivedAt = std::to_string(receivedAtMs);
    const std::string_view fields[]{ "kind", service::message::edge::projector_stream::kIngressKind, "wire", wire, "received_at_ms", receivedAt };
    co_return co_await publishFenced(redis, scope, workerIndex, instanceId, fields, "fenced edge ingress");
}

template <typename Redis>
ruvia::task<bool> publishMetadata(const Redis& redis, const service::message::RedisChannelScope& scope, std::size_t workerIndex, std::string_view nodeId, std::string_view instance) {
    const std::string_view fields[]{ "kind", service::message::edge::projector_stream::kMetadataKind, "node_id", nodeId };
    co_return co_await publishFenced(redis, scope, workerIndex, instance, fields, "fenced edge metadata");
}

} // namespace service::edge::projector_stream

namespace service::edge::metadata {

template <typename Pipeline>
void queueStoreNode(Pipeline& pipeline, std::string_view nodeId, const NodeSnapshot& snapshot) {
    const auto key = service::message::edge::metadataKey(nodeId);
    const auto arguments = storeArguments(snapshot);
    std::vector<std::string_view> command;
    command.reserve(4 + arguments.size());
    command.insert(command.end(), { "EVAL", kStoreNodeScript, "1", key });
    command.insert(command.end(), arguments.begin(), arguments.end());
    pipeline.command(std::span<const std::string_view>(command));
}

template <typename Redis>
ruvia::task<void> storeNode(const Redis& redis, std::string_view nodeId, const NodeSnapshot& snapshot) {
    const auto key = service::message::edge::metadataKey(nodeId);
    const auto arguments = storeArguments(snapshot);
    const std::string_view keys[]{ key };
    const std::vector<std::string_view> argumentViews(arguments.begin(), arguments.end());
    const auto reply = co_await redis.eval(kStoreNodeScript, keys, std::span<const std::string_view>(argumentViews));
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("store edge metadata", reply);
    }
}

// Returns std::nullopt when the node hash does not exist.
template <typename Redis>
ruvia::task<std::optional<NodeSnapshot>> loadNode(const Redis& redis, std::string_view nodeId) {
    const auto reply = co_await redis.command("HGETALL", service::message::edge::metadataKey(nodeId));
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue("load edge metadata", reply);
    }
    const auto& fields = reply.array();
    if (fields.empty()) {
        co_return std::nullopt;
    }
    NodeSnapshot snapshot;
    snapshot.reserve(fields.size() / 2);
    for (std::size_t index = 0; index + 1 < fields.size(); index += 2) {
        if (fields[index].kind() != ruvia::redis_value::kind_type::string ||
            fields[index + 1].kind() != ruvia::redis_value::kind_type::string) {
            throw std::runtime_error("edge metadata hash contains a non-string field");
        }
        auto device = decode(fields[index + 1].string());
        if (!device) {
            throw std::runtime_error("edge metadata hash contains an invalid device snapshot");
        }
        snapshot.emplace(std::string(fields[index].string()), std::move(*device));
    }
    co_return snapshot;
}

inline std::int64_t onlineWindowMilliseconds(std::string_view value, std::int64_t fallbackSeconds = 300) noexcept {
    auto seconds = integer(value).value_or(fallbackSeconds);
    if (seconds < 1) {
        seconds = fallbackSeconds;
    }
    if (seconds > std::numeric_limits<std::int64_t>::max() / 1000) {
        return std::numeric_limits<std::int64_t>::max();
    }
    return seconds * 1000;
}

// 运行投影的存储间隔：缺省或无效为 0（不限），协议校验与数据库约束保证合法值。
inline std::int64_t storageIntervalSeconds(std::string_view value) noexcept {
    return std::clamp<std::int64_t>(integer(value).value_or(0), 0, service::message::kStorageIntervalSecondsMaximum);
}

inline std::int64_t storageIntervalSeconds(const ruvia::json_value& config) {
    const auto value = config.get<std::int64_t>("storageIntervalSeconds").take_value();
    return value ? std::clamp<std::int64_t>(*value, 0, service::message::kStorageIntervalSecondsMaximum) : 0;
}

// Device metadata of every approved or pending node, or of one node when `nodeId` is set.
template <typename Database>
auto catalogQuery(Database&& database, std::optional<std::string_view> nodeId) {
    using Node = service::edge::persistence::EdgeNodeEntity;
    using DeviceRow = service::configuration::persistence::DeviceEntity;
    using LinkRow = service::configuration::persistence::LinkEntity;
    using ModelRow = service::configuration::persistence::DeviceModelEntity;
    using config::detail::textDefault;
    using ruvia::db_data_type;
    const auto protocolParams = DeviceRow::column<"protocol_params">("d").to_expr();
    const auto modelConfig = ModelRow::column<"config">("p").to_expr();
    const auto nodeKey = Node::column<"id">("n").to_expr();
    const auto deviceKey = DeviceRow::column<"id">("d").to_expr();
    auto queryBuilder = database.template repository<Node>().query_builder("n");
    queryBuilder.select({ { "value0", nodeKey.cast(db_data_type::text) }, { "value1", deviceKey.cast(db_data_type::text) }, { "value2", DeviceRow::column<"link_id">("d").to_expr().cast(db_data_type::text) }, { "value3", ruvia::pg_expr::json_get_text(protocolParams, "device_code") }, { "value4", ModelRow::column<"protocol">("p").to_expr() }, { "value6", textDefault(ruvia::pg_expr::json_get_text(modelConfig, "storagePolicy"), "report") }, { "value7", textDefault(ruvia::pg_expr::json_get_text(protocolParams, "online_timeout"), "300") } })
        .template join<LinkRow>(ruvia::db_join_type::left, "l", (LinkRow::column<"edge_node_id">("l").to_expr() == nodeKey) && ((LinkRow::column<"execution">("l") == "edge") && LinkRow::column<"deleted_at">("l").is_null()))
        .template join<DeviceRow>(ruvia::db_join_type::left, "d", (DeviceRow::column<"link_id">("d").to_expr() == LinkRow::column<"id">("l").to_expr()) && DeviceRow::column<"deleted_at">("d").is_null())
        .template join<ModelRow>(ruvia::db_join_type::left, "p", (ModelRow::column<"device_id">("p").to_expr() == deviceKey) && ModelRow::column<"deleted_at">("p").is_null());
    queryBuilder.add_select({ { "value8", textDefault(ruvia::pg_expr::json_get_text(modelConfig, "storageIntervalSeconds"), "0") } });
    if (nodeId) {
        queryBuilder.where(nodeKey == ruvia::db_expr::value(*nodeId).cast(db_data_type::uuid));
    }
    queryBuilder.order_by(nodeKey).add_order_by(deviceKey);
    return queryBuilder;
}

template <typename Context>
ruvia::task<Catalog> loadCatalogFromDatabase(Context& context, std::optional<std::string_view> nodeId = std::nullopt) {
    const auto rows = co_await catalogQuery(db(context), nodeId).get_raw_many();
    Catalog catalog;
    for (const auto& row : rows) {
        auto& snapshot = catalog[std::string(row[0].value().value_or(std::string_view{}))];
        if (!row[1].value().has_value() || !row[2].value().has_value() || !row[3].value().has_value() || !row[4].value().has_value()) {
            continue;
        }
        snapshot.emplace(
            std::string(row[1].value().value_or(std::string_view{})),
            Device{ std::string(row[2].value().value_or(std::string_view{})), std::string(row[3].value().value_or(std::string_view{})), std::string(row[4].value().value_or(std::string_view{})), std::string(row[5].value().value_or(std::string_view{})), onlineWindowMilliseconds(row[6].value().value_or(std::string_view{})), storageIntervalSeconds(row[7].value().value_or(std::string_view{})) }
        );
    }
    co_return catalog;
}

template <typename Context>
ruvia::task<NodeSnapshot> loadNodeFromDatabase(Context& context, std::string_view nodeId) {
    auto catalog = co_await loadCatalogFromDatabase(context, nodeId);
    const auto node = catalog.find(std::string(nodeId));
    co_return node == catalog.end() ? NodeSnapshot{} : std::move(node->second);
}

// Reloads one node's metadata into Redis and asks the Worker that holds the
// node session to refresh its in-memory catalog from that Redis snapshot.
template <typename Context>
ruvia::task<void> publishNode(Context& context, std::string_view nodeId) {
    const auto snapshot = co_await loadNodeFromDatabase(context, nodeId);
    co_await storeNode(redis(context), nodeId, snapshot);
    const auto session = co_await redis(context).get(service::message::edge::sessionKey(nodeId));
    if (!session) {
        co_return;
    }
    const auto owner = session_state::parse(std::string_view(session->data(), session->size()));
    if (owner) {
        (void)co_await projector_stream::publishMetadata(redis(context), context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, owner->workerIndex, nodeId, owner->instanceId);
    }
}

template <typename Context>
ruvia::task<Catalog> hydrate(Context& context) {
    auto catalog = co_await loadCatalogFromDatabase(context);
    if (catalog.empty()) {
        co_return catalog;
    }
    const auto redisExecutor = redis(context);
    auto pipeline = redisExecutor.pipeline();
    for (const auto& [nodeId, snapshot] : catalog) {
        queueStoreNode(pipeline, nodeId, snapshot);
    }
    const auto replies = co_await std::move(pipeline).exec();
    service::utils::redis::requirePipelineSuccess("hydrate edge metadata", replies);
    co_return catalog;
}

} // namespace service::edge::metadata

namespace service::edge {

// Stateless: every operation receives the Worker context it runs on.
class ConfigService final {
  public:
    // 节点固件无法计算已配置的派生点（不支持派生点或公式函数级别不足）：整个配置被拒绝并记录原因，不降级下发。
    class DerivedFunctionsUnsupported final : public std::runtime_error {
      public:
        using std::runtime_error::runtime_error;
    };

    template <typename Context>
    static ruvia::task<void> storeDebugPacket(Context& c, std::string_view nodeId, const pb::RawPacket& packet) {
        if (!packet.debug() || packet.endpoint_id().size() != 16 || (packet.payload().empty() && packet.acquisition_state().empty() && !packet.has_parsed_value()) ||
            packet.payload().size() > 4096 || (packet.direction() != "RX" && packet.direction() != "TX" && packet.direction() != "TX_ATTEMPT" && packet.direction() != "RX_DROP")) {
            co_return;
        }
        const auto acquisitionId = protocol::debugAcquisitionId(nodeId, packet);
        const auto linkId = service::common::uuidText(packet.endpoint_id());
        const auto deviceId = packet.device_id().size() == 16 ? service::common::uuidText(packet.device_id()) : std::string{};
        ruvia::db_query node;
        node.select(ruvia::db_expr::column(persistence::EdgeNodeEntity::column<"name">().name()))
            .from(persistence::EdgeNodeEntity::table_name())
            .where((persistence::EdgeNodeEntity::column<"id">() == nodeId));
        auto linkBuilder = db(c).template repository<service::configuration::persistence::LinkEntity>().query_builder();
        linkBuilder.select({ { "debug_enabled", ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"debug_enabled">().name()) }, { "value1", ruvia::db_expr::subquery(node) } }).where((service::configuration::persistence::LinkEntity::column<"id">() == linkId && service::configuration::persistence::LinkEntity::column<"edge_node_id">() == nodeId && service::configuration::persistence::LinkEntity::column<"deleted_at">().is_null()));
        const auto links = co_await linkBuilder.get_raw_many();
        if (links.empty()) {
            co_return;
        }
        const bool captureLink = links.front()[0].value().value_or("") == "t" && !packet.device_only();
        bool captureDevice = false;
        if (!deviceId.empty()) {
            auto deviceBuilder = db(c).template repository<service::configuration::persistence::DeviceEntity>().query_builder();
            deviceBuilder.select({ { "debug_enabled", ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"debug_enabled">().name()) } }).where((service::configuration::persistence::DeviceEntity::column<"id">() == deviceId && service::configuration::persistence::DeviceEntity::column<"link_id">() == linkId && service::configuration::persistence::DeviceEntity::column<"deleted_at">().is_null()));
            const auto devices = co_await deviceBuilder.get_raw_many();
            if (devices.empty()) {
                co_return;
            }
            captureDevice = devices.front()[0].value().value_or("") == "t";
        }
        if (!captureLink && !captureDevice) {
            co_return;
        }
        if (packet.payload().empty() && !packet.has_parsed_value() && packet.acquisition_state() != "running") {
            co_await packet_log::DebugPacketService::finishAcquisition(redis(c), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, acquisitionId, packet.acquisition_state());
            co_return;
        }
        std::string parsedJson;
        if (packet.has_parsed_value()) {
            if (packet.direction() != "RX" || packet.parsed_value().ByteSizeLong() > 12288 || deviceId.empty()) {
                co_return;
            }
            pb::TelemetryRecord decoded;
            auto* value = decoded.add_values();
            *value = packet.parsed_value();
            if (value->element_id().empty()) {
                co_return;
            }
            decoded.set_protocol(pb::PROTOCOL_SL651); // Allows existing binary-value formatting; no wire decoding.
            parsedJson = protocol::TelemetryValues::telemetryJson(decoded);
        }
        co_await packet_log::DebugPacketService::recordPacket(redis(c), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, c.template worker_state<service::common::UuidV7State>(), linkId, deviceId, packet.direction(), "edge", packet.client_address(), std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(packet.payload().data()), packet.payload().size()), packet.observed_at_ms(), captureLink, captureDevice, std::string(nodeId) + ":" + service::common::uuidText(packet.packet_id()), packet.status(), packet.reason(), parsedJson, packet.reply_to_packet_id().size() == 16 ? std::string(nodeId) + ":" + service::common::uuidText(packet.reply_to_packet_id()) : std::string{}, packet.has_parsed_value(), packet.payload_offset(), acquisitionId, nodeId, links.front()[1].value().value_or(""));
    }

    static ruvia::task<std::uint64_t> queueSnapshot(ruvia::web_worker_context& c, std::string_view nodeId, std::string_view actorId) {
        if (!ruvia::uuid::try_parse(actorId)) {
            service::common::fail(10002, "invalid edge snapshot actor", 400);
        }
        co_return co_await queueNewSnapshot(c, nodeId, actorId, std::nullopt);
    }

    template <typename Context>
    static ruvia::task<bool> requeueIfStale(Context& c, std::string_view nodeId, std::optional<std::uint64_t> reportedRevision = std::nullopt) {
        const auto desired =
            co_await config::detail::requeueDesiredQuery(db(c), nodeId).get_raw_many();
        if (desired.empty()) {
            co_return false;
        }
        const auto revision = unsignedInteger(desired.front()[0].value().value_or(std::string_view{}));
        const auto state = desired.front()[1].value().value_or(std::string_view{});
        const auto activeRevision = reportedRevision
            ? *reportedRevision
            : unsignedInteger(desired.front()[2].value().value_or("0"));
        const bool staleSnapshot = desired.front()[4].value().value_or("") == "t";
        if (staleSnapshot) {
            if (activeRevision > revision) {
                co_return false;
            }
            co_return (co_await queueNewSnapshot(c, nodeId, std::nullopt, revision)) != 0;
        }
        // Capability-build failures created before a snapshot exists remain
        // recoverable; a rejected snapshot at the current epoch is not retried.
        if (state == "rejected" && desired.front()[5].value().value_or("") == "t") {
            co_return false;
        }
        const auto message = desired.front()[3].value().value_or(std::string_view{});
        if (!config::detail::needsConfigurationReplay(revision, activeRevision, state, message)) {
            co_return false;
        }

        auto database = db(c);
        auto snapshot = co_await loadSnapshotByRevision(database, nodeId, revision);
        if (!snapshot) {
            auto fence = co_await service::configuration::lockAcquisition(c);
            snapshot = co_await loadSnapshotByRevision(fence, nodeId, revision);
            if (!snapshot) {
                auto built = co_await buildSnapshot(c, fence, nodeId, revision);
                if (built) {
                    snapshot = co_await storeSnapshot(fence, nodeId, std::move(*built));
                }
            }
            co_await fence.commit();
        }
        if (!snapshot) {
            co_return false;
        }
        const auto updated = co_await config::detail::requeuePendingQuery(db(c), nodeId, revision, state, message).execute();
        if (updated.affected_rows() == 0) {
            co_return false;
        }
        auto insert = revisionInsert(db(c), nodeId, revision, *snapshot, std::nullopt);
        using Revision = persistence::EdgeConfigRevisionEntity;
        ruvia::db_conflict_options conflict;

        const std::array<ruvia::borrowed_text, 2> sourceColumns1{ { Revision::column<"node_id">().name(), Revision::column<"revision">().name() } };
        conflict.conflict_target_ = sourceColumns1;

        const std::array<ruvia::db_assignment, 5> conflictUpdates2{ { { Revision::column<"sha256">().name(), ruvia::db_expr::excluded(Revision::column<"sha256">().name()) }, { Revision::column<"item_count">().name(), ruvia::db_expr::excluded(Revision::column<"item_count">().name()) }, { Revision::column<"status">().name(), ruvia::db_expr::value(std::string_view{ "pending" }) }, { Revision::column<"message">().name(), ruvia::db_expr::value(std::string_view{}) }, { Revision::column<"completed_at">().name(), ruvia::db_expr::null() } } };
        const std::array<ruvia::borrowed_text, 5> updatedColumns{ { Revision::column<"sha256">().name(), Revision::column<"item_count">().name(), Revision::column<"status">().name(), Revision::column<"message">().name(), Revision::column<"completed_at">().name() } };
        conflict.update_columns_ = updatedColumns;
        conflict.update_set_ = conflictUpdates2;

        insert.on_conflict(conflict);
        (void)co_await insert.execute();
        co_await replaceQueue(c, nodeId, revision, snapshot->wires);
        co_await metadata::publishNode(c, nodeId);
        co_return true;
    }

  private:
    using Snapshot = AcquisitionSnapshot;

    template <typename Context>
    static ruvia::task<std::uint64_t> queueNewSnapshot(Context& c, std::string_view nodeId, std::optional<std::string_view> actorId, std::optional<std::uint64_t> observedDesired) {
        // Publish the desired pointer and its immutable snapshot together so a
        // concurrent replay never sees a new revision that it has to rebuild.
        auto fence = co_await service::configuration::lockAcquisition(c);
        const auto version = co_await config::detail::queueSnapshotQuery(fence, nodeId, observedDesired).get_raw_many();
        if (version.empty()) {
            co_await fence.commit();
            if (actorId) {
                service::common::fail(17011, "边缘节点未批准或不支持设备配置", 409);
            }
            co_return 0;
        }
        const auto revision = unsignedInteger(version.front()[0].value().value_or(std::string_view{}));
        auto built = co_await buildSnapshot(c, fence, nodeId, revision);
        if (!built) {
            co_await fence.commit();
            if (actorId) {
                service::common::fail(17012, "节点配置无法下发，请查看配置状态中的原因", 409);
            }
            co_return 0;
        }
        auto snapshot = co_await storeSnapshot(fence, nodeId, std::move(*built));
        (void)co_await revisionInsert(fence, nodeId, revision, snapshot, actorId).execute();
        co_await fence.commit();
        co_await replaceQueue(c, nodeId, revision, snapshot.wires);
        co_await metadata::publishNode(c, nodeId);
        co_return revision;
    }

    static std::string snapshotDocument(Snapshot snapshot) {
        SnapshotDocument document;
        document.set<"epoch">(snapshot.epoch);
        auto& wires = document.ensure<"wires">();
        wires.reserve(snapshot.wires.size());
        for (const auto& wire : snapshot.wires) {
            wires.emplace_back(ruvia::base64_encode(wire));
        }
        auto& calculations = document.ensure<"calculations">();
        calculations.reserve(snapshot.calculations.size());
        while (!snapshot.calculations.empty()) {
            auto node = snapshot.calculations.extract(snapshot.calculations.begin());
            auto& calculation = calculations.emplace_back();
            calculation.set<"deviceId">(std::move(node.key())).set<"config">(std::move(node.mapped().config));
            auto& sources = calculation.ensure<"sources">();
            sources.reserve(node.mapped().sources.size());
            for (auto& source : node.mapped().sources) {
                sources.emplace_back(std::move(source));
            }
        }
        return ruvia::to_json(document);
    }

    static Snapshot decodeSnapshot(std::string_view nodeId, std::uint64_t revision, std::string_view digest, std::string_view payload) {
        const auto parsedDocument = ruvia::parse_json_borrowed<SnapshotDocument>(payload);
        if (!parsedDocument.has_value()) {
            throw std::runtime_error("invalid persisted edge acquisition snapshot");
        }
        const auto& document = parsedDocument.value();
        const auto& wires = document.get<"wires">();
        if (wires.size() < 2 || wires.size() > 514 || digest.size() != 64) {
            throw std::runtime_error("invalid persisted edge acquisition snapshot");
        }
        Snapshot snapshot;
        snapshot.revision = revision;
        snapshot.epoch = document.get<"epoch">().value_or(-1);
        snapshot.digest = digest;
        snapshot.itemCount = wires.size() - 2;
        ruvia::sha256 itemDigests;
        std::array<char, 2 * ruvia::sha256_digest_size> hex;
        snapshot.wires.reserve(wires.size());
        snapshot.items.reserve(snapshot.itemCount);
        for (std::size_t index = 0; index < wires.size(); ++index) {
            auto wire = service::utils::decode_base64(wires[index].view(), service::message::edge::kMaxMessageSize);
            pb::Envelope envelope;
            if (!protocol::decode(wire, envelope) || envelope.node_id().size() != 16 || service::common::uuidText(envelope.node_id()) != nodeId) {
                throw std::runtime_error("invalid persisted edge snapshot envelope");
            }
            if (index == 0) {
                if (!envelope.has_config_begin() || envelope.config_begin().revision() != revision || envelope.config_begin().item_count() != snapshot.itemCount ||
                    envelope.config_begin().sha256().size() != ruvia::sha256_digest_size || ruvia::encode_lower_hex(hex, envelope.config_begin().sha256()) != digest) {
                    throw std::runtime_error("invalid persisted edge snapshot begin");
                }
            } else if (index + 1 == wires.size()) {
                if (!envelope.has_config_commit() || envelope.config_commit().revision() != revision || envelope.config_commit().sha256().size() != ruvia::sha256_digest_size ||
                    ruvia::encode_lower_hex(hex, envelope.config_commit().sha256()) != digest) {
                    throw std::runtime_error("invalid persisted edge snapshot commit");
                }
            } else {
                if (!envelope.has_config_item() || envelope.config_item().revision() != revision || envelope.config_item().index() != index - 1 || envelope.config_item().sha256().size() != 32) {
                    throw std::runtime_error("invalid persisted edge snapshot item");
                }
                auto& item = *envelope.mutable_config_item();
                auto expected = std::move(*item.mutable_sha256());
                item.clear_sha256();
                std::string canonical;
                if (!encodeItem(item, canonical)) {
                    throw std::runtime_error("invalid persisted edge snapshot encoding");
                }
                const auto actual = itemDigest(canonical);
                if (expected != ruvia::as_chars(actual)) {
                    throw std::runtime_error("edge snapshot item digest mismatch");
                }
                itemDigests.update(actual);
                item.set_sha256(std::move(expected));
                snapshot.items.push_back(std::move(item));
            }
            snapshot.wires.push_back(std::move(wire));
        }
        if (ruvia::encode_lower_hex(hex, itemDigests.finish()) != digest) {
            throw std::runtime_error("edge snapshot digest mismatch");
        }
        for (const auto& calculation : document.get<"calculations">()) {
            service::configuration::DerivedConfiguration value;
            value.config = calculation.get<"config">().view();
            for (const auto& source : calculation.get<"sources">()) {
                value.sources.emplace_back(source.view());
            }
            if (value.sources.size() > 2 || !snapshot.calculations.emplace(std::string(calculation.get<"deviceId">().view()), std::move(value)).second) {
                throw std::runtime_error("invalid persisted edge calculation snapshot");
            }
        }
        return snapshot;
    }

    template <typename Database>
    static ruvia::task<std::optional<Snapshot>> loadSnapshotByRevision(Database& database, std::string_view nodeId, std::uint64_t revision) {
        using Entity = persistence::EdgeAcquisitionSnapshotEntity;
        ruvia::db_find_options options;
        options.where_ = (Entity::column<"node_id">() == nodeId) && (Entity::column<"revision">() == static_cast<std::int64_t>(revision));
        const auto row = co_await database.template repository<Entity>().find_first(options);
        if (!row) {
            co_return std::nullopt;
        }
        co_return decodeSnapshot(nodeId, revision, row->template get<"digest">(), row->template get<"payload">());
    }

    static ruvia::task<Snapshot> storeSnapshot(ruvia::db_transaction& fence, std::string_view nodeId, Snapshot snapshot) {
        // An empty configuration has no devices that can produce samples. Its
        // digest is constant across revisions, so there is nothing to retain.
        if (snapshot.items.empty()) {
            co_return snapshot;
        }
        using Entity = persistence::EdgeAcquisitionSnapshotEntity;
        Entity row;
        const auto revision = snapshot.revision;
        auto document = snapshotDocument(snapshot);
        row.template set<"node_id">(nodeId).template set<"revision">(static_cast<std::int64_t>(revision)).template set<"digest">(snapshot.digest);
        row.template set<"payload">(std::move(document));
        const auto upsertResult = co_await fence.repository<Entity>().upsert(row, { .do_nothing_ = true });
        if (upsertResult.affected_rows() == 0) {
            auto stored = co_await loadSnapshotByRevision(fence, nodeId, revision);
            if (!stored) {
                throw std::runtime_error("edge acquisition snapshot was not persisted");
            }
            co_return std::move(*stored);
        }
        co_return snapshot;
    }

    // edge_config_revision row of a built snapshot; background replays have no actor.
    template <typename Database>
    static auto revisionInsert(Database&& database, std::string_view nodeId, std::uint64_t revision, const Snapshot& snapshot, std::optional<std::string_view> actorId)
        -> decltype(database.template repository<persistence::EdgeConfigRevisionEntity>().insert_builder()) {
        using Revision = persistence::EdgeConfigRevisionEntity;
        const std::array<std::string_view, 5> insertColumns{ Revision::column<"node_id">().name(), Revision::column<"revision">().name(), Revision::column<"sha256">().name(), Revision::column<"item_count">().name(), Revision::column<"created_by">().name() };
        auto insertBuilder = database.template repository<persistence::EdgeConfigRevisionEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({
            (ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid),
            ruvia::db_expr::value(static_cast<std::int64_t>(revision)),
            ruvia::db_expr::value(snapshot.digest),
            ruvia::db_expr::value(static_cast<std::int64_t>(snapshot.itemCount)),
            actorId ? (ruvia::db_expr::value(*actorId)).cast(ruvia::db_data_type::uuid) : ruvia::db_expr::null(),
        });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        return insertBuilder;
    }

    static std::uint64_t unsignedInteger(std::string_view value) {
        std::uint64_t result{};
        const auto [end, error] =
            std::from_chars(value.data(), value.data() + value.size(), result);
        if (error != std::errc{} || end != value.data() + value.size()) {
            throw std::runtime_error("invalid edge config integer");
        }
        return result;
    }

    static pb::Protocol protocolValue(std::string_view value) {
        if (value == "Modbus") {
            return pb::PROTOCOL_MODBUS;
        }
        if (value == "S7") {
            return pb::PROTOCOL_S7;
        }
        if (value == "SL651") {
            return pb::PROTOCOL_SL651;
        }
        if (value == "MC") {
            return pb::PROTOCOL_MC;
        }
        if (value == "FINS") {
            return pb::PROTOCOL_FINS;
        }
        if (value == "DLT645") {
            return pb::PROTOCOL_DLT645;
        }
        if (value == "ExternalIO") {
            return pb::PROTOCOL_EXTERNAL_IO;
        }
        return pb::PROTOCOL_UNSPECIFIED;
    }

    static bool setUuid(std::string* field, std::string_view text) {
        const auto uuid = ruvia::uuid::try_parse(text);
        if (!uuid) {
            return false;
        }
        field->assign(ruvia::as_chars(uuid->bytes()));
        return true;
    }

    static bool encodeItem(const pb::ConfigItem& item, std::string& output) {
        const auto size = item.ByteSizeLong();
        if (size > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
            return false;
        }
        output.assign(size, '\0');
        google::protobuf::io::ArrayOutputStream raw(output.data(), static_cast<int>(size));
        google::protobuf::io::CodedOutputStream coded(&raw);
        coded.SetSerializationDeterministic(true);
        return item.SerializeToCodedStream(&coded) && !coded.HadError();
    }

    static ruvia::sha256_digest itemDigest(std::string_view canonical) {
        ruvia::sha256_digest digest;
        if (!ruvia::compute_sha256(ruvia::as_bytes(canonical), digest)) {
            throw std::runtime_error("SHA-256 failed");
        }
        return digest;
    }

    static void appendWire(std::vector<std::string>& output, const pb::Envelope& envelope) {
        auto wire = protocol::encode(envelope);
        if (wire.empty()) {
            throw std::runtime_error("cannot encode edge configuration envelope");
        }
        output.push_back(std::move(wire));
    }

    template <typename Context>
    static ruvia::task<std::optional<Snapshot>> buildSnapshot(Context& c, ruvia::db_transaction& fence, std::string_view nodeId, std::uint64_t revision) {
        const auto epoch = co_await service::configuration::acquisitionEpoch(fence, nodeId);
        std::map<std::string, service::configuration::DerivedConfiguration> calculations;
        std::vector<pb::ConfigItem> items;
        std::optional<std::string> unsupported;
        try {
            items = co_await loadItems(c, nodeId, &calculations);
        } catch (const DerivedFunctionsUnsupported& error) {
            unsupported = error.what();
        }
        if (unsupported) {
            (void)co_await config::detail::rejectBuildQuery(fence, *unsupported, nodeId, revision).execute();
            co_return std::nullopt;
        }
        std::set<std::string> requiredProtocols;
        for (const auto& item : items) {
            if (!item.has_device()) {
                continue;
            }
            switch (item.device().protocol()) {
                case pb::PROTOCOL_MC:
                    requiredProtocols.emplace("MC");
                    break;
                case pb::PROTOCOL_FINS:
                    requiredProtocols.emplace("FINS");
                    break;
                case pb::PROTOCOL_DLT645:
                    requiredProtocols.emplace("DLT645");
                    break;
                case pb::PROTOCOL_EXTERNAL_IO:
                    requiredProtocols.emplace("ExternalIO");
                    break;
                default:
                    break;
            }
        }
        if (!requiredProtocols.empty()) {
            auto capabilityBuilder = db(c, "coordination").template repository<persistence::EdgeNodeEntity>().query_builder();
            capabilityBuilder.select({ { "protocols", ruvia::pg_expr::json_get(persistence::EdgeNodeEntity::column<"capability">().to_expr(), "protocols").cast(ruvia::db_data_type::text) } })
                .where(persistence::EdgeNodeEntity::column<"id">().to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
            const auto rows = co_await capabilityBuilder.get_raw_many();
            std::set<std::string, std::less<>> declared;
            if (!rows.empty()) {
                if (const auto parsed = ruvia::parse_json<ruvia::array<ruvia::string>>(rows.front()[0].value().value_or("[]")); parsed.has_value()) {
                    for (const auto& entry : parsed.value()) {
                        declared.emplace(entry.view());
                    }
                }
            }
            for (const auto& name : requiredProtocols) {
                if (!declared.contains(name)) {
                    (void)co_await config::detail::rejectBuildQuery(fence, std::string(config::detail::kMissingProtocolMessage) + name, nodeId, revision).execute();
                    co_return std::nullopt;
                }
            }
        }
        if (items.size() > 512) {
            (void)co_await config::detail::rejectBuildQuery(fence, "配置条目超过 nanopb v1 的 512 条上限", nodeId, revision).execute();
            co_return std::nullopt;
        }

        ruvia::sha256 itemDigests;
        for (std::size_t index = 0; index < items.size(); ++index) {
            auto& item = items[index];
            item.set_revision(revision);
            item.set_index(static_cast<std::uint32_t>(index));
            std::string canonical;
            if (!encodeItem(item, canonical)) {
                throw std::runtime_error("cannot encode edge config item");
            }
            const auto digest = itemDigest(canonical);
            item.set_sha256(ruvia::as_chars(digest));
            itemDigests.update(digest);
        }
        const auto snapshotDigest = itemDigests.finish();
        Snapshot snapshot;
        snapshot.revision = revision;
        snapshot.epoch = epoch;
        snapshot.digest = ruvia::encode_lower_hex(snapshotDigest);
        snapshot.itemCount = items.size();
        snapshot.calculations = std::move(calculations);
        snapshot.wires.reserve(items.size() + 2);

        auto begin = service::edge::protocol::outbound(service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
        auto* configBegin = begin.mutable_config_begin();
        configBegin->set_revision(revision);
        configBegin->set_item_count(static_cast<std::uint32_t>(items.size()));
        configBegin->set_sha256(ruvia::as_chars(snapshotDigest));
        appendWire(snapshot.wires, begin);
        for (const auto& item : items) {
            auto envelope = service::edge::protocol::outbound(service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
            *envelope.mutable_config_item() = item;
            appendWire(snapshot.wires, envelope);
        }
        auto commit = service::edge::protocol::outbound(service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
        auto* configCommit = commit.mutable_config_commit();
        configCommit->set_revision(revision);
        configCommit->set_sha256(ruvia::as_chars(snapshotDigest));
        appendWire(snapshot.wires, commit);
        snapshot.items = std::move(items);
        co_return snapshot;
    }

    template <typename Context>
    static ruvia::task<void> replaceQueue(Context& c, std::string_view nodeId, std::uint64_t revision, const std::vector<std::string>& wires) {
        const std::string key = service::message::edge::configKey(nodeId);
        const std::string revisionKey = service::message::edge::configRevisionKey(nodeId);
        const std::array<std::string_view, 2> keys{ key, revisionKey };
        const auto revisionText = std::to_string(revision);
        std::vector<std::string_view> values;
        values.reserve(wires.size() + 1);
        values.push_back(revisionText);
        for (const auto& wire : wires) {
            values.push_back(wire);
        }
        (void)co_await redis(c).eval(config::detail::kReplaceQueueScript, std::span<const std::string_view>(keys), std::span<const std::string_view>(values));
        co_await dispatch::notifyNode(redis(c), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId);
    }

  public:
    template <typename Context>
    static ruvia::task<std::optional<AcquisitionSnapshot>> loadSnapshotByDigest(Context& c, std::string_view nodeId, std::string_view digest) {
        using Entity = persistence::EdgeAcquisitionSnapshotEntity;
        ruvia::db_find_options options;
        options.where_ = (Entity::column<"node_id">() == nodeId) && (Entity::column<"digest">() == digest);
        const auto row = co_await db(c, "coordination").template repository<Entity>().find_first(options);
        if (!row) {
            co_return std::nullopt;
        }
        const auto revision = row->template get<"revision">();
        if (revision <= 0) {
            throw std::runtime_error("invalid edge acquisition snapshot revision");
        }
        co_return decodeSnapshot(nodeId, static_cast<std::uint64_t>(revision), digest, row->template get<"payload">());
    }

    static bool snapshotMatches(const AcquisitionSnapshot& snapshot, const std::vector<pb::ConfigItem>& current, const std::map<std::string, service::configuration::DerivedConfiguration>& calculations) {
        if (snapshot.items.size() != current.size() || snapshot.calculations.size() != calculations.size()) {
            return false;
        }
        for (std::size_t index = 0; index < current.size(); ++index) {
            auto previous = snapshot.items[index];
            auto now = current[index];
            previous.clear_revision();
            previous.clear_index();
            previous.clear_sha256();
            now.clear_revision();
            now.clear_index();
            now.clear_sha256();
            if (previous.SerializeAsString() != now.SerializeAsString()) {
                return false;
            }
        }
        for (const auto& [id, previous] : snapshot.calculations) {
            const auto found = calculations.find(id);
            if (found == calculations.end() || previous.config != found->second.config || previous.sources != found->second.sources) {
                return false;
            }
        }
        return true;
    }

    static metadata::NodeSnapshot snapshotCatalog(const AcquisitionSnapshot& snapshot) {
        metadata::NodeSnapshot result;
        for (const auto& item : snapshot.items) {
            if (!item.has_device()) {
                continue;
            }
            const auto& device = item.device();
            if (device.device_id().size() != 16 || device.endpoint_id().size() != 16) {
                throw std::runtime_error("invalid snapshot device identity");
            }
            const auto id = service::common::uuidText(device.device_id());
            const auto calculation = snapshot.calculations.find(id);
            if (calculation == snapshot.calculations.end()) {
                throw std::runtime_error("snapshot device calculation is missing");
            }
            const auto& primary = calculation->second.sources.empty() ? calculation->second.config : calculation->second.sources.front();
            const auto parsedConfig = ruvia::json_value::parse(primary);
            if (!parsedConfig.has_value()) {
                throw std::runtime_error("invalid snapshot device policy");
            }
            const auto& config = parsedConfig.value();
            const auto policy = config.get<ruvia::string>("storagePolicy").take_value();
            const auto protocol = protocol::TelemetryValues::protocolName(device.protocol());
            if (!policy || (policy->view() != "report" && policy->view() != "change") || protocol.empty()) {
                throw std::runtime_error("invalid snapshot device policy");
            }
            result.emplace(id, metadata::Device{ service::common::uuidText(device.endpoint_id()), device.device_code(), protocol, std::string(policy->view()), metadata::onlineWindowMilliseconds(std::to_string(device.online_timeout_sec())), metadata::storageIntervalSeconds(config) });
        }
        return result;
    }

    template <typename Context>
    static ruvia::task<std::vector<pb::ConfigItem>>
    loadItems(Context& c, std::string_view nodeId, std::map<std::string, service::configuration::DerivedConfiguration>* calculations = nullptr) {
        std::vector<pb::ConfigItem> items;
        auto capabilityBuilder = db(c, "coordination").template repository<persistence::EdgeNodeEntity>().query_builder();
        capabilityBuilder.select({ { "capability", ruvia::db_expr::column(persistence::EdgeNodeEntity::column<"capability">().name()) } }).where(ruvia::db_expr::column(persistence::EdgeNodeEntity::column<"id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
        const auto supported = co_await capabilityBuilder.get_raw_many();
        const auto parsedCapability = ruvia::json_value::parse(supported.empty() ? "{}" : supported.front()[0].value().value_or("{}"));
        if (!parsedCapability.has_value()) {
            throw std::runtime_error("invalid edge capability");
        }
        const auto& capabilityJson = parsedCapability.value();
        const auto dtuSupported = capabilityJson.template get<bool>("dtu").take_value();
        const unsigned derivedFunctionLevel = supported.empty() ? 0U : service::common::derivedFunctionLevel(capabilityJson);
        const bool derivedOutputTypes = capabilityJson.template get<bool>("derivedOutputTypes").take_value().value_or(false);
        const auto externalIo = capabilityJson.template get<ruvia::json_value>("externalIo").take_value();
        const auto externalIoSupportedValue = externalIo ? externalIo->template get<bool>("supported").take_value() : std::nullopt;
        const bool externalIoSupported = externalIoSupportedValue.value_or(false);
        auto dtuBuilder = db(c, "coordination").template repository<persistence::EdgeDtuEntity>().query_builder();
        dtuBuilder.select({ { "wire_hex", ruvia::db_expr::column(persistence::EdgeDtuEntity::column<"wire_hex">().name()) } }).where(ruvia::db_expr::column(persistence::EdgeDtuEntity::column<"node_id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid)).order_by(ruvia::db_expr::column(persistence::EdgeDtuEntity::column<"channel_id">().name()));
        const auto channels = co_await dtuBuilder.get_raw_many();
        if (!channels.empty() && !dtuSupported.value_or(false)) {
            throw std::runtime_error("边缘固件尚未声明支持 DTU 透传，不能下发透传配置");
        }
        for (const auto& row : channels) {
            auto encoded = row[0].value().value_or("");
            // 历史 DTU 记录只消费完整字节，末尾孤立的半字节不参与解码。
            encoded.remove_suffix(encoded.size() % 2);
            std::string wire(encoded.size() / 2, '\0');
            if (!ruvia::decode_hex(encoded, ruvia::as_mutable_bytes(std::span(wire)))) {
                throw std::runtime_error("invalid DTU configuration encoding");
            }
            pb::ConfigItem item;
            item.set_kind(pb::CONFIG_ITEM_DTU);
            if (!item.mutable_dtu()->ParseFromString(wire)) {
                throw std::runtime_error("invalid DTU configuration");
            }
            items.push_back(std::move(item));
        }
        using Link = service::configuration::persistence::LinkEntity;
        using Model = service::configuration::persistence::DeviceModelEntity;
        auto database = db(c, "coordination");
        auto selection = service::configuration::deviceModelsQuery(database);
        selection.and_where(Link::column<"execution">("l").to_expr() == ruvia::db_expr::value("edge"))
            .and_where(Link::column<"edge_node_id">("l").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
            .and_where(Link::column<"deleted_at">("l").to_expr().is_null())
            .and_where(Model::column<"deleted_at">("p").to_expr().is_null());
        const auto devices = co_await service::configuration::loadDeviceModels(database, selection);
        if (calculations) {
            for (const auto& model : devices) {
                (*calculations)[model.device.id] = externalIoSupported ? model.calculation : service::configuration::DerivedConfiguration{ model.device.calculationConfig, {} };
            }
        }
        appendConfiguredDevices(items, devices, derivedFunctionLevel, externalIoSupported, derivedOutputTypes);

        co_return items;
    }

    // Edge 保留停用对象，显式发送 enabled=false；所有协议参数均来自 configuration。
    // derivedFunctionLevel 为节点固件的公式函数级别（0 不支持派生点）；超出级别的派生点拒绝整个配置，不降级下发。
    static void appendConfiguredDevices(std::vector<pb::ConfigItem>& items, const std::vector<service::configuration::DeviceModel>& devices, unsigned derivedFunctionLevel, bool externalIoSupported = false, bool derivedOutputTypes = false) {
        std::set<std::string> endpoints;
        for (const auto& model : devices) {
            const auto& definition = model.device;
            const auto& link = model.endpoint;
            const auto protocol = protocolValue(definition.protocol);
            if (protocol == pb::PROTOCOL_UNSPECIFIED) {
                throw std::invalid_argument("unsupported edge device protocol: " + definition.protocol);
            }
            if (endpoints.emplace(definition.linkId).second) {
                pb::ConfigItem item;
                item.set_kind(pb::CONFIG_ITEM_ENDPOINT);
                auto* value = item.mutable_endpoint();
                if (!setUuid(value->mutable_endpoint_id(), definition.linkId)) {
                    throw std::runtime_error("invalid edge link UUID");
                }
                value->set_name(link.name);
                value->set_interface_name(link.interfaceName);
                value->set_protocol(protocol);
                value->set_debug_enabled(link.debugEnabled);
                value->set_enabled(link.enabled);
                if (link.transport == "io") {
                    if (protocol != pb::PROTOCOL_EXTERNAL_IO || !externalIoSupported) {
                        throw std::invalid_argument("external IO endpoint requires node capability");
                    }
                    value->set_transport(pb::TRANSPORT_EXTERNAL_IO);
                } else if (link.transport == "serial") {
                    value->set_transport(pb::TRANSPORT_SERIAL);
                    value->set_mode(pb::LINK_MODE_SERIAL);
                    auto* serial = value->mutable_serial();
                    serial->set_channel(link.interfaceName);
                    serial->set_baud_rate(static_cast<std::uint32_t>(link.baudRate));
                    serial->set_data_bits(static_cast<std::uint32_t>(link.dataBits));
                    serial->set_stop_bits(static_cast<std::uint32_t>(link.stopBits));
                    serial->set_parity(link.parity);
                } else {
                    value->set_transport(pb::TRANSPORT_ETHERNET);
                    value->set_mode(link.mode == "TCP Server" ? pb::LINK_MODE_TCP_SERVER : pb::LINK_MODE_TCP_CLIENT);
                    value->set_ip(link.ip);
                    value->set_port(static_cast<std::uint32_t>(link.port));
                }
                items.push_back(std::move(item));
            }
            pb::ConfigItem device;
            device.set_kind(pb::CONFIG_ITEM_DEVICE);
            auto* value = device.mutable_device();
            setUuid(value->mutable_device_id(), definition.id);
            setUuid(value->mutable_endpoint_id(), definition.linkId);
            value->set_device_code(definition.code);
            value->set_name(definition.name);
            value->set_protocol(protocol);
            value->set_debug_enabled(definition.debugEnabled);
            value->set_timezone(definition.timezone);
            if (protocol == pb::PROTOCOL_MC || protocol == pb::PROTOCOL_FINS || protocol == pb::PROTOCOL_DLT645) {
                auto* connection = value->mutable_industrial();
                const auto& mc = definition.mcConnection;
                const auto& fins = definition.finsConnection;
                const auto& dlt = definition.dlt645Connection;
                connection->set_mc_four_e(mc.frame == service::collector::mc::FrameFormat::Binary4E);
                connection->set_mc_network(mc.network);
                connection->set_mc_station(mc.station);
                connection->set_mc_module_io(mc.moduleIo);
                connection->set_mc_multidrop(mc.multidrop);
                connection->set_mc_monitoring_timer(mc.monitoringTimer);
                connection->set_fins_destination_network(fins.destinationNetwork);
                connection->set_fins_destination_node(fins.destinationNode);
                connection->set_fins_destination_unit(fins.destinationUnit);
                connection->set_fins_source_network(fins.sourceNetwork);
                connection->set_fins_source_node(fins.sourceNode);
                connection->set_fins_source_unit(fins.sourceUnit);
                connection->set_dlt645_version(dlt.version == service::collector::dlt645::Version::V1997 ? 1997 : 2007);
                connection->set_dlt645_wakeup_bytes(dlt.wakeupBytes);
                protocol::packet(connection->mutable_dlt645_write_password(), "HEX", dlt.writePassword, "meter password");
                protocol::packet(connection->mutable_dlt645_operator_code(), "HEX", dlt.operatorCode, "meter operator");
            }
            if (protocol == pb::PROTOCOL_SL651) {
                const auto& mode = definition.sl651ResponseMode;
                if (mode.size() != 2 || mode[0] != 'M' || mode[1] < '1' || mode[1] > '4') {
                    throw std::invalid_argument("invalid SL651 response mode");
                }
                value->set_sl651_response_mode(static_cast<std::uint32_t>(mode[1] - '0'));
            }
            // 新固件 0 跟随 report_interval_sec；旧固件保留其兼容的一秒调度。
            value->set_io_interval_ms(0);
            value->set_report_interval_sec(static_cast<std::uint32_t>(definition.readInterval));
            value->set_online_timeout_sec(static_cast<std::uint32_t>(definition.onlineTimeout));
            value->set_modbus_slave_id(definition.slaveId);
            value->set_modbus_mode(definition.modbusMode);
            value->set_modbus_merge_gap(static_cast<std::uint32_t>(definition.modbusMergeGap));
            value->set_modbus_max_quantity(static_cast<std::uint32_t>(definition.modbusMaxQuantity));
            value->set_s7_connection_mode(definition.s7ConnectionMode);
            value->set_s7_connection_type(definition.s7ConnectionType);
            value->set_s7_rack(static_cast<std::uint32_t>(definition.s7Rack));
            value->set_s7_slot(static_cast<std::uint32_t>(definition.s7Slot));
            value->set_s7_local_tsap(definition.s7LocalTsap);
            value->set_s7_remote_tsap(definition.s7RemoteTsap);
            value->set_command_fast_read_duration_sec(static_cast<std::uint32_t>(definition.commandFastReadDuration));
            value->set_command_fast_read_interval_sec(static_cast<std::uint32_t>(definition.commandFastReadInterval));
            value->set_heartbeat_payload(protocol::bytes(definition.heartbeatBytes.data(), definition.heartbeatBytes.size()));
            value->set_enabled(model.enabled);
            items.push_back(std::move(device));
            if (externalIoSupported && model.enabled) {
                for (const auto& point : model.externalIo) {
                    pb::ConfigItem io;
                    io.set_kind(pb::CONFIG_ITEM_EXTERNAL_IO);
                    auto* target = io.mutable_external_io();
                    setUuid(target->mutable_device_id(), definition.id);
                    setUuid(target->mutable_model_id(), model.externalIoModelId);
                    target->set_point_id(point.id);
                    target->set_channel(point.channel);
                    target->set_kind(point.kind == "DI" ? pb::EXTERNAL_IO_DI : point.kind == "DO" ? pb::EXTERNAL_IO_DO
                                                                                                  : pb::EXTERNAL_IO_AI);
                    target->set_name(point.name);
                    target->set_unit(point.kind == "AI" ? "mA" : point.unit);
                    target->set_hidden(!point.visible);
                    items.push_back(std::move(io));
                }
            }
            for (const auto& point : model.derivedPoints) {
                // 停用时外部 IO 点不下发，派生定义也不能引用被省略的输入。
                if (!model.enabled && !model.externalIo.empty()) {
                    continue;
                }
                if (derivedFunctionLevel == 0) {
                    throw DerivedFunctionsUnsupported("边缘固件尚不支持派生点，请先升级固件");
                }
                if (const auto gap = service::common::derivedFunctionGap(point, derivedFunctionLevel)) {
                    throw DerivedFunctionsUnsupported("设备「" + definition.name + "」的" + *gap + "，请先升级边缘固件");
                }
                if (const auto gap = service::common::derivedOutputGap(point, derivedOutputTypes)) {
                    throw DerivedFunctionsUnsupported("设备「" + definition.name + "」的" + *gap);
                }
                pb::ConfigItem item;
                item.set_kind(pb::CONFIG_ITEM_DERIVED_POINT);
                auto* target = item.mutable_derived_point();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_point_id(point.id);
                target->set_name(point.name);
                target->set_unit(point.unit);
                target->set_kind(point.kind);
                target->set_expression(point.expression);
                target->set_boolean_result(point.valueType == "boolean");
                if (derivedOutputTypes) {
                    target->set_data_type(std::string(service::common::derivedDataType(point)));
                    target->set_rounding(point.rounding);
                }
                target->set_source_alias(point.sourceAlias);
                target->set_window_seconds(static_cast<std::uint32_t>(point.windowSeconds));
                target->set_max_age_seconds(static_cast<std::uint32_t>(point.maxAgeSeconds));
                target->set_hidden(!point.visible);
                for (const auto& [alias, id] : point.inputs) {
                    auto* input = target->add_inputs();
                    input->set_alias(alias);
                    input->set_point_id(id);
                }
                for (const auto& rule : point.unitRules) {
                    auto* unit = target->add_unit_rules();
                    unit->set_condition(rule.condition);
                    unit->set_unit(rule.unit);
                }
                items.push_back(std::move(item));
            }
            for (const auto& function : model.functions) {
                pb::ConfigItem item;
                item.set_kind(pb::CONFIG_ITEM_SL651_FUNCTION);
                auto* target = item.mutable_sl651_function();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_function_code(function.code);
                target->set_name(function.name);
                target->set_direction(function.direction);
                items.push_back(std::move(item));
            }
            for (const auto& element : definition.elements) {
                pb::ConfigItem item;
                if (protocol == pb::PROTOCOL_MODBUS) {
                    item.set_kind(pb::CONFIG_ITEM_MODBUS_REGISTER);
                    auto* target = item.mutable_modbus_register();
                    setUuid(target->mutable_device_id(), definition.id);
                    target->set_element_id(element.id);
                    target->set_name(element.name);
                    target->set_unit(element.unit);
                    target->set_register_type(element.registerType);
                    target->set_data_type(element.dataType);
                    target->set_byte_order(element.byteOrder);
                    target->set_address(static_cast<std::uint32_t>(element.address));
                    target->set_quantity(static_cast<std::uint32_t>(element.quantity));
                    target->set_scale(1.0);
                    target->set_decimals(static_cast<std::int32_t>(element.decimals));
                    target->set_writable(element.writable);
                } else if (protocol == pb::PROTOCOL_S7) {
                    item.set_kind(pb::CONFIG_ITEM_S7_AREA);
                    auto* target = item.mutable_s7_area();
                    setUuid(target->mutable_device_id(), definition.id);
                    target->set_element_id(element.id);
                    target->set_name(element.name);
                    target->set_unit(element.unit);
                    target->set_area(element.area);
                    target->set_db_number(static_cast<std::uint32_t>(element.dbNumber));
                    target->set_start(static_cast<std::uint32_t>(element.start));
                    target->set_start_bit(static_cast<std::uint32_t>(element.startBit));
                    target->set_size(static_cast<std::uint32_t>(element.size));
                    target->set_data_type(element.dataType);
                    target->set_scale(1.0);
                    target->set_decimals(static_cast<std::int32_t>(element.decimals));
                    target->set_writable(element.writable);
                } else if (protocol == pb::PROTOCOL_SL651) {
                    item.set_kind(pb::CONFIG_ITEM_SL651_ELEMENT);
                    auto* target = item.mutable_sl651_element();
                    setUuid(target->mutable_device_id(), definition.id);
                    target->set_function_code(element.functionCode);
                    target->set_element_id(element.id);
                    target->set_name(element.name);
                    target->set_unit(element.unit);
                    target->set_encoding(element.encoding);
                    target->set_length(static_cast<std::uint32_t>(element.length));
                    target->set_digits(static_cast<std::uint32_t>(element.digits));
                    const auto guide = protocol::packetBytes("HEX", element.guideHex, "sl651_guide");
                    target->set_guide(protocol::bytes(guide.data(), guide.size()));
                    target->set_fixed_position(element.positionMode == "OFFSET");
                    target->set_byte_offset(static_cast<std::uint32_t>(element.byteOffset));
                    target->set_response_element(element.responseElement);
                    target->set_writable(element.writable);
                } else {
                    item.set_kind(pb::CONFIG_ITEM_INDUSTRIAL_POINT);
                    auto* target = item.mutable_industrial_point();
                    setUuid(target->mutable_device_id(), definition.id);
                    target->set_element_id(element.id);
                    target->set_name(element.name);
                    target->set_unit(element.unit);
                    target->set_area(element.area);
                    target->set_data_type(element.dataType);
                    target->set_byte_order(element.byteOrder);
                    target->set_address(static_cast<std::uint32_t>(element.address));
                    target->set_bit(static_cast<std::uint32_t>(element.startBit));
                    target->set_scale(1.0);
                    target->set_decimals(static_cast<std::int32_t>(element.decimals));
                    target->set_identifier(element.guideHex);
                    target->set_length(static_cast<std::uint32_t>(element.length));
                    target->set_digits(static_cast<std::uint32_t>(element.digits));
                    target->set_writable(element.writable);
                }
                items.push_back(std::move(item));
            }
        }
    }
};

class EdgeControlService final {
  public:
    static ruvia::task<std::optional<std::chrono::milliseconds>> expirePendingIo(ruvia::web_worker_context& context) {
        using Task = persistence::EdgeTaskEntity;
        const auto pending = (Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() == std::string_view("pending"));
        const auto deadline = ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "startBeforeMs").cast(ruvia::db_data_type::big_int);
        const auto now = ruvia::db_expr::binary(ruvia::pg_expr::clock_timestamp().extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(std::int64_t{ 1000 }));
        auto expired = ruvia::db(context).repository<Task>().update_builder();
        expired.set({ Task::column<"status">().name(), ruvia::db_expr::value("failed") }).set({ Task::column<"result">().name(), (ruvia::db_expr::value(R"({"message":"控制发送期限已过，未执行"})")).cast(ruvia::db_data_type::jsonb) }).set({ Task::column<"updated_at">().name(), ruvia::db_expr::call("now") }).set({ Task::column<"completed_at">().name(), ruvia::db_expr::call("now") }).where(pending).and_where(deadline <= now);
        (void)co_await expired.execute();
        auto next = ruvia::db(context).repository<Task>().query_builder();
        next.select({ { "delay", (ruvia::db_expr::binary(ruvia::db_expr::aggregate("min", { deadline }), ruvia::db_binary_operator::subtract, now)).cast(ruvia::db_data_type::big_int) } }).where(pending);
        const auto rows = co_await next.get_raw_many();
        if (rows.empty() || !rows.front()[0].value()) {
            co_return std::nullopt;
        }
        co_return std::chrono::milliseconds(rows.front()[0].as<std::int64_t>().value());
    }

    static ruvia::task<std::string> executeOperation(ruvia::web_worker_context& context, std::string_view operation, std::string_view payload, ruvia::stop_token stop) {
        if (stop.stop_requested()) {
            service::common::fail(service::common::kServiceUnavailableErrorCode, "Edge operation cancelled", 503);
        }
        if (operation == service::message::edge::kQueueSnapshotOperation) {
            const auto request = service::message::rpc::decodeLinePair(payload);
            if (!request) {
                service::common::fail(10002, "Invalid edge snapshot payload", 400);
            }
            const auto nodeId = request->first;
            const auto actorId = request->second;
            if (!ruvia::uuid::try_parse(nodeId) || !ruvia::uuid::try_parse(actorId)) {
                service::common::fail(10002, "Invalid edge snapshot identifiers", 400);
            }
            const auto revision = co_await ConfigService::queueSnapshot(
                context,
                nodeId,
                actorId
            );
            co_return std::to_string(revision);
        }

        const auto request = service::message::rpc::decodeLinePair(payload);
        if (!request || !ruvia::uuid::try_parse(request->first)) {
            service::common::fail(10002, "Invalid edge control payload", 400);
        }
        const auto nodeId = request->first;
        const auto requestPayload = request->second;
        if (requestPayload.empty()) {
            service::common::fail(10002, "Empty edge control request", 400);
        }

        pb::Envelope envelope = service::edge::protocol::outbound(service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), context.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
        bool parsed = false;
        if (operation == "queue-network") {
            pb::NetworkConfigRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_network_config_request() = std::move(request);
            }
        } else if (operation == service::message::edge::kQueueIoOperation) {
            pb::CommandRequest command;
            parsed = command.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (!parsed || command.command_id().size() != 16 || !command.device_id().empty() || !command.external_io() || command.node_io_channel().empty() || command.values_size() != 1 || !command.values(0).has_expected()) {
                service::common::fail(10002, "Invalid node IO request", 400);
            }
            using Task = persistence::EdgeTaskEntity;
            const auto task = co_await ruvia::db(context).repository<Task>().find_first({ .where_ = Task::column<"id">() == service::common::uuidText(command.command_id()) && Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() == std::string_view("pending") });
            if (!task) {
                service::common::fail(17006, "Node IO task is unavailable", 409);
            }
            const auto parsedStored = ruvia::parse_json<service::message::edge::IoTaskRequest>(task->get<"request">());
            if (!parsedStored.has_value()) {
                throw std::runtime_error("invalid stored IO task request");
            }
            const auto& stored = parsedStored.value();
            const auto lease = co_await ruvia::redis(context).get(service::message::edge::sessionKey(nodeId));
            const auto session = lease ? session_state::parse(*lease) : std::nullopt;
            if (!session || *lease != stored.get<"session">().view() || stored.get<"channel">().view() != command.node_io_channel() || command.start_before_ms() != stored.get<"startBeforeMs">() || command.values(0).element_id() != command.node_io_channel() || command.values(0).expected().kind() != pb::VALUE_STRING || command.values(0).expected().string_value() != (stored.get<"value">() ? "1" : "0")) {
                service::common::fail(17006, "Node IO task or session changed", 409);
            }
            envelope.set_session_epoch(session->epoch);
            *envelope.mutable_command_request() = std::move(command);
        } else if (operation == "queue-firmware") {
            pb::FirmwareUpdateRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_firmware_update_request() = std::move(request);
            }
        } else if (operation == "request-logs") {
            pb::LogRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_log_request() = std::move(request);
            }
        } else if (operation == service::message::edge::kModbusGatewayOperation) {
            pb::ModbusGatewayRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_modbus_gateway_request() = std::move(request);
            }
        } else if (operation == "set-log-level") {
            pb::LogLevelRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_log_level_request() = std::move(request);
            }
        } else {
            service::common::fail(10002, "Unknown edge operation", 400);
        }
        if (!parsed) {
            service::common::fail(10002, "Invalid edge control request", 400);
        }
        const auto wire = protocol::encode(envelope);
        if (wire.empty()) {
            service::common::fail(10002, "Invalid edge control request", 400);
        }
        co_await dispatch::enqueue(ruvia::redis(context), context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId, wire);
        co_return "{}";
    }
};

} // namespace service::edge
