#pragma once

#include <algorithm>
#include <array>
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
#include <type_traits>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/crypto.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/database.h"
#include "service/common/derived_point.h"
#include "service/common/device.entity.h"
#include "service/common/edge.entity.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/ops.entity.h"
#include "service/common/redis_scope.h"
#include "service/common/uuid.h"
#include "service/features/configuration/configuration.service.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.entity.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/edge.types.h"
#include "service/features/edge/session/session.service.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/packet_log/packet_log.service.h"
#include "service/utils/base64.h"
#include "service/utils/log.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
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
    const auto text = ruvia::pg_expr::json_path_text(status, { "config", key });
    const auto valid = ruvia::pg_expr::regex(
        text,
        "^-?[0-9]{1,18}$"
    );
    return ruvia::db_expr::coalesce(
        { ruvia::db_expr::case_when({ { valid, (text).cast(ruvia::db_data_type::big_int) } }),
          ruvia::db_expr::value(std::int64_t{ 0 }) }
    );
}

inline ruvia::db_expr configState(const ruvia::db_expr& status) {
    return ruvia::db_expr::coalesce(
        { ruvia::pg_expr::json_path_text(status, { "config", "state" }),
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
    using Epoch = service::common::entities::AcquisitionEpochEntity;
    using ruvia::db_expr;
    const auto snapshotEpoch = db_expr::coalesce({
        ruvia::pg_expr::json_get_text(Snapshot::column<"payload">("snapshot").to_expr(), "epoch").cast(ruvia::db_data_type::big_int),
        db_expr::value(std::int64_t{ -1 }),
    });
    return snapshotEpoch < Epoch::column<"epoch">("epoch").to_expr();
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
    const auto nowMilliseconds = (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * db_expr::value(std::int64_t{ 1000 })).cast(db_data_type::big_int);
    const auto increment = db_expr::value(std::int64_t{ 1 });
    const auto revision = db_expr::greatest({
        nowMilliseconds,
        desired + increment,
        active + increment,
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
    updateBuilder.set(Node::column<"status">().set(ruvia::pg_expr::jsonb_set(status, { "config" }, ruvia::pg_expr::json_concat(config, pending))))
        .set(Node::column<"updated_at">().set_now())
        .where(Node::column<"id">().to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Node::column<"enrollment_status">() == "approved")
        .and_where(capabilityEnabled())
        .returning({ { "revision", desired } });
    if (observedDesired) {
        using Snapshot = persistence::EdgeAcquisitionSnapshotEntity;
        using Epoch = service::common::entities::AcquisitionEpochEntity;
        const auto expected = db_expr::value(static_cast<std::int64_t>(*observedDesired)).cast(db_data_type::big_int);
        const auto snapshotNode = Snapshot::column<"node_id">("snapshot").to_expr();
        ruvia::db_query staleSnapshot;
        staleSnapshot.select(snapshotNode)
            .from(Snapshot::table_name(), "snapshot")
            .join_using(ruvia::db_join_type::inner, Epoch::table_name(), "epoch", { Snapshot::column_name<"node_id">() })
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
auto requeueDesiredQuery(Database&& database, std::string_view nodeId, std::optional<std::uint64_t> reportedRevision = std::nullopt) {
    using Node = persistence::EdgeNodeEntity;
    using Snapshot = persistence::EdgeAcquisitionSnapshotEntity;
    using Epoch = service::common::entities::AcquisitionEpochEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    const auto status = Node::column<"status">("node").to_expr();
    const auto node = Node::column<"id">("node").to_expr();
    const auto desired = configVersion(status, "desiredVersion");
    const auto hasSnapshot = Snapshot::column<"revision">("snapshot").is_not_null();
    auto queryBuilder = database.template repository<Node>().query_builder("node");
    queryBuilder.select({
                            { "desired_revision", desired },
                            { "state", configState(status) },
                            { "message", db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), db_expr::value(std::string_view{}) }) },
                            { "stale_snapshot", db_expr::case_when({ { hasSnapshot, snapshotEpochIsStale() } }, db_expr::value(false).cast(db_data_type::boolean)) },
                            { "has_snapshot", hasSnapshot },
                        })
        .template join<Snapshot>(ruvia::db_join_type::left, "snapshot", (Snapshot::column<"node_id">("snapshot").to_expr() == node) && (Snapshot::column<"revision">("snapshot").to_expr() == desired))
        .template join<Epoch>(ruvia::db_join_type::left, "epoch", Epoch::column<"node_id">("epoch").to_expr() == node)
        .where(node == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Node::column<"enrollment_status">("node") == "approved")
        .and_where(capabilityEnabled());
    if (!reportedRevision) {
        queryBuilder.add_select({ { "active_revision", configVersion(status, "activeVersion") } });
    }
    return queryBuilder;
}

template <typename Database>
auto requeuePendingQuery(Database&& database, std::string_view nodeId, std::uint64_t revision, std::string_view expectedState, std::string_view expectedMessage) {
    using Node = persistence::EdgeNodeEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::text;
    const auto status = Node::column<"status">().to_expr();
    const auto statusWithState = ruvia::pg_expr::jsonb_set(status, { "config", "state" }, db_expr::call("to_jsonb", { text("pending") }));
    auto queryBuilder = database.template repository<Node>().update_builder();
    queryBuilder.set(Node::column<"status">().set(ruvia::pg_expr::jsonb_set(statusWithState, { "config", "message" }, db_expr::call("to_jsonb", { text("") }))))
        .set(Node::column<"updated_at">().set_now())
        .where(Node::column<"id">().to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Node::column<"enrollment_status">() == "approved")
        .and_where(capabilityEnabled())
        .and_where(configVersion(status, "desiredVersion") == db_expr::value(static_cast<std::int64_t>(revision)).cast(db_data_type::big_int))
        .and_where(configState(status) == expectedState)
        .and_where(db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), db_expr::value(std::string_view{}) }) == expectedMessage);
    return queryBuilder;
}

template <typename Database>
auto rejectBuildQuery(Database&& database, std::string_view message, std::string_view nodeId, std::uint64_t revision) {
    using Node = persistence::EdgeNodeEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::text;
    const auto status = Node::column<"status">().to_expr();
    const auto statusWithState = ruvia::pg_expr::jsonb_set(status, { "config", "state" }, db_expr::call("to_jsonb", { text("rejected") }));
    auto queryBuilder = database.template repository<Node>().update_builder();
    queryBuilder.set(Node::column<"status">().set(ruvia::pg_expr::jsonb_set(statusWithState, { "config", "message" }, db_expr::call("to_jsonb", { text(message) }))))
        .set(Node::column<"updated_at">().set_now())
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

// KEYS[1]=lease, KEYS[2]=data stream, KEYS[3]=registry, KEYS[4]=data input channel.
inline constexpr std::string_view kFencedPublishScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
-- Data entries may not be trimmed before the projector persists them.  A full
-- queue rejects the device message atomically; the caller then withholds its
-- protocol acknowledgement and retries after reconnecting.
if redis.call('XLEN', KEYS[2]) >= tonumber(ARGV[2]) then return 0 end
local arguments = {'*'}
for index = 3, #ARGV do arguments[#arguments + 1] = ARGV[index] end
local id = redis.call('XADD', KEYS[2], unpack(arguments))
redis.call('SADD', KEYS[3], KEYS[2])
redis.call('PUBLISH', KEYS[4], id)
return id
)lua";

inline constexpr std::string_view kMaximumLength{ "100000" };

// Appends `fields` (name/value pairs) to the projector Stream of one Worker.
// Returns false when the lease token is not current or the Stream is full.
template <typename Redis>
ruvia::task<bool> publishFenced(const Redis& redis, const service::message::RedisChannelScope& scope, std::size_t workerIndex, std::string_view instance, std::span<const std::string_view> fields, std::string_view operation) {
    const auto lease = service::message::edge::projector_stream::leaseKey(workerIndex, instance);
    const auto streamName = service::message::edge::projector_stream::stream(workerIndex, instance);
    constexpr auto registry = service::message::edge::projector_stream::kStreamRegistry;
    const auto token = service::message::edge::projector_stream::ownerToken(workerIndex, instance);
    const auto inputChannel = service::message::consumer::inputChannel(scope, streamName);
    const std::string_view keys[]{ lease, streamName, registry, inputChannel };
    std::vector<std::string_view> arguments;
    arguments.reserve(2 + fields.size());
    arguments.insert(arguments.end(), { token, kMaximumLength });
    arguments.insert(arguments.end(), fields.begin(), fields.end());
    static const ruvia::redis_script script{ kFencedPublishScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() == ruvia::redis_value::kind_type::integer && reply.integer() == 0) {
        co_return false;
    }
    if (!reply.is_string()) {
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

template <typename Redis>
ruvia::task<void> storeNode(const Redis& redis, std::string_view nodeId, const NodeSnapshot& snapshot) {
    const auto key = service::message::edge::metadataKey(nodeId);
    const auto arguments = storeArguments(snapshot);
    const std::string_view keys[]{ key };
    const std::vector<std::string_view> argumentViews(arguments.begin(), arguments.end());
    static const ruvia::redis_script script{ kStoreNodeScript };
    const auto reply = co_await redis.eval_script(script, keys, argumentViews);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("store edge metadata", reply);
    }
}

// Returns std::nullopt when the node hash does not exist.
template <typename Redis>
ruvia::task<std::optional<NodeSnapshot>> loadNode(const Redis& redis, std::string_view nodeId) {
    auto fields = co_await redis.hget_all(service::message::edge::metadataKey(nodeId));
    if (fields.empty()) {
        co_return std::nullopt;
    }
    NodeSnapshot snapshot;
    snapshot.reserve(fields.size());
    for (auto& field : fields) {
        auto device = decode(field.value());
        if (!device) {
            throw std::runtime_error("edge metadata hash contains an invalid device snapshot");
        }
        snapshot.emplace(std::move(field).take_key(), std::move(*device));
    }
    co_return snapshot;
}

inline std::int64_t onlineWindowMilliseconds(std::int64_t seconds) noexcept {
    if (seconds < 1) {
        seconds = 300;
    }
    if (seconds > std::numeric_limits<std::int64_t>::max() / 1000) {
        return std::numeric_limits<std::int64_t>::max();
    }
    return seconds * 1000;
}

// 运行投影的存储间隔：缺省或无效为 0（不限），协议校验与数据库约束保证合法值。
inline std::int64_t storageIntervalSeconds(std::string_view field) {
    const auto value = service::utils::parseInt64(field);
    return std::clamp<std::int64_t>(value.value_or(0), 0, service::message::kStorageIntervalSecondsMaximum);
}

inline std::int64_t storageIntervalSeconds(const ruvia::json_value& config) {
    const auto value = config.get<std::int64_t>("storageIntervalSeconds").take_value();
    return value ? std::clamp<std::int64_t>(*value, 0, service::message::kStorageIntervalSecondsMaximum) : 0;
}

// Device metadata of every approved or pending node, or of one node when `nodeId` is set.
template <typename Database>
auto catalogQuery(Database&& database, std::optional<std::string_view> nodeId) {
    using Node = service::edge::persistence::EdgeNodeEntity;
    using DeviceRow = service::common::entities::DeviceEntity;
    using LinkRow = service::common::entities::LinkEntity;
    using ModelRow = service::common::entities::DeviceModelEntity;
    using config::detail::textDefault;
    using ruvia::db_data_type;
    const auto protocolParams = DeviceRow::column<"protocol_params">("d").to_expr();
    const auto modelConfig = ModelRow::column<"config">("p").to_expr();
    const auto nodeKey = Node::column<"id">("n").to_expr();
    const auto deviceKey = DeviceRow::column<"id">("d").to_expr();
    auto queryBuilder = database.template repository<Node>().query_builder("n");
    queryBuilder.select({
                            { "node_id", nodeKey.cast(db_data_type::text) },
                            { "device_id", deviceKey.cast(db_data_type::text) },
                            { "link_id", DeviceRow::column<"link_id">("d").to_expr().cast(db_data_type::text) },
                            { "device_code", ruvia::pg_expr::json_get_text(protocolParams, "device_code") },
                            ModelRow::column<"protocol">("p").select(),
                            { "storage_policy", textDefault(ruvia::pg_expr::json_get_text(modelConfig, "storagePolicy"), "report") },
                            { "online_timeout", textDefault(ruvia::pg_expr::json_get_text(protocolParams, "online_timeout"), "300") },
                            { "storage_interval", textDefault(ruvia::pg_expr::json_get_text(modelConfig, "storageIntervalSeconds"), "0") },
                        })
        .template join<LinkRow>(ruvia::db_join_type::left, "l", (LinkRow::column<"edge_node_id">("l").to_expr() == nodeKey) && ((LinkRow::column<"execution">("l") == "edge") && LinkRow::column<"deleted_at">("l").is_null()))
        .template join<DeviceRow>(ruvia::db_join_type::left, "d", (DeviceRow::column<"link_id">("d") == LinkRow::column<"id">("l")) && DeviceRow::column<"deleted_at">("d").is_null())
        .template join<ModelRow>(ruvia::db_join_type::left, "p", (ModelRow::column<"device_id">("p").to_expr() == deviceKey) && ModelRow::column<"deleted_at">("p").is_null());
    if (nodeId) {
        queryBuilder.where(nodeKey == ruvia::db_expr::value(*nodeId).cast(db_data_type::uuid));
    }
    queryBuilder.order_by(nodeKey).add_order_by(deviceKey);
    return queryBuilder;
}

template <typename Context>
ruvia::task<Catalog> loadCatalogFromDatabase(Context& context, std::optional<std::string_view> nodeId = std::nullopt) {
    auto rows = co_await catalogQuery(db(context), nodeId).template get_many<persistence::CatalogEntry>();
    Catalog catalog;
    for (auto& row : rows) {
        auto& snapshot = catalog[std::move(row).template take<"node_id">()];
        if (row.template is_null<"device_id">() || row.template is_null<"link_id">() || row.template is_null<"device_code">() || row.template is_null<"protocol">()) {
            continue;
        }
        const auto timeout = service::utils::parseInt64(row.template get<"online_timeout">());
        Device device{
            std::move(row).template take<"link_id">(),
            std::move(row).template take<"device_code">(),
            std::move(row).template take<"protocol">(),
            std::move(row).template take<"storage_policy">(),
            onlineWindowMilliseconds(timeout.value_or(0)),
            storageIntervalSeconds(row.template get<"storage_interval">())
        };
        snapshot.emplace(std::move(row).template take<"device_id">(), std::move(device));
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
    // A NOSCRIPT retry can select individual entries by their original index.
    std::vector<const Catalog::value_type*> nodes;
    nodes.reserve(catalog.size());
    for (const auto& node : catalog) {
        nodes.push_back(&node);
    }
    static const ruvia::redis_script script{ kStoreNodeScript };
    (void)co_await service::utils::redis::evalShaPipeline(redis(context), script, "hydrate edge metadata", nodes.size(), [&nodes](auto& pipeline, std::string_view sha, std::size_t index) {
        const auto& [nodeId, snapshot] = *nodes[index];
        const auto key = service::message::edge::metadataKey(nodeId);
        const auto arguments = storeArguments(snapshot);
        const std::string_view keys[]{ key };
        const std::vector<std::string_view> argumentViews(arguments.begin(), arguments.end());
        pipeline.eval_sha(sha, keys, argumentViews);
    });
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
        using Link = service::common::entities::LinkEntity;
        using Node = persistence::EdgeNodeEntity;
        auto linkBuilder = db(c).template repository<Link>().query_builder("link");
        linkBuilder.select({ Link::column<"debug_enabled">("link").select(), Node::column<"name">("node").as("node_name") })
            .template join<Node>(ruvia::db_join_type::left, "node", Node::column<"id">("node") == Link::column<"edge_node_id">("link"))
            .where(Link::column<"id">("link") == linkId && Link::column<"edge_node_id">("link") == nodeId && Link::column<"deleted_at">("link").is_null());
        const auto link = co_await linkBuilder.template get_first<persistence::DebugLink>();
        if (!link) {
            co_return;
        }
        const bool captureLink = link->template get<"debug_enabled">() && !packet.device_only();
        bool captureDevice = false;
        if (!deviceId.empty()) {
            using Device = service::common::entities::DeviceEntity;
            auto deviceBuilder = db(c).template repository<Device>().query_builder();
            deviceBuilder.select({ Device::column<"debug_enabled">().select() })
                .where(Device::column<"id">() == deviceId && Device::column<"link_id">() == linkId && Device::column<"deleted_at">().is_null());
            const auto enabled = co_await deviceBuilder.template get_scalar<bool>();
            if (!enabled) {
                co_return;
            }
            captureDevice = *enabled;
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
        const auto nodeName = link->template is_null<"node_name">() ? std::string_view{} : std::string_view(link->template get<"node_name">());
        co_await packet_log::DebugPacketService::recordPacket(redis(c), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, c.template worker_state<service::common::UuidV7State>(), linkId, deviceId, packet.direction(), "edge", packet.client_address(), std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(packet.payload().data()), packet.payload().size()), packet.observed_at_ms(), captureLink, captureDevice, std::string(nodeId) + ":" + service::common::uuidText(packet.packet_id()), packet.status(), packet.reason(), parsedJson, packet.reply_to_packet_id().size() == 16 ? std::string(nodeId) + ":" + service::common::uuidText(packet.reply_to_packet_id()) : std::string{}, packet.has_parsed_value(), packet.payload_offset(), acquisitionId, nodeId, nodeName);
    }

    static ruvia::task<std::string> stageSnapshot(ruvia::db_transaction& transaction, service::common::UuidV7State& ids, std::string_view nodeId, std::string_view actorId, bool manual) {
        if (nodeId.empty()) {
            co_return std::string{};
        }
        if (!ruvia::uuid::try_parse(nodeId)) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (!ruvia::uuid::try_parse(actorId)) {
            service::common::fail(10002, "invalid edge snapshot actor", 400);
        }
        SnapshotRequest request;
        request.set<"actorId">(actorId).set<"manual">(manual);
        co_return co_await insertRequest(transaction, ids, nodeId, request);
    }

    template <typename Context>
    static ruvia::task<std::uint64_t> queueSnapshot(Context& c, std::string_view eventId) {
        Delivery delivery;
        co_await service::configuration::lockAcquisition(c, [&c, eventId, &delivery](ruvia::db_transaction& fence) {
            return prepare(c, fence, eventId, delivery);
        });
        if (!delivery.published) {
            co_await deliver(c, eventId, delivery);
        }
        if (delivery.errorCode != 0) {
            // Permanent build rejections are persisted outcomes, not transport
            // failures. The outbox owner can acknowledge them; HTTP still sees 409.
            if constexpr (std::is_same_v<Context, ruvia::web_worker_context>) {
                if (delivery.claimed) {
                    co_return 0;
                }
            }
            if (delivery.errorCode == 17011) {
                service::common::fail(17011, "边缘节点未批准或不支持设备配置", 409);
            }
            service::common::fail(17012, "节点配置无法下发，请查看配置状态中的原因", 409);
        }
        co_return delivery.revision;
    }

    template <typename Context>
    static ruvia::task<bool> requeueIfStale(Context& c, std::string_view nodeId, std::optional<std::uint64_t> reportedRevision = std::nullopt) {
        const auto desired = co_await config::detail::requeueDesiredQuery(db(c), nodeId, reportedRevision).template get_first<persistence::DesiredConfiguration>();
        if (!desired) {
            co_return false;
        }
        const auto revision = desired->template get<"desired_revision">();
        const auto& state = desired->template get<"state">();
        const auto activeRevision = reportedRevision ? *reportedRevision : desired->template get<"active_revision">();
        const bool staleSnapshot = !desired->template is_null<"stale_snapshot">() && desired->template get<"stale_snapshot">();
        const auto& message = desired->template get<"message">();
        if (staleSnapshot) {
            if (activeRevision > revision) {
                co_return false;
            }
        } else if ((state == "rejected" && desired->template get<"has_snapshot">()) ||
                   !config::detail::needsConfigurationReplay(revision, activeRevision, state, message)) {
            co_return false;
        }

        Delivery delivery;
        delivery.nodeId = nodeId;
        delivery.replay = !staleSnapshot;
        const auto eventId = co_await service::configuration::lockAcquisition(c, [&c, &delivery, revision, &state, &message](ruvia::db_transaction& fence) -> ruvia::task<std::string> {
            if (delivery.replay) {
                const auto updated = co_await config::detail::requeuePendingQuery(fence, delivery.nodeId, revision, state, message).execute();
                if (updated.affected_rows() == 0) {
                    co_return std::string{};
                }
                delivery.revision = revision;
                delivery.snapshot = co_await loadSnapshotByRevision(fence, delivery.nodeId, revision);
            } else {
                const auto next = co_await config::detail::queueSnapshotQuery(fence, delivery.nodeId, revision).template get_scalar<std::uint64_t>();
                if (!next) {
                    co_return std::string{};
                }
                delivery.revision = *next;
            }
            if (!delivery.snapshot) {
                co_await buildAndStore(c, fence, delivery);
            }
            if (!delivery.snapshot) {
                co_return std::string{};
            }
            co_await recordReplay(fence, delivery.nodeId, delivery.revision, *delivery.snapshot);
            SnapshotRequest request;
            request.set<"replay">(delivery.replay);
            bindRevision(request, delivery);
            co_return co_await insertRequest(fence, c.template worker_state<service::common::UuidV7State>(), delivery.nodeId, request);
        });
        if (delivery.revision != 0) {
            co_await service::live::notifyOutboxIfWorker(c);
        }
        if (eventId.empty()) {
            co_return false;
        }
        co_await deliver(c, eventId, delivery);
        co_return true;
    }

  private:
    using Snapshot = AcquisitionSnapshot;
    using Outbox = service::common::entities::OutboxEventEntity;

    struct Delivery final {
        std::string nodeId;
        std::uint64_t revision{};
        std::optional<Snapshot> snapshot;
        std::int64_t errorCode{};
        bool replay{};
        bool claimed{};
        bool published{};
    };

    static ruvia::task<void> recordReplay(ruvia::db_transaction& fence, std::string_view nodeId, std::uint64_t revision, const Snapshot& snapshot) {
        auto insert = revisionInsert(fence, nodeId, revision, snapshot, std::nullopt);
        using Revision = persistence::EdgeConfigRevisionEntity;
        ruvia::db_conflict_options conflict;

        const std::array<ruvia::borrowed_text, 2> sourceColumns1{ { Revision::column<"node_id">().name(), Revision::column<"revision">().name() } };
        conflict.conflict_target_ = sourceColumns1;

        const std::array<ruvia::db_assignment, 5> conflictUpdates2{ { Revision::column<"sha256">().set_excluded(), Revision::column<"item_count">().set_excluded(), Revision::column<"status">().set(std::string_view{ "pending" }), Revision::column<"message">().set(std::string_view{}), Revision::column<"completed_at">().set_null() } };
        const std::array<ruvia::borrowed_text, 5> updatedColumns{ { Revision::column<"sha256">().name(), Revision::column<"item_count">().name(), Revision::column<"status">().name(), Revision::column<"message">().name(), Revision::column<"completed_at">().name() } };
        conflict.update_columns_ = updatedColumns;
        conflict.update_set_ = conflictUpdates2;

        insert.on_conflict(conflict);
        (void)co_await insert.execute();
    }

    static ruvia::task<std::string> insertRequest(ruvia::db_transaction& transaction, service::common::UuidV7State& ids, std::string_view nodeId, const SnapshotRequest& request) {
        using ruvia::db_data_type;
        using ruvia::db_expr;
        auto eventId = service::utils::nextUuid(ids);
        const auto payload = ruvia::to_json(request);
        // Give the synchronous path first delivery. The stored deadline also
        // covers a crash before that caller gets as far as acquiring the event.
        const std::array<ruvia::pg_named_argument, 1> delay{ { { "secs", db_expr::value(1) } } };
        const std::array<std::string_view, 8> columns{
            Outbox::column_name<"id">(),
            Outbox::column_name<"event_type">(),
            Outbox::column_name<"aggregate_type">(),
            Outbox::column_name<"aggregate_id">(),
            Outbox::column_name<"action">(),
            Outbox::column_name<"schema_version">(),
            Outbox::column_name<"payload">(),
            Outbox::column_name<"available_at">()
        };
        ruvia::db_values_builder values(columns);
        values.row({ db_expr::value(eventId).cast(db_data_type::uuid), db_expr::value(service::common::kEdgeSnapshotEvent), db_expr::value("edge_node"), db_expr::value(nodeId), db_expr::value("sync"), db_expr::value(1), db_expr::value(payload).cast(db_data_type::jsonb), ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, delay) });
        auto insert = transaction.repository<Outbox>().insert_builder();
        insert.insert_from(columns, values.query());
        (void)co_await insert.execute();
        co_return eventId;
    }

    static void bindRevision(SnapshotRequest& request, const Delivery& delivery) {
        if (delivery.revision != 0) {
            request.set<"revision">(delivery.revision);
        }
        if (delivery.errorCode != 0) {
            request.set<"errorCode">(delivery.errorCode);
        } else if (delivery.snapshot && delivery.snapshot->items.empty()) {
            request.set<"emptySnapshot">(snapshotDocument(*delivery.snapshot));
        }
    }

    template <typename Context>
    static ruvia::task<void> buildAndStore(Context& c, ruvia::db_transaction& fence, Delivery& delivery) {
        auto built = co_await buildSnapshot(c, fence, delivery.nodeId, delivery.revision);
        if (!built) {
            delivery.errorCode = 17012;
            co_return;
        }
        delivery.snapshot = co_await storeSnapshot(fence, delivery.nodeId, std::move(*built));
    }

    template <typename Context>
    static ruvia::task<void> prepare(Context& c, ruvia::db_transaction& fence, std::string_view eventId, Delivery& delivery) {
        // The synchronous caller and the outbox claimant may race. Lock the
        // event before reading the revision, then serialize writers per node.
        ruvia::db_find_options options;
        options.where_ = Outbox::column<"id">() == eventId && Outbox::column<"event_type">() == service::common::kEdgeSnapshotEvent &&
            Outbox::column<"aggregate_type">() == "edge_node" && Outbox::column<"schema_version">() == 1;
        options.lock_ = ruvia::db_lock_options{ .mode_ = ruvia::db_row_lock::update };
        const std::optional<Outbox> event = co_await fence.repository<Outbox>().find_first(options);
        if (!event || !event->is_null<"dead_lettered_at">()) {
            throw std::runtime_error("edge snapshot event unavailable");
        }
        auto request = std::move(ruvia::parse_json<SnapshotRequest>(event->get<"payload">())).value();
        delivery.nodeId = event->get<"aggregate_id">();
        delivery.revision = request.get<"revision">().value_or(0);
        delivery.replay = request.get<"replay">().value_or(false);
        delivery.claimed = !event->is_null<"claim_id">();
        delivery.published = !event->is_null<"published_at">();
        delivery.errorCode = request.get<"errorCode">().value_or(0);
        if (delivery.published || delivery.errorCode != 0 || request.get<"covered">().value_or(false)) {
            co_return;
        }
        using Node = persistence::EdgeNodeEntity;
        auto lock = fence.repository<Node>().query_builder();
        lock.select({ Node::column<"id">().select() }).where(Node::column<"id">() == delivery.nodeId).lock({ .mode_ = ruvia::db_row_lock::update });
        (void)co_await lock.get_scalar<std::string>();
        const std::optional<persistence::DesiredConfiguration> desired = co_await config::detail::requeueDesiredQuery(fence, delivery.nodeId).template get_first<persistence::DesiredConfiguration>();
        if (delivery.revision != 0) {
            // Never regenerate a snapshot from newer business rows on retry.
            if (!desired || desired->get<"desired_revision">() != delivery.revision ||
                desired->get<"active_revision">() >= delivery.revision || desired->get<"state">() == "rejected") {
                co_return;
            }
            if (const auto& empty = request.get<"emptySnapshot">()) {
                ruvia::sha256 hash;
                delivery.snapshot = decodeSnapshot(delivery.nodeId, delivery.revision, ruvia::encode_lower_hex(hash.finish()), empty->view());
            } else {
                delivery.snapshot = co_await loadSnapshotByRevision(fence, delivery.nodeId, delivery.revision);
                if (!delivery.snapshot) {
                    throw std::runtime_error("missing persisted edge snapshot");
                }
            }
            co_return;
        }

        const auto& actor = request.get<"actorId">();
        if (!actor || !ruvia::uuid::try_parse(actor->view())) {
            throw std::invalid_argument("invalid edge snapshot actor");
        }
        if (!desired) {
            delivery.errorCode = 17011;
        } else if (!request.get<"manual">().value_or(false) && desired->get<"has_snapshot">() &&
                   (desired->is_null<"stale_snapshot">() || !desired->get<"stale_snapshot">())) {
            // Another writer or heartbeat already covered this acquisition epoch.
            delivery.revision = desired->get<"desired_revision">();
            request.set<"covered">(true);
        } else {
            const auto next = co_await config::detail::queueSnapshotQuery(fence, delivery.nodeId, std::nullopt).template get_scalar<std::uint64_t>();
            if (!next) {
                throw std::runtime_error("locked edge snapshot target unavailable");
            }
            delivery.revision = *next;
            co_await buildAndStore(c, fence, delivery);
            if (delivery.snapshot) {
                (void)co_await revisionInsert(fence, delivery.nodeId, delivery.revision, *delivery.snapshot, actor->view()).execute();
            }
        }
        bindRevision(request, delivery);
        const auto payload = ruvia::to_json(request);
        auto update = fence.repository<Outbox>().update_builder();
        update.set(Outbox::column<"payload">().set(ruvia::db_expr::value(payload).cast(ruvia::db_data_type::jsonb)))
            .where(Outbox::column<"id">() == eventId);
        if ((co_await update.execute()).affected_rows() != 1) {
            throw std::runtime_error("edge snapshot event lost");
        }
    }

    template <typename Context>
    static ruvia::task<void> deliver(Context& c, std::string_view eventId, const Delivery& delivery) {
        if (delivery.snapshot) {
            co_await replaceQueue(c, eventId, delivery);
            co_await metadata::publishNode(c, delivery.nodeId);
        }
        // Claimed events are acknowledged exclusively by their lease owner.
        if (!delivery.claimed) {
            auto ack = db(c).template repository<Outbox>().update_builder();
            ack.set(Outbox::column<"published_at">().set_now())
                .set(Outbox::column<"attempts">().increment(1))
                .set(Outbox::column<"last_error">().set_null())
                .where(Outbox::column<"id">() == eventId)
                .and_where(Outbox::column<"claim_id">().is_null())
                .and_where(Outbox::column<"published_at">().is_null())
                .and_where(Outbox::column<"dead_lettered_at">().is_null());
            (void)co_await ack.execute();
        }
    }

    static std::string snapshotDocument(const Snapshot& snapshot) {
        SnapshotDocument document;
        document.set<"epoch">(snapshot.epoch);
        auto& wires = document.ensure<"wires">();
        wires.reserve(snapshot.wires.size());
        for (const auto& wire : snapshot.wires) {
            wires.emplace_back(ruvia::base64_encode(wire));
        }
        auto& calculations = document.ensure<"calculations">();
        calculations.reserve(snapshot.calculations.size());
        for (const auto& [deviceId, definition] : snapshot.calculations) {
            auto& calculation = calculations.emplace_back();
            calculation.set<"deviceId">(deviceId).set<"config">(definition.config);
            auto& sources = calculation.ensure<"sources">();
            sources.reserve(definition.sources.size());
            for (const auto& source : definition.sources) {
                sources.emplace_back(source);
            }
        }
        return ruvia::to_json(document);
    }

    static Snapshot decodeSnapshot(std::string_view nodeId, std::uint64_t revision, std::string_view digest, std::string_view payload) {
        const auto parsedDocument = ruvia::parse_json<SnapshotDocument>(payload);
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
            items = co_await loadItems(fence, nodeId, &calculations);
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
            auto capabilityBuilder = fence.repository<persistence::EdgeNodeEntity>().query_builder();
            capabilityBuilder.select({ { "protocols", ruvia::pg_expr::json_get(persistence::EdgeNodeEntity::column<"capability">().to_expr(), "protocols").cast(ruvia::db_data_type::text) } })
                .where(persistence::EdgeNodeEntity::column<"id">().to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
            const auto protocols = co_await capabilityBuilder.template get_scalar<std::string>();
            std::set<std::string, std::less<>> declared;
            if (protocols) {
                if (const auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(*protocols); parsed.has_value()) {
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
    static ruvia::task<void> replaceQueue(Context& c, std::string_view eventId, const Delivery& delivery) {
        const auto& nodeId = delivery.nodeId;
        const auto& wires = delivery.snapshot->wires;
        const std::string key = service::message::edge::configKey(nodeId);
        const std::string revisionKey = service::message::edge::configRevisionKey(nodeId);
        const std::string deliveryKey = service::message::edge::configDeliveryKey(nodeId);
        const std::array<std::string_view, 3> keys{ key, revisionKey, deliveryKey };
        const auto revisionText = std::to_string(delivery.revision);
        std::vector<std::string_view> values;
        values.reserve(wires.size() + 3);
        values.push_back(revisionText);
        values.push_back(eventId);
        values.push_back(delivery.replay ? "1" : "0");
        for (const auto& wire : wires) {
            values.push_back(wire);
        }
        static const ruvia::redis_script script{ persistence::kReplaceQueueScript };
        const auto reply = co_await redis(c).eval_script(script, keys, values);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("replace edge configuration queue", reply);
        }
        if (reply.integer() > 0) {
            co_await dispatch::notifyNode(redis(c), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId);
        }
    }

  public:
    template <typename Database>
    static ruvia::task<std::optional<AcquisitionSnapshot>> loadSnapshotByDigest(Database& database, std::string_view nodeId, std::string_view digest) {
        using Entity = persistence::EdgeAcquisitionSnapshotEntity;
        ruvia::db_find_options options;
        options.where_ = (Entity::column<"node_id">() == nodeId) && (Entity::column<"digest">() == digest);
        const auto row = co_await database.template repository<Entity>().find_first(options);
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
            const auto policy = config.get<ruvia::model_string>("storagePolicy").take_value();
            const auto protocol = protocol::TelemetryValues::protocolName(device.protocol());
            if (!policy || (policy->view() != "report" && policy->view() != "change") || protocol.empty()) {
                throw std::runtime_error("invalid snapshot device policy");
            }
            result.emplace(id, metadata::Device{ service::common::uuidText(device.endpoint_id()), device.device_code(), protocol, std::string(policy->view()), metadata::onlineWindowMilliseconds(device.online_timeout_sec()), metadata::storageIntervalSeconds(config) });
        }
        return result;
    }

    template <typename Database>
    static ruvia::task<std::vector<pb::ConfigItem>>
    loadItems(Database& database, std::string_view nodeId, std::map<std::string, service::configuration::DerivedConfiguration>* calculations = nullptr) {
        std::vector<pb::ConfigItem> items;
        using Node = persistence::EdgeNodeEntity;
        auto capabilityBuilder = database.template repository<Node>().query_builder();
        capabilityBuilder.select({ Node::column<"capability">().select() }).where(Node::column<"id">().to_expr() == service::common::database::uuid(nodeId));
        const auto supported = co_await capabilityBuilder.template get_scalar<std::string>();
        const auto parsedCapability = ruvia::json_value::parse(supported ? std::string_view(*supported) : std::string_view("{}"));
        if (!parsedCapability.has_value()) {
            throw std::runtime_error("invalid edge capability");
        }
        const auto& capabilityJson = parsedCapability.value();
        const auto dtuSupported = capabilityJson.template get<bool>("dtu").take_value();
        const unsigned derivedFunctionLevel = supported ? service::common::derivedFunctionLevel(capabilityJson) : 0U;
        const bool derivedOutputTypes = capabilityJson.template get<bool>("derivedOutputTypes").take_value().value_or(false);
        const auto externalIo = capabilityJson.template get<ruvia::json_value>("externalIo").take_value();
        const auto externalIoSupportedValue = externalIo ? externalIo->template get<bool>("supported").take_value() : std::nullopt;
        const bool externalIoSupported = externalIoSupportedValue.value_or(false);
        using Dtu = persistence::EdgeDtuEntity;
        auto dtuBuilder = database.template repository<Dtu>().query_builder();
        dtuBuilder.select({ Dtu::column<"wire_hex">().select() })
            .where(Dtu::column<"node_id">().to_expr() == service::common::database::uuid(nodeId))
            .order_by(Dtu::column<"channel_id">().asc());
        const auto channels = co_await dtuBuilder.template get_scalars<std::string>();
        if (!channels.empty() && !dtuSupported.value_or(false)) {
            throw std::runtime_error("边缘固件尚未声明支持 DTU 透传，不能下发透传配置");
        }
        for (std::string_view encoded : channels) {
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
        using Link = service::common::entities::LinkEntity;
        using Model = service::common::entities::DeviceModelEntity;
        auto selection = service::configuration::deviceModelsQuery(database);
        selection.and_where(Link::column<"execution">("l") == "edge")
            .and_where(Link::column<"edge_node_id">("l").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
            .and_where(Link::column<"deleted_at">("l").is_null())
            .and_where(Model::column<"deleted_at">("p").is_null());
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
                const auto required = service::common::derivedFunctionRequirements(point, derivedFunctionLevel);
                if (required.level > derivedFunctionLevel) {
                    throw DerivedFunctionsUnsupported("设备「" + definition.name + "」的派生点「" + point.name + "」使用的 " + required.names + " 需要公式函数级别 " + std::to_string(required.level) + "，固件仅支持级别 " + std::to_string(derivedFunctionLevel) + "，请先升级边缘固件");
                }
                if (!derivedOutputTypes && service::common::hasExtendedDerivedOutput(point)) {
                    throw DerivedFunctionsUnsupported("设备「" + definition.name + "」的派生点「" + point.name + "」的输出数据类型需要升级边缘固件至 0.3.89 或更新版本");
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
        const auto now = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * ruvia::db_expr::value(std::int64_t{ 1000 });
        auto expired = ruvia::db(context).repository<Task>().update_builder();
        expired.set(Task::column<"status">().set("failed")).set(Task::column<"result">().set((ruvia::db_expr::value(R"({"message":"控制发送期限已过，未执行"})")).cast(ruvia::db_data_type::jsonb))).set(Task::column<"updated_at">().set_now()).set(Task::column<"completed_at">().set_now()).where(pending).and_where(deadline <= now);
        if ((co_await expired.execute()).affected_rows() > 0) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
        auto next = ruvia::db(context).repository<Task>().query_builder();
        next.select({ { "delay", ((ruvia::db_expr::min)(deadline)-now).cast(ruvia::db_data_type::big_int) } }).where(pending);
        const auto delay = co_await next.get_scalar<std::int64_t>();
        if (!delay) {
            co_return std::nullopt;
        }
        co_return std::chrono::milliseconds(*delay);
    }

    template <typename Context>
    static ruvia::task<void> executeOperation(Context& context, service::message::edge::NodeOperation operation, std::string_view nodeId, std::string_view requestPayload, ruvia::stop_token stop = {}) {
        using service::message::edge::NodeOperation;
        if (stop.stop_requested()) {
            service::common::fail(service::common::kServiceUnavailableErrorCode, "Edge operation cancelled", 503);
        }
        if (!ruvia::uuid::try_parse(nodeId)) {
            service::common::fail(10002, "Invalid edge control payload", 400);
        }
        if (requestPayload.empty()) {
            service::common::fail(10002, "Empty edge control request", 400);
        }

        pb::Envelope envelope = service::edge::protocol::outbound(service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), context.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
        bool parsed = false;
        switch (operation) {
            case NodeOperation::QueueNetwork: {
                pb::NetworkConfigRequest request;
                parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
                if (parsed) {
                    *envelope.mutable_network_config_request() = std::move(request);
                }
                break;
            }
            case NodeOperation::QueueIo: {
                pb::CommandRequest command;
                parsed = command.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
                if (!parsed || command.command_id().size() != 16 || !command.device_id().empty() || !command.external_io() || command.node_io_channel().empty() || command.values_size() != 1 || !command.values(0).has_expected()) {
                    service::common::fail(10002, "Invalid node IO request", 400);
                }
                using Task = persistence::EdgeTaskEntity;
                const auto task = co_await ruvia::db(context).template repository<Task>().find_first({ .where_ = Task::column<"id">() == service::common::uuidText(command.command_id()) && Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() == std::string_view("pending") });
                if (!task) {
                    service::common::fail(17006, "Node IO task is unavailable", 409);
                }
                const auto parsedStored = ruvia::parse_json<service::message::edge::IoTaskRequest>(task->template get<"request">());
                if (!parsedStored.has_value()) {
                    throw std::runtime_error("invalid stored IO task request");
                }
                const auto& stored = parsedStored.value();
                const auto lease = co_await ruvia::redis(context).get(service::message::edge::sessionKey(nodeId));
                const auto session = lease ? session_state::parse(*lease) : std::nullopt;
                if (!session || *lease != stored.template get<"session">().view() || stored.template get<"channel">().view() != command.node_io_channel() || command.start_before_ms() != stored.template get<"startBeforeMs">() || command.values(0).element_id() != command.node_io_channel() || command.values(0).expected().kind() != pb::VALUE_STRING || command.values(0).expected().string_value() != (stored.template get<"value">() ? "1" : "0")) {
                    service::common::fail(17006, "Node IO task or session changed", 409);
                }
                envelope.set_session_epoch(session->epoch);
                *envelope.mutable_command_request() = std::move(command);
                break;
            }
            case NodeOperation::QueueFirmware: {
                pb::FirmwareUpdateRequest request;
                parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
                if (parsed) {
                    *envelope.mutable_firmware_update_request() = std::move(request);
                }
                break;
            }
            case NodeOperation::RequestLogs: {
                pb::LogRequest request;
                parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
                if (parsed) {
                    *envelope.mutable_log_request() = std::move(request);
                }
                break;
            }
            case NodeOperation::ModbusGateway: {
                pb::ModbusGatewayRequest request;
                parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
                if (parsed) {
                    *envelope.mutable_modbus_gateway_request() = std::move(request);
                }
                break;
            }
            case NodeOperation::SetLogLevel: {
                pb::LogLevelRequest request;
                parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
                if (parsed) {
                    *envelope.mutable_log_level_request() = std::move(request);
                }
                break;
            }
        }
        if (!parsed) {
            service::common::fail(10002, "Invalid edge control request", 400);
        }
        const auto wire = protocol::encode(envelope);
        if (wire.empty()) {
            service::common::fail(10002, "Invalid edge control request", 400);
        }
        co_await dispatch::enqueue(ruvia::redis(context), context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId, service::message::edge::egressKey(nodeId), wire);
    }
};

} // namespace service::edge
