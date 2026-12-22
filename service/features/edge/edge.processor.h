#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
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
#include "service/common/edge/edge.message.h"
#include "service/common/edge/edge.port.h"
#include "service/common/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/redis_scope.h"
#include "service/common/telemetry/derived_point.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.entity.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/edge.types.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/live/live.processor.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/packet_log/packet_log.processor.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::edge {

// Worker-local socket targets. Redis consumption is driven by the runtime.
class SessionDispatcher final {
  public:
    using SessionWake = std::function<void()>;
    using SessionFailure = std::function<void(std::string_view)>;

    void activate(std::size_t index);

    void clear() noexcept;

    [[nodiscard]] std::size_t workerIndex() const;

    void registerSession(std::string nodeId, std::uint64_t epoch, SessionWake wake, SessionFailure failure = {});

    void unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept;

    [[nodiscard]] bool failed() const noexcept;

    void failSessions(std::string_view reason) noexcept;

    bool deliver(std::string_view nodeId);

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

ruvia::db_expr textDefault(ruvia::db_expr value, std::string_view fallback);

ruvia::db_expr booleanText(ruvia::db_expr value);

ruvia::db_expr configVersion(const ruvia::db_expr& status, std::string_view key);

ruvia::db_expr configState(const ruvia::db_expr& status);

inline constexpr std::string_view kMissingProtocolMessage = "边缘固件尚未声明支持协议 ";
inline constexpr std::string_view kMissingProtocolCode = "missing_protocol:";

bool needsConfigurationReplay(std::uint64_t desiredRevision, std::uint64_t activeRevision, std::string_view state, std::string_view message);

ruvia::db_predicate capabilityEnabled();

ruvia::db_expr snapshotEpochIsStale();

template <typename Database>
auto queueSnapshotQuery(Database&& database, std::string_view nodeId, std::optional<std::uint64_t> observedDesired) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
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
        using Epoch = service::edge_node::entities::AcquisitionEpochEntity;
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
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Snapshot = persistence::EdgeAcquisitionSnapshotEntity;
    using Epoch = service::edge_node::entities::AcquisitionEpochEntity;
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
    using Node = service::edge_node::entities::EdgeNodeEntity;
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
    using Node = service::edge_node::entities::EdgeNodeEntity;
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

std::int64_t onlineWindowMilliseconds(std::int64_t seconds) noexcept;

// 运行投影的存储间隔：缺省或无效为 0（不限），协议校验与数据库约束保证合法值。
std::int64_t storageIntervalSeconds(std::string_view field);

std::int64_t storageIntervalSeconds(const ruvia::json_value& config);

// Device metadata of every approved or pending node, or of one node when `nodeId` is set.
template <typename Database>
auto catalogQuery(Database&& database, std::optional<std::string_view> nodeId) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using DeviceRow = service::device::entities::DeviceEntity;
    using LinkRow = service::link::entities::LinkEntity;
    using ModelRow = service::device::entities::DeviceModelEntity;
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
        using Link = service::link::entities::LinkEntity;
        using Node = service::edge_node::entities::EdgeNodeEntity;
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
            using Device = service::device::entities::DeviceEntity;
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

    static ruvia::task<std::string> stageSnapshot(ruvia::db_transaction& transaction, service::common::UuidV7State& ids, std::string_view nodeId, std::string_view actorId, bool manual);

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
    using Outbox = service::system::entities::OutboxEventEntity;

    struct Delivery final {
        std::string nodeId;
        std::uint64_t revision{};
        std::optional<Snapshot> snapshot;
        std::int64_t errorCode{};
        bool replay{};
        bool claimed{};
        bool published{};
    };

    static ruvia::task<void> recordReplay(ruvia::db_transaction& fence, std::string_view nodeId, std::uint64_t revision, const Snapshot& snapshot);

    static ruvia::task<std::string> insertRequest(ruvia::db_transaction& transaction, service::common::UuidV7State& ids, std::string_view nodeId, const SnapshotRequest& request);

    static void bindRevision(SnapshotRequest& request, const Delivery& delivery);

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
        using Node = service::edge_node::entities::EdgeNodeEntity;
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

    static std::string snapshotDocument(const Snapshot& snapshot);

    static Snapshot decodeSnapshot(std::string_view nodeId, std::uint64_t revision, std::string_view digest, std::string_view payload);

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

    static ruvia::task<Snapshot> storeSnapshot(ruvia::db_transaction& fence, std::string_view nodeId, Snapshot snapshot);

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

    static pb::Protocol protocolValue(std::string_view value);

    static bool setUuid(std::string* field, std::string_view text);

    static bool encodeItem(const pb::ConfigItem& item, std::string& output);

    static ruvia::sha256_digest itemDigest(std::string_view canonical);

    static void appendWire(std::vector<std::string>& output, const pb::Envelope& envelope);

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
            auto capabilityBuilder = fence.repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
            capabilityBuilder.select({ { "protocols", ruvia::pg_expr::json_get(service::edge_node::entities::EdgeNodeEntity::column<"capability">().to_expr(), "protocols").cast(ruvia::db_data_type::text) } })
                .where(service::edge_node::entities::EdgeNodeEntity::column<"id">().to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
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

    static bool snapshotMatches(const AcquisitionSnapshot& snapshot, const std::vector<pb::ConfigItem>& current, const std::map<std::string, service::configuration::DerivedConfiguration>& calculations);

    static metadata::NodeSnapshot snapshotCatalog(const AcquisitionSnapshot& snapshot);

    template <typename Database>
    static ruvia::task<std::vector<pb::ConfigItem>>
    loadItems(Database& database, std::string_view nodeId, std::map<std::string, service::configuration::DerivedConfiguration>* calculations = nullptr) {
        std::vector<pb::ConfigItem> items;
        using Node = service::edge_node::entities::EdgeNodeEntity;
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
        using Dtu = service::edge_node::entities::EdgeDtuEntity;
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
        using Link = service::link::entities::LinkEntity;
        using Model = service::device::entities::DeviceModelEntity;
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
    static void appendConfiguredDevices(std::vector<pb::ConfigItem>& items, const std::vector<service::configuration::DeviceModel>& devices, unsigned derivedFunctionLevel, bool externalIoSupported = false, bool derivedOutputTypes = false);
};

class EdgeControlService final {
  public:
    static ruvia::task<std::optional<std::chrono::milliseconds>> expirePendingIo(ruvia::web_worker_context& context);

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
                using Task = service::edge_node::entities::EdgeTaskEntity;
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
