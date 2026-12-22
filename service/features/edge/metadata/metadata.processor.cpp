#include "service/features/edge/metadata/metadata.processor.h"

#include <algorithm>
#include <cstddef>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/edge/edge.message.h"
#include "service/features/edge/config_snapshot/status.internal.h"
#include "service/features/edge/metadata/metadata.entity.h"
#include "service/features/edge/metadata/metadata.protocol.h"
#include "service/features/edge/projection/publisher.processor.h"
#include "service/features/edge/session/session.entity.h"
#include "service/infra/redis/commands.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/utils/number.h"

namespace service::edge::metadata {

namespace {

// HSET field/value pairs of kStoreNodeScript for one node snapshot.
std::vector<std::string> storeArguments(const NodeSnapshot& snapshot) {
    std::vector<std::string> arguments;
    arguments.reserve(snapshot.size() * 2);
    for (const auto& [deviceId, device] : snapshot) {
        arguments.push_back(deviceId);
        arguments.push_back(encode(device));
    }
    return arguments;
}

// Device metadata of every approved or pending node, or of one node when `nodeId` is set.
auto catalogQuery(ruvia::db_executor& database, std::optional<std::string_view> nodeId) {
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
    auto queryBuilder = database.repository<Node>().query_builder("n");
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
        .join<LinkRow>(ruvia::db_join_type::left, "l", (LinkRow::column<"edge_node_id">("l").to_expr() == nodeKey) && ((LinkRow::column<"execution">("l") == "edge") && LinkRow::column<"deleted_at">("l").is_null()))
        .join<DeviceRow>(ruvia::db_join_type::left, "d", (DeviceRow::column<"link_id">("d") == LinkRow::column<"id">("l")) && DeviceRow::column<"deleted_at">("d").is_null())
        .join<ModelRow>(ruvia::db_join_type::left, "p", (ModelRow::column<"device_id">("p").to_expr() == deviceKey) && ModelRow::column<"deleted_at">("p").is_null());
    if (nodeId) {
        queryBuilder.where(nodeKey == ruvia::db_expr::value(*nodeId).cast(db_data_type::uuid));
    }
    queryBuilder.order_by(nodeKey).add_order_by(deviceKey);
    return queryBuilder;
}

ruvia::task<Catalog> loadCatalogFromDatabase(ruvia::db_executor& database, std::optional<std::string_view> nodeId = std::nullopt) {
    auto rows = co_await catalogQuery(database, nodeId).get_many<persistence::CatalogEntry>();
    Catalog catalog;
    for (auto& row : rows) {
        auto& snapshot = catalog[std::move(row).take<"node_id">()];
        if (row.is_null<"device_id">() || row.is_null<"link_id">() || row.is_null<"device_code">() || row.is_null<"protocol">()) {
            continue;
        }
        const auto timeout = service::utils::parseInt64(row.get<"online_timeout">());
        Device device{
            std::move(row).take<"link_id">(),
            std::move(row).take<"device_code">(),
            std::move(row).take<"protocol">(),
            std::move(row).take<"storage_policy">(),
            onlineWindowMilliseconds(timeout.value_or(0)),
            storageIntervalSeconds(row.get<"storage_interval">())
        };
        snapshot.emplace(std::move(row).take<"device_id">(), std::move(device));
    }
    co_return catalog;
}

} // namespace

ruvia::task<void> storeNode(const ruvia::redis_executor& redis, std::string_view nodeId, const NodeSnapshot& snapshot) {
    const auto key = service::message::edge::metadataKey(nodeId);
    const auto arguments = storeArguments(snapshot);
    const std::string_view keys[]{ key };
    const std::vector<std::string_view> argumentViews(arguments.begin(), arguments.end());
    static const ruvia::redis_script script{ kStoreNodeScript };
    const auto reply = co_await redis.eval_script(script, keys, argumentViews);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("store edge metadata", reply);
    }
}

ruvia::task<std::optional<NodeSnapshot>> loadNode(const ruvia::redis_executor& redis, std::string_view nodeId) {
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

ruvia::task<NodeSnapshot> loadNodeFromDatabase(ruvia::db_executor database, std::string_view nodeId) {
    auto catalog = co_await loadCatalogFromDatabase(database, nodeId);
    const auto node = catalog.find(std::string(nodeId));
    co_return node == catalog.end() ? NodeSnapshot{} : std::move(node->second);
}

ruvia::task<void> publishNode(ruvia::db_executor database, const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId) {
    const auto snapshot = co_await loadNodeFromDatabase(std::move(database), nodeId);
    co_await storeNode(redis, nodeId, snapshot);
    const auto session = co_await redis.get(service::message::edge::sessionKey(nodeId));
    if (!session) {
        co_return;
    }
    const auto owner = session_state::parse(std::string_view(session->data(), session->size()));
    if (owner) {
        (void)co_await ProjectionPublisher::publishMetadata(redis, scope, owner->workerIndex, nodeId, owner->instanceId);
    }
}

ruvia::task<Catalog> hydrate(ruvia::web_worker_context& context) {
    auto database = ruvia::db(context);
    auto catalog = co_await loadCatalogFromDatabase(database);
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
    (void)co_await service::infra::redis::evalShaPipeline(redis(context), script, "hydrate edge metadata", nodes.size(), [&nodes](auto& pipeline, std::string_view sha, std::size_t index) {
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
