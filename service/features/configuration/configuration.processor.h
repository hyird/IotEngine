#pragma once

// 数据库配置读取与 Collector 配置投影编排。

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/alert/alert.message.h"
#include "service/common/configuration/configuration.message.h"
#include "service/common/database/advisory_lock.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/security/secret_key.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/collector/collector.types.h"
#include "service/features/configuration/configuration.entity.h"
#include "service/features/configuration/configuration.types.h"
#include "service/features/live/live.processor.h"
#include "service/features/messaging/messaging.processor.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/startup_barrier.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/protocol.tables.entity.h"

namespace service::configuration {

// Configuration writers take the exclusive transaction lock in database triggers.
// Read epochs and their immutable inputs in one database-only critical section.
template <typename Context, ruvia::db_transaction_callback Callback>
auto lockAcquisition(Context& context, Callback apply) {
    return db(context).in_transaction([apply = std::move(apply)](ruvia::db_transaction& transaction) mutable -> ruvia::task<ruvia::db_transaction_result_t<Callback>> {
        // pg_transaction::advisory_lock takes an exclusive lock; readers must share this one.
        ruvia::db_query singleton;
        singleton.values({ ruvia::db_expr::value(1) });
        auto lock = transaction.repository<service::edge_node::entities::AcquisitionEpochEntity>().query_builder();
        lock.with("singleton", singleton).from_cte("singleton").select({ { "locked", ruvia::db_expr::call("pg_advisory_xact_lock_shared", { (ruvia::db_expr::value(service::message::lock::kAcquisitionConfiguration)).cast(ruvia::db_data_type::big_int) }) } });
        (void)co_await lock.get_raw_many();
        co_return co_await apply(transaction);
    });
}

template <typename Database>
ruvia::task<std::int64_t> acquisitionEpoch(Database& database, std::string_view nodeId) {
    using Epoch = service::edge_node::entities::AcquisitionEpochEntity;
    auto query = database.template repository<Epoch>().query_builder();
    query.select({ Epoch::column<"epoch">().select() }).where(Epoch::column<"node_id">() == nodeId);
    co_return (co_await query.template get_scalar<std::int64_t>()).value_or(-1);
}

// Classify the whole batch at admission, then release the epoch lock before
// dispatch: downstream work can await Redis or a separate database transaction.
template <typename Context>
ruvia::task<void> fenceAcquisition(Context& context, std::vector<service::message::ParsedDeviceMessage>& messages) {
    std::map<ruvia::uuid, std::int64_t> epochs;
    std::vector<ruvia::uuid> nodeIds;
    for (auto& value : messages) {
        if (value.historyOnly || value.configurationDigest.empty()) {
            continue;
        }
        if (value.configurationEpoch < 0) {
            value.historyOnly = true;
            continue;
        }
        // PostgreSQL returns canonical UUIDs even when a stream used upper-case hex.
        const ruvia::uuid nodeId{ value.connectionId };
        if (epochs.try_emplace(nodeId, -1).second) {
            nodeIds.push_back(nodeId);
        }
    }
    if (nodeIds.empty()) {
        co_return;
    }
    co_await lockAcquisition(context, [&messages, &epochs, &nodeIds](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        using Epoch = service::edge_node::entities::AcquisitionEpochEntity;
        const auto repository = transaction.repository<Epoch>();
        constexpr std::size_t batchSize = 1024;
        auto remaining = std::span<const ruvia::uuid>{ nodeIds };
        while (!remaining.empty()) {
            const auto batch = remaining.first((std::min)(batchSize, remaining.size()));
            const auto rows = co_await repository.find({ .where_ = Epoch::column<"node_id">().in(batch) });
            for (const auto& row : rows) {
                epochs.at(ruvia::uuid{ row.template get<"node_id">() }) = row.template get<"epoch">();
            }
            remaining = remaining.subspan(batch.size());
        }
        for (auto& value : messages) {
            if (!value.historyOnly && !value.configurationDigest.empty()) {
                value.historyOnly = value.configurationEpoch != epochs.at(ruvia::uuid{ value.connectionId });
            }
        }
    });
}

// DTU 注册包/心跳包内容 → 字节。
std::vector<std::uint8_t> packetBytes(std::string_view mode, std::string_view content);

namespace detail {

std::int64_t integerInRange(std::string_view value, std::int64_t minimum, std::int64_t maximum, std::int64_t fallback) noexcept;

std::uint16_t port(std::string_view value) noexcept;

ruvia::db_expr defaultText(const ruvia::db_expr& object, std::string_view key, std::string_view fallback = "");

void selectDeviceModels(ruvia::db_query_builder<service::device::entities::DeviceEntity>& deviceQueryBuilder);

} // namespace detail

// 设备参数与协议默认值的唯一数据库投影；调用方追加真实执行上下文的筛选。
template <typename Database>
auto deviceModelsQuery(Database&& database) {
    auto deviceQueryBuilder = database.template repository<service::device::entities::DeviceEntity>().query_builder("d");
    detail::selectDeviceModels(deviceQueryBuilder);
    return deviceQueryBuilder;
}

namespace detail {

void applyExternalIo(DeviceModel& model);

std::vector<DeviceModel> decodeDeviceModels(ruvia::entity_rows<persistence::RuntimeDevice> rows);

} // namespace detail

template <typename Database, typename Query>
ruvia::task<std::vector<DeviceModel>> loadDeviceModels(Database& database, const Query& deviceQuery) {
    auto devices = detail::decodeDeviceModels(co_await deviceQuery.template get_many<persistence::RuntimeDevice>());
    if (devices.empty()) {
        co_return devices;
    }
    using Source = service::device::entities::ExternalIoSourceEntity;
    using Binding = service::device::entities::ExternalIoBindingEntity;
    using Protocol = service::protocol::entities::ProtocolConfigEntity;
    std::vector<std::string_view> ids;
    ids.reserve(devices.size());
    std::map<std::string_view, DeviceModel*, std::less<>> byId;
    for (auto& model : devices) {
        ids.push_back(model.device.id);
        byId.emplace(model.device.id, &model);
    }
    auto ioBuilder = database.template repository<Source>().query_builder("s");
    ioBuilder.select({ { "device", (Source::column<"device_id">("s").to_expr()).cast(ruvia::db_data_type::text) }, { "model", (Source::column<"protocol_config_id">("s").to_expr()).cast(ruvia::db_data_type::text) }, Source::column<"derived_config">("s").as("derived"), Protocol::column<"config">("p").select(), { "point", (Binding::column<"point_id">("b").to_expr()).cast(ruvia::db_data_type::text) }, Binding::column<"kind">("b").select(), Binding::column<"channel">("b").select() })
        .template join<Protocol>(ruvia::db_join_type::inner, "p", Protocol::column<"id">("p") == Source::column<"protocol_config_id">("s"))
        .template join_using<Binding>(ruvia::db_join_type::inner, "b", { Binding::column<"device_id">().name() })
        .where(Source::column<"device_id">("s").in(ids))
        .add_order_by(Source::column<"device_id">("s").asc())
        .add_order_by(Binding::column<"point_id">("b").asc());
    for (auto rows = co_await ioBuilder.template get_many<persistence::ExternalIoPointBinding>(); auto& row : rows) {
        auto& model = *byId.at(row.template get<"device">());
        if (model.configurationInvalid) {
            continue;
        }
        if (model.externalIo.empty()) {
            model.externalIoModelId = std::move(row).template take<"model">();
            model.deviceDerivedConfig = std::move(row).template take<"derived">();
            model.externalIoConfig = std::move(row).template take<"config">();
        }
        model.externalIo.push_back({ .id = std::move(row).template take<"point">(), .channel = std::move(row).template take<"channel">(), .kind = std::move(row).template take<"kind">() });
    }
    for (auto& model : devices) {
        if (model.externalIo.empty()) {
            continue;
        }
        detail::applyExternalIo(model);
    }
    co_return devices;
}

// Collector 执行边界：停用设备/链路/模型不参与采集；Edge 则必须下发 enabled=false。
template <typename Database>
ruvia::task<std::vector<service::collector::DeviceDefinition>> loadDeviceDefinitions(Database& db, std::string_view deviceId = {}) {
    using Device = service::device::entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    using Model = service::device::entities::DeviceModelEntity;
    auto query = deviceModelsQuery(db);
    query.and_where(Link::column<"execution">("l") == "collector")
        .and_where(Device::column<"status">("d") == "enabled")
        .and_where(Link::column<"status">("l") == "enabled")
        .and_where(Model::column<"enabled">("p").is_true())
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Model::column<"deleted_at">("p").is_null());
    if (!deviceId.empty()) {
        query.and_where(Device::column<"id">("d").to_expr() == (ruvia::db_expr::value(deviceId)).cast(ruvia::db_data_type::uuid));
    }
    auto models = co_await loadDeviceModels(db, query);
    std::vector<service::collector::DeviceDefinition> devices;
    devices.reserve(models.size());
    for (auto& model : models) {
        if (model.enabled) {
            devices.push_back(std::move(model.device));
        }
    }
    co_return devices;
}

[[nodiscard]] std::string decryptTargetMqttConfig(
    std::string_view rawMqttJson,
    std::string_view masterKey,
    std::string_view linkId,
    std::string_view targetId
);

// Collector 运行快照：collector 链路与目标、启用的 collector 设备，以及全部未删除设备的实时点位读模型。
template <typename Database>
ruvia::task<service::collector::RuntimeSnapshot> loadRuntimeSnapshot(Database& db, std::string_view masterKey = {}) {
    using Type = ruvia::db_data_type;
    using Link = service::link::entities::LinkEntity;
    service::collector::RuntimeSnapshot snapshot;
    const auto endpoint = Link::column<"endpoint">("l").to_expr();
    using detail::defaultText;
    const auto collector = Link::column<"deleted_at">("l").is_null() && (Link::column<"execution">("l") == "collector");
    auto linkQueryBuilder = db.template repository<Link>().query_builder("l");
    linkQueryBuilder.select({ { "id", Link::column<"id">("l").to_expr().cast(Type::text) }, Link::column<"name">("l").select(), { "mode", defaultText(endpoint, "mode") }, Link::column<"protocol">("l").select(), { "ip", defaultText(endpoint, "ip") }, { "port", defaultText(endpoint, "port", "0") }, Link::column<"status">("l").select(), Link::column<"debug_enabled">("l").select() }).where(collector).add_order_by(Link::column<"id">("l").asc());
    auto links = co_await linkQueryBuilder.template get_many<persistence::RuntimeLink>();
    snapshot.links.reserve(links.size());
    for (auto& row : links) {
        auto& link = snapshot.links.emplace_back();
        link.id = std::move(row).template take<"id">();
        link.name = std::move(row).template take<"name">();
        link.mode = std::move(row).template take<"mode">();
        link.protocol = std::move(row).template take<"protocol">();
        link.ip = std::move(row).template take<"ip">();
        link.port = detail::port(row.template get<"port">());
        link.status = std::move(row).template take<"status">();
        link.debugEnabled = row.template get<"debug_enabled">();
    }
    std::unordered_map<std::string_view, std::size_t> linkIndexes;
    linkIndexes.reserve(snapshot.links.size());
    for (std::size_t index = 0; index < snapshot.links.size(); ++index) {
        linkIndexes.emplace(snapshot.links[index].id, index);
    }

    const auto targetValue = ruvia::db_expr::column("target");
    auto targetQueryBuilder = db.template repository<Link>().query_builder("l");
    targetQueryBuilder.select({ { "link_id", Link::column<"id">("l").to_expr().cast(Type::text) }, { "id", defaultText(targetValue, "id") }, { "name", defaultText(targetValue, "name") }, { "ip", defaultText(targetValue, "ip") }, { "port", defaultText(targetValue, "port", "0") }, { "status", defaultText(targetValue, "status", "enabled") }, { "mqtt", defaultText(targetValue, "mqtt", "{}") } });
    ruvia::pg_query_builder(targetQueryBuilder)
        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(endpoint, "targets"), ruvia::db_expr::value("[]").cast(Type::jsonb) }) }), "target", {}, { .lateral_ = true })
        .builder()
        .where(collector)
        .and_where(ruvia::pg_column(Link::column<"endpoint">("l")).json_text_equals("mode", "TCP Client"))
        .add_order_by(Link::column<"id">("l").asc());
    for (auto targets = co_await targetQueryBuilder.template get_many<persistence::RuntimeTarget>(); auto& row : targets) {
        const auto& linkId = row.template get<"link_id">();
        const auto link = linkIndexes.find(linkId);
        if (link == linkIndexes.end()) {
            continue;
        }
        auto& target = snapshot.links[link->second].targets.emplace_back();
        target.id = std::move(row).template take<"id">();
        target.name = std::move(row).template take<"name">();
        target.ip = std::move(row).template take<"ip">();
        target.port = detail::port(row.template get<"port">());
        target.status = std::move(row).template take<"status">();
        target.mqttConfig = decryptTargetMqttConfig(row.template get<"mqtt">(), masterKey, linkId, target.id);
    }

    // 同一次模型投影分出采集执行上下文与完整实时读模型；不再另行展开协议 JSON。
    auto models = co_await loadDeviceModels(db, deviceModelsQuery(db));
    snapshot.devices.reserve(models.size());
    snapshot.realtimeDevices.reserve(models.size());
    for (auto& model : models) {
        service::collector::RealtimeDeviceDefinition realtime;
        realtime.id = model.device.id;
        realtime.code = model.device.code;
        realtime.name = model.device.name;
        realtime.points = std::move(model.points);
        snapshot.realtimeDevices.push_back(std::move(realtime));
        if (model.execution == "collector" && model.available && model.enabled) {
            snapshot.devices.push_back(std::move(model.device));
        }
    }
    std::ranges::sort(snapshot.realtimeDevices, {}, &service::collector::RealtimeDeviceDefinition::id);

    co_return snapshot;
}

class ConfigurationProcessor final {
  public:
    template <typename Context>
    static ruvia::task<void> initialize(Context& context) {
        const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value();
        co_await service::infra::initializeOncePerInstance(
            context,
            identity.channels,
            "iot:v3:startup:configuration:" + identity.instanceId,
            [](Context& owner) -> ruvia::task<void> {
                (void)co_await project(owner);
            }
        );
    }

    template <typename Context>
    static ruvia::task<std::string> project(Context& context, bool notify = false) {
        const auto cache = redis(context);
        for (int attempt = 0; attempt < 4; ++attempt) {
            const auto expected = (co_await cache.get(service::message::projection::kRuntimePublicationKey)).value_or("");
            const auto snapshot = co_await db(context).in_transaction(
                [&context](ruvia::db_transaction& transaction) {
                    return service::configuration::loadRuntimeSnapshot(transaction, service::common::masterSecretKey(context));
                },
                ruvia::db_transaction_options{ .isolation_ = ruvia::db_transaction_isolation::repeatable_read, .access_mode_ = ruvia::db_transaction_access_mode::read_only }
            );
            auto version = co_await service::collector::config::project(cache, snapshot, context.template worker_state<service::common::UuidV7State>(), expected);
            if (version) {
                if (notify) {
                    co_await service::live::publish(cache, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kRuntimeConfig);
                }
                co_return std::move(*version);
            }
        }
        throw std::runtime_error("runtime projection changed repeatedly during publication");
    }

    // Redis checks the pointer and grace deadline atomically before retirement.
    template <typename Context>
    static ruvia::task<std::optional<std::int64_t>> retireSnapshots(Context& context) {
        const auto redisExecutor = redis(context);
        const auto active = co_await redisExecutor.get(service::message::projection::kRuntimeActiveVersionKey);
        if (!active) {
            co_return std::nullopt;
        }
        co_await service::collector::config::eraseExpiredSnapshots(redisExecutor, service::message::utcNowMilliseconds(), *active);
        const auto generations = co_await redisExecutor.zrange_with_scores(service::message::projection::kRuntimeVersionsKey, 0, 1);
        for (const auto& generation : generations) {
            if (generation.value() == *active) {
                continue;
            }
            const auto createdAt = service::infra::redis::deadlineScore(generation.score());
            constexpr auto grace = service::collector::config::kSnapshotGraceMilliseconds;
            if (createdAt > (std::numeric_limits<std::int64_t>::max)() - grace) {
                throw std::runtime_error("invalid runtime snapshot deadline");
            }
            co_return createdAt + grace;
        }
        co_return std::nullopt;
    }

    // 处理一批运行配置变更流条目：按持久回执跳过已处理事件；link/device/protocol 变更重新投影运行配置，
    // device 变更另向告警元数据变更流发布一条通知（alert 运行时消费后刷新元数据），最后写入回执。
    // 返回是否执行了投影；回执写入后才由调用方确认（XACK/XDEL）这些条目。
    template <typename Context>
    static ruvia::task<bool> applyRuntimeChanges(Context& context, std::string_view consumer, const std::vector<service::message::StreamMessage>& messages) {
        const auto eventIds = service::messaging::idempotency::eventIds(messages);
        const auto pendingIds = co_await service::messaging::idempotency::pending(context, consumer, eventIds);
        bool projectionRequired = false;
        bool deviceChanged = false;
        for (const auto& message : messages) {
            if (!service::messaging::idempotency::shouldProcess(message, pendingIds)) {
                continue;
            }
            const auto aggregate = message.get("aggregate");
            projectionRequired = projectionRequired || aggregate == "link" || aggregate == "device" || aggregate == "protocol";
            deviceChanged = deviceChanged || aggregate == "device";
        }
        if (projectionRequired) {
            (void)co_await project(context, true);
        }
        if (deviceChanged) {
            const std::vector<service::message::StreamField> fields{ { "aggregate", "device" } };
            (void)co_await service::infra::redis::appendStreamEntry(
                redis(context),
                context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                service::message::alert::kMetadataChangesStream,
                fields,
                10000
            );
        }
        co_await service::messaging::idempotency::markProcessed(context, consumer, eventIds);
        co_return projectionRequired;
    }
};

} // namespace service::configuration
