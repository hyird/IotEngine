#pragma once

// 数据库配置读取与 Collector 配置投影编排。

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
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

#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/security/secret_key.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/collector/collector.types.h"
#include "service/features/configuration/configuration.entity.h"
#include "service/features/configuration/configuration.types.h"
#include "service/features/live/live.processor.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/protocol.tables.entity.h"

namespace service::configuration {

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
    static ruvia::task<void> project(Context& context, bool notify) {
        const auto snapshot = co_await db(context).in_transaction(
            [&context](ruvia::db_transaction& transaction) {
                return loadRuntimeSnapshot(transaction, service::common::masterSecretKey(context));
            },
            ruvia::db_transaction_options{ .isolation_ = ruvia::db_transaction_isolation::repeatable_read, .access_mode_ = ruvia::db_transaction_access_mode::read_only }
        );
        (void)co_await service::collector::config::project(redis(context), snapshot, context.template worker_state<service::common::UuidV7State>());
        if (notify) {
            const auto& channels = context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels;
            co_await live::publish(redis(context), channels, message::live::topic::kRuntimeConfig);
        }
    }

    static ruvia::task<std::optional<std::int64_t>> cleanup(const ruvia::redis_executor& cache, std::optional<std::int64_t> due) {
        const auto now = message::utcNowMilliseconds();
        if (due && *due <= now) {
            co_return co_await collector::config::eraseExpiredSnapshots(cache, now);
        }
        co_return due;
    }
};

} // namespace service::configuration
