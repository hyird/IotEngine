#pragma once

// 数据库配置读取与 Collector 配置投影编排。

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/collector/collector.types.h"
#include "service/features/configuration/configuration.entity.h"
#include "service/features/configuration/configuration.types.h"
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

template <typename Executor>
void selectDeviceModels(ruvia::db_query_builder<service::device::entities::DeviceEntity, Executor>& deviceQueryBuilder);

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

// 从同一个只读事务投影采集配置和实时读模型，提交后再发布整个版本。
ruvia::task<void> reloadRuntimeSnapshot(ruvia::web_worker_context& context);

} // namespace service::configuration
