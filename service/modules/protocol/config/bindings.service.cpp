#include <algorithm>
#include <array>
#include <optional>
#include <span>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/live/live.message.h"
#include "service/common/worker/port.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/protocol/config/bindings.internal.h"
#include "service/modules/protocol/config/fields.internal.h"
#include "service/modules/protocol/derived/derived.service.h"
#include "service/modules/protocol/external_io/external_io.service.h"
#include "service/modules/protocol/mqtt/mqtt.service.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/protocol/validation/validation.service.h"

namespace service::protocol::internal {

namespace {

bool remapsIo(std::string_view stored, const ruvia::json_value& patch) {
    const auto update = ruvia::from_json<ExternalIoConfig>(patch).value();
    const auto& points = update.get<"points">();
    if (!points) {
        return false;
    }
    const auto previous = ruvia::parse_json<ExternalIoConfig>(stored).value();
    const auto& before = previous.get<"points">();
    if (!before || before->size() != points->size()) {
        return true;
    }
    // 修改名称、单位或显示顺序不会触发 refresh_external_io_bindings。
    return std::ranges::any_of(*points, [&](const auto& point) {
        return std::ranges::none_of(*before, [&](const auto& old) {
            return old.template get<"id">().view() == point.template get<"id">().view() &&
                old.template get<"kind">().view() == point.template get<"kind">().view() &&
                old.template get<"channel">().view() == point.template get<"channel">().view();
        });
    });
}

ruvia::task<void> validateDeviceDerivedConfigurations(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view configId, ruvia::json_value replacement) {
    using Device = service::device::entities::DeviceEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    using Model = entities::ProtocolConfigEntity;
    auto builder = transaction.template repository<Device>().query_builder("d");
    builder.select({ { "primary_id", Device::column<"protocol_config_id">("d").to_expr().cast(ruvia::db_data_type::text) }, Model::column<"config">("p").as("primary_config"), Model::column<"config">("i").as("io_config"), Source::column<"derived_config">("s").as("derived"), { "device", Device::column<"id">("d").to_expr().cast(ruvia::db_data_type::text) }, { "node", Source::column<"node_id">("s").to_expr().cast(ruvia::db_data_type::text) }, { "io_id", Source::column<"protocol_config_id">("s").to_expr().cast(ruvia::db_data_type::text) } })
        .template join<Source>(ruvia::db_join_type::inner, "s", Source::column<"device_id">("s") == Device::column<"id">("d"))
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">("p") == Device::column<"protocol_config_id">("d"))
        .template join<Model>(ruvia::db_join_type::inner, "i", Model::column<"id">("i") == Source::column<"protocol_config_id">("s"))
        .where((Device::column<"protocol_config_id">("d").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)) || (Source::column<"protocol_config_id">("s").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)))
        .and_where(Device::column<"deleted_at">("d").to_expr().is_null());
    std::optional<ExternalIoConfig> externalIo;
    for (const auto& row : co_await builder.get_many<entities::DeviceDerivedSources>()) {
        const bool primary = row.get<"primary_id">() == configId;
        const auto combined = std::move(ruvia::json_value::parse(row.get<"derived">())).value();
        const bool standalone = row.get<"primary_id">() == row.get<"io_id">();
        // 按主协议、外部 IO 的顺序校验，在设备之间复用已解析的变更配置。
        std::array<ruvia::json_value, 2> sources;
        const auto changed = primary ? 0U : 1U;
        sources[changed] = std::move(replacement);
        if (!standalone) {
            sources[primary ? 1U : 0U] = ruvia::json_value::parse(primary ? row.get<"io_config">() : row.get<"primary_config">()).value();
        }
        (void)ProtocolDerivedService::validateDerivedPoints(derived, combined, std::span(sources).first(standalone ? 1U : 2U));
        replacement = std::move(sources[changed]);
        if (!primary || standalone) {
            if (!externalIo) {
                externalIo.emplace(ruvia::from_json<ExternalIoConfig>(replacement).value());
            }
            co_await ProtocolExternalIoService::requireExternalIoOutputs(transaction, row.get<"node">(), row.get<"device">(), configId, *externalIo);
        }
    }
}

} // namespace

ruvia::task<BindingChanges> validateConfigChange(
    middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view id,
    std::string_view protocol,
    std::string_view stored,
    const ruvia::json_value& patch,
    const std::vector<std::string>& nodeIds
) {
    const auto& mqtt = common::requirePort<common::MqttReportPort>(c, "MQTT report port is not registered");
    const auto& derived = common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered");
    ProtocolValidationService::validateConfig(mqtt, protocol, patch, false);
    BindingChanges bindings;
    std::string previousIdentity;
    ruvia::json_value mergedConfig;
    {
        auto fields = ruvia::parse_json<ruvia::model_map<ruvia::json_value>>(stored).value();
        if (protocol == "MQTT") {
            if (const auto* identity = fields.find("identityProperty"); identity && identity->is_string()) {
                previousIdentity = identity->get<ruvia::model_string>().value().take_string();
            }
        }
        overlayConfig(fields, patch);
        mergedConfig = ruvia::json_value::parse(ruvia::to_json(fields)).value();
    }

    if (protocol == "MQTT") {
        ProtocolValidationService::validateConfig(mqtt, protocol, mergedConfig, true);
        co_await ProtocolMqttService::validateMqttDeviceProperties(mqtt, transaction, id, mergedConfig);
        const auto identity = mergedConfig.get<ruvia::model_string>("identityProperty").take_value();
        if (identity && identity->view() != previousIdentity) {
            // 与 refresh_mqtt_device_identity 一致：同值改名不重写设备地址。
            using Device = service::device::entities::DeviceEntity;
            const auto params = ruvia::pg_expr::json_get(Device::column<"protocol_params">().to_expr(), "parameters");
            auto devices = transaction.repository<Device>().query_builder();
            devices.select({ { "id", Device::column<"id">().to_expr().cast(ruvia::db_data_type::text) } })
                .where(Device::column<"protocol_config_id">() == id && Device::column<"deleted_at">().is_null())
                .and_where(ruvia::pg_expr::json_get(params, previousIdentity).is_distinct_from(ruvia::pg_expr::json_get(params, identity->view())));
            bindings.devices = co_await devices.get_scalars<std::string>();
        }
    }
    if (ProtocolDerivedService::validateDerivedPoints(derived, mergedConfig)) {
        co_await ProtocolDerivedService::requireEdgeDerivedFunctions(derived, transaction, id, mergedConfig);
    }
    if (protocol == "ExternalIO") {
        ProtocolValidationService::validateConfig(mqtt, protocol, mergedConfig, true);
        co_await ProtocolExternalIoService::validateNodes(transaction, nodeIds, mergedConfig);
        if (!nodeIds.empty() && remapsIo(stored, patch)) {
            bindings.ioNodes = message::live::joinIds(nodeIds);
        }
    }
    co_await validateDeviceDerivedConfigurations(derived, transaction, id, std::move(mergedConfig));
    co_return bindings;
}

} // namespace service::protocol::internal
