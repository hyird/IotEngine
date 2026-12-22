#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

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

ruvia::task<void> validateDeviceDerivedConfigurations(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& replacement) {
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
    for (const auto& row : co_await builder.get_many<entities::DeviceDerivedSources>()) {
        const bool primary = row.get<"primary_id">() == configId;
        const auto combined = std::move(ruvia::json_value::parse(row.get<"derived">())).value();
        const bool standalone = row.get<"primary_id">() == row.get<"io_id">();
        std::vector<ruvia::json_value> sources;
        sources.reserve(standalone ? 1 : 2);
        sources.push_back(std::move(ruvia::json_value::parse(primary ? replacement.view() : std::string_view(row.get<"primary_config">()))).value());
        if (!standalone) {
            sources.push_back(std::move(ruvia::json_value::parse(primary ? std::string_view(row.get<"io_config">()) : replacement.view())).value());
        }
        (void)ProtocolDerivedService::validateDerivedPoints(derived, combined, sources);
        if (!primary || standalone) {
            co_await ProtocolExternalIoService::requireExternalIoOutputs(transaction, row.get<"node">(), row.get<"device">(), configId, std::move(ruvia::parse_json<ExternalIoConfig>(replacement.view())).value());
        }
    }
}

} // namespace

ruvia::task<void> validateConfigChange(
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
    const auto previous = std::move(ruvia::json_value::parse(stored)).value();
    ConfigFields fields;
    fields.overlay(previous);
    fields.overlay(patch);
    const auto merged = fields.json();
    const auto mergedConfig = std::move(ruvia::json_value::parse(merged)).value();

    if (protocol == "MQTT") {
        ProtocolValidationService::validateConfig(mqtt, protocol, mergedConfig, true);
        co_await ProtocolMqttService::validateMqttDeviceProperties(mqtt, transaction, id, mergedConfig);
    }
    if (ProtocolDerivedService::validateDerivedPoints(derived, mergedConfig)) {
        co_await ProtocolDerivedService::requireEdgeDerivedFunctions(derived, transaction, id, mergedConfig);
    }
    if (protocol == "ExternalIO") {
        ProtocolValidationService::validateConfig(mqtt, protocol, mergedConfig, true);
        co_await ProtocolExternalIoService::validateNodes(transaction, nodeIds, mergedConfig);
    }
    co_await validateDeviceDerivedConfigurations(derived, transaction, id, mergedConfig);
}

} // namespace service::protocol::internal
