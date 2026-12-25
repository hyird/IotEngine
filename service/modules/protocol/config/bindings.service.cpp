#include <algorithm>
#include <array>
#include <optional>
#include <span>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/live/live.message.h"
#include "service/common/worker/port.h"
#include "service/entities/device.entity.h"
#include "service/entities/protocol.entity.h"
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

ruvia::task<service::common::Result<void>> validateDeviceDerivedConfigurations(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view configId, ruvia::json_value replacement, bool remapping) {
    using Device = service::entities::DeviceEntity;
    using Source = service::entities::ExternalIoSourceEntity;
    using Model = service::entities::ProtocolConfigEntity;
    // 主方案和 IO 方案可同时编辑；先按设备顺序锁定共同的绑定，再用新快照校验两个来源。
    ruvia::db_query primaryDevices;
    primaryDevices.select(common::database::integer(1)).from(Device::table_name(), "d").where(Device::column<"id">("d") == Source::column<"device_id">("io") && Device::column<"protocol_config_id">("d") == configId);
    auto bindings = transaction.repository<Source>().query_builder("io");
    bindings.select({ Source::column<"device_id">("io").select() })
        .where(Source::column<"protocol_config_id">("io") == configId || ruvia::db_predicate::exists(primaryDevices))
        .order_by(Source::column<"device_id">("io").asc())
        .lock({ .mode_ = ruvia::db_row_lock::update });
    if ((co_await bindings.get_scalars<std::string>()).empty()) {
        co_return service::common::Result<void>{};
    }
    auto builder = transaction.template repository<Device>().query_builder("d");
    builder.select({ { "primary_id", Device::column<"protocol_config_id">("d").to_expr().cast(ruvia::db_data_type::text) }, Model::column<"config">("p").as("primary_config"), Model::column<"config">("i").as("io_config"), Source::column<"derived_config">("s").as("derived"), { "device", Device::column<"id">("d").to_expr().cast(ruvia::db_data_type::text) }, { "node", Source::column<"node_id">("s").to_expr().cast(ruvia::db_data_type::text) }, { "io_id", Source::column<"protocol_config_id">("s").to_expr().cast(ruvia::db_data_type::text) } })
        .template join<Source>(ruvia::db_join_type::inner, "s", Source::column<"device_id">("s") == Device::column<"id">("d"))
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">("p") == Device::column<"protocol_config_id">("d"))
        .template join<Model>(ruvia::db_join_type::inner, "i", Model::column<"id">("i") == Source::column<"protocol_config_id">("s"))
        .where((Device::column<"protocol_config_id">("d").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)) || (Source::column<"protocol_config_id">("s").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)))
        .and_where(Device::column<"deleted_at">("d").to_expr().is_null())
        .order_by(Source::column<"node_id">("s").asc())
        .add_order_by(Source::column<"device_id">("s").asc());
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
        if (auto valid = ProtocolDerivedService::validateDerivedPoints(derived, combined, std::span(sources).first(standalone ? 1U : 2U)); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        replacement = std::move(sources[changed]);
        if (remapping && (!primary || standalone)) {
            if (!externalIo) {
                externalIo.emplace(ruvia::from_json<ExternalIoConfig>(replacement).value());
            }
            if (auto outputsValid = co_await ProtocolExternalIoService::requireExternalIoOutputs(transaction, row.get<"node">(), row.get<"device">(), configId, *externalIo); !outputsValid) {
                co_return service::common::err(std::move(outputsValid.error()));
            }
        }
    }
    co_return service::common::Result<void>{};
}

} // namespace

ruvia::task<service::common::Result<std::optional<std::string>>> validateConfigChange(
    middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view id,
    std::string_view protocol,
    std::string_view stored,
    const ruvia::json_value& patch,
    const std::vector<std::string>& nodeIds
) {
    const auto mqttPort = common::tryPort<common::MqttReportPort>(c, "MQTT report port is not registered");
    if (!mqttPort) {
        co_return service::common::err(mqttPort.error());
    }
    const auto derivedPort = common::tryPort<common::DerivedPointPort>(c, "Derived point port is not registered");
    if (!derivedPort) {
        co_return service::common::err(derivedPort.error());
    }
    const auto& mqtt = **mqttPort;
    const auto& derived = **derivedPort;
    if (auto valid = ProtocolValidationService::validateConfig(mqtt, protocol, patch, false); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    std::optional<std::string> ioNodes;
    ruvia::json_value mergedConfig;
    {
        auto fields = ruvia::parse_json<ruvia::model_map<ruvia::json_value>>(stored).value();
        overlayConfig(fields, patch);
        mergedConfig = ruvia::json_value::parse(ruvia::to_json(fields)).value();
    }

    if (protocol == "MQTT") {
        if (auto valid = ProtocolValidationService::validateConfig(mqtt, protocol, mergedConfig, true); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        if (auto propertiesValid = co_await ProtocolMqttService::validateMqttDeviceProperties(mqtt, transaction, id, mergedConfig); !propertiesValid) {
            co_return service::common::err(std::move(propertiesValid.error()));
        }
    }
    const auto hasDerived = ProtocolDerivedService::validateDerivedPoints(derived, mergedConfig);
    if (!hasDerived) {
        co_return service::common::err(hasDerived.error());
    }
    if (*hasDerived) {
        if (auto edgeValid = co_await ProtocolDerivedService::requireEdgeDerivedFunctions(derived, transaction, id, mergedConfig); !edgeValid) {
            co_return service::common::err(std::move(edgeValid.error()));
        }
    }
    if (protocol == "ExternalIO") {
        if (auto valid = ProtocolValidationService::validateConfig(mqtt, protocol, mergedConfig, true); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        if (auto nodesValid = co_await ProtocolExternalIoService::validateNodes(transaction, nodeIds, mergedConfig); !nodesValid) {
            co_return service::common::err(std::move(nodesValid.error()));
        }
        if (!nodeIds.empty() && remapsIo(stored, patch)) {
            ioNodes = message::live::joinIds(nodeIds);
        }
    }
    if (!nodeIds.empty()) {
        if (auto derivedValid = co_await validateDeviceDerivedConfigurations(derived, transaction, id, std::move(mergedConfig), ioNodes.has_value()); !derivedValid) {
            co_return service::common::err(std::move(derivedValid.error()));
        }
    }
    co_return ioNodes;
}

} // namespace service::protocol::internal
