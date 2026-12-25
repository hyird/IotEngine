#include "service/modules/protocol/mqtt/mqtt.service.h"

#include <functional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/http/http.h"
#include "service/entities/device.entity.h"
#include "service/modules/protocol/mqtt/report.internal.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

namespace {

RUVIA_MODEL(MqttDeviceParameters, RUVIA_REQUIRED_FIELD(parameters, ruvia::json_value));

struct DeviceBindings {
    ruvia::model_array<common::MqttReport> reports;
    MqttConfig typed;

    static service::common::Result<DeviceBindings> create(const common::MqttReportPort& mqtt, const ruvia::json_value& config) {
        auto reports = mqtt.reports(config);
        MqttConfig typed;
        if (reports.empty()) {
            typed = ruvia::from_json<MqttConfig>(config).value();
        } else {
            auto parsed = internal::mqttReportDevice(config);
            if (!parsed) {
                return service::common::err(std::move(parsed.error()));
            }
            typed = std::move(*parsed);
            std::set<std::string, std::less<>> pointIds;
            for (const auto& point : *typed.get<"points">()) {
                pointIds.emplace(point.get<"id">().view());
            }
            for (const auto& report : reports) {
                (void)mqtt.fields(report, pointIds);
            }
        }
        return DeviceBindings{ std::move(reports), std::move(typed) };
    }

    void validate(const common::MqttReportPort& mqtt, const ruvia::json_value& values) const;
};

void DeviceBindings::validate(const common::MqttReportPort& mqtt, const ruvia::json_value& values) const {
    (void)mqtt.deviceIdentifier(typed.get<"identityProperty">().view(), values);
    if (const auto& properties = typed.get<"parameters">()) {
        for (const auto& property : *properties) {
            const auto value = values.get<ruvia::json_value>(property.get<"name">().view()).take_value();
            if (value && !deviceParameterValueMatches(property.get<"dataType">().view(), *value)) {
                throw std::invalid_argument("固有属性类型不匹配: " + std::string(property.get<"name">().view()));
            }
        }
    }
    if (const auto& topic = typed.get<"topic">()) {
        (void)mqtt.propertyTopic(topic->view(), values, false);
    }
    for (const auto& report : reports) {
        (void)mqtt.propertyTopic(report.get<"topic">().view(), values, false);
    }
    if (const auto& topic = typed.get<"commandTopic">(); topic && !topic->view().empty()) {
        (void)mqtt.propertyTopic(topic->view(), values, false);
    }
    if (const auto& commands = typed.get<"commands">()) {
        for (const auto& command : *commands) {
            (void)mqtt.propertyTopic(command.get<"topic">().view(), values, true);
            if (const auto& response = command.get<"response">()) {
                (void)mqtt.propertyTopic(response->get<"topic">().view(), values, false);
            }
        }
    }
}

} // namespace

void ProtocolMqttService::validateMqttDeviceValues(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const ruvia::json_value& values) {
    const auto bindings = DeviceBindings::create(mqtt, config);
    if (!bindings) {
        throw std::invalid_argument(bindings.error().message);
    }
    bindings->validate(mqtt, values);
}

ruvia::task<service::common::Result<void>> ProtocolMqttService::validateMqttDeviceProperties(const common::MqttReportPort& mqtt, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config) {
    using Device = service::entities::DeviceEntity;
    auto builder = transaction.template repository<Device>().query_builder();
    builder.select({ Device::column<"protocol_params">().as("parameters") })
        .where(ruvia::db_expr::column(Device::column_name<"protocol_config_id">()) == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(Device::column_name<"deleted_at">()).is_null());
    const auto rows = co_await builder.get_scalars<std::string>();
    if (rows.empty()) {
        co_return service::common::Result<void>{};
    }
    const auto bindings = DeviceBindings::create(mqtt, config);
    if (!bindings) {
        co_return service::common::err(bindings.error());
    }
    for (const auto& row : rows) {
        try {
            const auto parameters = ruvia::parse_json<MqttDeviceParameters>(row);
            if (!parameters) {
                throw std::invalid_argument("请填写设备标识固有属性");
            }
            bindings->validate(mqtt, parameters->get<"parameters">());
        } catch (const std::invalid_argument& error) {
            co_return service::common::err(16004, "已有绑定设备的固有属性无效: " + std::string(error.what()), 400);
        }
    }
    co_return service::common::Result<void>{};
}

} // namespace service::protocol
