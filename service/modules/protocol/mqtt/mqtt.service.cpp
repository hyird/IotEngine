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
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

void ProtocolMqttService::validateMqttDeviceValues(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const ruvia::json_value& values) {
    const auto typed = std::move(ruvia::parse_json<MqttConfig>(config.view())).value();
    (void)mqtt.deviceIdentifier(typed.get<"identityProperty">().view(), values);
    if (const auto& properties = typed.get<"parameters">()) {
        for (const auto& property : *properties) {
            const auto value = values.get<ruvia::json_value>(property.get<"name">().view()).take_value();
            if (value && !deviceParameterValueMatches(property.get<"dataType">().view(), *value)) {
                throw std::invalid_argument("固有属性类型不匹配: " + std::string(property.get<"name">().view()));
            }
        }
    }
    const auto reports = mqtt.reports(config);
    if (reports.empty()) {
        if (const auto& topic = typed.get<"topic">()) {
            (void)mqtt.propertyTopic(topic->view(), values, false);
        }
    } else {
        std::set<std::string, std::less<>> pointIds;
        for (const auto& point : *typed.get<"points">()) {
            pointIds.emplace(point.get<"id">().view());
        }
        for (const auto& report : reports) {
            (void)mqtt.fields(report, pointIds);
            (void)mqtt.propertyTopic(report.get<"topic">().view(), values, false);
        }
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

ruvia::task<void> ProtocolMqttService::validateMqttDeviceProperties(const common::MqttReportPort& mqtt, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config) {
    using Device = service::device::entities::DeviceEntity;
    auto builder = transaction.template repository<Device>().query_builder();
    builder.select({ Device::column<"protocol_params">().as("parameters") })
        .where(ruvia::db_expr::column(Device::column_name<"protocol_config_id">()) == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(Device::column_name<"deleted_at">()).is_null());
    const auto rows = co_await builder.get_scalars<std::string>();
    for (const auto& row : rows) {
        try {
            const auto parameters = std::move(ruvia::json_value::parse(row)).value();
            const auto values = parameters.get<ruvia::json_value>("parameters").take_value();
            if (!values) {
                throw std::invalid_argument("请填写设备标识固有属性");
            }
            validateMqttDeviceValues(mqtt, config, *values);
        } catch (const std::invalid_argument& error) {
            service::common::fail(16004, "已有绑定设备的固有属性无效: " + std::string(error.what()), 400);
        }
    }
}

} // namespace service::protocol
