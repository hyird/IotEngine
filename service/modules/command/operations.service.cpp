#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/database/expression.h"
#include "service/modules/command/command.entity.h"
#include "service/modules/command/command.service.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/payload.h"

namespace service::command {

namespace {

namespace sql = service::common::database;
using Device = service::device::entities::DeviceEntity;
using DeviceModel = service::device::entities::DeviceModelEntity;
using Operations = ruvia::model_boxed_array<DeviceCommandOperationDto>;
using Elements = ruvia::model_boxed_array<DeviceCommandOperationElementDto>;
using Options = ruvia::model_boxed_array<DeviceCommandOptionDto>;

void addDeviceFilters(auto& query, std::string_view deviceId) {
    query.where(Device::column<"deleted_at">("d").is_null() && DeviceModel::column<"deleted_at">("p").is_null() && DeviceModel::column<"enabled">("p").is_true() && (Device::column<"id">("d").to_expr() == sql::uuid(deviceId)));
}

void appendElement(Elements& elements, const entities::CommandElement& row, Options options) {
    auto& element = elements.emplace_back();
    element.set<"elementId">(row.get<"element_id">()).set<"name">(row.get<"element_name">()).set<"value">("");
    if (!row.get<"unit">().empty()) {
        element.set<"unit">(row.get<"unit">());
    }
    if (!row.get<"register_type">().empty()) {
        element.set<"registerType">(row.get<"register_type">());
    }
    if (!row.get<"data_type">().empty()) {
        element.set<"dataType">(row.get<"data_type">());
    }
    if (!row.is_null<"size_text">()) {
        element.set<"size">(service::utils::parseInt64(row.get<"size_text">()).value_or(0));
    }
    if (!row.get<"encode">().empty()) {
        element.set<"encode">(row.get<"encode">());
    }
    if (!row.is_null<"length_text">()) {
        element.set<"length">(service::utils::parseInt64(row.get<"length_text">()).value_or(0));
    }
    if (!row.is_null<"digits_text">()) {
        element.set<"digits">(service::utils::parseInt64(row.get<"digits_text">()).value_or(0));
    }
    if (!options.empty()) {
        element.set<"options">(std::move(options));
    }
}

// 同一要素的多个预设共用首行的元数据；按首次出现的顺序保留操作和要素。
Operations groupElements(const ruvia::entity_rows<entities::CommandElement>& rows, std::string_view deviceId) {
    struct Element {
        const entities::CommandElement* row;
        Options options;
    };

    struct Operation {
        std::string_view key;
        std::string_view name;
        std::vector<Element> elements;
        std::map<std::string_view, std::size_t> byId;
    };

    std::vector<Operation> grouped;
    for (const entities::CommandElement& row : rows) {
        if (row.get<"device_id">() != deviceId) {
            continue;
        }
        const auto& key = row.get<"operation_key">();
        auto operation = std::ranges::find(grouped, key, &Operation::key);
        if (operation == grouped.end()) {
            grouped.push_back({ key, row.get<"operation_name">(), {}, {} });
            operation = std::prev(grouped.end());
        }
        const auto [slot, inserted] = operation->byId.try_emplace(row.get<"element_id">(), operation->elements.size());
        if (inserted) {
            operation->elements.push_back({ &row, {} });
        }
        if (!row.is_null<"preset_label">() && !row.is_null<"preset_value">()) {
            auto& options = operation->elements[slot->second].options;
            options.emplace_back().set<"label">(row.get<"preset_label">()).set<"value">(row.get<"preset_value">());
        }
    }
    Operations result;
    result.reserve(grouped.size());
    for (auto& operation : grouped) {
        Elements elements;
        elements.reserve(operation.elements.size());
        for (auto& element : operation.elements) {
            appendElement(elements, *element.row, std::move(element.options));
        }
        result.emplace_back().set<"name">(operation.name).set<"elements">(std::move(elements));
    }
    return result;
}

ruvia::task<Operations> configuredOperations(ruvia::db_executor database, std::string_view deviceId) {
    const auto makeWritable = [](const ruvia::db_expr& value) {
        const auto normalized = ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }) });
        return ruvia::db_expr::case_when(
            { { normalized == "true",
                sql::boolean(true) },
              { normalized == "t",
                sql::boolean(true) },
              { normalized == "1",
                sql::boolean(true) },
              { normalized == "yes",
                sql::boolean(true) },
              { normalized == "y",
                sql::boolean(true) },
              { normalized == "on",
                sql::boolean(true) } },
            sql::boolean(false)
        );
    };
    const auto emptyArray = [] {
        return ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
    };

    ruvia::pg_query modbus;
    const auto modbusElement = ruvia::db_expr::table_column("elements", "element");
    ruvia::pg_query modbusLabelOne;
    const auto modbusLabelOneElement = ruvia::db_expr::table_column("elements", "element");
    const std::array<ruvia::pg_source_column, 1> sourceColumns2{ { { .name_ = "value" } } };
    modbusLabelOne
        .select(ruvia::db_expr(ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("mapping", "value"), "label")))
        .from_function(
            ruvia::db_expr::call(
                "jsonb_array_elements",
                { ruvia::db_expr::coalesce(
                    { ruvia::pg_expr::json_path(modbusLabelOneElement, { "dictConfig", "items" }),
                      emptyArray() }
                ) }
            ),
            "mapping",
            { .columns_ = sourceColumns2 }
        )
        .where(ruvia::pg_expr::json_text_equals(ruvia::db_expr::table_column("mapping", "value"), "key", "1"))
        .limit(1);
    ruvia::pg_query modbusLabelZero;
    const auto modbusLabelZeroElement = ruvia::db_expr::table_column("elements", "element");
    const std::array<ruvia::pg_source_column, 1> sourceColumns3{ { { .name_ = "value" } } };
    modbusLabelZero
        .select(ruvia::db_expr(ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("mapping", "value"), "label")))
        .from_function(
            ruvia::db_expr::call(
                "jsonb_array_elements",
                { ruvia::db_expr::coalesce(
                    { ruvia::pg_expr::json_path(modbusLabelZeroElement, { "dictConfig", "items" }),
                      emptyArray() }
                ) }
            ),
            "mapping",
            { .columns_ = sourceColumns3 }
        )
        .where(ruvia::pg_expr::json_text_equals(ruvia::db_expr::table_column("mapping", "value"), "key", "0"))
        .limit(1);
    const auto modbusPreset = ruvia::db_expr::case_when(
        { { ruvia::pg_expr::json_text_equals(modbusElement, "registerType", "COIL"),
            ruvia::pg_expr::jsonb_build_array({ ruvia::pg_expr::jsonb_build_object({ sql::text("label"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(modbusLabelOne.query()), sql::text("1") }), sql::text("value"), sql::text("1") }), ruvia::pg_expr::jsonb_build_object({ sql::text("label"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(modbusLabelZero.query()), sql::text("0") }), sql::text("value"), sql::text("0") }) }) } },
        emptyArray()
    );
    const std::array<ruvia::pg_source_column, 2> sourceColumns4{ { { .name_ = "element" }, { .name_ = "element_position" } } };
    const std::array<ruvia::pg_source_column, 2> sourceColumns5{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
    modbus
        .select({ Device::column<"id">("d").to_expr(), sql::text("MODBUS_WRITE"), sql::text("写寄存器"), modbusElement, sql::integer(1), ruvia::db_expr::table_column("elements", "element_position"), ruvia::db_expr::table_column("presets", "preset"), ruvia::db_expr::table_column("presets", "preset_position") })
        .from(Device::table_name(), "d")
        .join(ruvia::db_join_type::inner, DeviceModel::table_name(), "p", (DeviceModel::column<"device_id">("p") == Device::column<"id">("d")) && (DeviceModel::column<"protocol">("p").to_expr() == "Modbus"))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(DeviceModel::column<"config">("p").to_expr(), "registers"), emptyArray() }) }),
            "elements",
            {},
            { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns4 }
        )
        .join_function(
            ruvia::pg_join_type::left,
            ruvia::db_expr::call("jsonb_array_elements", { modbusPreset }),
            "presets",
            sql::boolean(true),
            { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns5 }
        );
    addDeviceFilters(modbus, deviceId);
    modbus.and_where(makeWritable(ruvia::pg_expr::json_get_text(modbusElement, "writable")));

    ruvia::pg_query s7;
    const auto s7Element = ruvia::db_expr::table_column("elements", "element");
    static const auto boolPresets = [] {
        ruvia::model_array<DeviceCommandOptionDto> options;
        options.reserve(2);
        for (const auto value : { "1", "0" }) {
            options.emplace_back().set<"label">(value).set<"value">(value);
        }
        return ruvia::to_json(options);
    }();
    const auto s7Preset = ruvia::db_expr::case_when(
        { { ruvia::pg_expr::json_text_equals(s7Element, "dataType", "BOOL"),
            ruvia::db_expr::value(boolPresets).cast(ruvia::db_data_type::jsonb) } },
        emptyArray()
    );
    const auto commandName = ruvia::db_expr::case_when(
        { { DeviceModel::column<"protocol">("p").to_expr() == "MQTT",
            ruvia::db_expr::value("发送控制消息") } },
        ruvia::db_expr::value("写寄存器")
    );
    const std::array<ruvia::pg_source_column, 2> sourceColumns6{ { { .name_ = "element" }, { .name_ = "element_position" } } };
    const std::array<ruvia::pg_source_column, 2> sourceColumns7{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
    s7.select({ Device::column<"id">("d").to_expr(), DeviceModel::column<"protocol">("p").to_expr().concat(ruvia::db_expr::value("_WRITE")), commandName, s7Element, sql::integer(2), ruvia::db_expr::table_column("elements", "element_position"), ruvia::db_expr::table_column("presets", "preset"), ruvia::db_expr::table_column("presets", "preset_position") })
        .from(Device::table_name(), "d")
        .join(ruvia::db_join_type::inner, DeviceModel::table_name(), "p", (DeviceModel::column<"device_id">("p") == Device::column<"id">("d")) && DeviceModel::column<"protocol">("p").in({ "S7", "MC", "FINS", "DLT645", "MQTT" }))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(DeviceModel::column<"config">("p").to_expr(), "areas"), ruvia::pg_expr::json_get(DeviceModel::column<"config">("p").to_expr(), "points"), emptyArray() }) }),
            "elements",
            {},
            { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns6 }
        )
        .join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements", { s7Preset }), "presets", sql::boolean(true), { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns7 });
    addDeviceFilters(s7, deviceId);
    s7.and_where(makeWritable(ruvia::pg_expr::json_get_text(s7Element, "writable")));

    ruvia::pg_query sl651;
    const auto function = ruvia::db_expr::table_column("functions", "function");
    const auto sl651Element = ruvia::db_expr::table_column("elements", "element");
    const std::array<ruvia::pg_source_column, 2> sourceColumns8{ { { .name_ = "function" }, { .name_ = "function_position" } } };
    const std::array<ruvia::pg_source_column, 2> sourceColumns9{ { { .name_ = "element" }, { .name_ = "element_position" } } };
    const std::array<ruvia::pg_source_column, 2> sourceColumns10{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
    sl651.select({ Device::column<"id">("d").to_expr(), ruvia::pg_expr::json_get_text(function, "funcCode"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(function, "name"), ruvia::db_expr::value("")), ruvia::pg_expr::json_get_text(function, "funcCode") }), sl651Element, ruvia::db_expr::table_column("functions", "function_position") + sql::integer(2), ruvia::db_expr::table_column("elements", "element_position"), ruvia::db_expr::table_column("presets", "preset"), ruvia::db_expr::table_column("presets", "preset_position") })
        .from(Device::table_name(), "d")
        .join(ruvia::db_join_type::inner, DeviceModel::table_name(), "p", (DeviceModel::column<"device_id">("p") == Device::column<"id">("d")) && (DeviceModel::column<"protocol">("p").to_expr() == "SL651"))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(DeviceModel::column<"config">("p").to_expr(), "funcs"), emptyArray() }) }),
            "functions",
            {},
            { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns8 }
        )
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(function, "elements"), emptyArray() }) }),
            "elements",
            {},
            { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns9 }
        )
        .join_function(
            ruvia::pg_join_type::left,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(sl651Element, "options"), emptyArray() }) }),
            "presets",
            sql::boolean(true),
            { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns10 }
        );
    addDeviceFilters(sl651, deviceId);
    sl651.and_where(ruvia::pg_expr::json_text_equals(function, "dir", "DOWN"));
    sl651.and_where(ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(sl651Element, "encode"), ruvia::db_expr::value("") }) != "JPEG");

    modbus.combine(ruvia::db_set_operation::union_all, s7)
        .combine(ruvia::db_set_operation::union_all, sl651);
    auto queryBuilder = database.repository<Device>().query_builder("command_element");

    const std::array<ruvia::borrowed_text, 8> sourceColumns11{ { "device_id", "operation_key", "operation_name", "element", "operation_position", "element_position", "preset", "preset_position" } };
    queryBuilder.with("command_element", modbus.query(), { .columns_ = sourceColumns11 });
    const auto element = ruvia::db_expr::table_column("command_element", "element");
    const auto preset = ruvia::db_expr::table_column("command_element", "preset");
    const auto elementText = [&](std::string_view key) {
        return ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, key), ruvia::db_expr::value("") });
    };
    queryBuilder.select({
                            { "device_id", sql::text(ruvia::db_expr::table_column("command_element", "device_id")) },
                            { "operation_key", sql::emptyText("operation_key", "command_element") },
                            { "operation_name", sql::emptyText("operation_name", "command_element") },
                            { "element_id", elementText("id") },
                            { "element_name", elementText("name") },
                            { "unit", elementText("unit") },
                            { "register_type", elementText("registerType") },
                            { "data_type", elementText("dataType") },
                            { "size_text", ruvia::pg_expr::json_get_text(element, "size") },
                            { "encode", elementText("encode") },
                            { "length_text", ruvia::pg_expr::json_get_text(element, "length") },
                            { "digits_text", ruvia::pg_expr::json_get_text(element, "digits") },
                            { "preset_label", ruvia::pg_expr::json_get_text(preset, "label") },
                            { "preset_value", ruvia::pg_expr::json_get_text(preset, "value") },
                        })
        .from_cte("command_element")
        .order_by(ruvia::db_expr::table_column("command_element", "device_id"))
        .add_order_by(ruvia::db_expr::table_column("command_element", "operation_position"))
        .add_order_by(ruvia::db_expr::table_column("command_element", "operation_key"))
        .add_order_by(ruvia::db_expr::table_column("command_element", "element_position"))
        .add_order_by(ruvia::db_expr::table_column("command_element", "preset_position"), ruvia::order_direction::asc, ruvia::db_nulls_order::last);
    const auto rows = co_await queryBuilder.get_many<entities::CommandElement>();
    co_return groupElements(rows, deviceId);
}

ruvia::task<void> appendExternalOutputs(ruvia::db_executor database, std::string_view deviceId, Operations& operations) {
    using Source = service::device::entities::ExternalIoSourceEntity;
    using Binding = service::device::entities::ExternalIoBindingEntity;
    using Model = service::protocol::entities::ProtocolConfigEntity;
    auto ioBuilder = database.repository<Source>().query_builder("s");
    ioBuilder.select({ { "point_id", sql::text(Binding::column<"point_id">("b").to_expr()) }, Model::column<"config">("p").select() })
        .join_using<Binding>(ruvia::db_join_type::inner, "b", { Binding::column_name<"device_id">() })
        .join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">("p") == Source::column<"protocol_config_id">("s"))
        .where(Source::column<"device_id">("s").to_expr() == sql::uuid(deviceId))
        .and_where(Binding::column<"kind">("b").to_expr() == "DO")
        .and_where(Model::column<"deleted_at">("p").to_expr().is_null())
        .and_where(Model::column<"enabled">("p").to_expr().is_true());
    for (const auto& row : co_await ioBuilder.get_many<entities::OutputPointConfig>()) {
        const auto& pointId = row.get<"point_id">();
        const auto parsed = ruvia::parse_json<service::protocol::ExternalIoConfig>(row.get<"config">());
        if (!parsed.has_value()) {
            continue;
        }
        const auto& config = parsed.value();
        if (!config.get<"points">()) {
            continue;
        }
        for (const auto& point : *config.get<"points">()) {
            if (point.get<"id">().view() != pointId) {
                continue;
            }
            const auto name = point.get<"name">().view();
            Options options;
            options.emplace_back().set<"label">("关闭").set<"value">("0");
            options.emplace_back().set<"label">("开启").set<"value">("1");
            Elements elements;
            elements.emplace_back().set<"elementId">(pointId).set<"name">(name).set<"value">("").set<"dataType">("BOOL").set<"options">(std::move(options));
            operations.emplace_back().set<"name">("外部 IO：" + std::string(name)).set<"elements">(std::move(elements));
            break;
        }
    }
}

Operations mqttOperations(const service::protocol::MqttConfig& config) {
    Operations operations;
    service::utils::JsonValueTemplate::Tokens allowed{};
    for (const auto& point : *config.get<"points">()) {
        allowed.emplace("$point:" + std::string(point.get<"name">().view()));
    }
    for (const auto& command : *config.get<"commands">()) {
        const service::utils::JsonValueTemplate message(command.get<"templateText">().view(), allowed, {}, false, 16384, 32, { "$param:" });
        std::set<std::string, std::less<>> topicNames, requiredIds;
        for (const auto level : service::utils::splitPayload(command.get<"topic">().view(), "/")) {
            if (level.starts_with("{point:") && level.ends_with('}')) {
                topicNames.emplace(level.substr(7, level.size() - 8));
            }
        }
        for (const auto& id : command.get<"requiredPointIds">()) {
            requiredIds.emplace(id.view());
        }
        auto& operation = operations.emplace_back();
        operation.set<"name">(command.get<"name">().view()).set<"mqttMessageId">(command.get<"id">().view());
        Elements elements;
        for (const auto& point : *config.get<"points">()) {
            if (!message.references("$point:" + std::string(point.get<"name">().view())) && !topicNames.contains(point.get<"name">().view())) {
                continue;
            }
            auto& outElement = elements.emplace_back();
            outElement.set<"elementId">(point.get<"id">().view()).set<"name">(point.get<"name">().view()).set<"value">("").set<"dataType">(point.get<"dataType">().view()).set<"required">(requiredIds.contains(point.get<"id">().view()));
            if (point.get<"unit">()) {
                outElement.set<"unit">(point.get<"unit">()->view());
            }
            if (point.get<"dataType">().view() == "BOOL") {
                Options options;
                for (const auto value : { "1", "0" }) {
                    options.emplace_back().set<"label">(value).set<"value">(value);
                }
                outElement.set<"options">(std::move(options));
            }
        }
        operation.set<"elements">(std::move(elements));
    }
    return operations;
}

} // namespace

ruvia::task<std::optional<ruvia::model_boxed_array<DeviceCommandOperationDto>>> CommandService::operations(service::middleware::RequestContext& context, std::string_view deviceId) {
    auto database = db(context);
    auto configured = co_await configuredOperations(database, deviceId);
    co_await appendExternalOutputs(database, deviceId, configured);
    std::optional<Operations> result;
    if (!configured.empty()) {
        result.emplace(std::move(configured));
    }
    // 显式 MQTT 控制消息替换基于 writable 的目录，即使配置的是空数组。
    auto mqttQueryBuilder = database.repository<Device>().query_builder("d");
    mqttQueryBuilder.select({ DeviceModel::column<"device_id">("p").select(), DeviceModel::column<"config">("p").select() }).join<DeviceModel>(ruvia::db_join_type::inner, "p", (DeviceModel::column<"device_id">("p") == Device::column<"id">("d")) && (DeviceModel::column<"protocol">("p") == "MQTT"));
    addDeviceFilters(mqttQueryBuilder, deviceId);
    const auto mqttRows = co_await mqttQueryBuilder.get_many<DeviceModel>();
    for (const auto& row : mqttRows) {
        if (row.get<"device_id">() != deviceId) {
            continue;
        }
        const auto parsedConfig = ruvia::parse_json<service::protocol::MqttConfig>(row.is_null<"config">() ? std::string_view{} : std::string_view(row.get<"config">()));
        if (!parsedConfig.has_value()) {
            throw std::invalid_argument("invalid MQTT configuration");
        }
        const auto& config = parsedConfig.value();
        if (config.get<"commands">() && config.get<"points">()) {
            result.emplace(mqttOperations(config));
        }
    }
    co_return result;
}

} // namespace service::command
