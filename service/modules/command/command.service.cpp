#include "service/modules/command/command.service.h"

namespace service::command {

ruvia::task<void> CommandService::fillOperationsForDb(
    ruvia::db_executor database,
    const service::device::DeviceItems& items,
    std::optional<std::string_view> onlyDevice
) {
    if (items.empty()) {
        co_return;
    }
    const auto makeWritable = [](const ruvia::db_expr& value) {
        const auto normalized = ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }) });
        return ruvia::db_expr::case_when(
            { { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("true")),
                sql::boolean(true) },
              { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("t")),
                sql::boolean(true) },
              { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("1")),
                sql::boolean(true) },
              { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("yes")),
                sql::boolean(true) },
              { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("y")),
                sql::boolean(true) },
              { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("on")),
                sql::boolean(true) } },
            sql::boolean(false)
        );
    };
    const auto emptyArray = [] {
        return ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
    };
    const auto addDeviceFilters = [&](auto& queryOrBuilder) {
        auto predicate = service::device::entities::DeviceEntity::column<"deleted_at">("d").is_null() &&
            service::device::entities::DeviceModelEntity::column<"deleted_at">("p").is_null() &&
            service::device::entities::DeviceModelEntity::column<"enabled">("p").is_true();
        if (onlyDevice) {
            predicate.and_where(service::device::entities::DeviceEntity::column<"id">("d").to_expr() == sql::uuid(*onlyDevice));
        }
        queryOrBuilder.where(predicate);
    };

    ruvia::pg_query modbus;
    const auto modbusElement = ruvia::db_expr::table_column("elements", "element");
    const auto modbusRegisterType = ruvia::pg_expr::json_get_text(modbusElement, "registerType");
    ruvia::pg_query modbusLabelOne;
    const auto modbusLabelOneElement = ruvia::db_expr::table_column("elements", "element");
    const std::array<ruvia::pg_source_column, 1> sourceColumns2{ { { .name_ = "value" } } };
    modbusLabelOne
        .select(ruvia::db_expr(ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("mapping", "value"), "label")))
        .from_function(
            ruvia::db_expr::call(
                "jsonb_array_elements",
                { ruvia::db_expr::coalesce(
                    { ruvia::pg_expr::json_get(ruvia::pg_expr::json_get(modbusLabelOneElement, "dictConfig"), "items"),
                      emptyArray() }
                ) }
            ),
            "mapping",
            { .columns_ = sourceColumns2 }
        )
        .where(ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("mapping", "value"), "key") == "1")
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
                    { ruvia::pg_expr::json_get(ruvia::pg_expr::json_get(modbusLabelZeroElement, "dictConfig"), "items"),
                      emptyArray() }
                ) }
            ),
            "mapping",
            { .columns_ = sourceColumns3 }
        )
        .where(ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("mapping", "value"), "key") == "0")
        .limit(1);
    const auto modbusPreset = ruvia::db_expr::case_when(
        { { ruvia::db_expr::binary(modbusRegisterType, ruvia::db_binary_operator::equal, ruvia::db_expr::value("COIL")),
            ruvia::pg_expr::jsonb_build_array({ ruvia::pg_expr::jsonb_build_object({ sql::text("label"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(modbusLabelOne.query()), sql::text("1") }), sql::text("value"), sql::text("1") }), ruvia::pg_expr::jsonb_build_object({ sql::text("label"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(modbusLabelZero.query()), sql::text("0") }), sql::text("value"), sql::text("0") }) }) } },
        emptyArray()
    );
    const std::array<ruvia::pg_source_column, 2> sourceColumns4{ { { .name_ = "element" }, { .name_ = "element_position" } } };
    const std::array<ruvia::pg_source_column, 2> sourceColumns5{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
    modbus
        .select({ ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()), sql::text("MODBUS_WRITE"), sql::text("写寄存器"), modbusElement, sql::integer(1), ruvia::db_expr::table_column("elements", "element_position"), ruvia::db_expr::table_column("presets", "preset"), ruvia::db_expr::table_column("presets", "preset_position") })
        .from(service::device::entities::DeviceEntity::table_name(), "d")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), "p", sql::andAll(ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"device_id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">())), ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("Modbus"))))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"config">()), "registers"), emptyArray() }) }),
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
    addDeviceFilters(modbus);
    modbus.and_where(makeWritable(ruvia::pg_expr::json_get_text(modbusElement, "writable")));

    ruvia::pg_query s7;
    const auto s7Element = ruvia::db_expr::table_column("elements", "element");
    const auto s7Preset = ruvia::db_expr::case_when(
        { { ruvia::db_expr::binary(ruvia::pg_expr::json_get_text(s7Element, "dataType"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("BOOL")),
            ruvia::db_expr::value("[{\"label\":\"1\",\"value\":\"1\"},"
                                  "{\"label\":\"0\",\"value\":\"0\"}]")
                .cast(ruvia::db_data_type::jsonb) } },
        emptyArray()
    );
    const auto commandName = ruvia::db_expr::case_when(
        { { ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("MQTT")),
            ruvia::db_expr::value("发送控制消息") } },
        ruvia::db_expr::value("写寄存器")
    );
    const std::array<ruvia::pg_source_column, 2> sourceColumns6{ { { .name_ = "element" }, { .name_ = "element_position" } } };
    const std::array<ruvia::pg_source_column, 2> sourceColumns7{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
    s7.select({ ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()), ruvia::db_binary_operator::concat, ruvia::db_expr::value("_WRITE")), commandName, s7Element, sql::integer(2), ruvia::db_expr::table_column("elements", "element_position"), ruvia::db_expr::table_column("presets", "preset"), ruvia::db_expr::table_column("presets", "preset_position") })
        .from(service::device::entities::DeviceEntity::table_name(), "d")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), "p", sql::andAll(ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"device_id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">())), ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("S7"), ruvia::db_expr::value("MC"), ruvia::db_expr::value("FINS"), ruvia::db_expr::value("DLT645"), ruvia::db_expr::value("MQTT") }))))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"config">()), "areas"), ruvia::pg_expr::json_get(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"config">()), "points"), emptyArray() }) }),
            "elements",
            {},
            { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns6 }
        )
        .join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements", { s7Preset }), "presets", sql::boolean(true), { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns7 });
    addDeviceFilters(s7);
    s7.and_where(makeWritable(ruvia::pg_expr::json_get_text(s7Element, "writable")));

    ruvia::pg_query sl651;
    const auto function = ruvia::db_expr::table_column("functions", "function");
    const auto sl651Element = ruvia::db_expr::table_column("elements", "element");
    const std::array<ruvia::pg_source_column, 2> sourceColumns8{ { { .name_ = "function" }, { .name_ = "function_position" } } };
    const std::array<ruvia::pg_source_column, 2> sourceColumns9{ { { .name_ = "element" }, { .name_ = "element_position" } } };
    const std::array<ruvia::pg_source_column, 2> sourceColumns10{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
    sl651.select({ ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()), ruvia::pg_expr::json_get_text(function, "funcCode"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(function, "name"), ruvia::db_expr::value("")), ruvia::pg_expr::json_get_text(function, "funcCode") }), sl651Element, ruvia::db_expr::binary(ruvia::db_expr::table_column("functions", "function_position"), ruvia::db_binary_operator::add, sql::integer(2)), ruvia::db_expr::table_column("elements", "element_position"), ruvia::db_expr::table_column("presets", "preset"), ruvia::db_expr::table_column("presets", "preset_position") })
        .from(service::device::entities::DeviceEntity::table_name(), "d")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), "p", sql::andAll(ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"device_id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">())), ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("SL651"))))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"config">()), "funcs"), emptyArray() }) }),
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
    addDeviceFilters(sl651);
    sl651.and_where(ruvia::pg_expr::json_get_text(function, "dir") == "DOWN");
    sl651.and_where(ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(sl651Element, "encode"), ruvia::db_expr::value("") }) != "JPEG");

    modbus.combine(ruvia::db_set_operation::union_all, s7)
        .combine(ruvia::db_set_operation::union_all, sl651);
    auto queryBuilder = database.template repository<service::device::entities::DeviceEntity>().query_builder("command_element");

    const std::array<ruvia::borrowed_text, 8> sourceColumns11{ { "device_id", "operation_key", "operation_name", "element", "operation_position", "element_position", "preset", "preset_position" } };
    queryBuilder.with("command_element", modbus.query(), { .columns_ = sourceColumns11 });
    const auto element = ruvia::db_expr::table_column("command_element", "element");
    const auto preset = ruvia::db_expr::table_column("command_element", "preset");
    queryBuilder.select({ { "device_id", sql::text(ruvia::db_expr::table_column("command_element", "device_id")) }, { "operation_key", ruvia::db_expr::table_column("command_element", "operation_key") }, { "operation_name", ruvia::db_expr::table_column("command_element", "operation_name") }, { "value3", ruvia::pg_expr::json_get_text(element, "id") }, { "value4", ruvia::pg_expr::json_get_text(element, "name") }, { "value5", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "unit"), ruvia::db_expr::value("") }) }, { "value6", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "registerType"), ruvia::db_expr::value("") }) }, { "value7", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "dataType"), ruvia::db_expr::value("") }) }, { "value8", ruvia::pg_expr::json_get_text(element, "size") }, { "value9", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "encode"), ruvia::db_expr::value("") }) }, { "value10", ruvia::pg_expr::json_get_text(element, "length") }, { "value11", ruvia::pg_expr::json_get_text(element, "digits") }, { "value12", ruvia::pg_expr::json_get_text(preset, "label") }, { "value13", ruvia::pg_expr::json_get_text(preset, "value") }, { "operation_position", ruvia::db_expr::table_column("command_element", "operation_position") }, { "element_position", ruvia::db_expr::table_column("command_element", "element_position") }, { "preset_position", ruvia::db_expr::table_column("command_element", "preset_position") } }).from_cte("command_element").order_by(ruvia::db_expr::table_column("command_element", "device_id")).add_order_by(ruvia::db_expr::table_column("command_element", "operation_position")).add_order_by(ruvia::db_expr::table_column("command_element", "operation_key")).add_order_by(ruvia::db_expr::table_column("command_element", "element_position")).add_order_by(ruvia::db_expr::table_column("command_element", "preset_position"), ruvia::order_direction::asc, ruvia::db_nulls_order::last);
    const auto rows = co_await queryBuilder.get_raw_many();

    struct OptionData {
        std::string label;
        std::string value;
    };

    struct ElementData {
        std::string id;
        std::string name;
        std::string unit;
        std::string registerType;
        std::string dataType;
        std::optional<std::int64_t> size;
        std::string encode;
        std::optional<std::int64_t> length;
        std::optional<std::int64_t> digits;
        std::vector<OptionData> options;
    };

    struct OperationData {
        std::string key;
        std::string name;
        std::vector<ElementData> elements;
    };

    std::map<std::string, std::vector<OperationData>, std::less<>> configured;
    for (const auto& row : rows) {
        const auto deviceId = row[0].template as<std::string>().value_or(std::string{});
        if (!items.contains(deviceId)) {
            continue;
        }
        auto& operations = configured[deviceId];
        const auto operationKey = row[1].template as<std::string>().value_or(std::string{});
        auto operation =
            std::find_if(operations.begin(), operations.end(), [&](const auto& value) {
                return value.key == operationKey;
            });
        if (operation == operations.end()) {
            operations.push_back({ operationKey, row[2].template as<std::string>().value_or(std::string{}), {} });
            operation = std::prev(operations.end());
        }
        const auto elementId = row[3].template as<std::string>().value_or(std::string{});
        auto element = std::find_if(operation->elements.begin(), operation->elements.end(), [&](const auto& value) {
            return value.id == elementId;
        });
        if (element == operation->elements.end()) {
            ElementData data;
            data.id = elementId;
            data.name = row[4].template as<std::string>().value_or(std::string{});
            data.unit = row[5].template as<std::string>().value_or(std::string{});
            data.registerType = row[6].template as<std::string>().value_or(std::string{});
            data.dataType = row[7].template as<std::string>().value_or(std::string{});
            if (!row[8].is_null()) {
                data.size = service::utils::parseInt64(row[8].template as<std::string_view>().value_or(std::string_view{})).value_or(0);
            }
            data.encode = row[9].template as<std::string>().value_or(std::string{});
            if (!row[10].is_null()) {
                data.length = service::utils::parseInt64(row[10].template as<std::string_view>().value_or(std::string_view{})).value_or(0);
            }
            if (!row[11].is_null()) {
                data.digits = service::utils::parseInt64(row[11].template as<std::string_view>().value_or(std::string_view{})).value_or(0);
            }
            operation->elements.push_back(std::move(data));
            element = std::prev(operation->elements.end());
        }
        if (!row[12].is_null() && !row[13].is_null()) {
            element->options.push_back(
                { row[12].template as<std::string>().value_or(std::string{}), row[13].template as<std::string>().value_or(std::string{}) }
            );
        }
    }

    if (onlyDevice) {
        using Source = service::device::entities::ExternalIoSourceEntity;
        using Binding = service::device::entities::ExternalIoBindingEntity;
        using Model = service::protocol::entities::ProtocolConfigEntity;
        auto ioBuilder = database.template repository<Source>().query_builder("s");
        ioBuilder.select({ { "point", sql::text(Binding::column<"point_id">().with_alias("b").to_expr()) }, { "config", Model::column<"config">().with_alias("p").to_expr() } })
            .template join<Binding>(ruvia::db_join_type::inner, "b", Binding::column<"device_id">().with_alias("b").to_expr() == Source::column<"device_id">().with_alias("s").to_expr())
            .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">().with_alias("p").to_expr() == Source::column<"protocol_config_id">().with_alias("s").to_expr())
            .where(Source::column<"device_id">().with_alias("s").to_expr() == sql::uuid(*onlyDevice))
            .and_where(Binding::column<"kind">().with_alias("b").to_expr() == "DO")
            .and_where(Model::column<"deleted_at">().with_alias("p").to_expr().is_null())
            .and_where(Model::column<"enabled">().with_alias("p").to_expr().is_true());
        for (const auto& row : co_await ioBuilder.get_raw_many()) {
            const auto pointId = row[0].template as<std::string>().value_or(std::string{});
            const auto parsed = ruvia::parse_json<service::protocol::ExternalIoConfig>(row[1].template as<std::string_view>().value_or("{}"));
            if (!parsed.has_value()) {
                continue;
            }
            const auto& config = parsed.value();
            if (!config.template get<"points">()) {
                continue;
            }
            for (const auto& point : *config.template get<"points">()) {
                if (point.template get<"id">().view() != pointId) {
                    continue;
                }
                ElementData elementDto;
                elementDto.id = pointId;
                elementDto.name = point.template get<"name">().view();
                elementDto.dataType = "BOOL";
                elementDto.options = { { "关闭", "0" }, { "开启", "1" } };
                configured[std::string(*onlyDevice)].push_back({ "EXTERNAL_IO_" + pointId, "外部 IO：" + elementDto.name, { std::move(elementDto) } });
                break;
            }
        }
    }

    for (auto& [deviceId, operations] : configured) {
        const auto item = items.find(deviceId);
        if (item == items.end()) {
            continue;
        }
        ruvia::boxed_array<service::device::DeviceCommandOperationDto> operationDtos;
        for (const auto& operation : operations) {
            auto& operationDto = operationDtos.emplace_back();
            operationDto.template set<"name">(operation.name);
            ruvia::boxed_array<service::device::DeviceCommandOperationElementDto> elementDtos;
            for (const auto& elementDto : operation.elements) {
                auto& outElement = elementDtos.emplace_back();
                outElement.template set<"elementId">(elementDto.id).template set<"name">(elementDto.name).template set<"value">("");
                if (!elementDto.unit.empty()) {
                    outElement.template set<"unit">(elementDto.unit);
                }
                if (!elementDto.registerType.empty()) {
                    outElement.template set<"registerType">(elementDto.registerType);
                }
                if (!elementDto.dataType.empty()) {
                    outElement.template set<"dataType">(elementDto.dataType);
                }
                if (elementDto.size) {
                    outElement.template set<"size">(*elementDto.size);
                }
                if (!elementDto.encode.empty()) {
                    outElement.template set<"encode">(elementDto.encode);
                }
                if (elementDto.length) {
                    outElement.template set<"length">(*elementDto.length);
                }
                if (elementDto.digits) {
                    outElement.template set<"digits">(*elementDto.digits);
                }
                if (!elementDto.options.empty()) {
                    ruvia::boxed_array<service::device::DeviceCommandOptionDto> optionDtos;
                    for (const auto& option : elementDto.options) {
                        optionDtos.emplace_back().template set<"label">(option.label).template set<"value">(option.value);
                    }
                    outElement.template set<"options">(std::move(optionDtos));
                }
            }
            operationDto.template set<"elements">(std::move(elementDtos));
        }
        item->second->template set<"commandOperations">(std::move(operationDtos));
    }
    auto mqttQueryBuilder = database.template repository<service::device::entities::DeviceEntity>().query_builder("d");
    mqttQueryBuilder.select({ { "id", ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()) }, { "config", ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"config">()) } }).template join<service::device::entities::DeviceModelEntity>(ruvia::db_join_type::inner, "p", (ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"device_id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">())) && (ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()) == ruvia::db_expr::value("MQTT")));
    addDeviceFilters(mqttQueryBuilder);
    const auto mqttRows = co_await mqttQueryBuilder.get_raw_many();
    for (const auto& row : mqttRows) {
        const auto item = items.find(row[0].template as<std::string>().value_or(std::string{}));
        if (item == items.end()) {
            continue;
        }
        const auto parsedConfig = ruvia::parse_json<service::protocol::MqttConfig>(row[1].template as<std::string_view>().value_or(std::string_view{}));
        if (!parsedConfig.has_value()) {
            throw std::invalid_argument("invalid MQTT configuration");
        }
        const auto& config = parsedConfig.value();
        if (!config.template get<"commands">() || !config.template get<"points">()) {
            continue;
        }
        ruvia::boxed_array<service::device::DeviceCommandOperationDto> operations;
        service::utils::JsonValueTemplate::Tokens allowed{};
        for (const auto& point : *config.template get<"points">()) {
            allowed.emplace("$point:" + std::string(point.template get<"name">().view()));
        }
        for (const auto& command : *config.template get<"commands">()) {
            const service::utils::JsonValueTemplate message(command.template get<"templateText">().view(), allowed, {}, false, 16384, 32, { "$param:" });
            std::set<std::string, std::less<>> topicNames, requiredIds;
            for (const auto level : service::utils::splitPayload(command.template get<"topic">().view(), "/")) {
                if (level.starts_with("{point:") && level.ends_with('}')) {
                    topicNames.emplace(level.substr(7, level.size() - 8));
                }
            }
            for (const auto& id : command.template get<"requiredPointIds">()) {
                requiredIds.emplace(id.view());
            }
            auto& operation = operations.emplace_back();
            operation.template set<"name">(command.template get<"name">().view()).template set<"mqttMessageId">(command.template get<"id">().view());
            ruvia::boxed_array<service::device::DeviceCommandOperationElementDto> elements;
            for (const auto& point : *config.template get<"points">()) {
                if (!message.references("$point:" + std::string(point.template get<"name">().view())) && !topicNames.contains(point.template get<"name">().view())) {
                    continue;
                }
                auto& outElement = elements.emplace_back();
                outElement.template set<"elementId">(point.template get<"id">().view()).template set<"name">(point.template get<"name">().view()).template set<"value">("").template set<"dataType">(point.template get<"dataType">().view()).template set<"required">(requiredIds.contains(point.template get<"id">().view()));
                if (point.template get<"unit">()) {
                    outElement.template set<"unit">(point.template get<"unit">()->view());
                }
                if (point.template get<"dataType">().view() == "BOOL") {
                    ruvia::boxed_array<service::device::DeviceCommandOptionDto> options;
                    for (const auto value : { "1", "0" }) {
                        options.emplace_back().template set<"label">(value).template set<"value">(value);
                    }
                    outElement.template set<"options">(std::move(options));
                }
            }
            operation.template set<"elements">(std::move(elements));
        }
        item->second->template set<"commandOperations">(std::move(operations));
    }
}

} // namespace service::command
