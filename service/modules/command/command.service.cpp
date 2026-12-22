#include "service/modules/command/command.service.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/command/command.message.h"
#include "service/common/command/command.port.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/modules/command/command.entity.h"
#include "service/modules/command/command.error.h"
#include "service/modules/device/device.service.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/json.h"
#include "service/utils/payload.h"
#include "service/utils/uuid.h"

namespace service::command {

namespace {

namespace sql = service::common::database;

auto deviceRemoteControlQuery(ruvia::db_executor database, std::string_view deviceId) {
    const auto protocolParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
    auto queryBuilder = database.repository<service::device::entities::DeviceEntity>().query_builder();
    queryBuilder.select({ { "remote_control", service::device::DeviceAccessService::remoteControlEnabled(protocolParams) } })
        .where(sql::activeId<service::device::entities::DeviceEntity>(deviceId));
    return queryBuilder;
}

template <typename Body>
std::vector<std::pair<std::string, std::string>> normalize(const Body& body) {
    const auto* elements = [&]() -> const ruvia::model_array<service::device::DeviceCommandElementBody>* {
        if constexpr (std::is_same_v<Body, SubmitCommandBody>) {
            return &body.template get<"elements">();
        } else {
            const auto& values = body.template get<"elements">();
            return values ? &*values : nullptr;
        }
    }();
    if (!elements || elements->empty() || elements->size() > 256) {
        service::common::fail(24001, "下发要素数量必须在 1 - 256 之间", 400);
    }
    std::vector<std::pair<std::string, std::string>> result;
    std::set<std::string, std::less<>> seenElementIds;
    result.reserve(elements->size());
    for (const auto& element : *elements) {
        if (!element.template get<"elementId">() || !element.template get<"value">()) {
            service::common::fail(24001, "下发要素参数不完整", 400);
        }
        const auto id = element.template get<"elementId">()->view();
        const auto value = element.template get<"value">()->view();
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(24001, "下发要素 ID 必须是 UUID", 400);
        }
        if (!seenElementIds.emplace(id).second) {
            service::common::fail(24001, "下发要素不能重复", 400);
        }
        if (value.empty() || value.size() > 4096) {
            service::common::fail(24001, "下发要素值长度必须在 1 - 4096 之间", 400);
        }
        result.push_back({ std::string(id), std::string(value) });
    }
    return result;
}

// HTTP 层只校验与归一化请求；幂等、持久化与编译由 command.submit 唯一实现完成。
template <typename Context, typename Body>
ruvia::task<service::device::DeviceCommandCreateDto>
enqueueDevice(Context& context, std::string_view deviceId, const Body& body, std::string submittedBy) {
    const auto& keyField = body.template get<"idempotencyKey">();
    if (!keyField || !ruvia::uuid::try_parse(keyField->view())) {
        service::common::fail(24001, "idempotency_key 必须是 UUID", 400);
    }
    const auto& mqttMessage = body.template get<"mqttMessageId">();
    if (mqttMessage && !ruvia::uuid::try_parse(mqttMessage->view())) {
        service::common::fail(24001, "控制消息 ID 必须是 UUID", 400);
    }
    const auto elements = normalize(body);
    service::message::command::SubmitRequest request;
    request.set<"actor">(submittedBy);
    request.set<"idempotencyKey">(keyField->view());
    request.set<"deviceId">(deviceId);
    if (mqttMessage) {
        request.set<"mqttMessageId">(mqttMessage->view());
    }
    ruvia::model_array<ruvia::model_array<ruvia::model_string>> pairs;
    for (const auto& [elementId, value] : elements) {
        auto& pair = pairs.emplace_back();
        pair.emplace_back(std::string_view(elementId));
        pair.emplace_back(std::string_view(value));
    }
    request.set<"elements">(std::move(pairs));
    const service::message::command::SubmitResult submitted = co_await service::common::requirePort<service::common::CommandDispatchPort>(context, "Command dispatch port is not registered")
                                                                  .submit(service::common::connectionContext(context), request);
    if (submitted.get<"commandIds">().empty()) {
        service::common::fail(service::common::kBadGatewayErrorCode, "Invalid command submission result", 502);
    }
    ruvia::model_boxed_array<ruvia::model_string> ids;
    for (const auto& id : submitted.get<"commandIds">()) {
        ids.emplace_back(id.view());
    }
    service::device::DeviceCommandCreateDto result;
    result.set<"commandIds">(std::move(ids)).set<"status">("ACCEPTED");
    co_return result;
}

ruvia::task<void> fillOperationsForDb(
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
        .select({ service::device::entities::DeviceEntity::column<"id">("d").to_expr(), sql::text("MODBUS_WRITE"), sql::text("写寄存器"), modbusElement, sql::integer(1), ruvia::db_expr::table_column("elements", "element_position"), ruvia::db_expr::table_column("presets", "preset"), ruvia::db_expr::table_column("presets", "preset_position") })
        .from(service::device::entities::DeviceEntity::table_name(), "d")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), "p", (service::device::entities::DeviceModelEntity::column<"device_id">("p") == service::device::entities::DeviceEntity::column<"id">("d")) && (service::device::entities::DeviceModelEntity::column<"protocol">("p").to_expr() == "Modbus"))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(service::device::entities::DeviceModelEntity::column<"config">("p").to_expr(), "registers"), emptyArray() }) }),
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
        { { ruvia::pg_expr::json_text_equals(s7Element, "dataType", "BOOL"),
            ruvia::db_expr::value("[{\"label\":\"1\",\"value\":\"1\"},"
                                  "{\"label\":\"0\",\"value\":\"0\"}]")
                .cast(ruvia::db_data_type::jsonb) } },
        emptyArray()
    );
    const auto commandName = ruvia::db_expr::case_when(
        { { service::device::entities::DeviceModelEntity::column<"protocol">("p").to_expr() == "MQTT",
            ruvia::db_expr::value("发送控制消息") } },
        ruvia::db_expr::value("写寄存器")
    );
    const std::array<ruvia::pg_source_column, 2> sourceColumns6{ { { .name_ = "element" }, { .name_ = "element_position" } } };
    const std::array<ruvia::pg_source_column, 2> sourceColumns7{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
    s7.select({ service::device::entities::DeviceEntity::column<"id">("d").to_expr(), service::device::entities::DeviceModelEntity::column<"protocol">("p").to_expr().concat(ruvia::db_expr::value("_WRITE")), commandName, s7Element, sql::integer(2), ruvia::db_expr::table_column("elements", "element_position"), ruvia::db_expr::table_column("presets", "preset"), ruvia::db_expr::table_column("presets", "preset_position") })
        .from(service::device::entities::DeviceEntity::table_name(), "d")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), "p", (service::device::entities::DeviceModelEntity::column<"device_id">("p") == service::device::entities::DeviceEntity::column<"id">("d")) && service::device::entities::DeviceModelEntity::column<"protocol">("p").in({ "S7", "MC", "FINS", "DLT645", "MQTT" }))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(service::device::entities::DeviceModelEntity::column<"config">("p").to_expr(), "areas"), ruvia::pg_expr::json_get(service::device::entities::DeviceModelEntity::column<"config">("p").to_expr(), "points"), emptyArray() }) }),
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
    sl651.select({ service::device::entities::DeviceEntity::column<"id">("d").to_expr(), ruvia::pg_expr::json_get_text(function, "funcCode"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(function, "name"), ruvia::db_expr::value("")), ruvia::pg_expr::json_get_text(function, "funcCode") }), sl651Element, ruvia::db_expr::table_column("functions", "function_position") + sql::integer(2), ruvia::db_expr::table_column("elements", "element_position"), ruvia::db_expr::table_column("presets", "preset"), ruvia::db_expr::table_column("presets", "preset_position") })
        .from(service::device::entities::DeviceEntity::table_name(), "d")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), "p", (service::device::entities::DeviceModelEntity::column<"device_id">("p") == service::device::entities::DeviceEntity::column<"id">("d")) && (service::device::entities::DeviceModelEntity::column<"protocol">("p").to_expr() == "SL651"))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(service::device::entities::DeviceModelEntity::column<"config">("p").to_expr(), "funcs"), emptyArray() }) }),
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
    sl651.and_where(ruvia::pg_expr::json_text_equals(function, "dir", "DOWN"));
    sl651.and_where(ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(sl651Element, "encode"), ruvia::db_expr::value("") }) != "JPEG");

    modbus.combine(ruvia::db_set_operation::union_all, s7)
        .combine(ruvia::db_set_operation::union_all, sl651);
    auto queryBuilder = database.template repository<service::device::entities::DeviceEntity>().query_builder("command_element");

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
        const auto& deviceId = row.get<"device_id">();
        if (!items.contains(deviceId)) {
            continue;
        }
        auto& operations = configured[deviceId];
        const auto& operationKey = row.get<"operation_key">();
        auto operation =
            std::find_if(operations.begin(), operations.end(), [&](const auto& value) {
                return value.key == operationKey;
            });
        if (operation == operations.end()) {
            operations.push_back({ operationKey, row.get<"operation_name">(), {} });
            operation = std::prev(operations.end());
        }
        const auto& elementId = row.get<"element_id">();
        auto element = std::find_if(operation->elements.begin(), operation->elements.end(), [&](const auto& value) {
            return value.id == elementId;
        });
        if (element == operation->elements.end()) {
            ElementData data;
            data.id = elementId;
            data.name = row.get<"element_name">();
            data.unit = row.get<"unit">();
            data.registerType = row.get<"register_type">();
            data.dataType = row.get<"data_type">();
            if (!row.is_null<"size_text">()) {
                data.size = service::utils::parseInt64(row.get<"size_text">()).value_or(0);
            }
            data.encode = row.get<"encode">();
            if (!row.is_null<"length_text">()) {
                data.length = service::utils::parseInt64(row.get<"length_text">()).value_or(0);
            }
            if (!row.is_null<"digits_text">()) {
                data.digits = service::utils::parseInt64(row.get<"digits_text">()).value_or(0);
            }
            operation->elements.push_back(std::move(data));
            element = std::prev(operation->elements.end());
        }
        if (!row.is_null<"preset_label">() && !row.is_null<"preset_value">()) {
            element->options.push_back({ row.get<"preset_label">(), row.get<"preset_value">() });
        }
    }

    if (onlyDevice) {
        using Source = service::device::entities::ExternalIoSourceEntity;
        using Binding = service::device::entities::ExternalIoBindingEntity;
        using Model = service::protocol::entities::ProtocolConfigEntity;
        auto ioBuilder = database.template repository<Source>().query_builder("s");
        ioBuilder.select({ { "point_id", sql::text(Binding::column<"point_id">("b").to_expr()) }, Model::column<"config">("p").select() })
            .template join_using<Binding>(ruvia::db_join_type::inner, "b", { Binding::column_name<"device_id">() })
            .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">("p") == Source::column<"protocol_config_id">("s"))
            .where(Source::column<"device_id">("s").to_expr() == sql::uuid(*onlyDevice))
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
        ruvia::model_boxed_array<service::device::DeviceCommandOperationDto> operationDtos;
        for (const auto& operation : operations) {
            auto& operationDto = operationDtos.emplace_back();
            operationDto.template set<"name">(operation.name);
            ruvia::model_boxed_array<service::device::DeviceCommandOperationElementDto> elementDtos;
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
                    ruvia::model_boxed_array<service::device::DeviceCommandOptionDto> optionDtos;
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
    mqttQueryBuilder.select({ service::device::entities::DeviceModelEntity::column<"device_id">("p").select(), service::device::entities::DeviceModelEntity::column<"config">("p").select() }).template join<service::device::entities::DeviceModelEntity>(ruvia::db_join_type::inner, "p", (service::device::entities::DeviceModelEntity::column<"device_id">("p") == service::device::entities::DeviceEntity::column<"id">("d")) && (service::device::entities::DeviceModelEntity::column<"protocol">("p") == "MQTT"));
    addDeviceFilters(mqttQueryBuilder);
    const auto mqttRows = co_await mqttQueryBuilder.get_many<service::device::entities::DeviceModelEntity>();
    for (const auto& row : mqttRows) {
        const auto item = items.find(row.get<"device_id">());
        if (item == items.end()) {
            continue;
        }
        const auto parsedConfig = ruvia::parse_json<service::protocol::MqttConfig>(row.is_null<"config">() ? std::string_view{} : std::string_view(row.get<"config">()));
        if (!parsedConfig.has_value()) {
            throw std::invalid_argument("invalid MQTT configuration");
        }
        const auto& config = parsedConfig.value();
        if (!config.template get<"commands">() || !config.template get<"points">()) {
            continue;
        }
        ruvia::model_boxed_array<service::device::DeviceCommandOperationDto> operations;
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
            ruvia::model_boxed_array<service::device::DeviceCommandOperationElementDto> elements;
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
                    ruvia::model_boxed_array<service::device::DeviceCommandOptionDto> options;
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

} // namespace

ruvia::task<service::device::DeviceCommandCreateDto> CommandService::create(
    service::middleware::RequestContext& context,
    std::string_view deviceId,
    const SubmitCommandBody& body
) {
    const auto access = co_await service::device::DeviceAccessService::require(
        context,
        deviceId,
        service::device::DeviceAccessLevel::operate,
        context.userId
    );
    const auto remoteControl = co_await deviceRemoteControlQuery(db(context), deviceId).get_scalar<bool>();
    if (!remoteControl) {
        service::common::fail(18001, "设备不存在", 404);
    }
    const auto capabilities = service::device::DeviceAccessService::capabilities(
        access.actor,
        access.level,
        *remoteControl
    );
    if (!capabilities.canCommand) {
        service::common::fail(18005, "设备未开启远程控制或当前账号无下发权限", 403);
    }

    co_return co_await enqueueDevice(context, deviceId, body, access.actor.userId);
}

ruvia::task<service::device::DeviceCommandCreateDto> CommandService::createExternal(
    ruvia::context& context,
    std::string_view deviceId,
    const service::device::DeviceCommandBody& body,
    std::string_view accessKeyId
) {
    const auto remoteControl = co_await deviceRemoteControlQuery(ruvia::db(context), deviceId).get_scalar<bool>();
    if (!remoteControl) {
        service::common::fail(18001, "设备不存在", 404);
    }
    if (!*remoteControl) {
        service::common::fail(18005, "设备未开启远程控制", 403);
    }
    co_return co_await enqueueDevice(context, deviceId, body, "access-key:" + std::string(accessKeyId));
}

ruvia::task<service::device::DeviceCommandStatusesDto> CommandService::statuses(
    service::middleware::RequestContext& context,
    std::string_view ids
) {
    using Operation = service::command::entities::CommandOperationEntity;
    co_await service::auth::AuthService::requirePermission(context, context.userId, "iot:device:command");
    std::vector<std::string_view> parsedIds;
    std::size_t offset = 0;
    for (;;) {
        const auto end = ids.find(',', offset);
        const auto id = ids.substr(offset, end == std::string_view::npos ? end : end - offset);
        if (!ruvia::uuid::try_parse(id) || parsedIds.size() >= 256) {
            service::common::fail(24001, "Invalid command ID list", 400);
        }
        parsedIds.push_back(id);
        if (end == std::string_view::npos) {
            break;
        }
        offset = end + 1;
    }

    const auto createdAtMs = (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::column(Operation::column_name<"created_at">())) * 1000).cast(ruvia::db_data_type::big_int);
    const auto completedAtMs = (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::column(Operation::column_name<"completed_at">())) * 1000).cast(ruvia::db_data_type::big_int);
    auto statusQueryBuilder = db(context).repository<Operation>().query_builder();
    statusQueryBuilder
        .select({
            { "id", ruvia::db_expr::column(Operation::column_name<"id">()).cast(ruvia::db_data_type::text) },
            { "device_id", ruvia::db_expr::column(Operation::column_name<"device_id">()).cast(ruvia::db_data_type::text) },
            Operation::column<"device_code">().select(),
            Operation::column<"protocol">().select(),
            Operation::column<"status">().select(),
            Operation::column<"reason">().select(),
            { "created_at_ms", createdAtMs },
            { "completed_at_ms", completedAtMs },
            { "actual_values", ruvia::db_expr::column(Operation::column_name<"actual_values">()).cast(ruvia::db_data_type::text) },
        })
        .where(Operation::column<"id">().in(parsedIds));
    const auto rows = co_await statusQueryBuilder.get_many<entities::CommandStatus>();

    std::map<std::string, service::device::DeviceCommandStatusDto, std::less<>> byId;
    std::vector<std::string> deviceIds;
    for (const auto& row : rows) {
        const auto& commandId = row.get<"id">();
        const auto& deviceId = row.get<"device_id">();
        if (deviceId.empty()) {
            service::common::fail(24006, "下发状态数据无效", 500);
        }
        if (std::find(deviceIds.begin(), deviceIds.end(), deviceId) == deviceIds.end()) {
            deviceIds.emplace_back(deviceId);
        }

        service::device::DeviceCommandStatusDto item;
        item.set<"commandId">(commandId)
            .set<"deviceId">(deviceId)
            .set<"deviceCode">(row.get<"device_code">())
            .set<"protocol">(row.get<"protocol">())
            .set<"status">(row.get<"status">());
        if (const auto& reason = row.get<"reason">(); !reason.empty()) {
            item.set<"reason">(reason);
        }
        if (const auto createdAt = row.get<"created_at_ms">(); createdAt != 0) {
            item.set<"createdAtMs">(createdAt);
        }
        if (!row.is_null<"completed_at_ms">() && row.get<"completed_at_ms">() != 0) {
            item.set<"completedAtMs">(row.get<"completed_at_ms">());
        }
        if (const auto& actualJson = row.get<"actual_values">(); !actualJson.empty() && actualJson != "[]") {
            if (auto parsed = ruvia::json_value::parse(actualJson); parsed.has_value() && parsed.value().is_array()) {
                ruvia::model_boxed_array<service::device::DeviceCommandActualValueDto> actualValues;
                std::size_t actualCount = 0;
                (void)parsed.value().for_each_element([&](const ruvia::json_value& entry) {
                    if (actualCount >= 8) {
                        return false;
                    }
                    ++actualCount;
                    if (!entry.is_object()) {
                        return true;
                    }
                    const auto fieldText = [&](std::string_view key) -> std::string {
                        if (const auto v = entry.get<ruvia::model_string>(key).take_value()) {
                            return std::string(v->view());
                        }
                        if (const auto v = entry.get<std::int64_t>(key).take_value()) {
                            return std::to_string(*v);
                        }
                        if (const auto v = entry.get<double>(key).take_value()) {
                            std::array<char, 64> buffer{};
                            const auto [ptr, ec] = std::to_chars(buffer.data(), buffer.data() + buffer.size(), *v);
                            return ec == std::errc{} ? std::string(buffer.data(), ptr) : std::string{};
                        }
                        if (const auto v = entry.get<bool>(key).take_value()) {
                            return *v ? "true" : "false";
                        }
                        return {};
                    };
                    auto& actual = actualValues.emplace_back();
                    actual.set<"elementId">(fieldText("elementId"))
                        .set<"name">(fieldText("name"))
                        .set<"kind">(fieldText("kind"))
                        .set<"value">(fieldText("value"))
                        .set<"unit">(fieldText("unit"));
                    return true;
                });
                if (!actualValues.empty()) {
                    item.set<"actualValues">(std::move(actualValues));
                }
            }
        }
        byId.emplace(commandId, std::move(item));
    }
    for (const auto id : parsedIds) {
        if (!byId.contains(id)) {
            service::common::fail(24002, "下发记录不存在", 404);
        }
    }
    (void)co_await service::device::DeviceAccessService::requireAll(
        context,
        deviceIds,
        service::device::DeviceAccessLevel::operate,
        context.userId
    );

    ruvia::model_boxed_array<service::device::DeviceCommandStatusDto> statuses;
    bool complete = true;
    for (const auto id : parsedIds) {
        const auto found = byId.find(id);
        complete = complete && service::message::command::terminalState(found->second.get<"status">()->view());
        statuses.emplace_back(found->second);
    }
    service::device::DeviceCommandStatusesDto result;
    result.set<"complete">(complete).set<"statuses">(std::move(statuses));
    co_return result;
}

ruvia::task<void> CommandService::fillOperations(
    service::middleware::RequestContext& c,
    const service::device::DeviceItems& items,
    std::optional<std::string_view> onlyDevice
) {
    return fillOperationsForDb(db(c), items, onlyDevice);
}

} // namespace service::command
