#pragma once
#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <db_executor.h>
#include <db_query.h>
#include <db_repository.h>
#include <exception>
#include <iostream>
#include <memory>
#include <memory_resource>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>
#include <worker_timer.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/uuid.h"
#include "service/modules/command/command.entity.h"
#include "service/modules/command/command.types.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.service.h"
#include "service/modules/device/device.types.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/utils/json.h"
#include "service/utils/payload.h"
#include "service/utils/rpc_client.h"
#include "service/utils/uuid.h"

namespace service::command {

namespace db = service::common::database;

class CommandService final {
  public:
    explicit CommandService(service::device::DeviceAccessService& accessService)
        : accessService_(accessService) {}

    static CommandService& instance() {
        static thread_local CommandService service(service::device::DeviceAccessService::instance());
        return service;
    }

    template <typename Context>
    ruvia::task<service::device::DeviceCommandCreateDto>
    create(Context& context, std::string_view deviceId, const SubmitCommandBody& body) {
        const auto access = co_await accessService_.require(
            context,
            deviceId,
            service::device::DeviceAccessLevel::operate,
            context.userId
        );
        const auto deviceRows = co_await deviceRemoteControlQuery(context.db(), deviceId).get_raw_many();
        if (deviceRows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        const auto capabilities = service::device::DeviceAccessService::capabilities(
            access.actor,
            access.level,
            deviceRows.front()[0].value().value_or(std::string_view{}) == "t"
        );
        if (!capabilities.canCommand) {
            service::common::fail(18005, "设备未开启远程控制或当前账号无下发权限", 403);
        }

        co_return co_await enqueueDevice(context, deviceId, body, access.actor.userId);
    }

    template <typename Context>
    ruvia::task<service::device::DeviceCommandCreateDto>
    createExternal(Context& context, std::string_view deviceId, const service::device::DeviceCommandBody& body, std::string_view accessKeyId) {
        const auto deviceRows = co_await deviceRemoteControlQuery(context.db(), deviceId).get_raw_many();
        if (deviceRows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        if (deviceRows.front()[0].value().value_or(std::string_view{}) != "t") {
            service::common::fail(18005, "设备未开启远程控制", 403);
        }
        co_return co_await enqueueDevice(context, deviceId, body, "access-key:" + std::string(accessKeyId));
    }

    // 设备事件流 commands 频道：按 ID 读取命令状态，逐条校验设备操作权限。
    template <typename Context>
    static ruvia::task<service::device::DeviceCommandStatusesDto>
    statuses(Context& context, std::string_view ids) {
        co_await service::auth::AuthService::requirePermission(context, context.userId, "iot:device:command");
        ruvia::boxed_array<service::device::DeviceCommandStatusDto> statuses;
        bool complete = true;
        std::size_t offset = 0, count = 0;
        for (;;) {
            const auto end = ids.find(',', offset);
            const auto id = ids.substr(offset, end == std::string_view::npos ? end : end - offset);
            if (!service::common::isUuid(id) || ++count > 256) {
                service::common::fail(18012, "Invalid command ID list", 400);
            }
            auto result = co_await readCommandStatus(context, id);
            complete = complete && service::message::command::terminalState(result.template get<"status">()->view());
            statuses.emplace_back(std::move(result));
            if (end == std::string_view::npos) {
                break;
            }
            offset = end + 1;
        }
        service::device::DeviceCommandStatusesDto result;
        result.template set<"complete">(complete).template set<"statuses">(std::move(statuses));
        co_return result;
    }

  private:
    template <typename Context>
    static ruvia::task<service::device::DeviceCommandStatusDto> readCommandStatus(Context& context, std::string_view commandId) {
        ruvia::db_query statusQuery;
        const auto createdAtMs = ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr(ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"created_at">()).expression(statusQuery)).extract(ruvia::db_date_part::epoch).expression(statusQuery), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(std::int64_t{ 1000 }).expression(statusQuery)).expression(statusQuery)).cast(ruvia::db_data_type::big_int).expression(statusQuery);
        const auto completedAtMs = ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr(ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"completed_at">()).expression(statusQuery)).extract(ruvia::db_date_part::epoch).expression(statusQuery), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(std::int64_t{ 1000 }).expression(statusQuery)).expression(statusQuery)).cast(ruvia::db_data_type::big_int).expression(statusQuery);
        auto statusQueryBuilder = context.db().template repository<service::command::entities::CommandOperationEntity>().query_builder();
        statusQueryBuilder.select({ { "device_id", ruvia::db_expr(ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"device_id">()).expression(statusQuery)).cast(ruvia::db_data_type::text).expression(statusQuery) }, { "device_code", ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"device_code">()).expression(statusQuery) }, { "protocol", ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"protocol">()).expression(statusQuery) }, { "status", ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"status">()).expression(statusQuery) }, { "reason", ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"reason">()).expression(statusQuery) }, { "value5", ruvia::db_expr(createdAtMs).cast(ruvia::db_data_type::text).expression(statusQuery) }, { "value6", ruvia::db_expr::coalesce({ ruvia::db_expr(completedAtMs).cast(ruvia::db_data_type::text).expression(statusQuery), ruvia::db_expr::value("0").expression(statusQuery) }).expression(statusQuery) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"id">()).expression(statusQuery), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(commandId).expression(statusQuery)).cast(ruvia::db_data_type::uuid).expression(statusQuery)).expression(statusQuery)).owned()));
        const auto rows = co_await statusQueryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18012, "下发记录不存在", 404);
        }
        const auto& row = rows.front();
        const auto cell = [&](std::size_t index) {
            return row[index].value().value_or(std::string_view{});
        };
        const auto deviceId = cell(0);
        if (deviceId.empty()) {
            service::common::fail(18012, "下发状态数据无效", 500);
        }
        (void)co_await service::device::DeviceAccessService::instance().require(
            context,
            deviceId,
            service::device::DeviceAccessLevel::operate,
            context.userId
        );

        service::device::DeviceCommandStatusDto result;
        result.template set<"commandId">(commandId)
            .template set<"deviceId">(deviceId)
            .template set<"deviceCode">(cell(1))
            .template set<"protocol">(cell(2))
            .template set<"status">(cell(3));
        if (const auto reason = cell(4); !reason.empty()) {
            result.template set<"reason">(reason);
        }
        if (const auto createdAt = service::utils::parseInt64(cell(5)).value_or(0); createdAt != 0) {
            result.template set<"createdAtMs">(createdAt);
        }
        if (const auto completedAt = service::utils::parseInt64(cell(6)).value_or(0); completedAt != 0) {
            result.template set<"completedAtMs">(completedAt);
        }

        ruvia::db_query actualQuery;
        const auto jsonKey = [&](std::string_view key) {
            return ruvia::db_expr(ruvia::db_expr::value(key).expression(actualQuery)).cast(ruvia::db_data_type::text).expression(actualQuery);
        };
        auto actualQueryBuilder = context.db().template repository<service::command::entities::CommandOperationEntity>().query_builder("operation");
        const std::array<ruvia::db_source_column, 2> sourceColumns1{ { { .name_ = "value" }, { .name_ = "idx" } } };
        actualQueryBuilder.select({ { "value", ruvia::db_expr::binary(ruvia::db_expr::column("value", "a").expression(actualQuery), ruvia::db_binary_operator::json_get_text, jsonKey("elementId")).expression(actualQuery) }, { "value1", ruvia::db_expr::binary(ruvia::db_expr::column("value", "a").expression(actualQuery), ruvia::db_binary_operator::json_get_text, jsonKey("name")).expression(actualQuery) }, { "value2", ruvia::db_expr::binary(ruvia::db_expr::column("value", "a").expression(actualQuery), ruvia::db_binary_operator::json_get_text, jsonKey("kind")).expression(actualQuery) }, { "value3", ruvia::db_expr::binary(ruvia::db_expr::column("value", "a").expression(actualQuery), ruvia::db_binary_operator::json_get_text, jsonKey("value")).expression(actualQuery) }, { "value4", ruvia::db_expr::binary(ruvia::db_expr::column("value", "a").expression(actualQuery), ruvia::db_binary_operator::json_get_text, jsonKey("unit")).expression(actualQuery) } }).join_function(ruvia::db_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"actual_values">(), "operation").expression(actualQuery) }).expression(actualQuery), "a", {}, { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns1 }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::command::entities::CommandOperationEntity::column_name<"id">(), "operation").expression(actualQuery), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(commandId).expression(actualQuery)).cast(ruvia::db_data_type::uuid).expression(actualQuery)).expression(actualQuery)).owned())).order_by(ruvia::db_expr::column("idx", "a").expression(actualQuery));
        const auto actual = co_await actualQueryBuilder.get_raw_many();
        const auto actualCount = std::min<std::size_t>(actual.size(), 8);
        if (actualCount != 0) {
            ruvia::boxed_array<service::device::DeviceCommandActualValueDto> actualValues;
            for (std::size_t index = 0; index < actualCount; ++index) {
                const auto actualCell = [&](std::size_t col) {
                    return actual[index][col].value().value_or(std::string_view{});
                };
                auto& item = actualValues.emplace_back();
                item.template set<"elementId">(actualCell(0))
                    .template set<"name">(actualCell(1))
                    .template set<"kind">(actualCell(2))
                    .template set<"value">(actualCell(3))
                    .template set<"unit">(actualCell(4));
            }
            result.template set<"actualValues">(std::move(actualValues));
        }
        co_return result;
    }

  public:
    // 设备详情的可写命令目录：按设备模型中的可写要素与 MQTT 控制消息生成命令操作。
    template <typename Context>
    static ruvia::task<void>
    fillOperations(Context& c, const service::device::DeviceItems& items, std::optional<std::string_view> onlyDevice) {
        if (items.empty()) {
            co_return;
        }
        const auto makeWritable = [](ruvia::db_query& query,
                                     const ruvia::db_expr& value) {
            const auto normalized = ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("").expression(query) }).expression(query) }).expression(query);
            return ruvia::db_expr::case_when(
                       { { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("true").expression(query)).expression(query),
                           db::boolean(query, true) },
                         { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("t").expression(query)).expression(query),
                           db::boolean(query, true) },
                         { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("1").expression(query)).expression(query),
                           db::boolean(query, true) },
                         { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("yes").expression(query)).expression(query),
                           db::boolean(query, true) },
                         { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("y").expression(query)).expression(query),
                           db::boolean(query, true) },
                         { ruvia::db_expr::binary(normalized, ruvia::db_binary_operator::equal, ruvia::db_expr::value("on").expression(query)).expression(query),
                           db::boolean(query, true) } },
                       db::boolean(query, false)
            )
                .expression(query);
        };
        const auto emptyJson = [](ruvia::db_query& query) {
            return ruvia::db_expr(ruvia::db_expr::value("{}").expression(query)).cast(ruvia::db_data_type::jsonb).expression(query);
        };
        const auto emptyArray = [](ruvia::db_query& query) {
            return ruvia::db_expr(ruvia::db_expr::value("[]").expression(query)).cast(ruvia::db_data_type::jsonb).expression(query);
        };
        const auto addDeviceFilters = [&](ruvia::db_query& query) {
            auto predicate = db::andAll(
                query,
                ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "d").expression(query)).expression(query),
                ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"deleted_at">(), "p").expression(query)).expression(query)
            );
            predicate = ruvia::db_expr::binary(
                            predicate,
                            ruvia::db_binary_operator::and_,
                            ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"enabled">(), "p").expression(query), ruvia::db_binary_operator::equal, db::boolean(query, true)).expression(query)
            )
                            .expression(query);
            if (onlyDevice) {
                predicate = ruvia::db_expr::binary(
                                predicate,
                                ruvia::db_binary_operator::and_,
                                ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d").expression(query), ruvia::db_binary_operator::equal, db::uuid(query, *onlyDevice)).expression(query)
                )
                                .expression(query);
            }
            query.where(ruvia::db_predicate(ruvia::db_expr(predicate).owned()));
        };

        ruvia::db_query modbus;
        const auto modbusElement = ruvia::db_expr::column("element", "elements").expression(modbus);
        const auto modbusRegisterType = db::jsonText(
            modbus,
            modbusElement,
            "registerType"
        );
        ruvia::db_query modbusLabelOne;
        const auto modbusLabelOneElement = ruvia::db_expr::column("element", "elements").expression(modbusLabelOne);
        const std::array<ruvia::db_source_column, 1> sourceColumns2{ { { .name_ = "value" } } };
        modbusLabelOne
            .select(ruvia::db_expr(db::jsonText(modbusLabelOne, ruvia::db_expr::column("value", "mapping").expression(modbusLabelOne), "label")))

            .from_function(
                ruvia::db_expr::call(
                    "jsonb_array_elements",
                    { ruvia::db_expr::coalesce(
                          { db::jsonValue(
                                modbusLabelOne,
                                db::jsonValue(modbusLabelOne, modbusLabelOneElement, "dictConfig"),
                                "items"
                            ),
                            emptyArray(modbusLabelOne) }
                    )
                          .expression(modbusLabelOne) }
                )
                    .expression(modbusLabelOne),
                "mapping",
                { .columns_ = sourceColumns2 }
            )
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(db::jsonText(modbusLabelOne, ruvia::db_expr::column("value", "mapping").expression(modbusLabelOne), "key"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("1").expression(modbusLabelOne)).expression(modbusLabelOne)).owned()))
            .limit(1);
        ruvia::db_query modbusLabelZero;
        const auto modbusLabelZeroElement = ruvia::db_expr::column("element", "elements").expression(modbusLabelZero);
        const std::array<ruvia::db_source_column, 1> sourceColumns3{ { { .name_ = "value" } } };
        modbusLabelZero
            .select(ruvia::db_expr(db::jsonText(modbusLabelZero, ruvia::db_expr::column("value", "mapping").expression(modbusLabelZero), "label")))

            .from_function(
                ruvia::db_expr::call(
                    "jsonb_array_elements",
                    { ruvia::db_expr::coalesce(
                          { db::jsonValue(
                                modbusLabelZero,
                                db::jsonValue(modbusLabelZero, modbusLabelZeroElement, "dictConfig"),
                                "items"
                            ),
                            emptyArray(modbusLabelZero) }
                    )
                          .expression(modbusLabelZero) }
                )
                    .expression(modbusLabelZero),
                "mapping",
                { .columns_ = sourceColumns3 }
            )
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(db::jsonText(modbusLabelZero, ruvia::db_expr::column("value", "mapping").expression(modbusLabelZero), "key"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("0").expression(modbusLabelZero)).expression(modbusLabelZero)).owned()))
            .limit(1);
        const auto modbusPreset = ruvia::db_expr::case_when(
                                      { { ruvia::db_expr::binary(modbusRegisterType, ruvia::db_binary_operator::equal, ruvia::db_expr::value("COIL").expression(modbus)).expression(modbus),
                                          ruvia::db_expr::call(
                                              "jsonb_build_array",
                                              { ruvia::db_expr::call("jsonb_build_object", { db::text(modbus, "label"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(modbusLabelOne).expression(modbus), db::text(modbus, "1") }).expression(modbus), db::text(modbus, "value"), db::text(modbus, "1") }).expression(modbus),
                                                ruvia::db_expr::call("jsonb_build_object", { db::text(modbus, "label"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(modbusLabelZero).expression(modbus), db::text(modbus, "0") }).expression(modbus), db::text(modbus, "value"), db::text(modbus, "0") }).expression(modbus) }
                                          )
                                              .expression(modbus) } },
                                      emptyArray(modbus)
        )
                                      .expression(modbus);
        const std::array<ruvia::db_source_column, 2> sourceColumns4{ { { .name_ = "element" }, { .name_ = "element_position" } } };
        const std::array<ruvia::db_source_column, 2> sourceColumns5{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
        modbus
            .select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d").expression(modbus)), ruvia::db_expr(db::text(modbus, "MODBUS_WRITE")), ruvia::db_expr(db::text(modbus, "写寄存器")), ruvia::db_expr(modbusElement), ruvia::db_expr(db::integer(modbus, 1)), ruvia::db_expr(ruvia::db_expr::column("element_position", "elements").expression(modbus)), ruvia::db_expr(ruvia::db_expr::column("preset", "presets").expression(modbus)), ruvia::db_expr(ruvia::db_expr::column("preset_position", "presets").expression(modbus)) })
            .from(service::device::entities::DeviceEntity::table_name(), "d")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), db::andAll(modbus, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"device_id">(), "p").expression(modbus), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d").expression(modbus)).expression(modbus), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p").expression(modbus), ruvia::db_binary_operator::equal, ruvia::db_expr::value("Modbus").expression(modbus)).expression(modbus)), "p")

            .join_function(
                ruvia::db_join_type::cross,
                ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ db::jsonValue(modbus, ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"config">(), "p").expression(modbus), "registers"), emptyArray(modbus) }).expression(modbus) }).expression(modbus),
                {},
                "elements",
                { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns4 }
            )

            .join_function(
                ruvia::db_join_type::left,
                ruvia::db_expr::call("jsonb_array_elements", { modbusPreset }).expression(modbus),
                db::boolean(modbus, true),
                "presets",
                { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns5 }
            );
        addDeviceFilters(modbus);
        modbus.and_where(ruvia::db_predicate(ruvia::db_expr(makeWritable(modbus, db::jsonText(modbus, modbusElement, "writable"))).owned()));

        ruvia::db_query s7;
        const auto s7Element = ruvia::db_expr::column("element", "elements").expression(s7);
        const auto s7Preset = ruvia::db_expr::case_when(
                                  { { ruvia::db_expr::binary(db::jsonText(s7, s7Element, "dataType"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("BOOL").expression(s7)).expression(s7),
                                      ruvia::db_expr(ruvia::db_expr::value("[{\"label\":\"1\",\"value\":\"1\"},"
                                                                           "{\"label\":\"0\",\"value\":\"0\"}]")
                                                         .expression(s7))
                                          .cast(ruvia::db_data_type::jsonb)
                                          .expression(s7) } },
                                  emptyArray(s7)
        )
                                  .expression(s7);
        const auto commandName = ruvia::db_expr::case_when(
                                     { { ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p").expression(s7), ruvia::db_binary_operator::equal, ruvia::db_expr::value("MQTT").expression(s7)).expression(s7),
                                         ruvia::db_expr::value("发送控制消息").expression(s7) } },
                                     ruvia::db_expr::value("写寄存器").expression(s7)
        )
                                     .expression(s7);
        const std::array<ruvia::db_source_column, 2> sourceColumns6{ { { .name_ = "element" }, { .name_ = "element_position" } } };
        const std::array<ruvia::db_source_column, 2> sourceColumns7{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
        s7.select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d").expression(s7)), ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p").expression(s7), ruvia::db_binary_operator::concat, ruvia::db_expr::value("_WRITE").expression(s7)).expression(s7)), ruvia::db_expr(commandName), ruvia::db_expr(s7Element), ruvia::db_expr(db::integer(s7, 2)), ruvia::db_expr(ruvia::db_expr::column("element_position", "elements").expression(s7)), ruvia::db_expr(ruvia::db_expr::column("preset", "presets").expression(s7)), ruvia::db_expr(ruvia::db_expr::column("preset_position", "presets").expression(s7)) })
            .from(service::device::entities::DeviceEntity::table_name(), "d")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), db::andAll(s7, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"device_id">(), "p").expression(s7), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d").expression(s7)).expression(s7), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p").expression(s7), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("S7").expression(s7), ruvia::db_expr::value("MC").expression(s7), ruvia::db_expr::value("FINS").expression(s7), ruvia::db_expr::value("DLT645").expression(s7), ruvia::db_expr::value("MQTT").expression(s7) }).expression(s7)).expression(s7)), "p")

            .join_function(
                ruvia::db_join_type::cross,
                ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ db::jsonValue(s7, ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"config">(), "p").expression(s7), "areas"), db::jsonValue(s7, ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"config">(), "p").expression(s7), "points"), emptyArray(s7) }).expression(s7) }).expression(s7),
                {},
                "elements",
                { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns6 }
            )

            .join_function(ruvia::db_join_type::left, ruvia::db_expr::call("jsonb_array_elements", { s7Preset }).expression(s7), db::boolean(s7, true), "presets", { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns7 });
        addDeviceFilters(s7);
        s7.and_where(ruvia::db_predicate(ruvia::db_expr(makeWritable(s7, db::jsonText(s7, s7Element, "writable"))).owned()));

        ruvia::db_query sl651;
        const auto function = ruvia::db_expr::column("function", "functions").expression(sl651);
        const auto sl651Element = ruvia::db_expr::column("element", "elements").expression(sl651);
        const std::array<ruvia::db_source_column, 2> sourceColumns8{ { { .name_ = "function" }, { .name_ = "function_position" } } };
        const std::array<ruvia::db_source_column, 2> sourceColumns9{ { { .name_ = "element" }, { .name_ = "element_position" } } };
        const std::array<ruvia::db_source_column, 2> sourceColumns10{ { { .name_ = "preset" }, { .name_ = "preset_position" } } };
        sl651.select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d").expression(sl651)), ruvia::db_expr(db::jsonText(sl651, function, "funcCode")), ruvia::db_expr(ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(db::jsonText(sl651, function, "name"), ruvia::db_expr::value("").expression(sl651)).expression(sl651), db::jsonText(sl651, function, "funcCode") }).expression(sl651)), ruvia::db_expr(sl651Element), ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column("function_position", "functions").expression(sl651), ruvia::db_binary_operator::add, db::integer(sl651, 2)).expression(sl651)), ruvia::db_expr(ruvia::db_expr::column("element_position", "elements").expression(sl651)), ruvia::db_expr(ruvia::db_expr::column("preset", "presets").expression(sl651)), ruvia::db_expr(ruvia::db_expr::column("preset_position", "presets").expression(sl651)) })
            .from(service::device::entities::DeviceEntity::table_name(), "d")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), db::andAll(sl651, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"device_id">(), "p").expression(sl651), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d").expression(sl651)).expression(sl651), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p").expression(sl651), ruvia::db_binary_operator::equal, ruvia::db_expr::value("SL651").expression(sl651)).expression(sl651)), "p")

            .join_function(
                ruvia::db_join_type::cross,
                ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ db::jsonValue(sl651, ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"config">(), "p").expression(sl651), "funcs"), emptyArray(sl651) }).expression(sl651) }).expression(sl651),
                {},
                "functions",
                { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns8 }
            )

            .join_function(
                ruvia::db_join_type::cross,
                ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ db::jsonValue(sl651, function, "elements"), emptyArray(sl651) }).expression(sl651) }).expression(sl651),
                {},
                "elements",
                { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns9 }
            )

            .join_function(
                ruvia::db_join_type::left,
                ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ db::jsonValue(sl651, sl651Element, "options"), emptyArray(sl651) }).expression(sl651) }).expression(sl651),
                db::boolean(sl651, true),
                "presets",
                { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns10 }
            );
        addDeviceFilters(sl651);
        sl651.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(db::jsonText(sl651, function, "dir"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("DOWN").expression(sl651)).expression(sl651)).owned()));
        sl651.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::coalesce({ db::jsonText(sl651, sl651Element, "encode"), ruvia::db_expr::value("").expression(sl651) }).expression(sl651), ruvia::db_binary_operator::not_equal, ruvia::db_expr::value("JPEG").expression(sl651)).expression(sl651)).owned()));

        modbus.combine(ruvia::db_set_operation::union_all, s7)
            .combine(ruvia::db_set_operation::union_all, sl651);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("command_element");

        const std::array<ruvia::borrowed_text, 8> sourceColumns11{ { "device_id", "operation_key", "operation_name", "element", "operation_position", "element_position", "preset", "preset_position" } };
        queryBuilder.with("command_element", modbus, { .columns_ = sourceColumns11 });
        const auto element = ruvia::db_expr::column("element", "command_element").expression(query);
        const auto preset = ruvia::db_expr::column("preset", "command_element").expression(query);
        queryBuilder.select({ { "device_id", db::text(query, ruvia::db_expr::column("device_id", "command_element").expression(query)) }, { "operation_key", ruvia::db_expr::column("operation_key", "command_element").expression(query) }, { "operation_name", ruvia::db_expr::column("operation_name", "command_element").expression(query) }, { "value3", db::jsonText(query, element, "id") }, { "value4", db::jsonText(query, element, "name") }, { "value5", ruvia::db_expr::coalesce({ db::jsonText(query, element, "unit"), ruvia::db_expr::value("").expression(query) }).expression(query) }, { "value6", ruvia::db_expr::coalesce({ db::jsonText(query, element, "registerType"), ruvia::db_expr::value("").expression(query) }).expression(query) }, { "value7", ruvia::db_expr::coalesce({ db::jsonText(query, element, "dataType"), ruvia::db_expr::value("").expression(query) }).expression(query) }, { "value8", db::jsonText(query, element, "size") }, { "value9", ruvia::db_expr::coalesce({ db::jsonText(query, element, "encode"), ruvia::db_expr::value("").expression(query) }).expression(query) }, { "value10", db::jsonText(query, element, "length") }, { "value11", db::jsonText(query, element, "digits") }, { "value12", db::jsonText(query, preset, "label") }, { "value13", db::jsonText(query, preset, "value") }, { "operation_position", ruvia::db_expr::column("operation_position", "command_element").expression(query) }, { "element_position", ruvia::db_expr::column("element_position", "command_element").expression(query) }, { "preset_position", ruvia::db_expr::column("preset_position", "command_element").expression(query) } }).from_cte("command_element").order_by(ruvia::db_expr::column("device_id", "command_element").expression(query)).add_order_by(ruvia::db_expr::column("operation_position", "command_element").expression(query)).add_order_by(ruvia::db_expr::column("operation_key", "command_element").expression(query)).add_order_by(ruvia::db_expr::column("element_position", "command_element").expression(query)).add_order_by(ruvia::db_expr::column("preset_position", "command_element").expression(query), ruvia::order_direction::asc, ruvia::db_nulls_order::last);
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
            const auto deviceId = std::string(row[0].value().value_or(std::string_view{}));
            if (!items.contains(deviceId)) {
                continue;
            }
            auto& operations = configured[deviceId];
            const auto operationKey = std::string(row[1].value().value_or(std::string_view{}));
            auto operation =
                std::find_if(operations.begin(), operations.end(), [&](const auto& value) {
                    return value.key == operationKey;
                });
            if (operation == operations.end()) {
                operations.push_back({ operationKey, std::string(row[2].value().value_or(std::string_view{})), {} });
                operation = std::prev(operations.end());
            }
            const auto elementId = std::string(row[3].value().value_or(std::string_view{}));
            auto element = std::find_if(operation->elements.begin(), operation->elements.end(), [&](const auto& value) {
                return value.id == elementId;
            });
            if (element == operation->elements.end()) {
                ElementData data;
                data.id = elementId;
                data.name = std::string(row[4].value().value_or(std::string_view{}));
                data.unit = std::string(row[5].value().value_or(std::string_view{}));
                data.registerType = std::string(row[6].value().value_or(std::string_view{}));
                data.dataType = std::string(row[7].value().value_or(std::string_view{}));
                if (row[8].value().has_value()) {
                    data.size = service::utils::parseInt64(row[8].value().value_or(std::string_view{})).value_or(0);
                }
                data.encode = std::string(row[9].value().value_or(std::string_view{}));
                if (row[10].value().has_value()) {
                    data.length = service::utils::parseInt64(row[10].value().value_or(std::string_view{})).value_or(0);
                }
                if (row[11].value().has_value()) {
                    data.digits = service::utils::parseInt64(row[11].value().value_or(std::string_view{})).value_or(0);
                }
                operation->elements.push_back(std::move(data));
                element = std::prev(operation->elements.end());
            }
            if (row[12].value().has_value() && row[13].value().has_value()) {
                element->options.push_back(
                    { std::string(row[12].value().value_or(std::string_view{})), std::string(row[13].value().value_or(std::string_view{})) }
                );
            }
        }

        if (onlyDevice) {
            using Source = service::device::entities::ExternalIoSourceEntity;
            using Binding = service::device::entities::ExternalIoBindingEntity;
            using Model = service::protocol::entities::ProtocolConfigEntity;
            ruvia::db_query ioQuery;
            auto ioBuilder = c.db().template repository<Source>().query_builder("s");
            ioBuilder.select({ { "point", db::text(ioQuery, Binding::column<"point_id">().with_alias("b").to_expr()) }, { "config", Model::column<"config">().with_alias("p").to_expr() } })
                .template join<Binding>(ruvia::db_join_type::inner, "b", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(Binding::column<"device_id">().with_alias("b").to_expr(), ruvia::db_binary_operator::equal, Source::column<"device_id">().with_alias("s").to_expr()).expression(ioQuery)).owned()))
                .template join<Model>(ruvia::db_join_type::inner, "p", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(Model::column<"id">().with_alias("p").to_expr(), ruvia::db_binary_operator::equal, Source::column<"protocol_config_id">().with_alias("s").to_expr()).expression(ioQuery)).owned()))
                .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ioQuery, ruvia::db_expr::binary(Source::column<"device_id">().with_alias("s").to_expr(), ruvia::db_binary_operator::equal, db::uuid(ioQuery, *onlyDevice)).expression(ioQuery), ruvia::db_expr::binary(Binding::column<"kind">().with_alias("b").to_expr(), ruvia::db_binary_operator::equal, ruvia::db_expr::value("DO").expression(ioQuery)).expression(ioQuery))).owned()));
            for (const auto& row : co_await ioBuilder.get_raw_many()) {
                const std::string pointId(row[0].value().value_or(""));
                const auto parsedConfig = ruvia::parse_json<service::protocol::ExternalIoConfig>(row[1].value().value_or("{}"));
                if (!parsedConfig.has_value()) {
                    throw std::invalid_argument("invalid external IO configuration");
                }
                const auto& config = parsedConfig.value();
                if (!config.template get<"points">()) {
                    continue;
                }
                for (const auto& point : *config.template get<"points">()) {
                    if (point.template get<"id">().view() != pointId) {
                        continue;
                    }
                    ElementData element;
                    element.id = pointId;
                    element.name = point.template get<"name">().view();
                    element.dataType = "BOOL";
                    element.options = { { "关闭", "0" }, { "开启", "1" } };
                    configured[std::string(*onlyDevice)].push_back({ "EXTERNAL_IO_" + pointId, "外部 IO：" + element.name, { std::move(element) } });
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
                for (const auto& element : operation.elements) {
                    auto& elementDto = elementDtos.emplace_back();
                    elementDto.template set<"elementId">(element.id).template set<"name">(element.name).template set<"value">("");
                    if (!element.unit.empty()) {
                        elementDto.template set<"unit">(element.unit);
                    }
                    if (!element.registerType.empty()) {
                        elementDto.template set<"registerType">(element.registerType);
                    }
                    if (!element.dataType.empty()) {
                        elementDto.template set<"dataType">(element.dataType);
                    }
                    if (element.size) {
                        elementDto.template set<"size">(*element.size);
                    }
                    if (!element.encode.empty()) {
                        elementDto.template set<"encode">(element.encode);
                    }
                    if (element.length) {
                        elementDto.template set<"length">(*element.length);
                    }
                    if (element.digits) {
                        elementDto.template set<"digits">(*element.digits);
                    }
                    if (!element.options.empty()) {
                        ruvia::boxed_array<service::device::DeviceCommandOptionDto> optionDtos;
                        for (const auto& option : element.options) {
                            optionDtos.emplace_back().template set<"label">(option.label).template set<"value">(option.value);
                        }
                        elementDto.template set<"options">(std::move(optionDtos));
                    }
                }
                operationDto.template set<"elements">(std::move(elementDtos));
            }
            item->second->template set<"commandOperations">(std::move(operationDtos));
        }
        ruvia::db_query mqttQuery;
        auto mqttQueryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("d");
        mqttQueryBuilder.select({ { "id", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d").expression(mqttQuery) }, { "config", ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"config">(), "p").expression(mqttQuery) } }).template join<service::device::entities::DeviceModelEntity>(ruvia::db_join_type::inner, "p", ruvia::db_predicate(ruvia::db_expr(db::andAll(mqttQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"device_id">(), "p").expression(mqttQuery), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d").expression(mqttQuery)).expression(mqttQuery), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p").expression(mqttQuery), ruvia::db_binary_operator::equal, ruvia::db_expr::value("MQTT").expression(mqttQuery)).expression(mqttQuery))).owned()));
        addDeviceFilters(mqttQuery);
        const auto mqttRows = co_await mqttQueryBuilder.get_raw_many();
        for (const auto& row : mqttRows) {
            const auto item = items.find(std::string(row[0].value().value_or(std::string_view{})));
            if (item == items.end()) {
                continue;
            }
            const auto parsedConfig = ruvia::parse_json<service::protocol::MqttConfig>(row[1].value().value_or(std::string_view{}));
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
                    auto& element = elements.emplace_back();
                    element.template set<"elementId">(point.template get<"id">().view()).template set<"name">(point.template get<"name">().view()).template set<"value">("").template set<"dataType">(point.template get<"dataType">().view()).template set<"required">(requiredIds.contains(point.template get<"id">().view()));
                    if (point.template get<"unit">()) {
                        element.template set<"unit">(point.template get<"unit">()->view());
                    }
                    if (point.template get<"dataType">().view() == "BOOL") {
                        ruvia::boxed_array<service::device::DeviceCommandOptionDto> options;
                        for (const auto value : { "1", "0" }) {
                            options.emplace_back().template set<"label">(value).template set<"value">(value);
                        }
                        element.template set<"options">(std::move(options));
                    }
                }
                operation.template set<"elements">(std::move(elements));
            }
            item->second->template set<"commandOperations">(std::move(operations));
        }
    }

  private:
    template <typename Database>
    static auto deviceRemoteControlQuery(Database&& database, std::string_view deviceId) {
        ruvia::db_query query;
        const auto protocolParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">()).expression(query);
        auto queryBuilder = database.template repository<service::device::entities::DeviceEntity>().query_builder();
        queryBuilder.select({ { "value0", service::device::DeviceAccessService::remoteControlEnabled(query, protocolParams) } })
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()).expression(query), ruvia::db_binary_operator::equal, ruvia::db_expr(ruvia::db_expr::value(deviceId).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()))
            .limit(1);
        return queryBuilder;
    }

    // HTTP 层只校验与归一化请求；幂等、持久化与编译由 command.submit 唯一实现完成。
    template <typename Context, typename Body>
    ruvia::task<service::device::DeviceCommandCreateDto>
    enqueueDevice(Context& context, std::string_view deviceId, const Body& body, std::string submittedBy) {
        const auto& keyField = body.template get<"idempotencyKey">();
        if (!keyField || !service::common::isUuid(keyField->view())) {
            service::common::fail(18010, "idempotency_key 必须是 UUID", 400);
        }
        const auto& mqttMessage = body.template get<"mqttMessageId">();
        if (mqttMessage && !service::common::isUuid(mqttMessage->view())) {
            service::common::fail(18010, "控制消息 ID 必须是 UUID", 400);
        }
        const auto elements = normalize(body);
        service::message::command::SubmitRequest request;
        request.template set<"actor">(submittedBy).template set<"idempotencyKey">(keyField->view()).template set<"deviceId">(deviceId);
        if (mqttMessage) {
            request.template set<"mqttMessageId">(mqttMessage->view());
        }
        ruvia::array<ruvia::array<ruvia::string>> pairs;
        for (const auto& [elementId, value] : elements) {
            auto& pair = pairs.emplace_back();
            pair.emplace_back(std::string_view(elementId));
            pair.emplace_back(std::string_view(value));
        }
        request.template set<"elements">(std::move(pairs));
        const auto reply = co_await service::utils::callRpc(context, "command", "submit", service::message::rpc::encode(request));
        const auto parsedSubmission = ruvia::parse_json<service::message::command::SubmitResult>(reply);
        if (!parsedSubmission.has_value()) {
            common::fail(10004, "Invalid command submission result", 502);
        }
        const auto& submitted = parsedSubmission.value();
        if (submitted.template get<"commandIds">().empty()) {
            common::fail(10004, "Invalid command submission result", 502);
        }
        ruvia::boxed_array<ruvia::string> ids;
        for (const auto& id : submitted.template get<"commandIds">()) {
            ids.emplace_back(id.view());
        }
        service::device::DeviceCommandCreateDto result;
        result.template set<"commandIds">(std::move(ids)).template set<"status">("ACCEPTED");
        co_return result;
    }

    template <typename Body>
    static std::vector<std::pair<std::string, std::string>> normalize(const Body& body) {
        const auto* elements = [&]() -> const ruvia::array<service::device::DeviceCommandElementBody>* {
            if constexpr (std::is_same_v<Body, SubmitCommandBody>) {
                return &body.template get<"elements">();
            } else {
                const auto& values = body.template get<"elements">();
                return values ? &*values : nullptr;
            }
        }();
        if (!elements || elements->empty() || elements->size() > 256) {
            service::common::fail(18010, "下发要素数量必须在 1 - 256 之间", 400);
        }
        std::vector<std::pair<std::string, std::string>> result;
        std::set<std::string, std::less<>> seenElementIds;
        result.reserve(elements->size());
        for (const auto& element : *elements) {
            if (!element.template get<"elementId">() || !element.template get<"value">()) {
                service::common::fail(18010, "下发要素参数不完整", 400);
            }
            const auto id = element.template get<"elementId">()->view();
            const auto value = element.template get<"value">()->view();
            if (!service::common::isUuid(id)) {
                service::common::fail(18010, "下发要素 ID 必须是 UUID", 400);
            }
            if (!seenElementIds.emplace(id).second) {
                service::common::fail(18010, "下发要素不能重复", 400);
            }
            if (value.empty() || value.size() > 4096) {
                service::common::fail(18010, "下发要素值长度必须在 1 - 4096 之间", 400);
            }
            result.push_back({ std::string(id), std::string(value) });
        }
        return result;
    }

    service::device::DeviceAccessService& accessService_;
};

} // namespace service::command
