#pragma once
#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/worker_timer.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/message_rpc.h"
#include "service/modules/command/command.entity.h"
#include "service/modules/command/command.error.h"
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

namespace sql = service::common::database;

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
        const auto deviceRows = co_await deviceRemoteControlQuery(db(context), deviceId).get_raw_many();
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
        const auto deviceRows = co_await deviceRemoteControlQuery(db(context), deviceId).get_raw_many();
        if (deviceRows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        if (deviceRows.front()[0].value().value_or(std::string_view{}) != "t") {
            service::common::fail(18005, "设备未开启远程控制", 403);
        }
        co_return co_await enqueueDevice(context, deviceId, body, "access-key:" + std::string(accessKeyId));
    }

    // 设备事件流 commands 频道：按 ID 批量读取命令状态，统一校验设备操作权限。
    template <typename Context>
    static ruvia::task<service::device::DeviceCommandStatusesDto>
    statuses(Context& context, std::string_view ids) {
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
        std::vector<ruvia::db_expr> idValues;
        idValues.reserve(parsedIds.size());
        for (const auto id : parsedIds) {
            idValues.push_back(ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        }

        const auto createdAtMs = ruvia::db_expr::binary(ruvia::db_expr::column(Operation::column_name<"created_at">()).extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(1000)).cast(ruvia::db_data_type::big_int);
        const auto completedAtMs = ruvia::db_expr::binary(ruvia::db_expr::column(Operation::column_name<"completed_at">()).extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(1000)).cast(ruvia::db_data_type::big_int);
        auto statusQueryBuilder = db(context).template repository<Operation>().query_builder();
        statusQueryBuilder
            .select({
                { "id", ruvia::db_expr::column(Operation::column_name<"id">()).cast(ruvia::db_data_type::text) },
                { "device_id", ruvia::db_expr::column(Operation::column_name<"device_id">()).cast(ruvia::db_data_type::text) },
                { "device_code", ruvia::db_expr::column(Operation::column_name<"device_code">()) },
                { "protocol", ruvia::db_expr::column(Operation::column_name<"protocol">()) },
                { "status", ruvia::db_expr::column(Operation::column_name<"status">()) },
                { "reason", ruvia::db_expr::column(Operation::column_name<"reason">()) },
                { "value5", ruvia::db_expr(createdAtMs).cast(ruvia::db_data_type::text) },
                { "value6", ruvia::db_expr::coalesce({ ruvia::db_expr(completedAtMs).cast(ruvia::db_data_type::text), ruvia::db_expr::value("0") }) },
                { "actual_values", ruvia::db_expr::column(Operation::column_name<"actual_values">()).cast(ruvia::db_data_type::text) },
            })
            .where(ruvia::db_expr::binary(ruvia::db_expr::column(Operation::column_name<"id">()), ruvia::db_binary_operator::in, ruvia::db_expr::list(idValues)).is_true());
        const auto rows = co_await statusQueryBuilder.get_raw_many();

        std::map<std::string, service::device::DeviceCommandStatusDto, std::less<>> byId;
        std::vector<std::string> deviceIds;
        for (const auto& row : rows) {
            const auto cell = [&](std::size_t index) {
                return row[index].value().value_or(std::string_view{});
            };
            const auto commandId = cell(0);
            const auto deviceId = cell(1);
            if (deviceId.empty()) {
                service::common::fail(24006, "下发状态数据无效", 500);
            }
            if (std::find(deviceIds.begin(), deviceIds.end(), deviceId) == deviceIds.end()) {
                deviceIds.emplace_back(deviceId);
            }

            service::device::DeviceCommandStatusDto item;
            item.template set<"commandId">(commandId)
                .template set<"deviceId">(deviceId)
                .template set<"deviceCode">(cell(2))
                .template set<"protocol">(cell(3))
                .template set<"status">(cell(4));
            if (const auto reason = cell(5); !reason.empty()) {
                item.template set<"reason">(reason);
            }
            if (const auto createdAt = service::utils::parseInt64(cell(6)).value_or(0); createdAt != 0) {
                item.template set<"createdAtMs">(createdAt);
            }
            if (const auto completedAt = service::utils::parseInt64(cell(7)).value_or(0); completedAt != 0) {
                item.template set<"completedAtMs">(completedAt);
            }
            if (const auto actualJson = cell(8); !actualJson.empty() && actualJson != "[]") {
                if (auto parsed = ruvia::json_value::parse(actualJson); parsed.has_value() && parsed.value().is_array()) {
                    ruvia::boxed_array<service::device::DeviceCommandActualValueDto> actualValues;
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
                            if (const auto v = entry.get<ruvia::string>(key).take_value()) {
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
                        actual.template set<"elementId">(fieldText("elementId"))
                            .template set<"name">(fieldText("name"))
                            .template set<"kind">(fieldText("kind"))
                            .template set<"value">(fieldText("value"))
                            .template set<"unit">(fieldText("unit"));
                        return true;
                    });
                    if (!actualValues.empty()) {
                        item.template set<"actualValues">(std::move(actualValues));
                    }
                }
            }
            byId.emplace(std::string(commandId), std::move(item));
        }
        for (const auto id : parsedIds) {
            if (!byId.contains(id)) {
                service::common::fail(24002, "下发记录不存在", 404);
            }
        }
        (void)co_await service::device::DeviceAccessService::instance().requireAll(
            context,
            deviceIds,
            service::device::DeviceAccessLevel::operate,
            context.userId
        );

        ruvia::boxed_array<service::device::DeviceCommandStatusDto> statuses;
        bool complete = true;
        for (const auto id : parsedIds) {
            const auto found = byId.find(id);
            complete = complete && service::message::command::terminalState(found->second.template get<"status">()->view());
            statuses.emplace_back(found->second);
        }
        service::device::DeviceCommandStatusesDto result;
        result.template set<"complete">(complete).template set<"statuses">(std::move(statuses));
        co_return result;
    }

  public:
    // 设备详情的可写命令目录：按设备模型中的可写要素与 MQTT 控制消息生成命令操作。
    template <typename Context>
    static ruvia::task<void>
    fillOperations(Context& c, const service::device::DeviceItems& items, std::optional<std::string_view> onlyDevice) {
        co_await fillOperationsForDb(db(c), items, onlyDevice);
    }

  private:
    static ruvia::task<void> fillOperationsForDb(
        ruvia::db_executor database,
        const service::device::DeviceItems& items,
        std::optional<std::string_view> onlyDevice
    );

    template <typename Database>
    static auto deviceRemoteControlQuery(Database&& database, std::string_view deviceId) {
        const auto protocolParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
        auto queryBuilder = database.template repository<service::device::entities::DeviceEntity>().query_builder();
        queryBuilder.select({ { "value0", service::device::DeviceAccessService::remoteControlEnabled(protocolParams) } })
            .where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId))
            .and_where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null())
            .limit(1);
        return queryBuilder;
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
        const auto reply = co_await service::utils::callRpc(context, service::message::command::kRpcComponent, service::message::command::kSubmitOperation, service::message::rpc::encode(request));
        const auto parsedSubmission = ruvia::parse_json<service::message::command::SubmitResult>(reply);
        if (!parsedSubmission.has_value()) {
            common::fail(service::common::kBadGatewayErrorCode, "Invalid command submission result", 502);
        }
        const auto& submitted = parsedSubmission.value();
        if (submitted.template get<"commandIds">().empty()) {
            common::fail(service::common::kBadGatewayErrorCode, "Invalid command submission result", 502);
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

    service::device::DeviceAccessService& accessService_;
};

} // namespace service::command
