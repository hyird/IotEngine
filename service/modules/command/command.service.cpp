#include "service/modules/command/command.service.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/json_value.h>

#include "service/common/command/command.message.h"
#include "service/common/command/command.port.h"
#include "service/common/http/http.h"
#include "service/modules/command/command.entity.h"
#include "service/modules/command/command.error.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::command {

namespace {

template <typename Body>
ruvia::model_array<ruvia::model_array<ruvia::model_string>> normalize(const Body& body) {
    const auto* elements = [&]() -> const ruvia::model_array<DeviceCommandElementBody>* {
        if constexpr (std::is_same_v<Body, SubmitCommandBody>) {
            return &body.template get<"elements">();
        } else {
            const auto& values = body.template get<"elements">();
            return values ? &*values : nullptr;
        }
    }();
    if (!elements || elements->empty() || elements->size() > 256) {
        service::common::fail(kInvalidRequestErrorCode, "下发要素数量必须在 1 - 256 之间", 400);
    }
    ruvia::model_array<ruvia::model_array<ruvia::model_string>> result;
    std::set<std::string_view> seenElementIds;
    result.reserve(elements->size());
    for (const auto& element : *elements) {
        if (!element.template get<"elementId">() || !element.template get<"value">()) {
            service::common::fail(kInvalidRequestErrorCode, "下发要素参数不完整", 400);
        }
        const auto id = element.template get<"elementId">()->view();
        const auto value = element.template get<"value">()->view();
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(kInvalidRequestErrorCode, "下发要素 ID 必须是 UUID", 400);
        }
        if (!seenElementIds.emplace(id).second) {
            service::common::fail(kInvalidRequestErrorCode, "下发要素不能重复", 400);
        }
        if (value.empty() || value.size() > 4096) {
            service::common::fail(kInvalidRequestErrorCode, "下发要素值长度必须在 1 - 4096 之间", 400);
        }
        auto& pair = result.emplace_back();
        pair.reserve(2);
        pair.emplace_back(id);
        pair.emplace_back(value);
    }
    return result;
}

// HTTP 层只校验与归一化请求；幂等、持久化与编译由 command.submit 唯一实现完成。
template <typename Context, typename Body>
ruvia::task<DeviceCommandCreateDto>
enqueueDevice(Context& context, std::string_view deviceId, const Body& body, std::string submittedBy) {
    const auto& keyField = body.template get<"idempotencyKey">();
    if (!keyField || !ruvia::uuid::try_parse(keyField->view())) {
        service::common::fail(kInvalidRequestErrorCode, "idempotency_key 必须是 UUID", 400);
    }
    const auto& mqttMessage = body.template get<"mqttMessageId">();
    if (mqttMessage && !ruvia::uuid::try_parse(mqttMessage->view())) {
        service::common::fail(kInvalidRequestErrorCode, "控制消息 ID 必须是 UUID", 400);
    }
    service::message::command::SubmitRequest request;
    request.set<"actor">(submittedBy);
    request.set<"idempotencyKey">(keyField->view());
    request.set<"deviceId">(deviceId);
    if (mqttMessage) {
        request.set<"mqttMessageId">(mqttMessage->view());
    }
    request.set<"elements">(normalize(body));
    const service::message::command::SubmitResult submitted = co_await service::common::requirePort<service::common::CommandDispatchPort>(context, "Command dispatch port is not registered")
                                                                  .submit(service::common::connectionContext(context), request);
    if (submitted.get<"commandIds">().empty()) {
        service::common::fail(service::common::kBadGatewayErrorCode, "Invalid command submission result", 502);
    }
    ruvia::model_boxed_array<ruvia::model_string> ids;
    for (const auto& id : submitted.get<"commandIds">()) {
        ids.emplace_back(id.view());
    }
    DeviceCommandCreateDto result;
    result.set<"commandIds">(std::move(ids)).set<"status">("ACCEPTED");
    co_return result;
}

} // namespace

ruvia::task<DeviceCommandCreateDto> CommandService::create(
    service::middleware::RequestContext& context,
    std::string_view deviceId,
    const SubmitCommandBody& body
) {
    co_await service::device::DeviceAccessService::requireCommand(context, deviceId);
    co_return co_await enqueueDevice(context, deviceId, body, context.userId);
}

ruvia::task<DeviceCommandCreateDto> CommandService::createExternal(
    ruvia::context& context,
    std::string_view deviceId,
    const DeviceCommandBody& body,
    std::string_view accessKeyId
) {
    co_await service::device::DeviceAccessService::requireRemoteControl(ruvia::db(context), deviceId);
    co_return co_await enqueueDevice(context, deviceId, body, "access-key:" + std::string(accessKeyId));
}

ruvia::task<DeviceCommandStatusesDto> CommandService::statuses(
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
            service::common::fail(kInvalidRequestErrorCode, "Invalid command ID list", 400);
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

    std::map<std::string, DeviceCommandStatusDto, std::less<>> byId;
    std::vector<std::string> deviceIds;
    for (const auto& row : rows) {
        const auto& commandId = row.get<"id">();
        const auto& deviceId = row.get<"device_id">();
        if (deviceId.empty()) {
            service::common::fail(kInternalErrorCode, "下发状态数据无效", 500);
        }
        if (std::find(deviceIds.begin(), deviceIds.end(), deviceId) == deviceIds.end()) {
            deviceIds.emplace_back(deviceId);
        }

        DeviceCommandStatusDto item;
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
                ruvia::model_boxed_array<DeviceCommandActualValueDto> actualValues;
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
            service::common::fail(kNotFoundErrorCode, "下发记录不存在", 404);
        }
    }
    (void)co_await service::device::DeviceAccessService::requireAll(
        context,
        deviceIds,
        service::device::DeviceAccessLevel::operate,
        context.userId
    );

    ruvia::model_boxed_array<DeviceCommandStatusDto> statuses;
    bool complete = true;
    for (const auto id : parsedIds) {
        const auto found = byId.find(id);
        complete = complete && service::message::command::terminalState(found->second.get<"status">()->view());
        statuses.emplace_back(found->second);
    }
    DeviceCommandStatusesDto result;
    result.set<"complete">(complete).set<"statuses">(std::move(statuses));
    co_return result;
}

} // namespace service::command
