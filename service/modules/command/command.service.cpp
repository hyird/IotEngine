#include "service/modules/command/command.service.h"

#include <algorithm>
#include <cstddef>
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
#include <ruvia/model_json.h>

#include "service/common/command/command.message.h"
#include "service/common/command/command.port.h"
#include "service/common/http/http.h"
#include "service/entities/command.entity.h"
#include "service/modules/command/command.entity.h"
#include "service/modules/command/command.error.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::command {

namespace {

template <typename Body>
service::common::Result<ruvia::model_array<ruvia::model_array<ruvia::model_string>>> normalize(const Body& body) {
    const auto* elements = [&]() -> const ruvia::model_array<DeviceCommandElementBody>* {
        if constexpr (std::is_same_v<Body, SubmitCommandBody>) {
            return &body.template get<"elements">();
        } else {
            const auto& values = body.template get<"elements">();
            return values ? &*values : nullptr;
        }
    }();
    if (!elements || elements->empty() || elements->size() > 256) {
        return service::common::err(kInvalidRequestErrorCode, "下发要素数量必须在 1 - 256 之间", 400);
    }
    ruvia::model_array<ruvia::model_array<ruvia::model_string>> result;
    std::set<std::string_view> seenElementIds;
    result.reserve(elements->size());
    for (const auto& element : *elements) {
        if (!element.template get<"elementId">() || !element.template get<"value">()) {
            return service::common::err(kInvalidRequestErrorCode, "下发要素参数不完整", 400);
        }
        const auto id = element.template get<"elementId">()->view();
        const auto value = element.template get<"value">()->view();
        if (!ruvia::uuid::try_parse(id)) {
            return service::common::err(kInvalidRequestErrorCode, "下发要素 ID 必须是 UUID", 400);
        }
        if (!seenElementIds.emplace(id).second) {
            return service::common::err(kInvalidRequestErrorCode, "下发要素不能重复", 400);
        }
        if (value.empty() || value.size() > 4096) {
            return service::common::err(kInvalidRequestErrorCode, "下发要素值长度必须在 1 - 4096 之间", 400);
        }
        auto& pair = result.emplace_back();
        pair.reserve(2);
        pair.emplace_back(id);
        pair.emplace_back(value);
    }
    return result;
}

// HTTP 层只校验与归一化请求；幂等、持久化与编译由 command.submit 唯一实现完成。
template <typename Body>
ruvia::task<service::common::Result<DeviceCommandCreateDto>>
enqueueDevice(service::middleware::RequestContext& context, std::string_view deviceId, const Body& body, std::string submittedBy) {
    const auto& keyField = body.template get<"idempotencyKey">();
    if (!keyField || !ruvia::uuid::try_parse(keyField->view())) {
        co_return service::common::err(kInvalidRequestErrorCode, "idempotency_key 必须是 UUID", 400);
    }
    const auto& mqttMessage = body.template get<"mqttMessageId">();
    if (mqttMessage && !ruvia::uuid::try_parse(mqttMessage->view())) {
        co_return service::common::err(kInvalidRequestErrorCode, "控制消息 ID 必须是 UUID", 400);
    }
    auto normalized = normalize(body);
    if (!normalized) {
        co_return service::common::err(std::move(normalized.error()));
    }
    service::message::command::SubmitRequest request;
    request.set<"actor">(submittedBy);
    request.set<"idempotencyKey">(keyField->view());
    // 路由表与配置快照使用与数据库相同的规范设备 UUID。
    request.set<"deviceId">(ruvia::uuid(deviceId).to_string());
    if (mqttMessage) {
        request.set<"mqttMessageId">(mqttMessage->view());
    }
    request.set<"elements">(std::move(*normalized));
    const auto& dispatchPort = context.worker_state<service::common::CommandDispatchPort>();
    if (!dispatchPort) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "Command dispatch port is not registered", 503);
    }
    auto submitted = co_await dispatchPort.submit(service::common::connectionContext(context), request);
    if (!submitted) {
        co_return service::common::err(std::move(submitted.error()));
    }
    if (submitted->template get<"commandIds">().empty()) {
        co_return service::common::err(service::common::kBadGatewayErrorCode, "Invalid command submission result", 502);
    }
    ruvia::model_boxed_array<ruvia::model_string> ids;
    for (const auto& id : submitted->template get<"commandIds">()) {
        ids.emplace_back(id.view());
    }
    DeviceCommandCreateDto result;
    result.set<"commandIds">(std::move(ids)).set<"status">("ACCEPTED");
    co_return result;
}

} // namespace

ruvia::task<service::common::Result<DeviceCommandCreateDto>> CommandService::create(
    service::middleware::RequestContext& context,
    std::string_view deviceId,
    const SubmitCommandBody& body
) {
    if (auto allowed = co_await service::device::DeviceAccessService::requireCommand(context, deviceId); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    co_return co_await enqueueDevice(context, deviceId, body, context.userId);
}

ruvia::task<service::common::Result<DeviceCommandCreateDto>> CommandService::createExternal(
    service::middleware::RequestContext& context,
    std::string_view deviceId,
    const DeviceCommandBody& body,
    std::string_view accessKeyId
) {
    if (auto allowed = co_await service::device::DeviceAccessService::requireRemoteControl(db(context), deviceId); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    co_return co_await enqueueDevice(context, deviceId, body, "access-key:" + std::string(accessKeyId));
}

ruvia::task<service::common::Result<DeviceCommandStatusesDto>> CommandService::statuses(
    service::middleware::RequestContext& context,
    std::string_view ids
) {
    using Operation = service::entities::CommandOperationEntity;
    if (auto allowed = co_await service::auth::AuthService::requirePermission(context, context.userId, "iot:device:command"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    std::vector<std::string_view> parsedIds;
    std::size_t offset = 0;
    for (;;) {
        const auto end = ids.find(',', offset);
        const auto id = ids.substr(offset, end == std::string_view::npos ? end : end - offset);
        if (!ruvia::uuid::try_parse(id) || parsedIds.size() >= 256) {
            co_return service::common::err(kInvalidRequestErrorCode, "Invalid command ID list", 400);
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

    struct StatusEntry {
        const entities::CommandStatus& row;
        const DeviceCommandStatusDto* projected{};
    };

    std::map<std::string_view, StatusEntry> byId;
    std::vector<std::string> deviceIds;
    for (const auto& row : rows) {
        const auto& commandId = row.get<"id">();
        const auto& deviceId = row.get<"device_id">();
        if (deviceId.empty()) {
            co_return service::common::err(kInternalErrorCode, "下发状态数据无效", 500);
        }
        if (std::find(deviceIds.begin(), deviceIds.end(), deviceId) == deviceIds.end()) {
            deviceIds.emplace_back(deviceId);
        }

        byId.emplace(commandId, StatusEntry{ row });
    }
    for (const auto id : parsedIds) {
        if (!byId.contains(id)) {
            co_return service::common::err(kNotFoundErrorCode, "下发记录不存在", 404);
        }
    }
    if (auto allowed = co_await service::device::DeviceAccessService::requireAll(context, deviceIds, service::device::DeviceAccessLevel::operate); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }

    ruvia::model_boxed_array<DeviceCommandStatusDto> statuses;
    statuses.reserve(parsedIds.size());
    bool complete = true;
    for (const auto id : parsedIds) {
        auto& entry = byId.at(id);
        if (entry.projected) {
            statuses.emplace_back(*entry.projected);
            continue;
        }
        const auto& row = entry.row;
        auto& item = statuses.emplace_back();
        entry.projected = &item;
        complete = complete && message::command::terminalState(row.get<"status">());
        item.set<"commandId">(id)
            .set<"deviceId">(row.get<"device_id">())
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
        auto stored = ruvia::parse_json<ruvia::model_array<message::command::StoredActualValue>>(row.get<"actual_values">());
        if (!stored) {
            co_return service::common::err(kInternalErrorCode, "下发状态数据无效", 500);
        }
        if (!stored->empty()) {
            const auto count = std::min(stored->size(), message::command::kMaxActualValues);
            ruvia::model_boxed_array<DeviceCommandActualValueDto> actualValues;
            actualValues.reserve(count);
            for (std::size_t index = 0; index < count; ++index) {
                auto& actual = (*stored)[index];
                actualValues.emplace_back()
                    .set<"elementId">(std::move(actual).take<"elementId">())
                    .set<"name">(std::move(actual).take<"name">())
                    .set<"kind">(std::move(actual).take<"kind">())
                    .set<"value">(std::move(actual).take<"value">())
                    .set<"unit">(std::move(actual).take<"unit">());
            }
            item.set<"actualValues">(std::move(actualValues));
        }
    }
    DeviceCommandStatusesDto result;
    result.set<"complete">(complete).set<"statuses">(std::move(statuses));
    co_return result;
}

} // namespace service::command
