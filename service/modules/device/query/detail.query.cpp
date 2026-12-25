#include "service/modules/device/query/detail.query.h"

#include <algorithm>
#include <map>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/http/http.h"
#include "service/modules/command/command.service.h"
#include "service/modules/device/query/query.service.h"

namespace service::device {

namespace {

ruvia::task<service::common::Result<DeviceItemDto>> loadDetail(service::middleware::RequestContext& c, std::string_view id, MqttPointBindings* bindings) {
    auto item = co_await DeviceQueryService::load(c, id, bindings);
    if (!item) {
        co_return service::common::err(std::move(item.error()));
    }
    if (auto operations = co_await service::command::CommandService::operations(c, id)) {
        item->set<"commandOperations">(std::move(*operations));
    }
    co_return std::move(*item);
}

} // namespace

ruvia::task<service::common::Result<DeviceItemDto>> DeviceDetailQuery::detail(service::middleware::RequestContext& c, std::string_view id) {
    return loadDetail(c, id, nullptr);
}

ruvia::task<service::common::Result<ruvia::model_boxed_array<ModbusPoint>>> DeviceDetailQuery::modbusPoints(service::middleware::RequestContext& c, std::string_view id) {
    MqttPointBindings bindings;
    const auto loaded = co_await loadDetail(c, id, &bindings);
    if (!loaded) {
        co_return service::common::err(loaded.error());
    }
    const auto& device = *loaded;
    // 两个索引仅在组装结果时借用 device 内的字段。
    const auto text = [](const std::optional<ruvia::model_string>& field) {
        return field ? field->view() : std::string_view{};
    };
    if (text(device.get<"status">()) != "enabled") {
        co_return service::common::err(18001, "设备不存在或未启用", 404);
    }
    using Operation = std::pair<std::string_view, std::string_view>;
    std::map<std::string_view, std::vector<Operation>> operationsByPoint;
    std::map<std::string_view, std::string_view> operationTypeByPoint;
    if (const auto& operations = device.get<"commandOperations">(); device.get<"canCommand">().value_or(false) && operations) {
        for (const auto& operation : *operations) {
            if (const auto& elements = operation.get<"elements">()) {
                for (const auto& element : *elements) {
                    if (const auto& elementId = element.get<"elementId">(); elementId && !elementId->view().empty()) {
                        const Operation item{ text(operation.get<"mqttMessageId">()), text(operation.get<"name">()) };
                        auto& entries = operationsByPoint[elementId->view()];
                        if (std::ranges::find(entries, item) == entries.end()) {
                            entries.push_back(item);
                        }
                        if (const auto dataType = text(element.get<"dataType">()); !dataType.empty()) {
                            operationTypeByPoint.try_emplace(elementId->view(), dataType);
                        }
                    }
                }
            }
        }
    }
    ruvia::model_boxed_array<ModbusPoint> result;
    if (const auto& elements = device.get<"elements">()) {
        for (const auto& element : *elements) {
            const auto pointId = text(element.get<"id">());
            if (pointId.empty() || !element.get<"visible">().value_or(false)) {
                continue;
            }
            const auto mqttPoint = bindings.find(pointId);
            const bool readable = mqttPoint == bindings.end() || mqttPoint->second.readable;
            ruvia::model_boxed_array<ModbusPointOperation> operations;
            if (const auto found = operationsByPoint.find(pointId); found != operationsByPoint.end()) {
                for (const auto& [operationId, name] : found->second) {
                    const bool legacyAllowed = mqttPoint == bindings.end() || mqttPoint->second.acceptsLegacyCommand;
                    if (!operationId.empty() || legacyAllowed) {
                        operations.emplace_back().set<"id">(operationId).set<"name">(name);
                    }
                }
            }
            if (!readable && operations.empty()) {
                continue;
            }
            auto dataType = text(element.get<"dataType">());
            if (dataType.empty()) {
                if (const auto found = operationTypeByPoint.find(pointId); found != operationTypeByPoint.end()) {
                    dataType = found->second;
                }
            }
            result.emplace_back()
                .set<"id">(pointId)
                .set<"name">(text(element.get<"name">()))
                .set<"unit">(text(element.get<"unit">()))
                .set<"dataType">(dataType)
                .set<"readable">(readable)
                .set<"operations">(std::move(operations));
        }
    }
    co_return result;
}

} // namespace service::device
