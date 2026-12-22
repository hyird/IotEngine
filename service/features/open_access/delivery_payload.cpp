#include "service/features/open_access/delivery_payload.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/features/open_access/access.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/utils/json.h"
#include "service/utils/number.h"

namespace service::access::delivery {

std::string webhookEnvelope(std::string_view eventType, std::string_view occurredAt, std::string_view deliveryId, std::string_view dataJson) {
    return "{\"event\":" + service::utils::jsonQuoted(eventType) +
        ",\"time\":" + service::utils::jsonQuoted(occurredAt) +
        ",\"deliveryId\":" + service::utils::jsonQuoted(deliveryId) +
        ",\"data\":" + std::string(dataJson) + "}";
}

static std::string deviceReference(std::string_view id, std::string_view code, std::string_view name) {
    return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"code\":" + service::utils::jsonQuoted(code) +
        ",\"name\":" + service::utils::jsonQuoted(name) + "}";
}

static std::string jsonFieldOr(const ruvia::json_value& object, std::string_view field, std::string_view fallback) {
    const auto value = object.get<ruvia::json_value>(field).take_value();
    return value ? std::string(value->view()) : std::string(fallback);
}

std::string mergeEventData(std::string_view deviceJson, std::string_view rawData) {
    std::string result = "{\"device\":" + std::string(deviceJson);
    // 历史事件正文损坏时仍保留可信设备身份。
    const auto parsed = ruvia::json_value::parse(rawData);
    if (parsed.has_value() && parsed.value().is_object()) {
        (void)parsed.value().for_each_field(
            [&](std::string_view name, const ruvia::json_value& value) {
                if (name != "device") {
                    result += "," + service::utils::jsonQuoted(name) + ":" + std::string(value.view());
                }
                return true;
            }
        );
    }
    result.push_back('}');
    return result;
}

std::string imageEventData(std::string_view deviceJson, std::string_view rawData, std::string_view occurredAt) {
    const auto parsed = ruvia::json_value::parse(rawData);
    if (!parsed.has_value()) {
        return mergeEventData(deviceJson, "{}");
    }
    if (!parsed.value().is_object()) {
        return mergeEventData(deviceJson, "{}");
    }
    const auto values = parsed.value().get<ruvia::json_value>("values").take_value();
    if (!values || !values->is_object()) {
        return mergeEventData(deviceJson, rawData);
    }

    std::string image;
    (void)values->for_each_field(
        [&](std::string_view id, const ruvia::json_value& item) {
            if (!image.empty()) {
                return true;
            }
            if (!item.is_object()) {
                return true;
            }
            const auto type = item.get<ruvia::model_string>("type").take_value();
            const auto value = item.get<ruvia::json_value>("value").take_value();
            const auto text = item.get<ruvia::model_string>("value").take_value();
            const bool jpeg = type && type->view() == "JPEG";
            const bool dataUrl = text && text->view().starts_with("data:image/");
            if (!value || (!jpeg && !dataUrl)) {
                return true;
            }
            const auto name = item.get<ruvia::model_string>("name").take_value();
            image = "{\"id\":" + service::utils::jsonQuoted(id) + ",\"name\":" +
                service::utils::jsonQuoted(name ? name->view() : std::string_view("image")) +
                ",\"data\":" + std::string(value->view()) +
                ",\"time\":" + service::utils::jsonQuoted(occurredAt) + "}";
            return true;
        }
    );
    if (image.empty()) {
        return mergeEventData(deviceJson, rawData);
    }
    return "{\"device\":" + std::string(deviceJson) + ",\"image\":" + image + "}";
}

static std::string commandEventData(std::string_view deviceJson, const ruvia::json_value& payload) {
    return "{\"device\":" + std::string(deviceJson) + ",\"command\":{\"id\":" +
        jsonFieldOr(payload, "commandId", "null") + ",\"status\":" +
        jsonFieldOr(payload, "status", "null") + ",\"reason\":" +
        jsonFieldOr(payload, "reason", "null") + ",\"elements\":" +
        jsonFieldOr(payload, "elements", "[]") + ",\"actual_values\":" +
        jsonFieldOr(payload, "actualValues", "[]") + "}}";
}

static std::string formatRealtimeData(std::string_view deviceId, const DeviceCatalog& device, std::span<const ruvia::redis_key_value> reply) {
    auto record = LatestValuesRecord::decode(reply);
    std::vector<LatestValuesRecord::Point> points;
    points.reserve(record.latest.size());
    for (auto& [id, point] : record.latest) {
        if ((!record.hasConfigured || record.configured.contains(id)) && point.encode != "JPEG") {
            points.push_back(std::move(point));
        }
    }
    std::ranges::sort(points, [](const LatestValuesRecord::Point& left, const LatestValuesRecord::Point& right) {
        return left.sort == right.sort ? left.id < right.id : left.sort < right.sort;
    });
    std::string body = "{\"device\":" + deviceReference(deviceId, device.code, device.name) +
        ",\"points\":[";
    for (std::size_t index = 0; index < points.size(); ++index) {
        if (index != 0) {
            body.push_back(',');
        }
        const auto time = points[index].observedAt > 0
            ? service::utils::jsonQuoted(service::common::utcTimestampFromMilliseconds(points[index].observedAt))
            : std::string("null");
        body += "{\"id\":" + service::utils::jsonQuoted(points[index].id) +
            ",\"name\":" + service::utils::jsonQuoted(points[index].name) +
            ",\"access\":" + service::utils::jsonQuoted(points[index].access) +
            ",\"value\":" + points[index].value +
            ",\"unit\":" + service::utils::jsonQuoted(points[index].unit) +
            ",\"time\":" + time + "}";
    }
    body += "]}";
    return body;
}

ruvia::task<std::unordered_map<std::string, std::string>> loadRealtimeDataBatch(
    ruvia::web_worker_context& context,
    std::span<const std::string_view> deviceIds,
    const Catalog& catalog
) {
    std::unordered_map<std::string, std::string> result;
    if (deviceIds.empty()) {
        co_return result;
    }
    auto pipeline = ruvia::redis(context).pipeline();
    std::vector<std::pair<std::string_view, const DeviceCatalog*>> ordered;
    ordered.reserve(deviceIds.size());
    for (const auto& deviceId : deviceIds) {
        const auto found = catalog.find(deviceId);
        if (found == catalog.end() || !found->second.targets.contains("device.data.reported")) {
            continue;
        }
        ordered.emplace_back(deviceId, &found->second);
        pipeline.hget_all(service::message::telemetry::latestKey(deviceId));
    }
    if (ordered.empty()) {
        co_return result;
    }
    const auto replies = co_await std::move(pipeline).exec_each<std::vector<ruvia::redis_key_value>>();
    for (std::size_t index = 0; index < ordered.size(); ++index) {
        const auto [deviceId, deviceCatalog] = ordered[index];
        result.emplace(deviceId, formatRealtimeData(deviceId, *deviceCatalog, replies[index]));
    }
    co_return result;
}

Delivery buildDelivery(
    ruvia::web_worker_context& context,
    const message::StreamMessage& message,
    const DeviceCatalog& catalog,
    const std::unordered_map<std::string, std::string>& realtime
) {
    Delivery delivery;
    delivery.id = message.get("event_id").empty() ? service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>())
                                                  : std::string(message.get("event_id"));
    delivery.eventType = std::string(message.get("event_type"));
    delivery.deviceId = std::string(message.get("device_id"));
    delivery.deviceCode = std::string(message.get("device_code"));
    const auto occurredAt = service::utils::parseInt64(
        std::optional<std::string_view>(message.get("occurred_at_ms"))
    );
    delivery.occurredAt = occurredAt ? service::common::utcTimestampFromMilliseconds(*occurredAt) : service::common::utcTimestampNow();

    if (delivery.eventType == "device.data.reported") {
        delivery.body = webhookEnvelope(delivery.eventType, delivery.occurredAt, delivery.id, realtime.at(delivery.deviceId));
        return delivery;
    }
    const auto device = deviceReference(delivery.deviceId, delivery.deviceCode, catalog.name);
    const auto rawData = message.get("data_json");
    std::string data;
    if (delivery.eventType == "device.image.reported") {
        data = imageEventData(device, rawData, delivery.occurredAt);
    } else if (delivery.eventType == "device.command.accepted" || delivery.eventType == "device.command.updated") {
        const auto parsedPayload = ruvia::json_value::parse(rawData);
        if (!parsedPayload.has_value()) {
            throw std::invalid_argument("invalid command event payload");
        }
        const auto& payload = parsedPayload.value();
        data = payload.is_object()
            ? commandEventData(device, payload)
            : mergeEventData(device, rawData);
    } else {
        data = mergeEventData(device, rawData);
    }
    delivery.body =
        webhookEnvelope(delivery.eventType, delivery.occurredAt, delivery.id, data);
    return delivery;
}

} // namespace service::access::delivery
