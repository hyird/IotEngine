#include "service/features/open_access/delivery_payload.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/access/realtime.types.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/features/open_access/access.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/utils/number.h"

namespace service::access::delivery {

namespace {

namespace wire = service::message::access;

template <ruvia::model_field_type Data>
struct Envelope final : ruvia::model_base<Envelope<Data>, RUVIA_REQUIRED_FIELD(event, ruvia::model_string), RUVIA_REQUIRED_FIELD(time, ruvia::model_string), RUVIA_REQUIRED_FIELD(deliveryId, ruvia::model_string), RUVIA_REQUIRED_FIELD(data, Data)> {};

RUVIA_MODEL(Image, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(data, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(time, ruvia::model_string));

RUVIA_MODEL(Command, RUVIA_REQUIRED_FIELD(id, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(status, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(reason, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(elements, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(actual_values, ruvia::json_value, RUVIA_NULLABLE));

RUVIA_MODEL(EventData, RUVIA_REQUIRED_FIELD(device, wire::DeviceReference), RUVIA_OPTIONAL_FIELD(image, Image), RUVIA_OPTIONAL_FIELD(command, Command));

template <typename Data>
std::string serializeEvent(const Delivery& delivery, Data data) {
    Envelope<Data> envelope;
    envelope.template set<"event">(delivery.eventType);
    envelope.template set<"time">(delivery.occurredAt);
    envelope.template set<"deliveryId">(delivery.id);
    envelope.template set<"data">(std::move(data));
    return ruvia::to_json(envelope);
}

std::optional<Image> eventImage(const ruvia::json_value& payload, std::string_view occurredAt) {
    const auto values = payload.get<ruvia::json_object>("values").take_value();
    if (!values) {
        return std::nullopt;
    }
    std::optional<Image> image;
    (void)values->for_each_field([&](std::string_view id, const ruvia::json_value& item) {
        auto value = item.get<ruvia::json_value>("value").take_value();
        if (!value) {
            return true;
        }
        const auto type = item.get<ruvia::model_string>("type").take_value();
        if (!type || type->view() != "JPEG") {
            const auto text = value->get<ruvia::model_string>();
            if (!text || !text->view().starts_with("data:image/")) {
                return true;
            }
        }
        const auto name = item.get<ruvia::model_string>("name").take_value();
        image.emplace().set<"id">(id).set<"name">(name ? name->view() : std::string_view("image")).set<"data">(std::move(*value)).set<"time">(occurredAt);
        return false;
    });
    return image;
}

Command eventCommand(const ruvia::json_value& payload) {
    const auto field = [&payload](std::string_view name, bool array = false) {
        if (auto value = payload.get<ruvia::json_value>(name).take_value()) {
            return std::move(*value);
        }
        return array ? ruvia::json_value::parse("[]").value() : ruvia::json_value{};
    };
    Command command;
    command.set<"id">(field("commandId")).set<"status">(field("status")).set<"reason">(field("reason")).set<"elements">(field("elements", true)).set<"actual_values">(field("actualValues", true));
    return command;
}

ruvia::json_value formatRealtimeData(std::string_view deviceId, const DeviceCatalog& device, std::span<const ruvia::redis_key_value> reply) {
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
    wire::RealtimeData data;
    data.set<"device">(wire::deviceReference(deviceId, device.code, device.name));
    auto& values = data.ensure<"points">();
    values.reserve(points.size());
    for (auto& point : points) {
        auto& value = values.emplace_back();
        value.set<"id">(std::move(point.id)).set<"name">(std::move(point.name)).set<"access">(std::move(point.access)).set<"value">(std::move(point.value)).set<"unit">(std::move(point.unit));
        if (point.observedAt > 0) {
            value.set<"time">(service::common::utcTimestampFromMilliseconds(point.observedAt));
        } else {
            value.set_null<"time">();
        }
    }
    return ruvia::json_value(data);
}

} // namespace

std::string webhookEnvelope(const Delivery& delivery, const DeviceCatalog& device, std::string_view rawData, const RealtimeBatch& realtime) {
    if (delivery.eventType == "device.data.reported") {
        return serializeEvent(delivery, realtime.at(delivery.deviceId).clone());
    }
    const bool command = delivery.eventType == "device.command.accepted" || delivery.eventType == "device.command.updated";
    const auto payload = ruvia::json_value::parse(rawData);
    if (command && !payload) {
        throw std::invalid_argument("invalid command event payload");
    }
    EventData data;
    data.set<"device">(wire::deviceReference(delivery.deviceId, delivery.deviceCode, device.name));
    // 历史事件正文损坏时仍保留可信设备身份。
    if (!payload || !payload->is_object()) {
        return serializeEvent(delivery, std::move(data));
    }
    if (command) {
        data.set<"command">(eventCommand(*payload));
        return serializeEvent(delivery, std::move(data));
    }
    if (delivery.eventType == "device.image.reported") {
        if (auto image = eventImage(*payload, delivery.occurredAt)) {
            data.set<"image">(std::move(*image));
            return serializeEvent(delivery, std::move(data));
        }
    }

    ruvia::model_map<ruvia::json_value> fields;
    fields.insert_or_assign("device", ruvia::json_value(data.get<"device">()));
    const bool unique = payload->for_each_field([&](std::string_view name, const ruvia::json_value& value) {
        if (name == "device") {
            return true;
        }
        if (fields.contains(name)) {
            return false;
        }
        fields.insert_or_assign(name, value.clone());
        return true;
    });
    return unique ? serializeEvent(delivery, std::move(fields)) : serializeEvent(delivery, std::move(data));
}

ruvia::task<RealtimeBatch> loadRealtimeDataBatch(
    ruvia::web_worker_context& context,
    std::span<const std::string_view> deviceIds,
    const Catalog& catalog
) {
    RealtimeBatch result;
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
    result.reserve(ordered.size());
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
    const RealtimeBatch& realtime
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

    delivery.body = webhookEnvelope(delivery, catalog, message.get("data_json"), realtime);
    return delivery;
}

} // namespace service::access::delivery
