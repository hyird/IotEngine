#include "service/features/open_access/delivery_payload.h"

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/access/realtime.types.h"
#include "service/common/command/command.message.h"
#include "service/common/telemetry/latest.message.h"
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

// 历史回读值可能是异构 JSON 数组，不能经 double 或当前设备协议重编码。
using CommandElements = ruvia::model_array<message::command::StoredCommandElement>;
RUVIA_MODEL(CommandEvent, RUVIA_OPTIONAL_FIELD(commandId, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(elements, CommandElements, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(actualValues, ruvia::json_value, RUVIA_NULLABLE));
RUVIA_MODEL(Command, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string, RUVIA_NULLABLE, RUVIA_EMIT_NULL), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_NULLABLE, RUVIA_EMIT_NULL), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string, RUVIA_NULLABLE, RUVIA_EMIT_NULL), RUVIA_OPTIONAL_FIELD(elements, CommandElements, RUVIA_NULLABLE, RUVIA_EMIT_NULL), RUVIA_OPTIONAL_FIELD(actual_values, ruvia::json_value, RUVIA_NULLABLE, RUVIA_EMIT_NULL));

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

std::optional<Image> eventImage(std::string_view payload, std::string_view occurredAt) {
    auto report = ruvia::parse_json<message::telemetry::ReportedValues>(payload);
    if (!report) {
        return std::nullopt;
    }
    for (auto& entry : report->ensure<"values">()) {
        auto& point = entry.value_;
        if (!point.is_present<"value">()) {
            continue;
        }
        const auto& type = point.get<"type">();
        if (!type || type->view() != "JPEG") {
            const auto& value = point.get<"value">();
            const auto text = value ? value->get<ruvia::model_string>() : std::nullopt;
            if (!text || !text->view().starts_with("data:image/")) {
                continue;
            }
        }
        Image image;
        image.set<"id">(entry.key_.view())
            .set<"name">(std::move(point).take<"name">().value_or(ruvia::model_string("image")))
            .set<"data">(std::move(point).take<"value">().value_or(ruvia::json_value{}))
            .set<"time">(occurredAt);
        return image;
    }
    return std::nullopt;
}

Command eventCommand(std::string_view payload) {
    auto parsed = ruvia::parse_json<CommandEvent>(payload);
    if (!parsed) {
        throw std::invalid_argument("invalid command event payload");
    }
    auto& event = *parsed;
    Command command;
    if (auto id = std::move(event).take<"commandId">()) {
        command.set<"id">(std::move(*id));
    }
    if (auto status = std::move(event).take<"status">()) {
        command.set<"status">(std::move(*status));
    }
    if (auto reason = std::move(event).take<"reason">()) {
        command.set<"reason">(std::move(*reason));
    }
    if (!event.is_null<"elements">()) {
        command.set<"elements">(std::move(event).take<"elements">().value_or(CommandElements{}));
    }
    if (!event.is_present<"actualValues">()) {
        command.set<"actual_values">(ruvia::json_value::parse("[]").value());
    } else if (auto values = std::move(event).take<"actualValues">()) {
        command.set<"actual_values">(std::move(*values));
    }
    return command;
}

ruvia::json_value formatRealtimeData(std::string_view deviceId, const DeviceCatalog& device, std::span<const ruvia::redis_key_value> reply) {
    auto latest = persistence::deliverySnapshot(reply);
    const auto points = latest.ordered();
    wire::RealtimeData data;
    data.set<"device">(wire::deviceReference(deviceId, device.code, device.name));
    auto& values = data.ensure<"points">();
    values.reserve(points.size());
    for (auto* entry : points) {
        auto& [id, point] = *entry;
        if (const auto& encode = point.get<"encode">(); encode && encode->view() == "JPEG") {
            continue;
        }
        auto& value = values.emplace_back();
        auto name = std::move(point).take<"name">();
        const auto& access = point.get<"access">();
        value.set<"id">(id)
            .set<"name">(name ? std::move(*name) : ruvia::model_string(id))
            .set<"access">(access && access->view() == "rw" ? "rw" : "ro")
            .set<"unit">(std::move(point).take<"unit">().value_or(ruvia::model_string{}))
            .set<"value">(message::telemetry::takeLatestPointValue(std::move(point)));
        if (const auto observed = point.get<"observedAt">(); observed && *observed > 0) {
            value.set<"time">(service::common::utcTimestampFromMilliseconds(*observed));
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
    EventData data;
    data.set<"device">(wire::deviceReference(delivery.deviceId, delivery.deviceCode, device.name));
    if (delivery.eventType == "device.command.accepted" || delivery.eventType == "device.command.updated") {
        data.set<"command">(eventCommand(rawData));
        return serializeEvent(delivery, std::move(data));
    }
    if (delivery.eventType == "device.image.reported") {
        if (auto image = eventImage(rawData, delivery.occurredAt)) {
            data.set<"image">(std::move(*image));
        }
        return serializeEvent(delivery, std::move(data));
    }

    // 历史告警的扩展字段按原始 JSON 透传；正文损坏时仍保留可信设备身份。
    const auto payload = ruvia::json_object::parse(rawData);
    if (!payload) {
        return serializeEvent(delivery, std::move(data));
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
