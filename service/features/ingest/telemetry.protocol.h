#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/parsed.message.h"

namespace service::telemetry::contract {

// One immutable decoding per claim. The owner keeps the envelope and its JSON
// alive until every local consumer has joined.
struct Observation {
    const message::ParsedDeviceMessage& input;
    message::telemetry::ReportedValues report;
    bool rawReplay;

    explicit Observation(const message::ParsedDeviceMessage& sample, bool replay = false)
        : input(sample), report(ruvia::parse_json<message::telemetry::ReportedValues>(sample.valuesJson).value()), rawReplay(replay) {}

    // 无要素的 SL651 报文只表示设备活动，不能作为指标样本。
    [[nodiscard]] bool activityOnly() const {
        return input.protocol == "SL651" && report.get<"values">().empty();
    }
};

// 把流条目 ID（<毫秒>-<序号>）转为两段各 20 位补零的文本，字典序与条目顺序一致。
inline std::string streamSequence(std::string_view entryId) {
    const auto dash = entryId.find('-');
    if (dash == std::string_view::npos) {
        throw std::runtime_error("Invalid stream entry ID");
    }
    std::string result(41, '0');
    result[20] = '-';
    const auto place = [&result, entryId](std::string_view part, std::size_t end) {
        const auto value = ruvia::parse_integer<std::uint64_t>(part);
        if (!value) {
            throw std::runtime_error("Invalid stream entry ID: " + std::string(entryId));
        }
        for (auto remaining = *value; remaining != 0; remaining /= 10) {
            result[--end] = static_cast<char>('0' + remaining % 10);
        }
    };
    place(entryId.substr(0, dash), 20);
    place(entryId.substr(dash + 1), 41);
    return result;
}

inline std::string_view pointValueType(const ruvia::json_value& value) noexcept {
    if (value.is_number()) {
        return "number";
    }
    if (value.is_boolean()) {
        return "boolean";
    }
    if (value.is_string()) {
        return "string";
    }
    return value.is_null() ? "null" : "json";
}

namespace detail {
using Fields = ruvia::model_map<ruvia::json_value>;
RUVIA_MODEL(ModelIdentity, RUVIA_REQUIRED_FIELD(id, ruvia::model_string));
RUVIA_MODEL(HistoryReport, RUVIA_REQUIRED_FIELD(raw_packet_ids, ruvia::model_array<ruvia::model_string>), RUVIA_REQUIRED_FIELD(schema_version, std::int32_t), RUVIA_REQUIRED_FIELD(event_kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(values, ruvia::model_map<Fields>), RUVIA_OPTIONAL_FIELD(model, ModelIdentity, RUVIA_NULLABLE, RUVIA_EMIT_NULL));

RUVIA_MODEL(SampleMetadata, RUVIA_REQUIRED_FIELD(value_type, ruvia::model_string), RUVIA_REQUIRED_FIELD(quality, ruvia::model_string), RUVIA_REQUIRED_FIELD(sample_time_ms, std::int64_t), RUVIA_REQUIRED_FIELD(received_time_ms, std::int64_t));

// 协议自定义字段与历史字段同级。直接借用 Ruvia 建立的索引，不再解析生成的 JSON。
inline void mergeMetadata(Fields& fields, const ruvia::json_value& metadata) {
    (void)metadata.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        fields.insert_or_assign(key, value);
        return true;
    });
}

inline bool normalizePoint(Fields& point, const message::ParsedDeviceMessage& input) {
    const auto* value = point.find("value");
    if (!value) {
        throw std::runtime_error("Telemetry point has no value");
    }
    // Edge 保留原始 dataType 供回放校验；发布时与直连 SL651 使用相同的媒体标记。
    const auto* type = point.find("type");
    const auto* encodingField = !type && input.protocol == "SL651" ? point.find("dataType") : type;
    const auto encoding = encodingField ? encodingField->get<ruvia::model_string>() : std::nullopt;
    const bool image = encoding && encoding->view() == "JPEG";
    const bool addImageType = image && !type;
    const auto text = image ? value->get<ruvia::model_string>() : std::nullopt;
    const bool invalid = text && text->view() == "INVALID_JPEG";
    const auto kind = image ? std::string_view("media") : pointValueType(*value);
    const auto* flag = point.find("derived");
    const bool derived = flag && flag->get<bool>().value_or(false);
    const auto* quality = derived ? point.find("quality") : nullptr;
    const auto* time = derived ? point.find("sample_time_ms") : nullptr;
    auto reported = quality ? quality->get<ruvia::model_string>() : std::nullopt;
    SampleMetadata metadata;
    metadata.set<"value_type">(kind)
        .set<"quality">(reported ? std::move(*reported) : ruvia::model_string(invalid ? "invalid" : value->is_null() ? "missing"
                                                                                                                     : "good"))
        .set<"sample_time_ms">(time ? time->get<std::int64_t>().value_or(input.observedAtMs) : input.observedAtMs)
        .set<"received_time_ms">(input.occurredAtMs);
    if (addImageType) {
        point.insert_or_assign("type", encodingField->clone());
    }
    mergeMetadata(point, ruvia::json_value(metadata));
    return image;
}
} // namespace detail

// 直连轮询和 MQTT 由固定点位模型产生。时间、质量、类型可从信封和值推导，
// 只有命中告警或对外投递时才需要展开。媒体、边缘回放和派生值保留完整语义。
[[nodiscard]] inline bool plainReadings(const message::ParsedDeviceMessage& input) noexcept {
    return input.eventKind == "sample" && input.derivedJson.empty() &&
        (input.source == "query" || (input.source == "push" && input.protocol == "MQTT"));
}

// 采集结果中的动态值始终作为原始 JSON 保留，避免数值经 double 往返。
inline void normalize(message::ParsedDeviceMessage& input) {
    const auto root = ruvia::json_value::parse(input.valuesJson);
    if (!root || !root->is_object()) {
        throw std::runtime_error("Telemetry must be a JSON object");
    }
    detail::Fields extras;
    ruvia::model_map<detail::Fields> points;
    bool valuesFound = false;
    (void)root->for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        if (key == "values") {
            // 重复键以最后一次出现为准；覆盖旧点后再判定是否含图片。
            points.clear();
            valuesFound = value.for_each_field([&](std::string_view id, const ruvia::json_value& point) {
                detail::Fields fields;
                if (!point.for_each_field([&](std::string_view name, const ruvia::json_value& field) {
                        fields.insert_or_assign(name, field.clone());
                        return true;
                    })) {
                    throw std::runtime_error("Telemetry point must be an object");
                }
                points.insert_or_assign(id, std::move(fields));
                return true;
            });
        } else if (key != "model" && key != "event_kind" && key != "schema_version" && key != "raw_packet_ids") {
            extras.insert_or_assign(key, value.clone());
        }
        return true;
    });
    if (!valuesFound) {
        throw std::runtime_error("Telemetry values must be an object");
    }
    bool media = false;
    for (auto& point : points) {
        media |= detail::normalizePoint(point.value_, input);
    }
    if (input.eventKind != "derived_expiry") {
        input.eventKind = media ? "image" : "sample";
    }
    detail::HistoryReport report;
    report.set<"raw_packet_ids">(message::rawPacketIds(input))
        .set<"schema_version">(1)
        .set<"event_kind">(input.eventKind)
        .set<"values">(std::move(points));
    if (!input.modelId.empty()) {
        report.ensure<"model">().set<"id">(input.modelId);
    }
    if (extras.empty()) {
        input.valuesJson = ruvia::to_json(report);
    } else {
        detail::mergeMetadata(extras, ruvia::json_value(report));
        input.valuesJson = ruvia::to_json(extras);
    }
    // 历史身份由采集端创建；接收时间和内容不能重写轮次身份。
    if (input.acquisitionId.empty()) {
        throw std::invalid_argument("telemetry acquisition ID is required");
    }
    input.messageId = input.acquisitionId;
}

} // namespace service::telemetry::contract
