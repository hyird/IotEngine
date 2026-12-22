#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

#include "service/utils/payload.h"

namespace service::common {

RUVIA_MODEL(MqttReportField, RUVIA_REQUIRED_FIELD(pointId, ruvia::model_string), RUVIA_REQUIRED_FIELD(field, ruvia::model_string));
RUVIA_MODEL(MqttReport, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(topic, ruvia::model_string), RUVIA_REQUIRED_FIELD(reportTemplate, ruvia::model_string), RUVIA_REQUIRED_FIELD(pointFields, ruvia::model_array<MqttReportField>), RUVIA_OPTIONAL_FIELD(qos, std::int64_t), RUVIA_OPTIONAL_FIELD(recordsPath, ruvia::model_string), RUVIA_OPTIONAL_FIELD(deviceCodeField, ruvia::model_string), RUVIA_OPTIONAL_FIELD(identitySource, ruvia::model_string), RUVIA_OPTIONAL_FIELD(topicDeviceSegment, std::int64_t), RUVIA_OPTIONAL_FIELD(timeField, ruvia::model_string), RUVIA_OPTIONAL_FIELD(timeSource, ruvia::model_string), RUVIA_OPTIONAL_FIELD(timeFormat, ruvia::model_string));

// 管理端写入与试算的已校验点位。采集侧另读历史协议的宽松结构。
inline constexpr ruvia::fixed_string kMqttPointInvalid{ "MQTT 点位名称、标识、JSON 字段或类型无效" };
inline constexpr ruvia::fixed_string kMqttEnumInvalid{ "枚举原值、转换值须唯一且符合点位类型" };
RUVIA_MODEL(MqttValueMapping, RUVIA_REQUIRED_FIELD(input, ruvia::model_string, RUVIA_MAX_BYTES(256, kMqttEnumInvalid)), RUVIA_REQUIRED_FIELD(output, ruvia::model_string, RUVIA_MAX_BYTES(256, kMqttEnumInvalid)));
RUVIA_MODEL(MqttPoint, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID(kMqttPointInvalid)), RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(1, kMqttPointInvalid), RUVIA_MAX_BYTES(100, kMqttPointInvalid)), RUVIA_REQUIRED_FIELD(field, ruvia::model_string, RUVIA_MAX_BYTES(256, kMqttPointInvalid)), RUVIA_REQUIRED_FIELD(dataType, ruvia::model_string, RUVIA_ONE_OF(kMqttPointInvalid, "BOOL", "STRING", "DOUBLE")), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_MAX_BYTES(32, "MQTT 点位单位过长")), RUVIA_OPTIONAL_FIELD(writable, bool), RUVIA_OPTIONAL_FIELD(enumValues, ruvia::model_array<MqttValueMapping>, RUVIA_MAX(64, "最多 64 条枚举映射")));

// 只借用调用方已解析的字段；校验和缺省值由采集协议统一处理。
struct MqttReportOptions {
    const std::optional<ruvia::model_string>& recordsPath;
    const std::optional<ruvia::model_string>& deviceCodeField;
    const std::optional<ruvia::model_string>& identitySource;
    const std::optional<ruvia::model_string>& timeFormat;
    const std::optional<std::int64_t>& topicDeviceSegment;
    const std::optional<ruvia::model_string>& payloadFormat;
    const std::optional<ruvia::model_string>& delimiter;
    const std::optional<ruvia::model_string>& recordDelimiter;
    const std::optional<std::int64_t>& recordLength;
};

// 上报消息中一个已绑定载荷字段的设备属性。
struct MqttReportPoint {
    std::string id, name, field, dataType, unit;
    std::vector<std::pair<std::string, std::string>> enums;
};

// 单条上报消息的载荷解码参数，缺省值与实际接入一致。
struct MqttReportLayout {
    std::string format, delimiter, recordsPath, recordDelimiter, identitySource, deviceCodeField, timeField, timeFormat;
    std::size_t topicDeviceSegment = 1, recordLength = 0;
    std::vector<MqttReportPoint> points;
};

// 一条设备记录的解码结果；values 与 MqttReportLayout::points 同序，缺失或转换失败为空。
struct MqttReportRecord {
    std::string deviceCode;
    std::int64_t occurredAtMs = 0;
    bool timeValid = true;
    std::vector<std::optional<utils::PayloadScalar>> values;
};

struct MqttReportPort final {
    std::string (*deviceIdentifier)(std::string_view, const ruvia::json_value&){};
    std::string (*propertyTopic)(std::string_view, const ruvia::json_value&, bool){};
    ruvia::model_array<MqttReport> (*reports)(const ruvia::json_value&){};
    // 返回的字段视图只在对应的 report 存活期间有效。
    std::map<std::string_view, std::string_view> (*fields)(const MqttReport&, const std::set<std::string, std::less<>>&){};
    std::string (*timeField)(const std::optional<ruvia::model_string>& source, const std::optional<ruvia::model_string>& field, const ruvia::model_string* reportTemplate){};
    MqttReportLayout (*layout)(const MqttReportOptions&, const ruvia::model_array<MqttPoint>&, std::string){};
    std::vector<MqttReportRecord> (*decode)(const MqttReportLayout&, std::string_view, std::string_view, std::string_view, std::string_view, std::int64_t){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return deviceIdentifier && propertyTopic && reports && fields && timeField && layout && decode;
    }
};

} // namespace service::common
