#include "service/modules/protocol/mqtt/preview.service.h"

#include <cctype>
#include <chrono>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/binary_text_encoding.h>

#include "service/common/http/http.h"
#include "service/common/telemetry/defaults.h"
#include "service/common/types/timestamp.h"
#include "service/modules/protocol/derived/derived.service.h"
#include "service/modules/protocol/mqtt/report.internal.h"
#include "service/modules/protocol/protocol.error.h"
#include "service/modules/protocol/validation/validation.internal.h"
#include "service/utils/payload.h"

namespace service::protocol {

namespace {

std::string decodeHex(std::string_view text) {
    std::string hex(text);
    std::erase_if(hex, [](unsigned char ch) {
        return std::isspace(ch);
    });
    if (hex.size() % 2) {
        throw std::invalid_argument("二进制示例须为完整的 HEX 字节");
    }
    const auto size = ruvia::decode_hex(hex, std::as_writable_bytes(std::span(hex)));
    if (!size) {
        throw std::invalid_argument("二进制示例 HEX 无效");
    }
    hex.resize(*size);
    return hex;
}

} // namespace

service::common::Result<MqttPreviewResult> MqttPreviewService::previewMqtt(const common::MqttReportPort& mqtt, const common::DerivedPointPort& derived, const MqttPreviewBody& body) {
    try {
        const auto& rawConfig = body.get<"config">();
        if (auto commonValid = internal::validateCommonFields(rawConfig, true); !commonValid) {
            return service::common::err(std::move(commonValid.error()));
        }
        const auto selectedResult = internal::validateMqtt(mqtt, rawConfig, &body);
        if (!selectedResult) {
            return service::common::err(selectedResult.error());
        }
        if (auto derivedValid = ProtocolDerivedService::validateDerivedPoints(derived, rawConfig); !derivedValid) {
            return service::common::err(std::move(derivedValid.error()));
        }
        const auto& selected = *selectedResult;
        if (!selected) {
            throw std::invalid_argument("示例 Topic 未匹配上报消息");
        }
        const auto& layout = *selected;
        const auto topic = body.get<"topic">().view();
        if (topic.empty() || topic.find_first_of("+#") != std::string_view::npos || topic.find('\0') != std::string_view::npos) {
            throw std::invalid_argument("示例 Topic 须为不含通配符的具体 Topic");
        }
        const auto option = [](const auto& value, std::string_view fallback) {
            return value ? value->view() : fallback;
        };
        const auto deviceCode = option(body.get<"deviceCode">(), "");
        std::string_view payload = body.get<"payload">().view();
        std::string decoded;
        if (layout.format == "binary") {
            decoded = decodeHex(payload);
            payload = decoded;
        }
        if (payload.size() > 1048576) {
            throw std::invalid_argument("示例负载超过 1 MiB");
        }
        const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        const auto records = mqtt.decode(layout, topic, payload, deviceCode, option(body.get<"timezone">(), service::message::device::kDefaultTimezone), now);
        MqttPreviewResult result;
        ruvia::model_array<MqttPreviewRecord> output;
        for (const auto& record : records) {
            MqttPreviewRecord row;
            ruvia::model_array<ruvia::model_string> errors;
            ruvia::model_array<MqttPreviewPoint> points;
            if (record.deviceCode.empty()) {
                errors.push_back(ruvia::model_string("未提取到设备编码"));
            } else if (!deviceCode.empty() && record.deviceCode != deviceCode) {
                errors.push_back(ruvia::model_string("设备编码与测试设备不匹配，实际接入将跳过此记录"));
            }
            if (!record.timeValid) {
                errors.push_back(ruvia::model_string("设备时间无效，实际接入将跳过此记录"));
            }
            for (std::size_t index = 0; index < layout.points.size(); ++index) {
                const auto& point = layout.points[index];
                const auto& value = record.values[index];
                if (!value) {
                    errors.push_back(ruvia::model_string(point.name + "：字段缺失或类型转换失败"));
                    continue;
                }
                MqttPreviewPoint preview;
                preview.set<"id">(point.id).set<"name">(point.name).set<"value">(utils::payloadScalarText(*value)).set<"unit">(point.unit);
                points.push_back(std::move(preview));
            }
            row.set<"deviceCode">(record.deviceCode).set<"time">(common::utcTimestampFromMilliseconds(record.occurredAtMs)).set<"points">(std::move(points)).set<"errors">(std::move(errors));
            output.push_back(std::move(row));
        }
        result.set<"records">(std::move(output));
        return result;
    } catch (const std::invalid_argument& error) {
        return common::err(kInvalidConfigErrorCode, error.what(), 400);
    }
}

} // namespace service::protocol
