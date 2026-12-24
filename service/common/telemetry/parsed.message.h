#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_json.h>

namespace service::message {

// 只有点值是动态 JSON；保留数字原文，包括小数精度和无符号 64 位整数。
RUVIA_MODEL(ReportedPoint, RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(type, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(derived, bool), RUVIA_OPTIONAL_FIELD(visible, bool, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(value_text, ruvia::model_string), RUVIA_OPTIONAL_FIELD(quality, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(sample_time_ms, std::int64_t, RUVIA_NULLABLE));

using ReportedPoints = ruvia::model_map<ReportedPoint>;
RUVIA_MODEL(PointReport, RUVIA_OPTIONAL_FIELD(function_code, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(function_name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(direction, ruvia::model_string), RUVIA_OPTIONAL_FIELD(is_multi_packet, bool), RUVIA_OPTIONAL_FIELD(total_packets, std::uint16_t), RUVIA_REQUIRED_FIELD(values, ReportedPoints));

using ReportPtr = std::shared_ptr<const PointReport>;

inline ruvia::json_value stringToken(std::string_view value) {
    return ruvia::json_value::parse(ruvia::to_json(ruvia::model_string(value))).value();
}

inline std::shared_ptr<PointReport> makeReport(std::string_view function) {
    auto report = std::make_shared<PointReport>();
    report->set<"function_code">(stringToken(function));
    return report;
}

using PacketBytes = std::vector<std::uint8_t>;
using RawPacket = std::shared_ptr<const PacketBytes>;
using RawPayloads = std::vector<RawPacket>;

// 共享原文的授权范围取自整个 PUBLISH，不随各设备的保存策略和提交顺序变化。
struct PacketScope final {
    std::string id;
    std::size_t records{};
    ruvia::model_array<ruvia::model_string> devices;
};

// 派生模块编译和解释计划，同一配置的样本共用不可变快照。
struct DeviceCalculation;
using CalculationPlan = std::shared_ptr<const DeviceCalculation>;

// 一次采集在进程内的完整结果。同一 PUBLISH 的多条记录共享原文和授权范围。
struct ParsedDeviceMessage {
    std::string acquisitionId;
    // 只补历史，不影响实时态、告警、同步和存储锚点。
    bool historyOnly = false;
    // 来源可能重投同一 acquisitionId；轮询每次都是新标识，无须去重。
    bool deduplicate = false;
    std::string configurationDigest;
    // 直连协议调试和应答使用的原始帧标识，顺序与 rawPayloads 一致。
    std::vector<std::string> rawPacketIds;
    std::string causationId;
    std::string linkId;
    std::string deviceId;
    std::string modelId;
    std::string deviceCode;
    std::string protocol;
    // 标记来源会话，重连不复用旧会话的确认。
    std::string connectionId;
    std::uint64_t sessionEpoch = 0;
    std::int64_t occurredAtMs = 0;
    std::int64_t observedAtMs = 0;
    std::string storagePolicy = "report";
    // 历史存储间隔（秒，0..86400）：同一设备同一存储流两条非 historyOnly 历史至少相隔该时长，0 不限。
    std::int64_t storageIntervalSeconds = 0;
    std::int64_t onlineWindowMs = 300000;
    std::string source = "push";
    ReportPtr report;
    RawPayloads rawPayloads;
    std::shared_ptr<const PacketScope> packetScope;
    CalculationPlan plan;
};

inline std::int64_t effectiveObservedAt(std::int64_t observedAtMs, std::int64_t occurredAtMs) noexcept {
    if (occurredAtMs <= 0) {
        return std::max<std::int64_t>(observedAtMs, 0);
    }
    if (observedAtMs <= 0 || observedAtMs > occurredAtMs) {
        return occurredAtMs;
    }
    return observedAtMs;
}

} // namespace service::message
