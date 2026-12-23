#pragma once

#include <algorithm>
#include <cstdint>
#include <string>
#include <vector>

#include <ruvia/model_json.h>

namespace service::message {

// Protocols share the envelope, but point IDs and their payloads are device-defined.
RUVIA_MODEL(PointReport, RUVIA_REQUIRED_FIELD(values, ruvia::json_object));

// 一次采集在进程内的完整结果，整体移交给设备归属 Worker，不再序列化。
struct ParsedDeviceMessage {
    std::string acquisitionId;
    // 只补历史，不影响实时态、告警、同步和存储锚点。
    bool historyOnly = false;
    // 来源可能重投同一 acquisitionId；轮询每次都是新标识，无须去重。
    bool deduplicate = false;
    std::string configurationDigest;
    // 原始帧身份独立于历史幂等 ID，按 rawPayloads 相同顺序排列。
    std::vector<std::string> rawPacketIds;
    std::string messageId;
    std::string causationId;
    std::string linkId;
    std::string deviceId;
    std::string modelId;
    std::string deviceCode;
    std::string protocol;
    // 来源会话。变化时归属 Worker 重新从库认领设备状态。
    std::string connectionId;
    std::uint64_t sessionEpoch = 0;
    std::int64_t occurredAtMs = 0;
    std::int64_t observedAtMs = 0;
    std::string storagePolicy = "report";
    // 历史存储间隔（秒，0..86400）：同一设备同一存储流两条非 historyOnly 历史至少相隔该时长，0 不限。
    std::int64_t storageIntervalSeconds = 0;
    std::int64_t onlineWindowMs = 300000;
    std::string source = "push";
    std::string valuesJson;
    std::vector<std::vector<std::uint8_t>> rawPayloads;
    // 仅带有派生定义的原始样本携带投影，禁止传输协议连接配置。
    std::string derivedJson;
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
