#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/telemetry/frame/frame.processor.h"

#include "tests/fixtures/telemetry/report.fixture.h"

namespace test {

inline service::message::ParsedDeviceMessage sample(std::string id, std::int64_t at, std::string values) {
    service::message::ParsedDeviceMessage result;
    result.acquisitionId = id;
    result.messageId = std::move(id);
    result.deviceId = "00000000-0000-7000-8000-000000000001";
    result.protocol = "Modbus";
    result.observedAtMs = at;
    result.occurredAtMs = at;
    result.report = report(values);
    return result;
}

// 与归属 Worker 相同的解码路径：布局缓存加设备近期布局。
struct Decoder final {
    service::telemetry::LayoutCache layouts;
    std::vector<service::telemetry::LayoutPtr> known;

    service::telemetry::FramePtr operator()(const service::message::ParsedDeviceMessage& input) {
        return service::telemetry::decodeFrame(input, layouts, known);
    }

    service::telemetry::FramePtr operator()(std::string id, std::int64_t at, std::string values) {
        return (*this)(sample(std::move(id), at, std::move(values)));
    }
};

// 帧内某个点位的取值；不存在时为空引用。
inline service::telemetry::Reading reading(const service::telemetry::FramePtr& frame, std::string_view id) {
    for (std::uint32_t ordinal = 0; ordinal < frame->size(); ++ordinal) {
        if (frame->layout->points[ordinal].get<"id">().view() == id) {
            return { frame, ordinal };
        }
    }
    return {};
}

} // namespace test
