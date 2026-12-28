#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_json.h>

#include "service/common/telemetry/frame.message.h"

namespace service::device {

// 以下供同层服务读取历史帧。时间文本由调用方校验，交给数据库解析。
struct HistoryRange final {
    std::string_view deviceId;
    std::string_view start;
    std::string_view end;
};

struct HistoryCursor final {
    ruvia::utc_microseconds reportTime;
    ruvia::uuid id;
};

struct HistoryRecord final {
    std::shared_ptr<const message::telemetry::Frame> frame;
    ruvia::utc_microseconds reportTime;
    // 原始报文的 JSON 数组。
    std::string rawPayloads;
};

struct HistoryPage final {
    std::int64_t total{};
    std::vector<HistoryRecord> records;
};

} // namespace service::device
