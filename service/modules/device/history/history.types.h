#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/common/telemetry/frame.message.h"

namespace service::device {

RUVIA_MODEL(HistoryRecordDto, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string), RUVIA_REQUIRED_FIELD(reportTime, ruvia::model_string), RUVIA_REQUIRED_FIELD(source, ruvia::model_string), RUVIA_REQUIRED_FIELD(functionCode, ruvia::model_string, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(values, ruvia::model_map<message::telemetry::FramePoint>), RUVIA_REQUIRED_FIELD(rawPayloadHex, ruvia::json_value));
RUVIA_MODEL(HistoryPageDto, RUVIA_REQUIRED_FIELD(list, ruvia::model_boxed_array<HistoryRecordDto>), RUVIA_REQUIRED_FIELD(total, std::int64_t), RUVIA_REQUIRED_FIELD(page, std::int64_t), RUVIA_REQUIRED_FIELD(pageSize, std::int64_t), RUVIA_REQUIRED_FIELD(totalPages, std::int64_t));

// 以下供同层服务读取历史帧。时间文本由调用方校验，交给数据库解析。
struct HistoryRange final {
    std::string_view deviceId;
    std::string_view start;
    std::string_view end;
};

struct HistoryCursor final {
    std::string_view reportTime;
    std::string_view id;
};

struct HistoryWindow final {
    bool ascending{};
    std::int64_t limit{};
    std::int64_t offset{};
    // 从该记录之后继续，不含它本身。
    std::optional<HistoryCursor> after;
};

struct HistoryRecord final {
    std::shared_ptr<const message::telemetry::Frame> frame;
    // UTC 时间；非整秒带六位小数，可直接作为续页游标。
    std::string reportTime;
    // 原始报文的 JSON 数组。
    std::string rawPayloads;
};

} // namespace service::device
