#pragma once

#include <optional>
#include <string>

#include "service/common/telemetry/parsed.message.h"

namespace service::edge::projection {

// 一条上行报文投影后仍待归属方提交的内容。协议每条报文至多携带一条记录。
struct Projected final {
    std::optional<service::message::ParsedDeviceMessage> sample;
    // 样本提交后才能回收的分片上传；空表示没有。
    std::string completedUpload;
};

} // namespace service::edge::projection
