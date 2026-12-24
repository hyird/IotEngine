#pragma once

#include <string>
#include <utility>
#include <vector>

namespace service::command {

// 一次设备写指令提交：actor 与幂等键共同确定请求身份；elements 为 (要素 ID, 写入值)。
struct CommandSubmission {
    std::string actor;
    std::string idempotencyKey;
    std::string deviceId;
    std::string mqttMessageId;
    std::vector<std::pair<std::string, std::string>> elements;
};

} // namespace service::command
