#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace service::access {

struct WebhookUrl final {
    bool tls{ false };
    std::string host;
    std::string port;
    std::string target;
};

} // namespace service::access

namespace service::access::delivery {

struct Delivery final {
    std::string id;
    std::string eventType;
    std::string deviceId;
    std::string deviceCode;
    std::string occurredAt;
    std::string body;
};

struct MqttDestination final {
    std::string username;
    std::string password;
};

struct Target final {
    std::string id;
    std::string accessKeyId;
    std::string url;
    std::string secret;
    std::string headers;
    std::int64_t timeout{ 5 };
    bool skipTlsVerify{ false };
    std::int64_t expiresAtMs{ 0 };
    std::optional<MqttDestination> mqtt;

    std::string_view kind() const noexcept { return mqtt ? "mqtt" : "webhook"; }
};

struct DeviceCatalog final {
    std::string name;
    std::string code;
};

using Catalog = std::map<std::string, DeviceCatalog, std::less<>>;

// 同类订阅中最晚的授权截止；0 表示没有订阅，永久授权使用最大毫秒值。
// 这里只决定是否生成事件，发送时仍逐目标复核权限。
struct ReportEligibility final {
    std::int64_t dataUntil{};
    std::int64_t imageUntil{};
};

using BoundDevices = std::map<std::string, ReportEligibility, std::less<>>;

} // namespace service::access::delivery

namespace service::access {

struct DeliveryResponse final {
    std::int64_t status{ 0 };
    std::string body;
    std::string error;
};

} // namespace service::access
