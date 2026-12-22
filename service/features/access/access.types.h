#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <string>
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
};

struct DeviceCatalog final {
    std::string name;
    std::string code;
    std::map<std::string, std::vector<Target>, std::less<>> targets;
};

using Catalog = std::map<std::string, DeviceCatalog, std::less<>>;

// Worker 仅缓存有绑定的设备，用于跳过无订阅设备。不能用缓存决定授权或保存目标凭据。
using BoundDevices = std::set<std::string, std::less<>>;

} // namespace service::access::delivery

namespace service::access {

struct DeliveryResponse final {
    std::int64_t status{ 0 };
    std::string body;
    std::string error;
};

} // namespace service::access
