#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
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
    // 同一授权批次的所有设备、事件共用一份只读目标与凭据。
    std::map<std::string_view, std::vector<std::shared_ptr<const Target>>, std::less<>> targets;
};

using Catalog = std::map<std::string, DeviceCatalog, std::less<>>;

// Worker 仅缓存有绑定的设备，用于跳过无订阅设备。不能用缓存决定授权或保存目标凭据。
using BoundDevices = std::set<std::string, std::less<>>;

struct BindingIndex {
    BoundDevices devices;
    std::string revision;
};

} // namespace service::access::delivery

namespace service::access {

struct DeliveryResponse final {
    std::int64_t status{ 0 };
    std::string body;
    std::string error;
};

} // namespace service::access
