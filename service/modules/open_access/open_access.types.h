#pragma once

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/http_uri.h>
#include <ruvia/model_json.h>

#include "service/common/access/access.message.h"
#include "service/common/access/webhook.headers.h"
#include "service/utils/mqtt.h"
#include "service/utils/text.h"

namespace service::open_access {

inline constexpr auto kDefaultStatus = RUVIA_DEFAULT("enabled"){};
inline constexpr auto kDefaultTimeoutSeconds = RUVIA_DEFAULT(5){};
inline constexpr auto kDefaultSkipTlsVerify = RUVIA_DEFAULT(false){};
inline constexpr auto kDefaultPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultPageSize = RUVIA_DEFAULT(20){};

inline constexpr std::string_view kScopeRealtime = "device:realtime";
inline constexpr std::string_view kScopeHistory = "device:history";
inline constexpr std::string_view kScopeCommand = "device:command";
inline constexpr std::string_view kScopeAlert = "alert:read";

inline bool supportedScope(std::string_view value) {
    return value == kScopeRealtime || value == kScopeHistory || value == kScopeCommand || value == kScopeAlert;
}

inline bool isAccessName(const ruvia::model_string& value) {
    const auto text = service::utils::trim(value.view());
    return !text.empty() && text.size() <= 64;
}

inline bool isAccessScopes(const ruvia::model_array<ruvia::model_string>& values) {
    return !values.empty() && std::ranges::all_of(values, [](const auto& value) {
        return supportedScope(value.view());
    });
}

inline bool isWebhookEvents(const ruvia::model_array<ruvia::model_string>& values) {
    return !values.empty() && std::ranges::all_of(values, [](const auto& value) {
        return service::message::supportedEvent(value.view());
    });
}

inline bool isWebhookUrl(const ruvia::model_string& value) {
    const auto url = service::utils::trim(value.view());
    if (url.empty() || url.size() > 2048 || (!url.starts_with("http://") && !url.starts_with("https://")) || url.find_first_of("\r\n@#") != std::string::npos) {
        return false;
    }
    return ruvia::parse_http_url(url, { .authority_policy_ = ruvia::http_authority_policy::endpoint, .request_target_policy_ = ruvia::http_request_target_policy::proxy_preserve_utf8 }).has_value();
}

using AccessDeviceIdRule = RUVIA_EACH(RUVIA_UUID("请选择有效设备"));
using WebhookHeaderRule = RUVIA_CUSTOM(service::common::isWebhookHeaders, "自定义 Header 包含非法、重复或保留字段");

RUVIA_MODEL(CreateAccessKeyBody, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_CUSTOM(isAccessName, "调用配置名称不能为空或过长")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, decltype(kDefaultStatus), RUVIA_ONE_OF("status 无效", "enabled", "disabled")), RUVIA_REQUIRED_FIELD(scopes, ruvia::model_array<ruvia::model_string>, RUVIA_CUSTOM(isAccessScopes, "开放权限无效")), RUVIA_REQUIRED_FIELD(deviceIds, ruvia::model_array<ruvia::model_string>, RUVIA_NOT_EMPTY("请选择有效设备"), RUVIA_MAX(10000, "请选择有效设备"), AccessDeviceIdRule), RUVIA_OPTIONAL_FIELD(expiresAt, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(64, "过期时间过长")), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(200, "备注过长")));
RUVIA_MODEL(UpdateAccessKeyBody, RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_CUSTOM(isAccessName, "调用配置名称不能为空或过长")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("status 无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD(scopes, ruvia::model_array<ruvia::model_string>, RUVIA_CUSTOM(isAccessScopes, "开放权限无效")), RUVIA_OPTIONAL_FIELD(deviceIds, ruvia::model_array<ruvia::model_string>, RUVIA_NOT_EMPTY("请选择有效设备"), RUVIA_MAX(10000, "请选择有效设备"), AccessDeviceIdRule), RUVIA_OPTIONAL_FIELD(expiresAt, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(64, "过期时间过长")), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(200, "备注过长")));
RUVIA_MODEL(CreatedAccessKey, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(status, ruvia::model_string), RUVIA_REQUIRED_FIELD(scopes, ruvia::model_array<ruvia::model_string>), RUVIA_REQUIRED_FIELD(expiresAt, ruvia::model_string, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(deviceIds, ruvia::model_array<ruvia::model_string>), RUVIA_REQUIRED_FIELD(accessKey, ruvia::model_string), RUVIA_REQUIRED_FIELD(accessKeyPrefix, ruvia::model_string));
RUVIA_MODEL(RotatedAccessKey, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(accessKey, ruvia::model_string), RUVIA_REQUIRED_FIELD(accessKeyPrefix, ruvia::model_string));

RUVIA_MODEL(CreateWebhookBody, RUVIA_REQUIRED_FIELD(accessKeyId, ruvia::model_string, RUVIA_UUID("请选择调用配置")), RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_CUSTOM(isAccessName, "Webhook 名称无效")), RUVIA_REQUIRED_FIELD(url, ruvia::model_string, RUVIA_CUSTOM(isWebhookUrl, "Webhook 地址必须是有效的 HTTP(S) URL")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, decltype(kDefaultStatus), RUVIA_ONE_OF("status 无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD(timeoutSeconds, std::int64_t, decltype(kDefaultTimeoutSeconds), RUVIA_MIN(1, "超时太短"), RUVIA_MAX(30, "超时过长")), RUVIA_OPTIONAL_FIELD(skipTlsVerify, bool, decltype(kDefaultSkipTlsVerify)), RUVIA_OPTIONAL_FIELD(headers, service::common::WebhookHeaders, WebhookHeaderRule), RUVIA_OPTIONAL_FIELD(eventTypes, ruvia::model_array<ruvia::model_string>, RUVIA_CUSTOM(isWebhookEvents, "Webhook 事件无效")), RUVIA_OPTIONAL_FIELD(secret, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(255, "密钥过长")));
RUVIA_MODEL(UpdateWebhookBody, RUVIA_OPTIONAL_FIELD(accessKeyId, ruvia::model_string, RUVIA_UUID("请选择调用配置")), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_CUSTOM(isAccessName, "Webhook 名称无效")), RUVIA_OPTIONAL_FIELD(url, ruvia::model_string, RUVIA_CUSTOM(isWebhookUrl, "Webhook 地址必须是有效的 HTTP(S) URL")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("status 无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD(timeoutSeconds, std::int64_t, RUVIA_MIN(1, "超时太短"), RUVIA_MAX(30, "超时过长")), RUVIA_OPTIONAL_FIELD(skipTlsVerify, bool), RUVIA_OPTIONAL_FIELD(headers, service::common::WebhookHeaders, WebhookHeaderRule), RUVIA_OPTIONAL_FIELD(eventTypes, ruvia::model_array<ruvia::model_string>, RUVIA_CUSTOM(isWebhookEvents, "Webhook 事件无效")), RUVIA_OPTIONAL_FIELD(secret, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(255, "密钥过长")));
RUVIA_MODEL(CreatedWebhook, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(accessKeyId, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(url, ruvia::model_string), RUVIA_REQUIRED_FIELD(status, ruvia::model_string), RUVIA_REQUIRED_FIELD(timeoutSeconds, std::int64_t), RUVIA_REQUIRED_FIELD(skipTlsVerify, bool), RUVIA_REQUIRED_FIELD(headers, service::common::WebhookHeaders), RUVIA_REQUIRED_FIELD(eventTypes, ruvia::model_array<ruvia::model_string>), RUVIA_REQUIRED_FIELD(hasSecret, bool));

inline bool isMqttBroker(const ruvia::model_string& value) {
    try {
        (void)service::utils::mqtt::parseBroker(value.view());
        return value.view().size() <= 2048;
    } catch (const std::invalid_argument&) {
        return false;
    }
}

RUVIA_MODEL(MqttSaveBody, RUVIA_REQUIRED_FIELD(accessKeyId, ruvia::model_string, RUVIA_UUID("请选择调用配置")), RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_CUSTOM(isAccessName, "MQTT 配置名称无效")), RUVIA_REQUIRED_FIELD(brokerUrl, ruvia::model_string, RUVIA_CUSTOM(isMqttBroker, "Broker 地址无效")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, decltype(kDefaultStatus), RUVIA_ONE_OF("status 无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD(timeoutSeconds, std::int64_t, decltype(kDefaultTimeoutSeconds), RUVIA_MIN(1, "超时太短"), RUVIA_MAX(30, "超时过长")), RUVIA_REQUIRED_FIELD(eventTypes, ruvia::model_array<ruvia::model_string>, RUVIA_CUSTOM(isWebhookEvents, "MQTT 事件无效")), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(65535, "用户名过长")), RUVIA_OPTIONAL_FIELD(password, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(65535, "密码过长")));
RUVIA_MODEL(MqttItem, RUVIA_MODEL_NAMING(ruvia::naming_convention::camel_case), RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(access_key_id, ruvia::model_string), RUVIA_REQUIRED_FIELD(access_key_name, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(broker_url, ruvia::model_string), RUVIA_REQUIRED_FIELD(status, ruvia::model_string), RUVIA_REQUIRED_FIELD(timeout_seconds, std::int64_t), RUVIA_REQUIRED_FIELD_NAME("eventTypes", events, ruvia::model_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(has_password, bool), RUVIA_OPTIONAL_FIELD(last_triggered_at, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(last_success_at, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(last_failure_at, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(last_error, ruvia::model_string, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(created_at, ruvia::model_string), RUVIA_REQUIRED_FIELD(updated_at, ruvia::model_string));

RUVIA_MODEL(AccessIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("ID 必须是 UUID")));
RUVIA_MODEL(WebhookQueryParams, RUVIA_OPTIONAL_FIELD(accessKeyId, ruvia::model_string, RUVIA_UUID("accessKeyId 必须是 UUID")));
RUVIA_MODEL(AccessLogParams, RUVIA_OPTIONAL_FIELD(mqttId, ruvia::model_string, RUVIA_UUID("mqttId 必须是 UUID")), RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD(pageSize, std::int64_t, decltype(kDefaultPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(accessKeyId, ruvia::model_string, RUVIA_UUID("accessKeyId 必须是 UUID")), RUVIA_OPTIONAL_FIELD(webhookId, ruvia::model_string, RUVIA_UUID("webhookId 必须是 UUID")), RUVIA_OPTIONAL_FIELD(deviceId, ruvia::model_string, RUVIA_UUID("deviceId 必须是 UUID")), RUVIA_OPTIONAL_FIELD(direction, ruvia::model_string, RUVIA_MAX_BYTES(128, "direction 长度超出限制")), RUVIA_OPTIONAL_FIELD(action, ruvia::model_string, RUVIA_MAX_BYTES(128, "action 长度超出限制")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_MAX_BYTES(128, "status 长度超出限制")), RUVIA_OPTIONAL_FIELD(eventType, ruvia::model_string, RUVIA_MAX_BYTES(128, "eventType 长度超出限制")));

} // namespace service::open_access
