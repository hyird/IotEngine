#include "service/modules/link/target/target.service.h"

#include <asio/ip/address.hpp>
#include <optional>
#include <set>
#include <stdexcept>
#include <system_error>
#include <utility>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/common/security/secret_key.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/runtime/runtime.service.h"
#include "service/utils/network.h"
#include "service/utils/payload.h"

namespace service::link {

namespace {

bool isBrokerHost(const std::string& targetIp) {
    std::error_code error;
    (void)asio::ip::make_address(targetIp, error);
    if (!error) {
        return true;
    }
    std::string_view host = targetIp;
    if (host.ends_with('.')) {
        host.remove_suffix(1);
    }
    if (host.empty() || host.size() > 253) {
        return false;
    }
    for (const auto label : service::utils::splitPayload(host, ".")) {
        if (label.empty() || label.size() > 63 || label.front() == '-' || label.back() == '-') {
            return false;
        }
        for (const unsigned char ch : label) {
            if (!((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-')) {
                return false;
            }
        }
    }
    return true;
}

// 持久化的密码是密文，长度可以超过请求模型对明文的限制。
RUVIA_MODEL(StoredMqttConnection, RUVIA_REQUIRED_FIELD(clientId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string), RUVIA_OPTIONAL_FIELD(password, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(keepAliveSeconds, std::int64_t));

RUVIA_MODEL(StoredTarget, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(ip, ruvia::model_string), RUVIA_REQUIRED_FIELD(port, std::int64_t), RUVIA_REQUIRED_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(mqtt, StoredMqttConnection));

// TCP Client 的地址在 targets 中，持久化时可以省略顶层监听地址。
constexpr auto kDefaultListenIp = RUVIA_DEFAULT(""){};
constexpr auto kDefaultListenPort = RUVIA_DEFAULT(0){};
RUVIA_MODEL(CollectorEndpoint, RUVIA_OPTIONAL_FIELD(transport, ruvia::model_string), RUVIA_REQUIRED_FIELD(mode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(ip, ruvia::model_string, decltype(kDefaultListenIp)), RUVIA_OPTIONAL_FIELD(port, std::int64_t, decltype(kDefaultListenPort)), RUVIA_OPTIONAL_FIELD(targets, ruvia::model_array<StoredTarget>));

CollectorEndpoint parseCollectorEndpoint(std::string_view json) {
    // 持久化目标包含嵌套 MQTT 配置和密文。万级目标的模型表示超过默认 16 MiB；
    // 保留数组和扫描限制，不放宽 HTTP 请求的解析预算。
    constexpr ruvia::model_parse_options options{ .max_representation_bytes_ = 64 * 1024 * 1024 };
    auto endpoint = ruvia::parse_json<CollectorEndpoint>(json, options);
    if (!endpoint) {
        throw std::runtime_error("invalid stored collector endpoint or model budget exceeded");
    }
    return std::move(*endpoint);
}

LinkTargetDto maskedTarget(StoredTarget& stored, const entities::LinkRuntimeRecord& runtime) {
    LinkTargetDto target{};
    target.set<"runtime">(LinkRuntimeService::describe(runtime, stored.get<"id">().view()))
        .set<"id">(std::move(stored).take<"id">())
        .set<"name">(std::move(stored).take<"name">())
        .set<"ip">(std::move(stored).take<"ip">())
        .set<"port">(stored.get<"port">())
        .set<"status">(std::move(stored).take<"status">());
    if (auto mqtt = std::move(stored).take<"mqtt">()) {
        const auto& password = mqtt->get<"password">();
        auto& masked = target.ensure<"mqtt">();
        masked.set<"clientId">(std::move(*mqtt).take<"clientId">())
            .set<"hasPassword">(password && !password->view().empty());
        if (auto username = std::move(*mqtt).take<"username">()) {
            masked.set<"username">(std::move(*username));
        }
        if (const auto keepAlive = mqtt->get<"keepAliveSeconds">()) {
            masked.set<"keepAliveSeconds">(*keepAlive);
        }
    }
    return target;
}

} // namespace

void LinkTargetService::validateConfiguration(
    std::string_view mode,
    std::string_view protocol,
    std::string_view ip,
    std::int64_t port,
    const ruvia::model_array<LinkTargetBody>& targets,
    const std::map<std::string, std::string, std::less<>>* existingPasswords
) {
    if (mode != "TCP Server" && mode != "TCP Client") {
        service::common::fail(kInvalidEndpointErrorCode, "链路模式无效", 400);
    }
    if (protocol != "SL651" && protocol != "Modbus" && protocol != "S7" && protocol != "MC" && protocol != "FINS" && protocol != "DLT645" && protocol != "MQTT") {
        service::common::fail(kInvalidEndpointErrorCode, "协议无效", 400);
    }
    if (protocol == "SL651" && mode != "TCP Server") {
        service::common::fail(kInvalidEndpointErrorCode, "SL651 只支持 TCP Server 模式", 400);
    }
    if (protocol == "MQTT" && mode != "TCP Client") {
        service::common::fail(kInvalidEndpointErrorCode, "MQTT Client 只支持 TCP Client 模式", 400);
    }
    if (mode == "TCP Server") {
        if (ip != "0.0.0.0") {
            service::common::fail(kInvalidEndpointErrorCode, "TCP Server 监听 IP 必须是 0.0.0.0", 400);
        }
        if (port < 1 || port > 65535) {
            service::common::fail(kInvalidEndpointErrorCode, "TCP Server 必须配置有效的监听端口", 400);
        }
        if (!targets.empty()) {
            service::common::fail(kInvalidEndpointErrorCode, "TCP Server 不能配置目标地址", 400);
        }
        return;
    }
    if (!ip.empty() || port != 0) {
        service::common::fail(kInvalidEndpointErrorCode, "TCP Client 不能配置监听地址", 400);
    }
    if (targets.empty()) {
        service::common::fail(kInvalidEndpointErrorCode, "TCP Client 至少需要一个目标地址", 400);
    }
    std::set<std::string_view> ids;
    std::set<std::pair<std::string_view, std::int64_t>> endpoints;
    for (const auto& target : targets) {
        const auto& mqtt = target.get<"mqtt">();
        if (protocol == "MQTT" && (!mqtt || mqtt->get<"clientId">().view().empty())) {
            service::common::fail(kInvalidEndpointErrorCode, "MQTT 目标必须配置 Client ID", 400);
        }
        const auto idView = target.get<"id">().view();
        const bool hasSubmittedPassword = mqtt && mqtt->get<"password">() && !mqtt->get<"password">()->view().empty();
        const bool preservesStoredPassword = mqtt && !mqtt->is_present<"password">() && existingPasswords != nullptr && [&] {
            const auto found = existingPasswords->find(idView);
            return found != existingPasswords->end() && !found->second.empty();
        }();
        if ((hasSubmittedPassword || preservesStoredPassword) &&
            (!mqtt->get<"username">() || mqtt->get<"username">()->view().empty())) {
            service::common::fail(kInvalidEndpointErrorCode, "MQTT 密码需要同时配置用户名", 400);
        }
        const auto name = target.get<"name">().view();
        const auto targetIp = std::string(target.get<"ip">().view());
        const auto targetPort = static_cast<std::int64_t>(target.get<"port">());
        const auto targetStatus = target.get<"status">() ? target.get<"status">()->view() : "enabled";
        if (targetStatus != "enabled" && targetStatus != "disabled") {
            service::common::fail(kInvalidEndpointErrorCode, "目标状态无效", 400);
        }
        if (name.empty() || !(protocol == "MQTT" ? isBrokerHost(targetIp) : service::utils::network::parseIpv4(targetIp).has_value()) || targetPort < 1 || targetPort > 65535) {
            service::common::fail(kInvalidEndpointErrorCode, "目标地址配置无效", 400);
        }
        if (!ids.emplace(idView).second) {
            service::common::fail(kDuplicateTargetErrorCode, "同一链路内目标 ID 不能重复", 409);
        }
        if (!endpoints.emplace(target.get<"ip">().view(), targetPort).second) {
            service::common::fail(kDuplicateTargetErrorCode, "同一链路内目标地址不能重复", 409);
        }
    }
}

LinkEndpointDto LinkTargetService::readEndpoint(const entities::LinkDetails& row, const entities::LinkRuntimeRecord& runtime) {
    LinkEndpointDto endpoint{};
    auto& targets = endpoint.ensure<"targets">();
    if (row.get<"execution">() == "edge") {
        const auto settings = ruvia::parse_json<LinkEndpointBody>(row.get<"endpoint">()).value();
        endpoint.set<"mode">(settings.get<"mode">() ? settings.get<"mode">()->view() : std::string_view{})
            .set<"ip">(settings.get<"ip">() ? settings.get<"ip">()->view() : std::string_view{})
            .set<"port">(settings.get<"port">().value_or(0))
            .set<"transport">(settings.get<"transport">() ? settings.get<"transport">()->view() : std::string_view{})
            .set<"interfaceName">(settings.get<"interfaceName">() ? settings.get<"interfaceName">()->view() : std::string_view{})
            .set<"baudRate">(settings.get<"baudRate">().value_or(9600))
            .set<"dataBits">(settings.get<"dataBits">().value_or(8))
            .set<"stopBits">(settings.get<"stopBits">().value_or(1))
            .set<"parity">(settings.get<"parity">() ? settings.get<"parity">()->view() : std::string_view("none"))
            .set<"rs485">(settings.get<"rs485">().value_or(false));
    } else {
        auto settings = parseCollectorEndpoint(row.get<"endpoint">());
        endpoint.set<"mode">(std::move(settings).take<"mode">())
            .set<"ip">(std::move(settings).take<"ip">())
            .set<"port">(settings.get<"port">());
        if (auto entries = std::move(settings).take<"targets">()) {
            targets.reserve(entries->size());
            for (auto& stored : *entries) {
                targets.push_back(maskedTarget(stored, runtime));
            }
        }
    }
    return endpoint;
}

std::string LinkTargetService::mqttPasswordAad(std::string_view linkId, std::string_view targetId) {
    return "link:mqtt_password:" + std::string(linkId) + ":" + std::string(targetId);
}

std::map<std::string, std::string, std::less<>> LinkTargetService::extractStoredMqttPasswords(std::string_view endpointJson) {
    std::map<std::string, std::string, std::less<>> result;
    auto endpoint = parseCollectorEndpoint(endpointJson);
    if (auto targets = std::move(endpoint).take<"targets">()) {
        for (auto& target : *targets) {
            auto mqtt = std::move(target).take<"mqtt">();
            if (!mqtt || target.get<"id">().view().empty()) {
                continue;
            }
            if (auto password = std::move(*mqtt).take<"password">(); password && !password->view().empty()) {
                result.insert_or_assign(std::move(target).take<"id">().take_string(), std::move(*password).take_string());
            }
        }
    }
    return result;
}

std::string LinkTargetService::serializeEndpoint(
    std::string_view mode,
    std::string_view ip,
    std::int64_t port,
    const ruvia::model_array<LinkTargetBody>& targets,
    std::string_view masterKey,
    std::string_view linkId,
    const std::map<std::string, std::string, std::less<>>* existingPasswords
) {
    CollectorEndpoint endpoint{};
    endpoint.set<"transport">("tcp").set<"mode">(mode).set<"ip">(mode == "TCP Server" ? ip : std::string_view{}).set<"port">(mode == "TCP Server" ? port : 0);
    auto& entries = endpoint.ensure<"targets">();
    if (mode != "TCP Client") {
        return ruvia::to_json(endpoint);
    }
    entries.reserve(targets.size());
    for (const auto& target : targets) {
        const auto& status = target.get<"status">();
        auto& entry = entries.emplace_back();
        entry.set<"id">(target.get<"id">())
            .set<"name">(target.get<"name">())
            .set<"ip">(target.get<"ip">())
            .set<"port">(target.get<"port">())
            .set<"status">(status ? status->view() : "enabled");
        if (const auto& mqtt = target.get<"mqtt">()) {
            const auto targetId = target.get<"id">().view();
            std::string storedPassword;
            if (mqtt->is_present<"password">()) {
                if (const auto& raw = mqtt->get<"password">(); raw && !raw->view().empty()) {
                    storedPassword = service::common::encryptPersistedSecret(masterKey, mqttPasswordAad(linkId, targetId), raw->view());
                }
            } else if (existingPasswords != nullptr) {
                if (const auto existing = existingPasswords->find(targetId);
                    existing != existingPasswords->end() && !existing->second.empty()) {
                    (void)service::common::decryptPersistedSecret(masterKey, mqttPasswordAad(linkId, targetId), existing->second);
                    storedPassword = existing->second;
                }
            }
            auto& stored = entry.ensure<"mqtt">();
            stored.set<"clientId">(mqtt->get<"clientId">())
                .set<"keepAliveSeconds">(mqtt->get<"keepAliveSeconds">());
            if (const auto& username = mqtt->get<"username">()) {
                stored.set<"username">(*username);
            }
            if (!storedPassword.empty()) {
                stored.set<"password">(std::move(storedPassword));
            }
        }
    }
    return ruvia::to_json(endpoint);
}

} // namespace service::link
