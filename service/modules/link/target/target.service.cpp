#include "service/modules/link/target/target.service.h"

#include <asio/ip/address.hpp>
#include <optional>
#include <set>
#include <system_error>
#include <utility>

#include "service/common/http/http.h"
#include "service/common/security/secret_key.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/runtime/runtime.service.h"
#include "service/utils/json.h"
#include "service/utils/network.h"
#include "service/utils/number.h"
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

std::string jsonFieldText(const ruvia::json_value& object, std::string_view key, std::string_view fallback = {}) {
    if (const auto s = object.get<ruvia::model_string>(key).take_value()) {
        return std::string(s->view());
    }
    if (const auto i = object.get<std::int64_t>(key).take_value()) {
        return std::to_string(*i);
    }
    if (const auto b = object.get<bool>(key).take_value()) {
        return *b ? "true" : "false";
    }
    return std::string(fallback);
}

std::int64_t toInt(std::string_view value) {
    return static_cast<std::int64_t>(
        service::utils::parseInt64(std::optional<std::string_view>{ value }).value_or(0)
    );
}

void fillEndpointFromJson(LinkEndpointDto& endpoint, const ruvia::json_value& parsed) {
    endpoint.set<"transport">(jsonFieldText(parsed, "transport"));
    endpoint.set<"interfaceName">(jsonFieldText(parsed, "interface"));
    endpoint.set<"baudRate">(toInt(jsonFieldText(parsed, "baud_rate", "9600")));
    endpoint.set<"dataBits">(toInt(jsonFieldText(parsed, "data_bits", "8")));
    endpoint.set<"stopBits">(toInt(jsonFieldText(parsed, "stop_bits", "1")));
    endpoint.set<"parity">(jsonFieldText(parsed, "parity", "none"));
    endpoint.set<"rs485">(jsonFieldText(parsed, "rs485", "false") == "true");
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
    endpoint.set<"mode">(row.is_null<"mode">() ? std::string_view{} : std::string_view(row.get<"mode">()));
    endpoint.set<"ip">(row.get<"ip">());
    endpoint.set<"port">(row.get<"port">());
    if (const auto parsed = ruvia::json_value::parse(row.get<"endpoint">()); parsed.has_value() && parsed.value().is_object()) {
        endpoint.set<"targets">(loadTargetsFromJson(parsed.value(), runtime));
        if (row.get<"execution">() == "edge") {
            fillEndpointFromJson(endpoint, parsed.value());
        }
    } else {
        endpoint.set<"targets">(ruvia::model_boxed_array<LinkTargetDto>{});
    }
    return endpoint;
}

std::string LinkTargetService::mqttPasswordAad(std::string_view linkId, std::string_view targetId) {
    return "link:mqtt_password:" + std::string(linkId) + ":" + std::string(targetId);
}

std::map<std::string, std::string, std::less<>> LinkTargetService::extractStoredMqttPasswords(std::string_view endpointJson) {
    std::map<std::string, std::string, std::less<>> result;
    const auto parsed = ruvia::json_value::parse(endpointJson);
    if (!parsed.has_value() || !parsed.value().is_object()) {
        return result;
    }
    const auto targetsVal = parsed.value().get<ruvia::json_value>("targets").take_value();
    if (!targetsVal || !targetsVal->is_array()) {
        return result;
    }
    (void)targetsVal->for_each_element([&](const ruvia::json_value& entry) {
        if (!entry.is_object()) {
            return true;
        }
        const auto targetId = jsonFieldText(entry, "id");
        if (targetId.empty()) {
            return true;
        }
        if (const auto mqttVal = entry.get<ruvia::json_value>("mqtt").take_value(); mqttVal && mqttVal->is_object()) {
            if (const auto p = mqttVal->get<ruvia::model_string>("password").take_value(); p && !p->view().empty()) {
                result.insert_or_assign(targetId, std::string(p->view()));
            }
        }
        return true;
    });
    return result;
}

ruvia::model_boxed_array<LinkTargetDto> LinkTargetService::loadTargetsFromJson(const ruvia::json_value& parsed, const entities::LinkRuntimeRecord& runtime) {
    ruvia::model_boxed_array<LinkTargetDto> result{};
    const auto targetsVal = parsed.get<ruvia::json_value>("targets").take_value();
    if (!targetsVal || !targetsVal->is_array()) {
        return result;
    }
    (void)targetsVal->for_each_element([&](const ruvia::json_value& entry) {
        if (!entry.is_object()) {
            return true;
        }
        const auto targetId = jsonFieldText(entry, "id");
        auto& target = result.emplace_back();
        if (const auto mqttVal = entry.get<ruvia::json_value>("mqtt").take_value(); mqttVal && mqttVal->is_object()) {
            MqttConnectionDto mqtt{};
            mqtt.set<"clientId">(jsonFieldText(*mqttVal, "clientId"));
            if (const auto u = mqttVal->get<ruvia::model_string>("username").take_value()) {
                mqtt.set<"username">(u->view());
            }
            const auto p = mqttVal->get<ruvia::model_string>("password").take_value();
            mqtt.set<"hasPassword">(p && !p->view().empty());
            if (const auto k = mqttVal->get<std::int64_t>("keepAliveSeconds").take_value()) {
                mqtt.set<"keepAliveSeconds">(*k);
            }
            target.set<"mqtt">(std::move(mqtt));
        }
        target.set<"id">(targetId)
            .set<"name">(jsonFieldText(entry, "name"))
            .set<"ip">(jsonFieldText(entry, "ip"))
            .set<"port">(toInt(jsonFieldText(entry, "port", "0")))
            .set<"status">(jsonFieldText(entry, "status"))
            .set<"runtime">(LinkRuntimeService::describe(runtime, targetId));
        return true;
    });
    return result;
}

void LinkTargetService::appendTargets(
    std::string& result,
    const ruvia::model_array<LinkTargetBody>& targets,
    std::string_view masterKey,
    std::string_view linkId,
    const std::map<std::string, std::string, std::less<>>* existingPasswords
) {
    result.push_back('[');
    const auto start = result.size();
    for (const auto& target : targets) {
        if (result.size() > start) {
            result.push_back(',');
        }
        result += "{\"id\":\"";
        service::utils::appendJsonEscaped(result, target.get<"id">().view());
        result += "\",\"name\":\"";
        service::utils::appendJsonEscaped(result, target.get<"name">().view());
        result += "\",\"ip\":\"";
        service::utils::appendJsonEscaped(result, target.get<"ip">().view());
        result += "\",\"port\":" +
            std::to_string(static_cast<std::int64_t>(target.get<"port">()));
        result += ",\"status\":\"";
        const auto& status = target.get<"status">();
        service::utils::appendJsonEscaped(result, status ? status->view() : "enabled");
        result.push_back('"');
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
            MqttConnectionBody stored{};
            stored.set<"clientId">(mqtt->get<"clientId">().view());
            if (const auto& username = mqtt->get<"username">()) {
                stored.set<"username">(username->view());
            }
            if (!storedPassword.empty()) {
                stored.set<"password">(storedPassword);
            }
            stored.set<"keepAliveSeconds">(mqtt->get<"keepAliveSeconds">());
            result += ",\"mqtt\":";
            const auto json = ruvia::to_json(stored);
            result.append(json.data(), json.size());
        }
        result.push_back('}');
    }
    result.push_back(']');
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
    std::string result = "{\"transport\":\"tcp\",\"mode\":\"";
    service::utils::appendJsonEscaped(result, mode);
    result += "\",\"ip\":\"";
    service::utils::appendJsonEscaped(result, mode == "TCP Server" ? ip : "");
    result += "\",\"port\":" + std::to_string(mode == "TCP Server" ? port : 0);
    result += ",\"targets\":";
    if (mode == "TCP Client") {
        appendTargets(result, targets, masterKey, linkId, existingPasswords);
    } else {
        result += "[]";
    }
    result.push_back('}');
    return result;
}

} // namespace service::link
