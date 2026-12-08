#include "service/modules/link/link.service.h"

namespace service::link {

LinkEnumsDto LinkService::enums() {
    LinkEnumsDto result{};
    ruvia::boxed_array<ruvia::string> modes{};
    modes.emplace_back("TCP Server");
    modes.emplace_back("TCP Client");
    ruvia::boxed_array<ruvia::string> protocols{};
    protocols.emplace_back("SL651");
    protocols.emplace_back("Modbus");
    protocols.emplace_back("S7");
    protocols.emplace_back("MC");
    protocols.emplace_back("FINS");
    protocols.emplace_back("DLT645");
    protocols.emplace_back("MQTT");
    ruvia::boxed_array<ruvia::string> statuses{};
    statuses.emplace_back("enabled");
    statuses.emplace_back("disabled");
    result.set<"modes">(std::move(modes))
        .template set<"protocols">(std::move(protocols))
        .template set<"statuses">(std::move(statuses));
    return result;
}

std::string LinkService::required(const std::optional<ruvia::string>& value, std::string_view message) {
    if (!value || value->view().empty()) {
        service::common::fail(15002, message, 400);
    }
    return std::string(value->view());
}

const ruvia::array<LinkTargetBody>& LinkService::requiredTargets(const LinkEndpointBody& endpoint) {
    if (!endpoint.get<"targets">()) {
        service::common::fail(15002, "目标列表不能为空", 400);
    }
    return *endpoint.get<"targets">();
}

void LinkService::validateStatus(std::string_view status) {
    if (status != "enabled" && status != "disabled") {
        service::common::fail(15002, "状态无效", 400);
    }
}

void LinkService::validateNodeId(std::string_view nodeId) {
    if (!ruvia::uuid::try_parse(nodeId)) {
        service::common::fail(15002, "节点 ID 无效", 400);
    }
}

void LinkService::validateEdgeEndpoint(const LinkEndpointBody& endpoint, std::string_view protocol, std::string_view transport, std::string_view interfaceName) {
    if (protocol == "ExternalIO" || transport == "io") {
        if (protocol != "ExternalIO" || transport != "io" || endpoint.get<"interfaceName">() || endpoint.get<"mode">() || endpoint.get<"ip">() || endpoint.get<"port">() || endpoint.get<"targets">() || endpoint.get<"baudRate">() || endpoint.get<"dataBits">() || endpoint.get<"stopBits">() || endpoint.get<"parity">() || endpoint.get<"rs485">()) {
            service::common::fail(15002, "独立外部 IO 不使用网络或串口参数", 400);
        }
        return;
    }
    if (interfaceName.size() > 96) {
        service::common::fail(15002, "接口名称过长", 400);
    }
    if (transport == "serial") {
        if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
            service::common::fail(15002, "所选 PLC 协议仅支持 TCP", 400);
        }
        const auto baud = endpoint.get<"baudRate">().value_or(9600);
        const auto bits = endpoint.get<"dataBits">().value_or(8);
        const auto stops = endpoint.get<"stopBits">().value_or(1);
        const auto parity = endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none");
        if (baud < 300 || baud > 4000000 || bits < 5 || bits > 8 || stops < 1 || stops > 2 ||
            (parity != "none" && parity != "odd" && parity != "even")) {
            service::common::fail(15002, "串口参数无效", 400);
        }
    } else if (transport == "tcp") {
        const auto mode = required(endpoint.get<"mode">(), "请选择 TCP 模式");
        const auto ip = required(endpoint.get<"ip">(), "请输入 IP 地址");
        std::error_code error;
        (void)asio::ip::make_address_v4(ip, error);
        const auto port = endpoint.get<"port">().value_or(0);
        if (error || port < 1 || port > 65535 || (mode != "TCP Client" && mode != "TCP Server")) {
            service::common::fail(15002, "TCP 参数无效", 400);
        }
    } else {
        service::common::fail(15002, "传输类型无效", 400);
    }
}

bool LinkService::isIpv4(std::string_view value) {
    return service::utils::network::parseIpv4(value).has_value();
}

DebugIdleKeys LinkService::debugKeys(std::string_view id) {
    return { entities::debugLeaseKey(id), entities::debugWatchKey(id) };
}

ruvia::db_expr LinkService::displayName() {
    static constexpr std::string_view kNodeAlias = "edge_link_node";
    ruvia::db_query node;
    node.select(ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(service::edge_node::entities::EdgeNodeEntity::column<"name">().with_alias(kNodeAlias).to_expr(), ruvia::db_expr::value("")), ruvia::db_expr::null_if(service::edge_node::entities::EdgeNodeEntity::column<"hostname">().with_alias(kNodeAlias).to_expr(), ruvia::db_expr::value("")), service::edge_node::entities::EdgeNodeEntity::column<"imei">().with_alias(kNodeAlias).to_expr() }))
        .from(service::edge_node::entities::EdgeNodeEntity::table_name(), kNodeAlias)
        .where(service::edge_node::entities::EdgeNodeEntity::column<"id">().with_alias(kNodeAlias).to_expr() == entities::LinkEntity::column<"edge_node_id">().to_expr());
    return ruvia::db_expr::case_when({ { entities::LinkEntity::column<"execution">() == "edge", ruvia::db_expr::call("concat", { ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(node), ruvia::db_expr::value("边缘节点") }), sql::text(" · "), entities::LinkEntity::column<"protocol">().to_expr() }) } }, entities::LinkEntity::column<"name">().to_expr());
}

std::optional<ruvia::db_expr> LinkService::uuidList(const std::vector<std::string>& ids) {
    std::vector<ruvia::db_expr> values;
    for (const auto& id : ids) {
        if (ruvia::uuid::try_parse(id)) {
            values.push_back(ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        }
    }
    if (values.empty()) {
        return std::nullopt;
    }
    return ruvia::db_expr::list(values);
}

std::string LinkService::jsonFieldText(const ruvia::json_value& object, std::string_view key, std::string_view fallback) {
    if (const auto s = object.get<ruvia::string>(key).take_value()) {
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

void LinkService::fillEndpointFromJson(LinkEndpointDto& endpoint, const ruvia::json_value& parsed) {
    endpoint.set<"transport">(jsonFieldText(parsed, "transport"));
    endpoint.set<"interfaceName">(jsonFieldText(parsed, "interface"));
    endpoint.set<"baudRate">(toInt(jsonFieldText(parsed, "baud_rate", "9600")));
    endpoint.set<"dataBits">(toInt(jsonFieldText(parsed, "data_bits", "8")));
    endpoint.set<"stopBits">(toInt(jsonFieldText(parsed, "stop_bits", "1")));
    endpoint.set<"parity">(jsonFieldText(parsed, "parity", "none"));
    endpoint.set<"rs485">(jsonFieldText(parsed, "rs485", "false") == "true");
}

std::map<std::string, std::string, std::less<>> LinkService::extractStoredMqttPasswords(std::string_view endpointJson) {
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
            if (const auto p = mqttVal->get<ruvia::string>("password").take_value(); p && !p->view().empty()) {
                result.insert_or_assign(targetId, std::string(p->view()));
            }
        }
        return true;
    });
    return result;
}

ruvia::boxed_array<LinkTargetDto> LinkService::loadTargetsFromJson(const ruvia::json_value& parsed, const entities::LinkRuntimeRecord& runtime) {
    ruvia::boxed_array<LinkTargetDto> result{};
    const auto targetsVal = parsed.get<ruvia::json_value>("targets").take_value();
    if (!targetsVal || !targetsVal->is_array()) {
        return result;
    }
    (void)targetsVal->for_each_element([&](const ruvia::json_value& entry) {
        if (!entry.is_object()) {
            return true;
        }
        const auto targetId = jsonFieldText(entry, "id");
        const auto prefix = "target:" + targetId + ':';
        RuntimeDto targetRuntime{};
        targetRuntime.set<"state">(runtime.text(prefix + "state", "stopped"))
            .set<"reason">(runtime.text(prefix + "reason"))
            .set<"error">(runtime.text(prefix + "error"));
        const auto lastActivityAt = runtime.integer(prefix + "last_activity_at_ms");
        if (lastActivityAt > 0) {
            targetRuntime.set<"lastActivityAt">(
                service::common::utcTimestampFromMilliseconds(lastActivityAt)
            );
        }
        auto& target = result.emplace_back();
        if (const auto mqttVal = entry.get<ruvia::json_value>("mqtt").take_value(); mqttVal && mqttVal->is_object()) {
            MqttConnectionDto mqtt{};
            mqtt.set<"clientId">(jsonFieldText(*mqttVal, "clientId"));
            if (const auto u = mqttVal->get<ruvia::string>("username").take_value()) {
                mqtt.set<"username">(u->view());
            }
            const auto p = mqttVal->get<ruvia::string>("password").take_value();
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
            .set<"runtime">(std::move(targetRuntime));
        return true;
    });
    return result;
}

int LinkService::runtimeStateRank(std::string_view state, std::string_view reason) {
    if (reason == "target_owned") {
        return -1;
    }
    if (state == "connected") {
        return 6;
    }
    if (state == "listening") {
        return 5;
    }
    if (state == "reconnecting") {
        return 4;
    }
    if (state == "connecting") {
        return 3;
    }
    if (state == "error") {
        return 2;
    }
    if (state == "idle") {
        return 1;
    }
    return 0;
}

void LinkService::mergeRuntimeState(entities::LinkRuntimeRecord& aggregate, const entities::LinkRuntimeRecord& worker, const std::string& prefix) {
    const auto stateKey = prefix + "state";
    const auto reasonKey = prefix.empty() ? "state_reason" : prefix + "reason";
    const auto updatedKey = prefix + "updated_at_ms";
    const auto rank = runtimeStateRank(worker.text(stateKey), worker.text(reasonKey));
    const auto currentRank = runtimeStateRank(aggregate.text(stateKey), aggregate.text(reasonKey));
    if (aggregate.fields.contains(stateKey) &&
        (rank < currentRank || (rank == currentRank && worker.integer("updated_at_ms") <= aggregate.integer(updatedKey)))) {
        return;
    }

    // 状态、原因、错误和活动时间必须来自同一份 Worker 快照。
    aggregate.fields[stateKey] = worker.text(stateKey, "stopped");
    aggregate.fields[reasonKey] = worker.text(reasonKey);
    aggregate.fields[prefix + "error"] = worker.text(prefix + "error");
    aggregate.fields[prefix + "last_activity_at_ms"] = worker.text(prefix + "last_activity_at_ms", "0");
    aggregate.fields[updatedKey] = worker.text("updated_at_ms", "0");
}

void LinkService::normalizeStandbyState(entities::LinkRuntimeRecord& status, const std::string& prefix) {
    const auto reasonKey = prefix.empty() ? "state_reason" : prefix + "reason";
    if (status.text(reasonKey) != "target_owned") {
        return;
    }
    // 尚未收到持有者快照时显示连接中，内部认领竞争不代表目标连接失败。
    status.fields[prefix + "state"] = "connecting";
    status.fields[reasonKey].clear();
    status.fields[prefix + "error"].clear();
}

std::int64_t LinkService::toInt(std::string_view value) {
    return static_cast<std::int64_t>(
        service::utils::parseInt64(std::optional<std::string_view>{ value }).value_or(0)
    );
}

std::string LinkService::parsePublicIp(std::string_view body) {
    std::string value(body);
    const auto first = value.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) {
        return {};
    }
    const auto last = value.find_last_not_of(" \t\r\n");
    value = value.substr(first, last - first + 1);
    if (value.size() > 64 ||
        !std::all_of(value.begin(), value.end(), [](const unsigned char character) {
            return std::isxdigit(character) || character == '.' || character == ':';
        })) {
        return {};
    }
    return value;
}

} // namespace service::link
