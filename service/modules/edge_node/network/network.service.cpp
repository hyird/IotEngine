#include "service/modules/edge_node/network/network.service.h"

#include <array>
#include <cstdint>
#include <edge.pb.h>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>

#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/expression.internal.h"
#include "service/modules/edge_node/network/network.internal.h"
#include "service/modules/edge_node/operations/operations.service.h"
#include "service/modules/system/outbox/outbox.service.h"

namespace service::edge_node {

namespace module_pb = ::iot::edge::v1;

namespace {

using Type = ruvia::db_data_type;

bool ipv4(std::string_view input, std::uint32_t& output) {
    output = 0;
    for (int part = 0; part < 4; ++part) {
        const auto dot = input.find('.');
        const auto token = input.substr(0, dot);
        const auto value = ruvia::parse_integer<unsigned>(token);
        if (!value || *value > 255 || (token.size() > 1 && token.front() == '0')) {
            return false;
        }
        output = (output << 8U) | *value;
        if (part == 3) {
            return dot == std::string_view::npos;
        }
        if (dot == std::string_view::npos) {
            return false;
        }
        input.remove_prefix(dot + 1);
    }
    return false;
}

void validateStaticNetwork(std::string_view ipText, std::uint32_t prefix, std::string_view gatewayText) {
    std::uint32_t address{};
    if (!ipv4(ipText, address) || prefix == 0 || prefix > 30) {
        service::common::fail(17003, "静态 IPv4 地址或前缀长度无效", 400);
    }
    const auto mask = 0xffffffffU << (32U - prefix);
    const auto host = address & ~mask;
    if (host == 0 || host == ~mask) {
        service::common::fail(17003, "静态 IPv4 不能是网络地址或广播地址", 400);
    }
    if (!gatewayText.empty()) {
        std::uint32_t gateway{};
        if (!ipv4(gatewayText, gateway) || (gateway & mask) != (address & mask) ||
            gateway == address || (gateway & ~mask) == 0 || (gateway & ~mask) == ~mask) {
            service::common::fail(17003, "网关必须是同网段内不同的合法主机地址", 400);
        }
    }
}

std::vector<std::string> bridgePorts(std::string_view json) {
    std::vector<std::string> ports;
    if (const auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(json); parsed.has_value()) {
        ports.reserve(parsed.value().size());
        for (const auto& entry : parsed.value()) {
            ports.emplace_back(entry.view());
        }
    }
    return ports;
}

ruvia::task<std::unordered_set<std::string>> manageableInterfaces(service::middleware::RequestContext& c, std::string_view nodeId) {
    auto queryBuilder = db(c).repository<entities::EdgeNodeInterfaceEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeInterfaceEntity::column<"name">().select() }).where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"name">()) != ruvia::db_expr::value("lo").cast(Type::text)).and_where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"is_bridge">()).is_false());
    auto ifaceNames = co_await queryBuilder.get_scalars<std::string>();
    std::unordered_set<std::string> result;
    result.reserve(ifaceNames.size());
    for (auto& name : ifaceNames) {
        result.emplace(std::move(name));
    }
    co_return result;
}

void validateNetworkConfig(
    std::string_view name,
    std::string_view mode,
    std::string_view device,
    bool bridge,
    const std::optional<ruvia::model_array<ruvia::model_string>>& ports,
    std::string_view ip,
    std::uint32_t prefix,
    std::string_view gateway,
    const std::unordered_set<std::string>& available,
    std::unordered_set<std::string>& selected
) {
    if (name.size() > 15 || (bridge && name.size() > 12)) {
        service::common::fail(
            17003,
            bridge ? "网桥逻辑名称不能超过 12 个字符"
                   : "逻辑接口名称不能超过 15 个字符",
            400
        );
    }
    if (mode != "dhcp" && mode != "static") {
        service::common::fail(17003, "地址模式只支持 DHCP 或静态 IPv4", 400);
    }

    const auto useDevice = [&](std::string_view value) {
        const std::string text(value);
        if (!available.contains(text)) {
            service::common::fail(
                17003,
                "网卡 " + text + " 不可管理、未上报或属于受保护的 4G 上联",
                400
            );
        }
        if (!selected.emplace(text).second) {
            service::common::fail(17003, "网卡 " + text + " 在同一请求中被重复占用", 400);
        }
    };

    if (bridge) {
        if (!device.empty()) {
            service::common::fail(17003, "网桥不能同时指定单一设备", 400);
        }
        if (!ports || ports->empty()) {
            service::common::fail(17003, "网桥至少需要一个成员网卡", 400);
        }
        for (const auto& port : *ports) {
            useDevice(port.view());
        }
    } else {
        if (device.empty()) {
            service::common::fail(17003, "非网桥接口必须选择一个网卡", 400);
        }
        if (ports && !ports->empty()) {
            service::common::fail(17003, "非网桥接口不能配置网桥成员", 400);
        }
        useDevice(device);
    }

    if (mode == "static") {
        validateStaticNetwork(ip, prefix, gateway);
    } else if (!ip.empty() || prefix != 0 || !gateway.empty()) {
        service::common::fail(17003, "DHCP 接口不能携带静态 IPv4 配置", 400);
    }
}

ruvia::task<std::int64_t> requireNetworkManagement(
    service::middleware::RequestContext& c,
    std::string_view nodeId,
    bool requireUplink,
    bool requireSwitch
) {
    const auto capability = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">());
    auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "network_config", booleanText(ruvia::pg_expr::json_get_text(capability, "networkConfig")) }, { "network_config_version", safeBigInt(ruvia::pg_expr::json_get_text(capability, "networkConfigVersion"), 0) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid)).limit(1);
    if (requireUplink || requireSwitch) {
        queryBuilder.add_select({ { "managed_network", ruvia::pg_expr::json_get(capability, "managedNetwork") } });
    }
    const auto node = co_await queryBuilder.get_first<entities::NetworkCapability>();
    if (!node) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    if (node->get<"enrollment_status">() != "approved") {
        service::common::fail(17002, "边缘节点尚未批准注册", 409);
    }
    if (!node->get<"network_config">()) {
        service::common::fail(17004, "网络配置不可用", 409);
    }
    const auto version = node->get<"network_config_version">();
    if (version < 3) {
        service::common::fail(17004, "节点代理版本过旧，请先升级后再管理网络", 409);
    }
    if (requireUplink || requireSwitch) {
        if (version < service::message::edge::managed_network::kConfigVersion) {
            service::common::fail(17004, "节点代理版本过旧，请先升级后再使用网络预设", 409);
        }
        const auto managed = ruvia::parse_json<service::message::edge::managed_network::Capability>(node->is_null<"managed_network">() ? std::string_view{ "{}" } : std::string_view(node->get<"managed_network">()));
        if (requireUplink && (!managed.has_value() || !managed.value().get<"uplinkPreference">())) {
            service::common::fail(17004, "节点未报告上行优先级支持", 409);
        }
        if (requireSwitch && (!managed.has_value() || managed.value().get<"switchPorts">().empty())) {
            service::common::fail(17004, "节点未报告可用于交换机模式的端口", 409);
        }
    }
    co_return version;
}

ruvia::task<void> createNetworkTaskAndQueue(
    service::middleware::RequestContext& c,
    std::string_view nodeId,
    std::string_view taskId,
    std::string_view uplinkPreference,
    const module_pb::NetworkConfigRequest& request
) {
    using service::common::database::boolean;
    using service::common::database::text;
    std::array<ruvia::db_expr, 6> fields{
        text("interfaceCount"),
        ruvia::db_expr::value(request.interfaces_size()).cast(Type::big_int),
    };
    std::size_t fieldCount = 2;
    if (!uplinkPreference.empty()) {
        fields[fieldCount++] = text("uplinkPreference");
        fields[fieldCount++] = text(uplinkPreference);
    }
    if (request.switch_mode()) {
        fields[fieldCount++] = text("switchMode");
        fields[fieldCount++] = boolean(true);
    }
    const auto requestJson = ruvia::pg_expr::jsonb_build_object(std::span(fields).first(fieldCount));
    const std::array<std::string_view, 5> queryColumns{ entities::EdgeTaskEntity::column_name<"id">(), entities::EdgeTaskEntity::column_name<"node_id">(), entities::EdgeTaskEntity::column_name<"task_type">(), entities::EdgeTaskEntity::column_name<"request">(), entities::EdgeTaskEntity::column_name<"created_by">() };
    auto queryBuilder = db(c).repository<entities::EdgeTaskEntity>().insert_builder();
    ruvia::db_values_builder queryValues(queryColumns);
    queryValues.row({ ruvia::db_expr::value(taskId).cast(Type::uuid), ruvia::db_expr::value(nodeId).cast(Type::uuid), ruvia::db_expr::value("network"), requestJson, ruvia::db_expr::value(c.userId).cast(Type::uuid) });
    queryBuilder.insert_from(queryColumns, queryValues.query());
    (void)co_await queryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await EdgeOperationService::queueControl(c, nodeId, service::message::edge::NodeOperation::QueueNetwork, request);
}

} // namespace

ruvia::task<void> NetworkService::queueNetwork(service::middleware::RequestContext& c, std::string_view nodeId, const NetworkBody& body) {
    co_await EdgeAccessService::requireNodeAccess(c, nodeId, "write");
    const auto& configs = body.get<"interfaces">();
    const auto& preference = body.get<"uplinkPreference">();
    const bool switchMode = body.get<"switchMode">().value_or(false);
    if (configs.empty() && !preference && !switchMode) {
        service::common::fail(17003, "请至少选择一项网络配置", 400);
    }
    if ((preference || switchMode) && !configs.empty()) {
        service::common::fail(17003, "网络预设不能与手动接口配置同时提交", 400);
    }
    const auto networkConfigVersion = co_await requireNetworkManagement(c, nodeId, preference.has_value(), switchMode);
    std::unordered_set<std::string> available;
    std::unordered_map<std::string, std::vector<std::string>> existingNetworks;
    if (!configs.empty()) {
        available = co_await manageableInterfaces(c, nodeId);
        std::unordered_map<std::string, std::vector<std::string>> bridgeMembers;
        {
            auto bridgeBuilder = db(c).repository<entities::EdgeNodeInterfaceEntity>().query_builder();
            bridgeBuilder
                .select({
                    entities::EdgeNodeInterfaceEntity::column<"name">().select(),
                    { "bridge_ports", ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"bridge_ports">()), ruvia::db_expr::value("[]").cast(Type::jsonb) }).cast(Type::text) },
                })
                .where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid))
                .and_where(ruvia::db_expr::column(entities::EdgeNodeInterfaceEntity::column_name<"is_bridge">()).is_true());
            const auto bridgeRows = co_await bridgeBuilder.get_many();
            for (const auto& row : bridgeRows) {
                const auto& bridgeName = row.get<"name">();
                if (bridgeName.empty()) {
                    continue;
                }
                bridgeMembers.emplace(bridgeName, bridgePorts(row.get<"bridge_ports">()));
            }
        }
        auto existingBuilder = db(c).repository<entities::EdgeNodeNetworkEntity>().query_builder();
        existingBuilder
            .select({
                entities::EdgeNodeNetworkEntity::column<"name">().select(),
                entities::EdgeNodeNetworkEntity::column<"is_bridge">().select(),
                entities::EdgeNodeNetworkEntity::column<"device">().select(),
                { "bridge_ports", ruvia::db_expr::coalesce({ ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"bridge_ports">()), ruvia::db_expr::value("[]").cast(Type::jsonb) }).cast(Type::text) },
            })
            .where(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
        const auto rows = co_await existingBuilder.get_many();
        for (const auto& row : rows) {
            const auto& logicalName = row.get<"name">();
            if (logicalName.empty() || logicalName == "loopback") {
                continue;
            }
            const bool isBridge = row.get<"is_bridge">();
            const auto& dev = row.get<"device">();
            std::vector<std::string> ports;
            if (isBridge) {
                ports = bridgePorts(row.get<"bridge_ports">());
                if (ports.empty()) {
                    if (const auto found = bridgeMembers.find(dev.empty() ? "br-" + logicalName : dev); found != bridgeMembers.end()) {
                        ports = found->second;
                    }
                }
            } else if (!dev.empty()) {
                if (const auto found = bridgeMembers.find(dev); found != bridgeMembers.end() && !found->second.empty()) {
                    ports = found->second;
                } else {
                    ports.push_back(dev);
                }
            }
            existingNetworks.emplace(logicalName, std::move(ports));
        }
    }
    std::unordered_set<std::string> touchedOriginalNames;
    for (const auto& config : configs) {
        const std::string operation(config.get<"operation">().view());
        const std::string name(config.get<"name">().view());
        const std::string previousName =
            config.get<"previousName">() ? std::string(config.get<"previousName">()->view())
                                         : std::string{};
        if (operation == "delete") {
            touchedOriginalNames.insert(name);
        } else if (operation == "upsert") {
            touchedOriginalNames.insert(previousName.empty() ? name : previousName);
        }
    }
    std::unordered_set<std::string> names;
    std::unordered_set<std::string> previousNames;
    std::unordered_set<std::string> devices;
    for (const auto& [existingName, ports] : existingNetworks) {
        if (touchedOriginalNames.contains(existingName)) {
            continue;
        }
        for (const auto& port : ports) {
            devices.insert(port);
        }
    }
    const auto taskId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    module_pb::NetworkConfigRequest request;
    std::uint8_t requestId[16]{};
    if (!service::common::uuidBytes(taskId, requestId)) {
        service::common::fail(17010, "边缘命令编码失败", 500);
    }
    request.set_request_id(EdgeOperationService::binary(requestId, 16));
    if (preference) {
        request.set_uplink_preference(preference->view() == service::message::edge::managed_network::k4gFirst ? module_pb::NETWORK_UPLINK_4G_FIRST : module_pb::NETWORK_UPLINK_WIRED_FIRST);
    }
    if (switchMode) {
        request.set_switch_mode(true);
    }
    for (const auto& config : configs) {
        if (config.get<"operation">().view().empty()) {
            service::common::fail(17003, "网络接口操作不能为空", 400);
        }
        if (config.get<"name">().view().empty()) {
            service::common::fail(17003, "逻辑接口名称不能为空", 400);
        }
        const std::string operation(config.get<"operation">().view());
        const std::string name(config.get<"name">().view());
        if (operation != "upsert" && operation != "delete") {
            service::common::fail(17003, "网络接口操作只支持 upsert 或 delete", 400);
        }
        const std::string previousName =
            config.get<"previousName">() ? std::string(config.get<"previousName">()->view())
                                         : std::string{};
        if (!names.emplace(name).second) {
            service::common::fail(17003, "同一请求不能重复配置逻辑接口 " + name, 400);
        }
        if (name == "loopback") {
            service::common::fail(17003, "loopback 接口不允许远程修改", 400);
        }
        if (!previousName.empty()) {
            if (operation != "upsert" || previousName == name ||
                previousName == "loopback") {
                service::common::fail(17003, "原逻辑接口名称无效", 400);
            }
            if (!previousNames.emplace(previousName).second) {
                service::common::fail(
                    17003,
                    "同一请求不能重复修改原逻辑接口 " + previousName,
                    400
                );
            }
            if (existingNetworks.contains(name) && !touchedOriginalNames.contains(name)) {
                service::common::fail(17003, "逻辑接口 " + name + " 已存在", 400);
            }
        }
        const auto& dhcpServer = config.get<"dhcpServer">();
        if (dhcpServer.has_value()) {
            if (operation == "delete") {
                service::common::fail(17003, "删除接口时不能配置 DHCP 服务器", 400);
            }
            if (networkConfigVersion < kDhcpServerNetworkConfigVersion) {
                service::common::fail(17004, "节点代理版本过旧，请先升级后再配置 DHCP 服务器", 409);
            }
        }

        auto* item = request.add_interfaces();
        item->set_logical_name(name);
        if (operation == "delete") {
            item->set_operation(module_pb::NETWORK_CONFIG_DELETE);
        } else {
            item->set_operation(module_pb::NETWORK_CONFIG_UPSERT);
            item->set_previous_logical_name(previousName);
            const std::string mode =
                config.get<"mode">() ? std::string(config.get<"mode">()->view()) : std::string{};
            if (dhcpServer.value_or(false) && mode != "static") {
                service::common::fail(17003, "启用 DHCP 服务器需要静态 IPv4 地址", 400);
            }
            const std::string device = config.get<"device">()
                ? std::string(config.get<"device">()->view())
                : std::string{};
            const std::string ip =
                config.get<"ip">() ? std::string(config.get<"ip">()->view()) : std::string{};
            const std::string gateway =
                config.get<"gateway">() ? std::string(config.get<"gateway">()->view()) : std::string{};
            const bool bridge = config.get<"bridge">();
            const auto prefix =
                static_cast<std::uint32_t>(config.get<"prefixLength">());
            const auto& ports = config.get<"bridgePorts">();
            validateNetworkConfig(name, mode, device, bridge, ports, ip, prefix, gateway, available, devices);
            item->set_mode(mode == "static" ? module_pb::NETWORK_ADDRESS_STATIC : module_pb::NETWORK_ADDRESS_DHCP);
            item->set_bridge(bridge);
            item->set_device(device);
            item->set_name(bridge ? "br-" + name : device);
            if (ports) {
                for (const auto& port : *ports) {
                    item->add_bridge_ports(port.view());
                }
            }
            item->set_ip(ip);
            item->set_prefix_length(prefix);
            item->set_gateway(gateway);
            if (dhcpServer.has_value()) {
                item->set_dhcp_server(*dhcpServer);
            }
        }
    }
    const auto rollbackTimeoutSec = body.get<"rollbackTimeoutSec">();
    if (rollbackTimeoutSec < 30 || rollbackTimeoutSec > 300) {
        service::common::fail(17003, "回滚等待时间必须在 30 - 300 秒之间", 400);
    }
    request.set_rollback_timeout_sec(static_cast<std::uint32_t>(rollbackTimeoutSec));
    co_await createNetworkTaskAndQueue(c, nodeId, taskId, preference ? preference->view() : std::string_view{}, request);
}

} // namespace service::edge_node
