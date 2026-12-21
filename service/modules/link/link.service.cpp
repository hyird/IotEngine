#include "service/modules/link/link.service.h"

#include <algorithm>
#include <array>
#include <asio/ip/address.hpp>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <exception>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/http_client.h>

#include "service/common/advisory_lock.h"
#include "service/common/database.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/secret_key.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/link/link.error.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/json.h"
#include "service/utils/network.h"
#include "service/utils/number.h"
#include "service/utils/payload.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::link {

namespace {

namespace sql = service::common::database;

std::string required(const std::optional<ruvia::model_string>& value, std::string_view message) {
    if (!value || value->view().empty()) {
        service::common::fail(15002, message, 400);
    }
    return std::string(value->view());
}

const ruvia::model_array<LinkTargetBody>& requiredTargets(const LinkEndpointBody& endpoint) {
    if (!endpoint.get<"targets">()) {
        service::common::fail(15002, "目标列表不能为空", 400);
    }
    return *endpoint.get<"targets">();
}

void validateStatus(std::string_view status) {
    if (status != "enabled" && status != "disabled") {
        service::common::fail(15002, "状态无效", 400);
    }
}

void validateNodeId(std::string_view nodeId) {
    if (!ruvia::uuid::try_parse(nodeId)) {
        service::common::fail(15002, "节点 ID 无效", 400);
    }
}

bool isIpv4(std::string_view value) {
    return service::utils::network::parseIpv4(value).has_value();
}

void validateEdgeEndpoint(const LinkEndpointBody& endpoint, std::string_view protocol, std::string_view transport, std::string_view interfaceName) {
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
        const auto port = endpoint.get<"port">().value_or(0);
        if (!isIpv4(ip) || port < 1 || port > 65535 || (mode != "TCP Client" && mode != "TCP Server")) {
            service::common::fail(15002, "TCP 参数无效", 400);
        }
    } else {
        service::common::fail(15002, "传输类型无效", 400);
    }
}

void validateConfiguration(
    std::string_view mode,
    std::string_view protocol,
    std::string_view ip,
    std::int64_t port,
    const ruvia::model_array<LinkTargetBody>& targets,
    const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
) {
    if (mode != "TCP Server" && mode != "TCP Client") {
        service::common::fail(15003, "链路模式无效", 400);
    }
    if (protocol != "SL651" && protocol != "Modbus" && protocol != "S7" && protocol != "MC" && protocol != "FINS" && protocol != "DLT645" && protocol != "MQTT") {
        service::common::fail(15003, "协议无效", 400);
    }
    if (protocol == "SL651" && mode != "TCP Server") {
        service::common::fail(15003, "SL651 只支持 TCP Server 模式", 400);
    }
    if (protocol == "MQTT" && mode != "TCP Client") {
        service::common::fail(15003, "MQTT Client 只支持 TCP Client 模式", 400);
    }
    if (mode == "TCP Server") {
        if (ip != "0.0.0.0") {
            service::common::fail(15003, "TCP Server 监听 IP 必须是 0.0.0.0", 400);
        }
        if (port < 1 || port > 65535) {
            service::common::fail(15003, "TCP Server 必须配置有效的监听端口", 400);
        }
        if (!targets.empty()) {
            service::common::fail(15003, "TCP Server 不能配置目标地址", 400);
        }
        return;
    }
    if (!ip.empty() || port != 0) {
        service::common::fail(15003, "TCP Client 不能配置监听地址", 400);
    }
    if (targets.empty()) {
        service::common::fail(15003, "TCP Client 至少需要一个目标地址", 400);
    }
    std::set<std::string> ids;
    std::set<std::string> endpoints;
    for (const auto& target : targets) {
        const auto& mqtt = target.get<"mqtt">();
        if (protocol == "MQTT" && (!mqtt || mqtt->get<"clientId">().view().empty())) {
            service::common::fail(15003, "MQTT 目标必须配置 Client ID", 400);
        }
        const auto idView = target.get<"id">().view();
        const bool hasSubmittedPassword = mqtt && mqtt->get<"password">() && !mqtt->get<"password">()->view().empty();
        const bool preservesStoredPassword = mqtt && !mqtt->is_present<"password">() && existingPasswords != nullptr && [&] {
            const auto found = existingPasswords->find(idView);
            return found != existingPasswords->end() && !found->second.empty();
        }();
        if ((hasSubmittedPassword || preservesStoredPassword) &&
            (!mqtt->get<"username">() || mqtt->get<"username">()->view().empty())) {
            service::common::fail(15003, "MQTT 密码需要同时配置用户名", 400);
        }
        const auto id = std::string(target.get<"id">().view());
        const auto name = std::string(target.get<"name">().view());
        const auto targetIp = std::string(target.get<"ip">().view());
        const auto targetPort = static_cast<std::int64_t>(target.get<"port">());
        const auto targetStatus = target.get<"status">() ? std::string(target.get<"status">()->view()) : "enabled";
        if (targetStatus != "enabled" && targetStatus != "disabled") {
            service::common::fail(15003, "目标状态无效", 400);
        }
        const auto brokerHost = [&] {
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
        };
        if (name.empty() || !(protocol == "MQTT" ? brokerHost() : isIpv4(targetIp)) || targetPort < 1 || targetPort > 65535) {
            service::common::fail(15003, "目标地址配置无效", 400);
        }
        if (!ids.emplace(id).second) {
            service::common::fail(15004, "同一链路内目标 ID 不能重复", 409);
        }
        if (!endpoints.emplace(targetIp + ":" + std::to_string(targetPort)).second) {
            service::common::fail(15004, "同一链路内目标地址不能重复", 409);
        }
    }
}

DebugIdleKeys debugKeys(std::string_view id) {
    return { entities::debugLeaseKey(id), entities::debugWatchKey(id) };
}

ruvia::db_expr displayName() {
    static constexpr std::string_view kNodeAlias = "edge_link_node";
    ruvia::db_query node;
    node.select(ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(service::edge_node::entities::EdgeNodeEntity::column<"name">(kNodeAlias).to_expr(), ruvia::db_expr::value("")), ruvia::db_expr::null_if(service::edge_node::entities::EdgeNodeEntity::column<"hostname">(kNodeAlias).to_expr(), ruvia::db_expr::value("")), service::edge_node::entities::EdgeNodeEntity::column<"imei">(kNodeAlias).to_expr() }))
        .from(service::edge_node::entities::EdgeNodeEntity::table_name(), kNodeAlias)
        .where(service::edge_node::entities::EdgeNodeEntity::column<"id">(kNodeAlias) == entities::LinkEntity::column<"edge_node_id">());
    return ruvia::db_expr::case_when({ { entities::LinkEntity::column<"execution">() == "edge", ruvia::db_expr::call("concat", { ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(node), ruvia::db_expr::value("边缘节点") }), sql::text(" · "), entities::LinkEntity::column<"protocol">().to_expr() }) } }, entities::LinkEntity::column<"name">().to_expr());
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

int runtimeStateRank(std::string_view state, std::string_view reason) {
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

void mergeRuntimeState(entities::LinkRuntimeRecord& aggregate, const entities::LinkRuntimeRecord& worker, const std::string& prefix = {}) {
    const auto stateKey = prefix + "state";
    const auto reasonKey = prefix.empty() ? "state_reason" : prefix + "reason";
    const auto updatedKey = prefix + "updated_at_ms";
    const auto rank = runtimeStateRank(worker.text(stateKey), worker.text(reasonKey));
    const auto currentRank = runtimeStateRank(aggregate.text(stateKey), aggregate.text(reasonKey));
    if (aggregate.fields.contains(stateKey) &&
        (rank < currentRank || (rank == currentRank && worker.integer("updated_at_ms") <= aggregate.integer(updatedKey)))) {
        return;
    }
    aggregate.fields[stateKey] = worker.text(stateKey, "stopped");
    aggregate.fields[reasonKey] = worker.text(reasonKey);
    aggregate.fields[prefix + "error"] = worker.text(prefix + "error");
    aggregate.fields[prefix + "last_activity_at_ms"] = worker.text(prefix + "last_activity_at_ms", "0");
    aggregate.fields[updatedKey] = worker.text("updated_at_ms", "0");
}

void normalizeStandbyState(entities::LinkRuntimeRecord& status, const std::string& prefix = {}) {
    const auto reasonKey = prefix.empty() ? "state_reason" : prefix + "reason";
    if (status.text(reasonKey) != "target_owned") {
        return;
    }
    status.fields[prefix + "state"] = "connecting";
    status.fields[reasonKey].clear();
    status.fields[prefix + "error"].clear();
}

std::string parsePublicIp(std::string_view body) {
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

template <typename Context>
ruvia::task<bool> edgeDebugNodeAvailable(Context& c, std::string_view nodeId) {
    if (!ruvia::uuid::try_parse(nodeId)) {
        co_return false;
    }
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto query = db(c).template repository<Node>().query_builder();
    query.where(Node::column<"id">() == nodeId && Node::column<"enrollment_status">() == "approved")
        .and_where(ruvia::pg_column<Node, "capability">().json_text_equals("deviceConfig", "true"));
    co_return co_await query.get_exists();
}

ruvia::task<void> requireEdgeDebugNode(service::middleware::RequestContext& c, std::string_view nodeId) {
    if (!co_await edgeDebugNodeAvailable(c, nodeId)) {
        service::common::fail(15009, "节点未批准或不支持链路调试配置", 409);
    }
}

auto linkSelect(ruvia::db_executor database) {
    const auto endpoint = entities::LinkEntity::column<"endpoint">().to_expr();
    const auto endpointPort = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "port"), ruvia::db_expr::value("")), ruvia::db_expr::value("0") });
    auto queryBuilder = database.repository<entities::LinkEntity>().query_builder();
    queryBuilder.select({ { "id", sql::text(entities::LinkEntity::column<"id">().to_expr()) }, { "name", displayName() }, entities::LinkEntity::column<"protocol">().select(), { "mode", ruvia::pg_expr::json_get_text(endpoint, "mode") }, { "ip", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(endpoint, "ip"), ruvia::db_expr::value("") }) }, { "port", endpointPort }, entities::LinkEntity::column<"status">().select(), { "created_by", sql::text(entities::LinkEntity::column<"created_by">().to_expr()) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::LinkEntity::column<"created_at">().to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::LinkEntity::column<"updated_at">().to_expr() }) }, entities::LinkEntity::column<"execution">().select(), entities::LinkEntity::column<"edge_node_id">().coalesce_text(), entities::LinkEntity::column<"debug_enabled">().select(), { "endpoint", endpoint.cast(ruvia::db_data_type::text) } });
    return queryBuilder;
}

template <typename Database>
auto expiredDebugQuery(Database&& database, std::string_view id) {
    auto query = database.template repository<entities::LinkEntity>().query_builder();
    query.select({ entities::LinkEntity::column<"debug_enabled">().select(), { "created_by", entities::LinkEntity::column<"created_by">().to_expr().cast(ruvia::db_data_type::text) }, entities::LinkEntity::column<"edge_node_id">().coalesce_text() })
        .where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null());
    return query;
}

void applyFilters(auto& target, const std::optional<std::string>& keyword, const std::optional<std::string>& mode, const std::optional<std::string>& protocol, const std::optional<std::string>& status) {
    target.where(entities::LinkEntity::column<"deleted_at">().is_null());
    static constexpr std::string_view kDeviceAlias = "linked_device";
    ruvia::db_query devices;
    devices.select(ruvia::db_expr::value(1)).from(service::device::entities::DeviceEntity::table_name(), kDeviceAlias).where(service::device::entities::DeviceEntity::column<"link_id">(kDeviceAlias) == entities::LinkEntity::column<"id">()).and_where(service::device::entities::DeviceEntity::column<"deleted_at">(kDeviceAlias).to_expr().is_null());
    target.and_where((entities::LinkEntity::column<"execution">() == "collector") || ruvia::db_predicate::exists(devices));

    if (keyword && !keyword->empty()) {
        target.and_where(ruvia::pg_expr::ilike(displayName(), "%" + *keyword + "%"));
    }
    if (mode && !mode->empty()) {
        target.and_where(ruvia::pg_column<entities::LinkEntity, "endpoint">().json_text_equals("mode", *mode));
    }
    if (protocol && !protocol->empty()) {
        target.and_where(entities::LinkEntity::column<"protocol">() == *protocol);
    }
    if (status && !status->empty()) {
        target.and_where(entities::LinkEntity::column<"status">() == *status);
    }
}

ruvia::task<std::vector<entities::LinkRuntimeRecord>> loadRuntimeStatusBatch(service::middleware::RequestContext& c, std::span<const entities::LinkDetails> rows) {
    std::vector<entities::LinkRuntimeRecord> statuses(rows.size());
    static const ruvia::redis_script script{ R"lua(
local slots = tonumber(ARGV[1])
local res = {}
for i = 1, #KEYS do
    local owner = redis.call('GET', KEYS[i])
    if owner then
        local entries = {}
        local prefix = ARGV[i + 1]
        for w = 0, slots - 1 do
            local key = prefix .. owner .. ':' .. w
            local h = redis.call('HGETALL', key)
            if #h > 0 then
                entries[#entries + 1] = { key, h }
            end
        end
        res[i] = entries
    else
        res[i] = {}
    end
end
return res
)lua" };
    try {
        const auto configuredCollectors = c.env().get<std::size_t>("COLLECTOR_WORKERS").value_or(0);
        const auto fallbackSlots = std::max<unsigned>(std::thread::hardware_concurrency(), 8U);
        const auto workerSlots = std::clamp<std::size_t>(std::max<std::size_t>(configuredCollectors, fallbackSlots), 8, 64);

        std::vector<std::string> ownerKeys;
        std::vector<std::string> prefixes;
        ownerKeys.reserve(rows.size());
        prefixes.reserve(rows.size());
        std::vector<std::string_view> keys;
        keys.reserve(rows.size());
        std::vector<std::string_view> args;
        const auto slotsText = std::to_string(workerSlots);
        args.reserve(rows.size() + 1);
        args.push_back(slotsText);

        for (const auto& row : rows) {
            const auto& id = row.get<"id">();
            keys.push_back(ownerKeys.emplace_back(service::message::collector::linkOwnerKey(id)));
            args.push_back(prefixes.emplace_back(service::message::collector::linkRuntimePrefix(id)));
        }

        const auto reply = co_await redis(c).eval_script(script, keys, args);
        if (reply.kind() != ruvia::redis_value::kind_type::array) {
            co_return statuses;
        }
        const auto& perLink = reply.array();
        for (std::size_t index = 0; index < perLink.size() && index < statuses.size(); ++index) {
            if (perLink[index].kind() != ruvia::redis_value::kind_type::array) {
                continue;
            }
            std::map<std::string, entities::LinkRuntimeRecord> orderedWorkers;
            for (const auto& entry : perLink[index].array()) {
                if (entry.kind() != ruvia::redis_value::kind_type::array || entry.array().size() != 2) {
                    continue;
                }
                const auto& keyVal = entry.array()[0];
                const auto& hashVal = entry.array()[1];
                if (!keyVal.is_string() || hashVal.kind() != ruvia::redis_value::kind_type::array) {
                    continue;
                }
                entities::LinkRuntimeRecord worker;
                const auto& values = hashVal.array();
                for (std::size_t k = 0; k + 1 < values.size(); k += 2) {
                    if (!values[k].is_string() || !values[k + 1].is_string()) {
                        continue;
                    }
                    worker.fields.insert_or_assign(std::string(values[k].string()), std::string(values[k + 1].string()));
                }
                orderedWorkers.emplace(std::string(keyVal.string()), std::move(worker));
            }
            if (orderedWorkers.empty()) {
                continue;
            }
            auto& status = statuses[index];
            std::int64_t connectionCount = 0;
            std::int64_t lastActivityAt = 0;
            std::string clients;
            std::set<std::string> targetPrefixes;
            for (const auto& [_, worker] : orderedWorkers) {
                connectionCount += worker.integer("connection_count");
                lastActivityAt = std::max(lastActivityAt, worker.integer("last_activity_at_ms"));
                const auto endpoints = worker.text("remote_endpoints");
                std::size_t start = 0;
                while (start < endpoints.size()) {
                    const auto end = endpoints.find(',', start);
                    if (!clients.empty()) {
                        clients.push_back('\n');
                    }
                    clients.append(endpoints, start, end == std::string::npos ? std::string::npos : end - start);
                    if (end == std::string::npos) {
                        break;
                    }
                    start = end + 1;
                }
                mergeRuntimeState(status, worker);
                for (const auto& [name, value] : worker.fields) {
                    if (!name.starts_with("target:") || !name.ends_with(":state")) {
                        continue;
                    }
                    const auto prefix = name.substr(0, name.size() - 5);
                    targetPrefixes.insert(prefix);
                    mergeRuntimeState(status, worker, prefix);
                }
            }
            normalizeStandbyState(status);
            for (const auto& prefix : targetPrefixes) {
                normalizeStandbyState(status, prefix);
            }
            status.fields["connection_count"] = std::to_string(connectionCount);
            status.fields["clients"] = std::move(clients);
            status.fields["last_activity_at_ms"] = std::to_string(lastActivityAt);
        }
    } catch (const std::exception&) {
    }
    co_return statuses;
}

ruvia::task<void> fillMany(service::middleware::RequestContext& c, ruvia::model_boxed_array<LinkItemDto>& out, std::span<const entities::LinkDetails> rows) {
    if (rows.empty()) {
        co_return;
    }
    const auto runtimes = co_await loadRuntimeStatusBatch(c, rows);
    for (std::size_t rowIndex = 0; rowIndex < rows.size(); ++rowIndex) {
        const auto& row = rows[rowIndex];
        const auto& runtime = runtimes[rowIndex];
        auto& item = out.emplace_back();

        ruvia::model_boxed_array<ruvia::model_string> clients{};
        const auto clientText = runtime.text("clients");
        std::size_t start = 0;
        while (start < clientText.size()) {
            const auto end = clientText.find('\n', start);
            clients.emplace_back(clientText.substr(start, end == std::string::npos ? std::string::npos : end - start));
            if (end == std::string::npos) {
                break;
            }
            start = end + 1;
        }
        RuntimeDto runtimeDto{};
        runtimeDto.set<"state">(runtime.text("state", "stopped"));
        runtimeDto.set<"reason">(runtime.text("state_reason"));
        runtimeDto.set<"error">(runtime.text("error"));
        runtimeDto.set<"clientCount">(runtime.integer("connection_count"));
        runtimeDto.set<"clients">(std::move(clients));
        const auto lastActivityAt = runtime.integer("last_activity_at_ms");
        if (lastActivityAt > 0) {
            runtimeDto.set<"lastActivityAt">(service::common::utcTimestampFromMilliseconds(lastActivityAt));
        }
        const auto& execution = row.get<"execution">();
        item.set<"id">(row.get<"id">());
        item.set<"name">(row.get<"name">());
        item.set<"protocol">(row.get<"protocol">());
        item.set<"status">(row.get<"status">());
        item.set<"runtime">(std::move(runtimeDto));
        item.set<"createdBy">(row.get<"created_by">());
        item.set<"createdAt">(row.get<"created_at">());
        item.set<"updatedAt">(row.get<"updated_at">());
        item.set<"debugEnabled">(row.get<"debug_enabled">());
        item.set<"execution">(execution);
        item.set<"edgeNodeId">(row.get<"edge_node_id">());

        LinkEndpointDto endpoint{};
        endpoint.set<"mode">(row.is_null<"mode">() ? std::string_view{} : std::string_view(row.get<"mode">()));
        endpoint.set<"ip">(row.get<"ip">());
        endpoint.set<"port">(row.get<"port">());
        if (const auto parsed = ruvia::json_value::parse(row.get<"endpoint">()); parsed.has_value() && parsed.value().is_object()) {
            endpoint.set<"targets">(LinkService::loadTargetsFromJson(parsed.value(), runtime));
            if (execution == "edge") {
                fillEndpointFromJson(endpoint, parsed.value());
            }
        } else {
            endpoint.set<"targets">(ruvia::model_boxed_array<LinkTargetDto>{});
        }
        item.set<"endpoint">(std::move(endpoint));
    }
}

ruvia::task<void> ensureAvailable(service::middleware::RequestContext& c, const std::string& name, const std::string& mode, const std::string& ip, std::int64_t port, std::optional<std::string> excludedId) {
    const auto endpoint = entities::LinkEntity::column<"endpoint">().to_expr();
    const auto endpointPort = ruvia::pg_expr::json_get_text(endpoint, "port");
    const auto endpointPortText = ruvia::db_expr::coalesce({ endpointPort, ruvia::db_expr::value("") });
    const auto endpointPortIsInteger = ruvia::pg_expr::regex(endpointPortText, "^[0-9]{1,5}$");
    const auto safeEndpointPort = ruvia::db_expr::case_when({ { endpointPortIsInteger, ruvia::db_expr(endpointPort).cast(ruvia::db_data_type::integer) } }, ruvia::db_expr::value(0).cast(ruvia::db_data_type::integer));
    const auto nameTaken = entities::LinkEntity::column<"name">().to_expr() == ruvia::db_expr::value(name);
    auto queryBuilder = db(c).repository<entities::LinkEntity>().query_builder();
    queryBuilder.select({ { "value0", sql::integer(1) } }).where(entities::LinkEntity::column<"deleted_at">().is_null());
    if (mode == "TCP Server") {
        const auto serverAddress = entities::LinkEntity::column<"execution">() == "collector" &&
            ruvia::pg_expr::json_text_equals(endpoint, "mode", mode) &&
            ruvia::pg_expr::json_text_equals(endpoint, "ip", ip) && safeEndpointPort == ruvia::db_expr::value(port);
        queryBuilder.and_where(nameTaken || serverAddress);
    } else {
        queryBuilder.and_where(nameTaken);
    }
    if (excludedId) {
        queryBuilder.and_where(entities::LinkEntity::column<"id">().to_expr() != sql::uuid(*excludedId));
    }
    if (co_await queryBuilder.get_exists()) {
        service::common::fail(15005, "链路名称或监听地址已存在", 409);
    }
}

template <typename Builder>
ruvia::task<void> applyLinkScope(service::middleware::RequestContext& c, Builder& builder) {
    if (c.userId.empty()) {
        co_return;
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (actor.superadmin) {
        co_return;
    }
    const auto ownerMatch = entities::LinkEntity::column<"created_by">() == actor.userId;
    const auto directGrant = ruvia::db_expr::binary(
                                 entities::LinkEntity::column<"id">().to_expr().cast(ruvia::db_data_type::text),
                                 ruvia::db_binary_operator::in,
                                 ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "link", "read"))
    )
                                 .is_true();
    const auto edgeNodeGrant = ruvia::db_expr::binary(
                                   entities::LinkEntity::column<"edge_node_id">().to_expr().cast(ruvia::db_data_type::text),
                                   ruvia::db_binary_operator::in,
                                   ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))
    )
                                   .is_true();
    builder.and_where((ownerMatch || directGrant) || edgeNodeGrant);
}

template <typename Database>
ruvia::task<void> requireLinkAccess(Database& database, std::string_view userId, std::string_view linkId, std::string_view ownerId, std::string_view requiredAction, std::string_view edgeNodeId = {}) {
    if (userId == ownerId) {
        co_return;
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(database, userId);
    if (actor.superadmin) {
        co_return;
    }
    if (co_await service::auth::ResourceAcl::hasAccess(database, actor, "link", linkId, requiredAction)) {
        co_return;
    }
    if (!edgeNodeId.empty() && co_await service::auth::ResourceAcl::hasAccess(database, actor, "edge_node", edgeNodeId, requiredAction)) {
        co_return;
    }
    service::common::fail(15007, "没有链路操作权限", 403);
}

} // namespace

ruvia::task<LinkPageDataDto> LinkService::list(
    service::middleware::RequestContext& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string> keyword,
    std::optional<std::string> mode,
    std::optional<std::string> protocol,
    std::optional<std::string> status
) {
    page = std::max<std::int64_t>(1, page);
    pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
    auto countBuilder = db(c).repository<entities::LinkEntity>().query_builder();
    applyFilters(countBuilder, keyword, mode, protocol, status);
    co_await applyLinkScope(c, countBuilder);
    const auto total = static_cast<std::int64_t>(co_await countBuilder.get_count());

    auto query = linkSelect(db(c));
    applyFilters(query, keyword, mode, protocol, status);
    co_await applyLinkScope(c, query);
    query.order_by((entities::LinkEntity::column<"execution">() == "edge"), ruvia::order_direction::desc)
        .add_order_by(entities::LinkEntity::column<"id">().desc())
        .limit(static_cast<std::uint64_t>(pageSize))
        .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
    const auto rows = co_await query.get_many<entities::LinkDetails>();

    ruvia::model_boxed_array<LinkItemDto> links{};
    co_await fillMany(c, links, rows);
    LinkPageDataDto result{};
    result.set<"list">(std::move(links))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total == 0 ? 0 : (total + pageSize - 1) / pageSize);
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<LinkItemDto>> LinkService::listByIds(
    service::middleware::RequestContext& c,
    const std::vector<std::string>& ids,
    std::optional<std::string> keyword,
    std::optional<std::string> mode,
    std::optional<std::string> protocol,
    std::optional<std::string> status
) {
    ruvia::model_boxed_array<LinkItemDto> links{};
    auto query = linkSelect(db(c));
    const auto values = service::common::changeUuids(ids);
    if (values.empty()) {
        co_return links;
    }
    applyFilters(query, keyword, mode, protocol, status);
    co_await applyLinkScope(c, query);
    query.and_where(entities::LinkEntity::column<"id">().in(values));
    const auto rows = co_await query.get_many<entities::LinkDetails>();
    co_await fillMany(c, links, rows);
    co_return links;
}

ruvia::task<std::vector<std::string>> LinkService::linksOfDevices(
    service::middleware::RequestContext& c,
    const std::vector<std::string>& deviceIds
) {
    const auto values = service::common::changeUuids(deviceIds);
    if (values.empty()) {
        co_return std::vector<std::string>{};
    }
    auto queryBuilder = db(c).repository<service::device::entities::DeviceEntity>().query_builder();
    queryBuilder.select({ { "link_id", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">()).cast(ruvia::db_data_type::text) } }).distinct().where(service::device::entities::DeviceEntity::column<"id">().in(values));
    co_return co_await queryBuilder.get_scalars<std::string>();
}

ruvia::task<LinkItemDto> LinkService::detail(service::middleware::RequestContext& c, std::string_view id) {
    auto query = linkSelect(db(c));
    query.where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null());
    const auto row = co_await query.get_first<entities::LinkDetails>();
    if (!row) {
        service::common::fail(15001, "链路不存在", 404);
    }
    ruvia::model_boxed_array<LinkItemDto> items{};
    co_await fillMany(c, items, std::span(&*row, 1));
    if (!c.userId.empty()) {
        const auto ownerId = items.front().get<"createdBy">() ? items.front().get<"createdBy">()->view() : std::string_view{};
        const auto edgeNodeId = items.front().get<"edgeNodeId">() ? items.front().get<"edgeNodeId">()->view() : std::string_view{};
        co_await requireLinkAccess(c, c.userId, id, ownerId, "read", edgeNodeId);
    }
    co_return std::move(items.front());
}

LinkEnumsDto LinkService::enums() {
    LinkEnumsDto result{};
    ruvia::model_boxed_array<ruvia::model_string> modes{};
    modes.emplace_back("TCP Server");
    modes.emplace_back("TCP Client");
    ruvia::model_boxed_array<ruvia::model_string> protocols{};
    protocols.emplace_back("SL651");
    protocols.emplace_back("Modbus");
    protocols.emplace_back("S7");
    protocols.emplace_back("MC");
    protocols.emplace_back("FINS");
    protocols.emplace_back("DLT645");
    protocols.emplace_back("MQTT");
    ruvia::model_boxed_array<ruvia::model_string> statuses{};
    statuses.emplace_back("enabled");
    statuses.emplace_back("disabled");
    result.set<"modes">(std::move(modes))
        .set<"protocols">(std::move(protocols))
        .set<"statuses">(std::move(statuses));
    return result;
}

ruvia::task<std::string> LinkService::publicIp(service::middleware::RequestContext& c) {
    auto& cache = c.worker_state<PublicIpCache>();
    const auto now = std::chrono::steady_clock::now();
    if (!cache.ip.empty() && now - cache.cachedAt < std::chrono::minutes(5)) {
        co_return cache.ip;
    }
    try {
        auto responseResult = co_await c.http_client("link-public-ip").get("/").set_header("Accept", "text/plain").redirects(0).send();
        if (responseResult && responseResult->status().value() == 200) {
            auto response = std::move(*responseResult);
            auto bodyResult = co_await response.bytes(64U * 1024U);
            if (bodyResult) {
                const auto resolved = parsePublicIp(bodyResult->text());
                if (!resolved.empty()) {
                    cache.ip = resolved;
                    cache.cachedAt = std::chrono::steady_clock::now();
                }
            }
        }
    } catch (const ruvia::http_client_error& error) {
        if (error.code() != ruvia::http_client_errc::not_configured) {
            throw;
        }
    }
    co_return cache.ip;
}

ruvia::task<void> LinkService::create(service::middleware::RequestContext& c, const SaveLinkBody& body) {
    if (body.get<"execution">() && body.get<"execution">()->view() == "edge") {
        service::common::fail(15002, "边缘连接参数请在设备表单中配置", 400);
    }
    const auto name = std::string(body.get<"name">().view());
    const auto protocol = std::string(body.get<"protocol">().view());
    const auto& endpoint = body.get<"endpoint">();
    const auto mode = required(endpoint.get<"mode">(), "链路模式不能为空");
    const auto ip = endpoint.get<"ip">() ? std::string(endpoint.get<"ip">()->view()) : "";
    const auto port = endpoint.get<"port">() ? static_cast<std::int64_t>(*endpoint.get<"port">()) : 0;
    const auto status = body.get<"status">() ? std::string(body.get<"status">()->view()) : "enabled";
    validateStatus(status);
    const auto& targets = requiredTargets(endpoint);
    validateConfiguration(mode, protocol, ip, port, targets);
    co_await ensureAvailable(c, name, mode, ip, port, std::nullopt);
    const auto id = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    const auto endpointJson = serializeEndpoint(mode, ip, port, targets, service::common::masterSecretKey(c), id);
    co_await db(c).in_transaction([&c, &id, &name, &protocol, &endpointJson, &status](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        entities::LinkEntity link;
        link.set<"id">(id);
        link.set<"name">(name);
        link.set<"protocol">(protocol);
        link.set<"endpoint">(endpointJson);
        link.set<"status">(status);
        link.set<"created_by">(c.userId);
        link.set<"execution">("collector");
        (void)co_await transaction.repository<entities::LinkEntity>().insert(link);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "link",
            id
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "created", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<ruvia::model_boxed_array<LinkDebugAcquisitionDto>> LinkService::debugPackets(service::middleware::RequestContext& c, std::string_view id) {
    const auto link = co_await detail(c, id);
    const auto ownerId = link.get<"createdBy">() ? link.get<"createdBy">()->view() : std::string_view{};
    const auto edgeNodeId = link.get<"edgeNodeId">() ? link.get<"edgeNodeId">()->view() : std::string_view{};
    co_await requireLinkAccess(c, c.userId, id, ownerId, "control", edgeNodeId);
    auto leaseBuilder = db(c).repository<entities::LinkEntity>().query_builder();
    leaseBuilder.select({ entities::LinkEntity::column<"debug_enabled">().select() }).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null());
    if ((co_await leaseBuilder.get_scalar<bool>()).value_or(false)) {
        co_await DebugIdle::touch(redis(c), debugKeys(id));
    }
    co_return co_await readDebugPackets(c, service::message::packet_log::linkIndexKey(id));
}

ruvia::task<ruvia::redis_value> LinkService::evalDebugPackets(ruvia::redis_executor redisExec, std::string_view indexKey) {
    static const ruvia::redis_script readPackets{ R"lua(
local result={}
local count=0
for _,acquisition in ipairs(redis.call('ZREVRANGE',KEYS[1],0,99)) do
    local round=ARGV[1]..acquisition
    local metadata=redis.call('HGETALL',round)
    if #metadata==0 then
        redis.call('ZREM',KEYS[1],acquisition)
    else
        local ids=redis.call('ZRANGE',round..':packets',0,-1)
        if count+#ids>4096 then break end
        local packets={}
        for _,id in ipairs(ids) do
            local fields=redis.call('HGETALL',ARGV[2]..id)
            if #fields>0 then packets[#packets+1]={id,fields} end
        end
        result[#result+1]={acquisition,metadata,packets}
        count=count+#packets
    end
end
return result
)lua" };
    const std::array<std::string_view, 1> keys{ indexKey };
    const std::array<std::string_view, 2> args{
        service::message::collector::kDebugAcquisitionPrefix,
        service::message::collector::kDebugPacketPrefix
    };
    auto reply = co_await redisExec.eval_script(readPackets, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue("read debug packets", reply);
    }
    co_return reply;
}

ruvia::task<void> LinkService::setDebug(service::middleware::RequestContext& c, std::string_view id, bool enabled) {
    const auto link = co_await detail(c, id);
    const auto ownerId = link.get<"createdBy">() ? link.get<"createdBy">()->view() : std::string_view{};
    const auto edgeNodeId = link.get<"edgeNodeId">()
        ? std::string(link.get<"edgeNodeId">()->view())
        : std::string{};
    co_await requireLinkAccess(c, c.userId, id, ownerId, "control", edgeNodeId);
    if (link.get<"execution">() && link.get<"execution">()->view() == "edge" && enabled) {
        co_await requireEdgeDebugNode(c, edgeNodeId);
    }
    const auto changed = co_await db(c).in_transaction([&c, id, enabled](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto currentBuilder = transaction.repository<entities::LinkEntity>().query_builder();
        currentBuilder.select({ entities::LinkEntity::column<"debug_enabled">().select() }).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto current = co_await currentBuilder.get_scalar<bool>();
        if (!current) {
            service::common::fail(15001, "链路不存在", 404);
        }
        const bool changed = *current != enabled;
        if (changed) {
            auto queryBuilder = transaction.repository<entities::LinkEntity>().update_builder();
            queryBuilder.set(entities::LinkEntity::column<"debug_enabled">().set(enabled)).set(entities::LinkEntity::column<"updated_at">().set_now()).where(sql::activeId<entities::LinkEntity>(id)).and_where(entities::LinkEntity::column<"debug_enabled">().to_expr().is_distinct_from(ruvia::db_expr::value(enabled)));
            (void)co_await queryBuilder.execute();
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        }
        co_return changed;
    });
    if (changed) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
    if (enabled) {
        co_await DebugIdle::touch(redis(c), debugKeys(id));
        DebugIdle::watch(
            c.worker_state<ruvia::web_worker_ref>(),
            debugKeys(id),
            std::string(id),
            [](ruvia::web_worker_context& ctx, std::string_view linkId) -> ruvia::task<void> {
                co_await LinkService::disableExpiredDebug(ctx, linkId);
            }
        );
    } else {
        co_await DebugIdle::clear(redis(c), debugKeys(id));
    }
    if (changed && !edgeNodeId.empty() && (enabled || co_await edgeDebugNodeAvailable(c, edgeNodeId))) {
        try {
            (void)co_await service::common::queueEdgeSnapshot(c, edgeNodeId, c.userId);
        } catch (...) {
            service::common::fail(15010, "调试设置已保存，下发未成功，请从边缘节点同步配置重试", 502);
        }
    }
}

ruvia::task<void> LinkService::extendDebugLease(ruvia::context& c, std::string_view id) {
    co_await DebugIdle::extend(ruvia::redis(c), debugKeys(id));
}

ruvia::task<void> LinkService::disableExpiredDebug(ruvia::web_worker_context& c, std::string_view id) {
    if (co_await DebugIdle::leased(ruvia::redis(c), debugKeys(id))) {
        co_return;
    }
    const auto link = co_await expiredDebugQuery(ruvia::db(c), id).get_first();
    if (!link || !link->get<"debug_enabled">()) {
        co_return;
    }
    const auto& actor = link->get<"created_by">();
    const auto& edgeNodeId = link->get<"edge_node_id">();
    const auto changed = co_await ruvia::db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto lockedLookup = expiredDebugQuery(transaction, id);
        lockedLookup.lock({ .mode_ = ruvia::db_row_lock::update });
        const auto current = co_await lockedLookup.get_first();
        if (!current || !current->get<"debug_enabled">()) {
            co_return false;
        }
        auto queryBuilder = transaction.repository<entities::LinkEntity>().update_builder();
        queryBuilder.set(entities::LinkEntity::column<"debug_enabled">().set(false)).set(entities::LinkEntity::column<"updated_at">().set_now()).where(sql::activeId<entities::LinkEntity>(id)).and_where(entities::LinkEntity::column<"debug_enabled">().is_true());
        if ((co_await queryBuilder.execute()).affected_rows() == 0) {
            co_return false;
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        co_return true;
    });
    if (!changed) {
        co_return;
    }
    co_await service::system::OutboxService::notifyCommitted(c);
    if (!edgeNodeId.empty() && ruvia::uuid::try_parse(actor) && co_await edgeDebugNodeAvailable(c, edgeNodeId)) {
        (void)co_await service::common::queueEdgeSnapshot(c, edgeNodeId, actor);
    }
}

ruvia::task<void> LinkService::update(service::middleware::RequestContext& c, std::string_view id, const SaveLinkBody& body) {
    if (body.get<"execution">() && body.get<"execution">()->view() == "edge") {
        service::common::fail(15002, "边缘连接参数请在设备表单中配置", 400);
    }
    auto lookupBuilder = db(c).repository<entities::LinkEntity>().query_builder();
    lookupBuilder.select({ { "mode", ruvia::pg_expr::json_get_text(entities::LinkEntity::column<"endpoint">().to_expr(), "mode") }, entities::LinkEntity::column<"protocol">().select(), { "created_by", sql::text(entities::LinkEntity::column<"created_by">().to_expr()) }, { "endpoint", sql::text(entities::LinkEntity::column<"endpoint">().to_expr()) } }).where(sql::activeId<entities::LinkEntity>(id) && entities::LinkEntity::column<"execution">() == "collector");
    const auto current = co_await lookupBuilder.get_first<entities::LinkDetails>();
    if (!current) {
        service::common::fail(15001, "链路不存在", 404);
    }
    co_await requireLinkAccess(c, c.userId, id, current->get<"created_by">(), "write");
    const auto existingPasswords = extractStoredMqttPasswords(current->get<"endpoint">());

    const auto name = std::string(body.get<"name">().view());
    const auto protocol = std::string(body.get<"protocol">().view());
    const auto& endpoint = body.get<"endpoint">();
    const auto mode = required(endpoint.get<"mode">(), "链路模式不能为空");
    if (current->is_null<"mode">() || mode != current->get<"mode">() || protocol != current->get<"protocol">()) {
        service::common::fail(15006, "链路模式和协议创建后不能修改", 400);
    }
    const auto ip = endpoint.get<"ip">() ? std::string(endpoint.get<"ip">()->view()) : "";
    const auto port = endpoint.get<"port">() ? static_cast<std::int64_t>(*endpoint.get<"port">()) : 0;
    const auto status = body.get<"status">() ? std::string(body.get<"status">()->view()) : "enabled";
    validateStatus(status);
    const auto& targets = requiredTargets(endpoint);
    validateConfiguration(mode, protocol, ip, port, targets, &existingPasswords);
    co_await ensureAvailable(c, name, mode, ip, port, std::string(id));
    const auto endpointJson = serializeEndpoint(mode, ip, port, targets, service::common::masterSecretKey(c), id, &existingPasswords);
    const auto changed = co_await db(c).in_transaction([&c, id, &name, &endpointJson, &status](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto queryBuilder = transaction.repository<entities::LinkEntity>().update_builder();
        queryBuilder.set(entities::LinkEntity::column<"name">().set(name)).set(entities::LinkEntity::column<"endpoint">().set(ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb))).set(entities::LinkEntity::column<"status">().set(status)).set(entities::LinkEntity::column<"updated_at">().set_now()).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null() && entities::LinkEntity::column<"execution">() == "collector");
        const auto nameChanged = entities::LinkEntity::column<"name">().to_expr().is_distinct_from(ruvia::db_expr::value(name));
        const auto endpointChanged = entities::LinkEntity::column<"endpoint">().to_expr().is_distinct_from(ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb));
        const auto statusChanged = entities::LinkEntity::column<"status">().to_expr().is_distinct_from(ruvia::db_expr::value(status));
        queryBuilder.and_where((nameChanged || endpointChanged) || statusChanged);
        const auto updated = co_await queryBuilder.execute();
        if (updated.affected_rows() == 0) {
            co_return false;
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        co_return true;
    });
    if (changed) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

ruvia::task<void> LinkService::remove(service::middleware::RequestContext& c, std::string_view id) {
    co_await db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        ruvia::db_find_options options;
        options.where_ = entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null();
        const auto link = co_await transaction.repository<entities::LinkEntity>().find_first(options);
        if (!link) {
            service::common::fail(15001, "链路不存在", 404);
        }
        if (link->get<"execution">() == "edge") {
            service::common::fail(15002, "边缘连接由设备配置管理，不能单独删除", 400);
        }
        co_await requireLinkAccess(transaction, c.userId, id, link->get<"created_by">(), "manage");
        ruvia::db_find_options used;
        used.where_ = service::device::entities::DeviceEntity::column<"link_id">() == id &&
            service::device::entities::DeviceEntity::column<"deleted_at">().is_null();
        if (co_await transaction.repository<service::device::entities::DeviceEntity>().exists(used)) {
            service::common::fail(15008, "链路已被设备使用，请先删除关联设备", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            entities::LinkEntity::column<"deleted_at">().set_now(),
            entities::LinkEntity::column<"updated_at">().set_now()
        };
        (void)co_await transaction.repository<entities::LinkEntity>().update(
            entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null(),
            deletionChanges
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "deleted", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<std::string> LinkService::configureDeviceEndpoint(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& tx,
    const SaveLinkBody& body,
    std::string_view deviceId
) {
    const auto name = std::string(body.get<"name">().view());
    const auto protocol = std::string(body.get<"protocol">().view());
    const auto nodeId = required(body.get<"edgeNodeId">(), "请选择边缘节点");
    validateNodeId(nodeId);
    const auto& endpoint = body.get<"endpoint">();
    const auto transport = required(endpoint.get<"transport">(), "请选择传输类型");
    const auto interfaceName = transport == "io" ? std::string{} : required(endpoint.get<"interfaceName">(), "请选择接口");
    validateEdgeEndpoint(endpoint, protocol, transport, interfaceName);
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto nodeQueryBuilder = tx.repository<Node>().query_builder();
    nodeQueryBuilder.where(Node::column<"id">() == nodeId && Node::column<"enrollment_status">() == "approved")
        .and_where(ruvia::pg_column<Node, "capability">().json_text_equals("deviceConfig", "true"));
    if (protocol == "MC" || protocol == "FINS" || protocol == "DLT645" || protocol == "ExternalIO") {
        nodeQueryBuilder.and_where(ruvia::pg_expr::json_has_key(ruvia::pg_expr::json_get(Node::column<"capability">().to_expr(), "protocols"), protocol));
    }
    if (!co_await nodeQueryBuilder.get_exists()) {
        service::common::fail(15002, "节点未批准或不支持采集配置", 400);
    }
    if (transport == "serial") {
        auto serialQueryBuilder = tx.repository<service::edge_node::entities::EdgeNodeSerialEntity>().query_builder();
        serialQueryBuilder.select({ { "value0", sql::integer(1) } }).where(service::edge_node::entities::EdgeNodeSerialEntity::column<"node_id">().to_expr() == sql::uuid(nodeId)).and_where(service::edge_node::entities::EdgeNodeSerialEntity::column<"path">().to_expr() == interfaceName).and_where(service::edge_node::entities::EdgeNodeSerialEntity::column<"available">().is_true());
        if (!co_await serialQueryBuilder.get_exists()) {
            service::common::fail(15009, "所选串口不存在或当前不可用", 409);
        }
    } else if (transport == "tcp") {
        auto networkQueryBuilder = tx.repository<service::edge_node::entities::EdgeNodeInterfaceEntity>().query_builder();
        networkQueryBuilder.select({ service::edge_node::entities::EdgeNodeInterfaceEntity::column<"ipv4">().select() }).where(service::edge_node::entities::EdgeNodeInterfaceEntity::column<"node_id">().to_expr() == sql::uuid(nodeId)).and_where(service::edge_node::entities::EdgeNodeInterfaceEntity::column<"name">().to_expr() == interfaceName).and_where(ruvia::db_expr::coalesce({ service::edge_node::entities::EdgeNodeInterfaceEntity::column<"ipv4">().to_expr(), ruvia::db_expr::value("") }) != "");
        const auto network = co_await networkQueryBuilder.get_scalar<std::string>();
        if (!network) {
            service::common::fail(15009, "所选网口不存在或未上报 IPv4", 409);
        }
        const auto mode = endpoint.get<"mode">()->view();
        const auto ip = endpoint.get<"ip">()->view();
        if ((protocol == "S7" && mode != "TCP Client") || (protocol == "SL651" && mode != "TCP Server")) {
            service::common::fail(15002, "协议不支持所选 TCP 模式", 400);
        }
        if (mode == "TCP Server" && ip != "0.0.0.0" && ip != *network) {
            service::common::fail(15002, "监听地址必须是所选网口地址", 400);
        }
    }
    std::string endpointJson = "{\"transport\":\"";
    service::utils::appendJsonEscaped(endpointJson, transport);
    endpointJson += '"';
    if (transport != "io") {
        endpointJson += ",\"interface\":\"";
        service::utils::appendJsonEscaped(endpointJson, interfaceName);
        endpointJson += '"';
    }
    if (transport == "serial") {
        endpointJson += ",\"baud_rate\":" + std::to_string(endpoint.get<"baudRate">().value_or(9600));
        endpointJson += ",\"data_bits\":" + std::to_string(endpoint.get<"dataBits">().value_or(8));
        endpointJson += ",\"stop_bits\":" + std::to_string(endpoint.get<"stopBits">().value_or(1));
        endpointJson += ",\"parity\":\"";
        service::utils::appendJsonEscaped(endpointJson, endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none"));
        endpointJson += endpoint.get<"rs485">().value_or(false) ? "\",\"rs485\":true" : "\",\"rs485\":false";
    } else if (transport == "tcp") {
        endpointJson += ",\"mode\":\"";
        service::utils::appendJsonEscaped(endpointJson, endpoint.get<"mode">()->view());
        endpointJson += "\",\"ip\":\"";
        service::utils::appendJsonEscaped(endpointJson, endpoint.get<"ip">()->view());
        endpointJson += "\",\"port\":" + std::to_string(*endpoint.get<"port">());
    }
    endpointJson += '}';
    auto nodeLockBuilder = tx.repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
    nodeLockBuilder.select({ service::edge_node::entities::EdgeNodeEntity::column<"id">().select() }).where(service::edge_node::entities::EdgeNodeEntity::column<"id">().to_expr() == sql::uuid(nodeId));
    nodeLockBuilder.lock({ .mode_ = ruvia::db_row_lock::update });
    (void)co_await nodeLockBuilder.get_scalar<std::string>();
    const auto existingEndpoint = entities::LinkEntity::column<"endpoint">().to_expr();
    auto sameSettings = (entities::LinkEntity::column<"protocol">() == protocol);
    auto compareSetting = [&](std::string_view key, std::string_view value, std::string_view fallback = "") {
        sameSettings.and_where((ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(existingEndpoint, key), ruvia::db_expr::value(fallback) }) == value));
    };
    if (transport == "serial") {
        compareSetting("baud_rate", std::to_string(endpoint.get<"baudRate">().value_or(9600)), "9600");
        compareSetting("data_bits", std::to_string(endpoint.get<"dataBits">().value_or(8)), "8");
        compareSetting("stop_bits", std::to_string(endpoint.get<"stopBits">().value_or(1)), "1");
        compareSetting("parity", endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none"), "none");
        compareSetting("rs485", endpoint.get<"rs485">().value_or(false) ? "true" : "false", "false");
    }
    auto existingBuilder = tx.repository<entities::LinkEntity>().query_builder();
    existingBuilder.select({ { "id", sql::text(entities::LinkEntity::column<"id">().to_expr()) }, { "same_settings", sameSettings }, entities::LinkEntity::column<"protocol">().select() }).where(entities::LinkEntity::column<"execution">() == "edge" && entities::LinkEntity::column<"edge_node_id">() == nodeId && entities::LinkEntity::column<"deleted_at">().is_null());
    const auto endpointColumn = ruvia::pg_column<entities::LinkEntity, "endpoint">();
    existingBuilder.and_where(endpointColumn.json_text_equals("transport", transport));
    if (transport != "io") {
        existingBuilder.and_where(endpointColumn.json_text_equals("interface", interfaceName));
    }
    if (transport == "tcp") {
        existingBuilder.and_where(endpointColumn.json_text_equals("mode", endpoint.get<"mode">()->view()))
            .and_where(endpointColumn.json_text_equals("ip", endpoint.get<"ip">()->view()))
            .and_where(endpointColumn.json_text_equals("port", std::to_string(*endpoint.get<"port">())));
    } else if (transport == "io") {
        if (deviceId.empty()) {
            existingBuilder.and_where(ruvia::db_expr::value(false).is_true());
        } else {
            ruvia::db_query device;
            device.select(ruvia::db_expr::value(1)).from(service::device::entities::DeviceEntity::table_name(), "io_device").where(service::device::entities::DeviceEntity::column<"id">("io_device").to_expr() == sql::uuid(deviceId)).and_where(service::device::entities::DeviceEntity::column<"link_id">("io_device") == entities::LinkEntity::column<"id">("link"));
            existingBuilder.and_where(ruvia::db_predicate::exists(device));
        }
    }
    if (const auto match = co_await existingBuilder.get_first<entities::EndpointMatch>()) {
        const auto& id = match->get<"id">();
        const bool same = match->get<"same_settings">();
        if (!same) {
            auto attachedBuilder = tx.repository<service::device::entities::DeviceEntity>().query_builder();
            attachedBuilder.select({ { "value0", ruvia::db_expr::value(1) } }).where(service::device::entities::DeviceEntity::column<"link_id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
            if (!deviceId.empty() && match->get<"protocol">() == protocol) {
                attachedBuilder.and_where(service::device::entities::DeviceEntity::column<"id">() != deviceId);
            }
            if (co_await attachedBuilder.get_exists()) {
                service::common::fail(15009, "该接口已被设备使用，连接协议及共享串口参数必须一致", 409);
            }
        }
        auto updateBuilder = tx.repository<entities::LinkEntity>().update_builder();
        updateBuilder.set(entities::LinkEntity::column<"status">().set("enabled")).where(entities::LinkEntity::column<"id">() == id);
        if (!same) {
            updateBuilder.set(entities::LinkEntity::column<"protocol">().set(protocol)).set(entities::LinkEntity::column<"endpoint">().set(ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb))).set(entities::LinkEntity::column<"updated_at">().set_now());
        } else {
            updateBuilder.and_where(entities::LinkEntity::column<"status">() != "enabled");
        }
        (void)co_await updateBuilder.execute();
        co_return id;
    }
    const auto id = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    auto nameEnd = std::min<std::size_t>(name.size(), 60);
    while (nameEnd < name.size() && nameEnd > 0 && (static_cast<unsigned char>(name[nameEnd]) & 0xc0) == 0x80) {
        --nameEnd;
    }
    const auto endpointName = name.substr(0, nameEnd) + " [" + id + "]";
    const std::array<std::string_view, 8> queryColumns{ entities::LinkEntity::column_name<"id">(), entities::LinkEntity::column_name<"name">(), entities::LinkEntity::column_name<"protocol">(), entities::LinkEntity::column_name<"endpoint">(), entities::LinkEntity::column_name<"status">(), entities::LinkEntity::column_name<"created_by">(), entities::LinkEntity::column_name<"execution">(), entities::LinkEntity::column_name<"edge_node_id">() };
    auto queryBuilder = tx.repository<entities::LinkEntity>().insert_builder();
    ruvia::db_values_builder queryValues(queryColumns);
    queryValues.row({ sql::uuid(id), ruvia::db_expr::value(endpointName), ruvia::db_expr::value(protocol), ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value("enabled"), sql::uuid(c.userId), ruvia::db_expr::value("edge"), sql::uuid(nodeId) });
    queryBuilder.insert_from(queryColumns, queryValues.query());
    (void)co_await queryBuilder.execute();
    co_return id;
}

ruvia::task<void> LinkService::retireUnusedDeviceEndpoint(
    service::middleware::RequestContext&,
    ruvia::db_transaction& tx,
    std::string_view id
) {
    ruvia::db_query attached;
    attached.select(ruvia::db_expr::value(1)).from(service::device::entities::DeviceEntity::table_name()).where(service::device::entities::DeviceEntity::column<"link_id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
    auto disableBuilder = tx.repository<entities::LinkEntity>().update_builder();
    disableBuilder.set(entities::LinkEntity::column<"status">().set("disabled")).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"execution">() == "edge" && entities::LinkEntity::column<"status">() != "disabled").and_where(ruvia::db_predicate::not_exists(attached));
    (void)co_await disableBuilder.execute();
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
            if (const auto p = mqttVal->get<ruvia::model_string>("password").take_value(); p && !p->view().empty()) {
                result.insert_or_assign(targetId, std::string(p->view()));
            }
        }
        return true;
    });
    return result;
}

ruvia::model_boxed_array<LinkTargetDto> LinkService::loadTargetsFromJson(const ruvia::json_value& parsed, const entities::LinkRuntimeRecord& runtime) {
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
        const auto prefix = "target:" + targetId + ':';
        RuntimeDto targetRuntime{};
        targetRuntime.set<"state">(runtime.text(prefix + "state", "stopped"))
            .set<"reason">(runtime.text(prefix + "reason"))
            .set<"error">(runtime.text(prefix + "error"));
        const auto lastActivityAt = runtime.integer(prefix + "last_activity_at_ms");
        if (lastActivityAt > 0) {
            targetRuntime.set<"lastActivityAt">(service::common::utcTimestampFromMilliseconds(lastActivityAt));
        }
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
            .set<"runtime">(std::move(targetRuntime));
        return true;
    });
    return result;
}

std::string LinkService::serializeTargets(
    const ruvia::model_array<LinkTargetBody>& targets,
    std::string_view masterKey,
    std::string_view linkId,
    const std::map<std::string, std::string, std::less<>>* existingPasswords
) {
    std::string result = "[";
    for (const auto& target : targets) {
        if (result.size() > 1) {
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
    return result;
}

std::string LinkService::serializeEndpoint(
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
    result += mode == "TCP Client" ? serializeTargets(targets, masterKey, linkId, existingPasswords) : "[]";
    result.push_back('}');
    return result;
}

} // namespace service::link
