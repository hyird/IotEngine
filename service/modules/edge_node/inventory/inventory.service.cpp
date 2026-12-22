#include "service/modules/edge_node/inventory/inventory.service.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/types/uuid.h"
#include "service/middleware/auth.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/expression.internal.h"
#include "service/modules/edge_node/network/network.internal.h"
#include "service/modules/vpn/peer/peer.service.h"
#include "service/modules/vpn/route/route.service.h"
#include "service/modules/vpn/vpn.tables.entity.h"

namespace service::edge_node {

namespace {

using Type = ruvia::db_data_type;

// 最新固件任务横向子查询的派生列名（非实体列）。
constexpr std::string_view kProgressPercentColumn = "progress_percent";
constexpr std::string_view kDownloadedBytesColumn = "downloaded_bytes";
constexpr std::string_view kTotalBytesColumn = "total_bytes";
constexpr std::string_view kMessageColumn = "message";
// jsonb_array_elements_text 返回的派生列名（非实体列）。
constexpr std::string_view kBridgePortColumn = "value";

ruvia::db_query selectedGroupIds(std::string_view rootId) {
    ruvia::db_query roots;
    roots.select(entities::EdgeNodeGroupEntity::column<"id">("root").to_expr())
        .from(entities::EdgeNodeGroupEntity::table_name(), "root")
        .where(entities::EdgeNodeGroupEntity::column<"id">("root").to_expr() == ruvia::db_expr::value(rootId).cast(Type::uuid))
        .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("root").is_null());

    ruvia::db_query descendants;
    descendants.select(entities::EdgeNodeGroupEntity::column<"id">("child").to_expr())
        .from(entities::EdgeNodeGroupEntity::table_name(), "child")
        .join(ruvia::db_join_type::inner, "selected_group", "parent", entities::EdgeNodeGroupEntity::column<"parent_id">("child") == entities::EdgeNodeGroupEntity::column<"id">("parent"))
        .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("child").is_null());
    roots.combine(ruvia::db_set_operation::union_all, descendants);

    ruvia::db_query result;
    result.with("selected_group", roots, { .recursive_ = true })
        .select(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()))
        .from("selected_group");
    return result;
}

ruvia::model_boxed_array<ruvia::model_string> splitList(std::string_view value) {
    ruvia::model_boxed_array<ruvia::model_string> result{};
    while (!value.empty()) {
        const auto comma = value.find(',');
        if (comma != 0) {
            result.emplace_back(value.substr(0, comma));
        }
        if (comma == std::string_view::npos) {
            break;
        }
        value.remove_prefix(comma + 1);
    }
    return result;
}

void applyNodeFilters(ruvia::db_query_builder<entities::EdgeNodeEntity>& target, std::optional<std::string_view> keyword, std::optional<std::string_view> status, std::optional<std::string_view> groupId) {
    if (keyword && !keyword->empty()) {
        const auto pattern = "%" + std::string(*keyword) + "%";
        const auto nodeImei = ruvia::pg_column<entities::EdgeNodeEntity, "imei">("node").ilike(pattern);
        const auto nodeName = ruvia::pg_expr::ilike(textDefault(entities::EdgeNodeEntity::column<"name">("node").to_expr()), pattern);
        const auto groupName = ruvia::pg_expr::ilike(textDefault(entities::EdgeNodeGroupEntity::column<"name">("group_item").to_expr()), pattern);
        const auto model = ruvia::pg_column<entities::EdgeNodeEntity, "model">("node").ilike(pattern);
        target.and_where(nodeImei || nodeName || groupName || model);
    }
    if (status && !status->empty()) {
        target.and_where(entities::EdgeNodeEntity::column<"enrollment_status">("node") == *status);
    }
    if (groupId && !groupId->empty()) {
        if (*groupId == "ungrouped") {
            target.and_where(entities::EdgeNodeEntity::column<"group_id">("node").is_null());
        } else {
            const auto groups = selectedGroupIds(*groupId);
            target.and_where(entities::EdgeNodeEntity::column<"group_id">("node").in(groups));
        }
    }
}

auto nodeSelect(ruvia::db_executor database) {
    const auto nodeId = entities::EdgeNodeEntity::column<"id">("node").to_expr();
    const auto status = entities::EdgeNodeEntity::column<"status">("node").to_expr();
    const auto capability = entities::EdgeNodeEntity::column<"capability">("node").to_expr();
    const auto mobile = entities::EdgeNodeEntity::column<"mobile">("node").to_expr();
    const auto config = ruvia::pg_expr::json_get(status, "config");
    const auto outbox = ruvia::pg_expr::json_get(status, "outbox");
    const auto signal = ruvia::pg_expr::json_get(mobile, "signal");
    const auto vpnCapability = ruvia::pg_expr::json_get(capability, "vpn");
    const auto tcpTraffic = ruvia::pg_expr::json_get(status, "tcpTraffic");
    const auto vpnTraffic = ruvia::pg_expr::json_get(status, "vpnTraffic");

    const auto taskResult = entities::EdgeTaskEntity::column<"result">("task").to_expr();
    auto latestBuilder = database.repository<entities::EdgeTaskEntity>().query_builder("task");
    latestBuilder.select({ entities::EdgeTaskEntity::column<"status">("task").select(), { kProgressPercentColumn, ruvia::pg_expr::json_get_text(taskResult, "progressPercent") }, { kDownloadedBytesColumn, ruvia::pg_expr::json_get_text(taskResult, "downloadedBytes") }, { kTotalBytesColumn, ruvia::pg_expr::json_get_text(taskResult, "totalBytes") }, { kMessageColumn, ruvia::pg_expr::json_get_text(taskResult, "message") } })
        .where(entities::EdgeTaskEntity::column<"node_id">("task").to_expr() == nodeId)
        .and_where(entities::EdgeTaskEntity::column<"task_type">("task").to_expr() == ruvia::db_expr::value("firmware").cast(Type::text))
        .order_by(entities::EdgeTaskEntity::column<"created_at">("task").desc())
        .limit(1);

    ruvia::db_query vpn;
    const auto vpnNodeId = nodeId;
    const auto virtualCidr = service::vpn::entities::VpnRouteEntity::column<"virtual_cidr">("route").to_expr();
    const std::array<ruvia::db_order_term, 1> vpnOrder{ { { virtualCidr, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
    vpn.select(ruvia::pg_expr::ordered_aggregate("string_agg", { virtualCidr, ruvia::db_expr::value(",").cast(Type::text) }, vpnOrder))
        .from(service::vpn::entities::VpnRouteEntity::table_name(), "route")
        .join(ruvia::db_join_type::inner, service::vpn::entities::VpnPeerEntity::table_name(), "peer", service::vpn::entities::VpnPeerEntity::column<"id">("peer") == service::vpn::entities::VpnRouteEntity::column<"edge_peer_id">("route"))
        .where(service::vpn::entities::VpnPeerEntity::column<"edge_node_id">("peer").to_expr() == vpnNodeId)
        .and_where(service::vpn::entities::VpnPeerEntity::column<"status">("peer").to_expr() == "active")
        .and_where(service::vpn::entities::VpnRouteEntity::column<"enabled">("route").is_true())
        .and_where(service::vpn::entities::VpnRouteEntity::column<"status">("route").to_expr() == "active");

    const auto nodeColumn = [](std::string_view name) {
        return ruvia::db_expr::table_column("node", name);
    };
    const auto firmwareColumn = [](std::string_view name) {
        return ruvia::db_expr::table_column("firmware", name);
    };
    auto queryBuilder = database.repository<entities::EdgeNodeEntity>().query_builder("node");
    ruvia::pg_query_builder(queryBuilder.select({ { "value0", ruvia::db_expr(nodeId).cast(Type::text) }, { "imei", nodeColumn(entities::EdgeNodeEntity::column_name<"imei">()) }, { "name", textDefault(nodeColumn(entities::EdgeNodeEntity::column_name<"name">())) }, { "model", nodeColumn(entities::EdgeNodeEntity::column_name<"model">()) }, { "software_version", nodeColumn(entities::EdgeNodeEntity::column_name<"software_version">()) }, { "hostname", nodeColumn(entities::EdgeNodeEntity::column_name<"hostname">()) }, { "architecture", nodeColumn(entities::EdgeNodeEntity::column_name<"architecture">()) }, { "openwrt_release", nodeColumn(entities::EdgeNodeEntity::column_name<"openwrt_release">()) }, { "enrollment_status", nodeColumn(entities::EdgeNodeEntity::column_name<"enrollment_status">()) }, { "last_seen_at", textDefault(ruvia::db_expr::call("iot_utc_timestamp", { nodeColumn(entities::EdgeNodeEntity::column_name<"last_seen_at">()) })) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { nodeColumn(entities::EdgeNodeEntity::column_name<"created_at">()) }) }, { "value11", safeBigInt(ruvia::pg_expr::json_get_text(config, "activeVersion"), 0) }, { "value12", safeBigInt(ruvia::pg_expr::json_get_text(config, "desiredVersion"), 0) }, { "value13", textDefault(ruvia::pg_expr::json_get_text(config, "state"), "idle") }, { "value14", textDefault(ruvia::pg_expr::json_get_text(config, "message")) }, { "value15", safeBigInt(ruvia::pg_expr::json_get_text(outbox, "records"), 0) }, { "value16", safeBigInt(ruvia::pg_expr::json_get_text(outbox, "bytes"), 0) }, { "value17", textDefault(ruvia::pg_expr::json_path_text(status, { "log", "level" }), "info") }, { "value18", booleanText(ruvia::pg_expr::json_get_text(capability, "networkConfig")) }, { "value19", safeBigInt(ruvia::pg_expr::json_get_text(capability, "networkConfigVersion"), 0) }, { "value20", booleanText(ruvia::pg_expr::json_get_text(capability, "firmwareUpdate")) }, { "value21", booleanText(ruvia::pg_expr::json_get_text(capability, "deviceConfig")) }, { "value22", booleanText(ruvia::pg_expr::json_get_text(capability, "modemControl")) }, { "value23", booleanText(ruvia::pg_expr::json_get_text(capability, "terminal")) }, { "value24", booleanText(ruvia::pg_expr::json_get_text(capability, "logs")) }, { "value25", booleanText(ruvia::pg_expr::json_get_text(mobile, "available")) }, { "value26", textDefault(ruvia::pg_expr::json_get_text(mobile, "simState"), "unknown") }, { "value27", textDefault(ruvia::pg_expr::json_get_text(mobile, "iccid")) }, { "value28", safeBigInt(ruvia::pg_expr::json_get_text(signal, "csq"), 99) }, { "value29", safeBigInt(ruvia::pg_expr::json_get_text(signal, "rssiDbm"), -1) }, { "value30", safeBigInt(ruvia::pg_expr::json_get_text(signal, "percent"), 0) }, { "value31", booleanText(ruvia::pg_expr::json_get_text(mobile, "registered")) }, { "value32", safeBigInt(ruvia::pg_expr::json_get_text(mobile, "registrationStatus"), -1) }, { "value33", textDefault(ruvia::pg_expr::json_get_text(mobile, "apn")) }, { "value34", textDefault(ruvia::pg_expr::json_get_text(mobile, "operator")) }, { "value35", booleanText(ruvia::pg_expr::json_get_text(mobile, "connected")) }, { "value36", textDefault(ruvia::pg_expr::json_get_text(mobile, "ipv4")) }, { "status", textDefault(firmwareColumn(entities::EdgeTaskEntity::column_name<"status">())) }, { "value38", safeBigInt(firmwareColumn(kProgressPercentColumn), 0) }, { "value39", safeBigInt(firmwareColumn(kDownloadedBytesColumn), 0) }, { "value40", safeBigInt(firmwareColumn(kTotalBytesColumn), 0) }, { "value41", textDefault(firmwareColumn(kMessageColumn)) }, { "value42", booleanText(ruvia::pg_expr::json_get_text(vpnCapability, "supportsVpn")) }, { "value43", textDefault(ruvia::pg_expr::json_get_text(vpnCapability, "wireguardVersion")) }, { "value44", textDefault(ruvia::pg_expr::json_get_text(vpnCapability, "agentVersion")) }, { "value45", textDefault(ruvia::pg_expr::json_get_text(vpnCapability, "publicKey")) }, { "group_id", textDefault(ruvia::db_expr(nodeColumn(entities::EdgeNodeEntity::column_name<"group_id">())).cast(Type::text)) }, { "value47", textDefault(entities::EdgeNodeGroupEntity::column<"name">("group_item").to_expr()) }, { "value48", textDefault(ruvia::db_expr::subquery(vpn)) }, { "value49", booleanText(ruvia::pg_expr::json_get_text(capability, "serialDebug")) }, { "value50", ruvia::pg_expr::json_get_text(tcpTraffic, "uploadBytes") }, { "value51", ruvia::pg_expr::json_get_text(tcpTraffic, "downloadBytes") }, { "value52", ruvia::pg_expr::json_get_text(tcpTraffic, "intervalMs") }, { "value53", ruvia::pg_expr::json_get_text(tcpTraffic, "sampleId") }, { "value54", ruvia::pg_expr::json_get_text(tcpTraffic, "month") }, { "value55", ruvia::pg_expr::json_get_text(tcpTraffic, "monthlyUploadBytes") }, { "value56", ruvia::pg_expr::json_get_text(tcpTraffic, "monthlyDownloadBytes") }, { "value57", ruvia::pg_expr::json_get_text(tcpTraffic, "day") }, { "value58", ruvia::pg_expr::json_get_text(tcpTraffic, "dailyUploadBytes") }, { "value59", ruvia::pg_expr::json_get_text(tcpTraffic, "dailyDownloadBytes") }, { "value60", ruvia::pg_expr::json_get_text(vpnTraffic, "uploadBytes") }, { "value61", ruvia::pg_expr::json_get_text(vpnTraffic, "downloadBytes") }, { "value62", ruvia::pg_expr::json_get_text(vpnTraffic, "intervalMs") }, { "value63", ruvia::pg_expr::json_get_text(vpnTraffic, "sampleId") }, { "value64", ruvia::pg_expr::json_get_text(vpnTraffic, "month") }, { "value65", ruvia::pg_expr::json_get_text(vpnTraffic, "monthlyUploadBytes") }, { "value66", ruvia::pg_expr::json_get_text(vpnTraffic, "monthlyDownloadBytes") }, { "value67", ruvia::pg_expr::json_get_text(vpnTraffic, "day") }, { "value68", ruvia::pg_expr::json_get_text(vpnTraffic, "dailyUploadBytes") }, { "value69", ruvia::pg_expr::json_get_text(vpnTraffic, "dailyDownloadBytes") }, { "value70", ruvia::pg_expr::json_get(capability, "externalIo") }, { "value71", booleanText(ruvia::pg_expr::json_get_text(capability, "nodeIoControl")) }, { "value72", ruvia::pg_expr::json_get(capability, "protocols") }, { "value73", booleanText(ruvia::pg_expr::json_get_text(capability, "modbusGatewayConfig")) }, { "derived_output_types", booleanText(ruvia::pg_expr::json_get_text(capability, "derivedOutputTypes")) }, { "sort_order", nodeColumn(entities::EdgeNodeEntity::column_name<"sort_order">()) } }).join<entities::EdgeNodeGroupEntity>(ruvia::db_join_type::left, "group_item", (nodeColumn(entities::EdgeNodeEntity::column_name<"group_id">()) == entities::EdgeNodeGroupEntity::column<"id">("group_item").to_expr()))).join(ruvia::pg_join_type::left, latestBuilder, "firmware", ruvia::db_expr::value(true).cast(Type::boolean).is_true(), { .lateral_ = true });
    queryBuilder.add_select({ { "managed_network", ruvia::pg_expr::json_get(capability, "managedNetwork") } });
    return queryBuilder;
}

template <typename Row>
void fillNode(EdgeNodeDto& node, const Row& row, bool sessionOnline) {
    NodeStatusDto status{};
    ConfigStatusDto config{};
    config.set<"activeVersion">(row[11].template as<std::int64_t>().value_or(0));
    config.set<"desiredVersion">(row[12].template as<std::int64_t>().value_or(0));
    config.set<"state">(row[13].template as<std::string_view>().value_or(std::string_view{}));
    config.set<"message">(row[14].template as<std::string_view>().value_or(std::string_view{}));
    OutboxStatusDto outbox{};
    outbox.set<"records">(row[15].template as<std::int64_t>().value_or(0));
    outbox.set<"bytes">(row[16].template as<std::int64_t>().value_or(0));
    LogStatusDto log{};
    log.set<"level">(row[17].template as<std::string_view>().value_or(std::string_view{}));
    status.set<"online">(row[8].template as<std::string_view>().value_or(std::string_view{}) == "approved" && sessionOnline);
    status.set<"lastSeenAt">(row[9].template as<std::string_view>().value_or(std::string_view{}));
    status.set<"config">(std::move(config));
    status.set<"outbox">(std::move(outbox));
    status.set<"log">(std::move(log));
    const auto traffic = [&row](std::size_t offset) -> std::optional<TcpTrafficDto> {
        const auto upload = row[offset].template as<std::string_view>();
        const auto monthlyUpload = row[offset + 5].template as<std::string_view>();
        const auto monthlyDownload = row[offset + 6].template as<std::string_view>();
        const auto dailyUpload = row[offset + 8].template as<std::string_view>();
        const auto dailyDownload = row[offset + 9].template as<std::string_view>();
        if (!upload && !monthlyUpload && !monthlyDownload && !dailyUpload && !dailyDownload) {
            return std::nullopt;
        }
        TcpTrafficDto result{};
        if (upload) {
            result.set<"uploadBytes">(*upload);
        }
        if (const auto download = row[offset + 1].template as<std::string_view>()) {
            result.set<"downloadBytes">(*download);
        }
        if (const auto interval = row[offset + 2].template as<std::string_view>()) {
            result.set<"intervalMs">(*interval);
        }
        if (const auto sampleId = row[offset + 3].template as<std::string_view>()) {
            result.set<"sampleId">(*sampleId);
        }
        if (const auto month = row[offset + 4].template as<std::string_view>()) {
            result.set<"month">(*month);
        }
        if (monthlyUpload) {
            result.set<"monthlyUploadBytes">(*monthlyUpload);
        }
        if (monthlyDownload) {
            result.set<"monthlyDownloadBytes">(*monthlyDownload);
        }
        if (const auto day = row[offset + 7].template as<std::string_view>()) {
            result.set<"day">(*day);
        }
        if (dailyUpload) {
            result.set<"dailyUploadBytes">(*dailyUpload);
        }
        if (dailyDownload) {
            result.set<"dailyDownloadBytes">(*dailyDownload);
        }
        return result;
    };
    if (auto tcp = traffic(50)) {
        status.set<"tcpTraffic">(std::move(*tcp));
    }
    if (auto vpn = traffic(60)) {
        status.set<"vpnTraffic">(std::move(*vpn));
    }

    CapabilityDto capability{};
    const bool networkConfig = row[18].template as<bool>().value_or(false);
    const auto networkConfigVersion = row[19].template as<std::int64_t>().value_or(0);
    capability.set<"networkConfig">(networkConfig);
    capability.set<"networkConfigVersion">(networkConfigVersion);
    if (networkConfig && networkConfigVersion >= service::message::edge::managed_network::kConfigVersion) {
        if (const auto json = row[76].template as<std::string_view>()) {
            auto managed = ruvia::parse_json<service::message::edge::managed_network::Capability>(*json);
            if (managed.has_value()) {
                capability.set<"managedNetwork">(std::move(managed).value());
            }
        }
    }
    capability.set<"firmwareUpdate">(row[20].template as<bool>().value_or(false));
    capability.set<"deviceConfig">(row[21].template as<bool>().value_or(false));
    capability.set<"modemControl">(row[22].template as<bool>().value_or(false));
    capability.set<"terminal">(row[23].template as<bool>().value_or(false));
    capability.set<"logs">(row[24].template as<bool>().value_or(false));
    capability.set<"serialDebug">(row[49].template as<bool>().value_or(false));
    VpnCapabilityDto vpn{};
    vpn.set<"supportsVpn">(row[42].template as<bool>().value_or(false));
    vpn.set<"wireguardVersion">(row[43].template as<std::string_view>().value_or(std::string_view{}));
    vpn.set<"agentVersion">(row[44].template as<std::string_view>().value_or(std::string_view{}));
    vpn.set<"publicKey">(row[45].template as<std::string_view>().value_or(std::string_view{}));
    capability.set<"vpn">(std::move(vpn));
    capability.set<"externalIo">(std::move(ruvia::parse_json<ExternalIoCapabilityDto>(row[70].template as<std::string_view>().value_or("{}"))).value());
    capability.set<"nodeIoControl">(row[71].template as<bool>().value_or(false));
    capability.set<"protocols">(std::move(ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(row[72].template as<std::string_view>().value_or("[]"))).value());
    capability.set<"modbusGatewayConfig">(row[73].template as<bool>().value_or(false));
    capability.set<"derivedOutputTypes">(row[74].template as<bool>().value_or(false));

    SignalDto signal{};
    signal.set<"csq">(row[28].template as<std::int64_t>().value_or(0));
    signal.set<"rssiDbm">(row[29].template as<std::int64_t>().value_or(0));
    signal.set<"percent">(row[30].template as<std::int64_t>().value_or(0));
    MobileDto mobile{};
    mobile.set<"available">(row[25].template as<bool>().value_or(false));
    mobile.set<"simState">(row[26].template as<std::string_view>().value_or(std::string_view{}));
    mobile.set<"iccid">(row[27].template as<std::string_view>().value_or(std::string_view{}));
    mobile.set<"signal">(std::move(signal));
    mobile.set<"registered">(row[31].template as<bool>().value_or(false));
    mobile.set<"registrationStatus">(row[32].template as<std::int64_t>().value_or(0));
    mobile.set<"apn">(row[33].template as<std::string_view>().value_or(std::string_view{}));
    mobile.set<"operatorName">(row[34].template as<std::string_view>().value_or(std::string_view{}));
    mobile.set<"connected">(row[35].template as<bool>().value_or(false));
    mobile.set<"ipv4">(row[36].template as<std::string_view>().value_or(std::string_view{}));

    FirmwareStatusDto firmware{};
    firmware.set<"state">(row[37].template as<std::string_view>().value_or(std::string_view{}));
    firmware.set<"progressPercent">(row[38].template as<std::int64_t>().value_or(0));
    firmware.set<"downloadedBytes">(row[39].template as<std::int64_t>().value_or(0));
    firmware.set<"totalBytes">(row[40].template as<std::int64_t>().value_or(0));
    firmware.set<"message">(row[41].template as<std::string_view>().value_or(std::string_view{}));

    node.set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"sortOrder">(row[75].template as<std::int64_t>().value_or(0));
    node.set<"imei">(row[1].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"name">(row[2].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"groupId">(row[46].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"groupName">(row[47].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"model">(row[3].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"softwareVersion">(row[4].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"hostname">(row[5].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"architecture">(row[6].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"openwrtRelease">(row[7].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"enrollmentStatus">(row[8].template as<std::string_view>().value_or(std::string_view{}));
    node.set<"status">(std::move(status));
    node.set<"capability">(std::move(capability));
    node.set<"mobile">(std::move(mobile));
    node.set<"firmware">(std::move(firmware));
    node.set<"vpnVirtualCidrs">(splitList(row[48].template as<std::string_view>().value_or(std::string_view{})));
    node.set<"createdAt">(row[10].template as<std::string_view>().value_or(std::string_view{}));
}

template <typename Query>
ruvia::task<ruvia::model_boxed_array<EdgeNodeDto>> nodeRows(service::middleware::RequestContext& c, const Query& query) {
    // 节点清单包含横向固件状态、VPN 聚合和可空流量字段，直接借用结果行，避免为每个节点再复制整份宽投影。
    const auto rows = co_await query.get_raw_many();
    ruvia::model_boxed_array<EdgeNodeDto> nodes{};
    if (rows.empty()) {
        co_return nodes;
    }
    std::vector<std::string> sessionKeys;
    sessionKeys.reserve(rows.size());
    std::vector<std::string_view> keyViews;
    keyViews.reserve(rows.size());
    for (const auto& row : rows) {
        sessionKeys.push_back(service::message::edge::sessionKey(row[0].template as<std::string_view>().value_or(std::string_view{})));
        keyViews.push_back(sessionKeys.back());
    }
    const auto sessions = co_await redis(c).mget(std::span<const std::string_view>(keyViews));
    for (std::size_t index = 0; index < rows.size(); ++index) {
        auto& node = nodes.emplace_back();
        const bool sessionOnline = index < sessions.size() && sessions[index].has_value();
        fillNode(node, rows[index], sessionOnline);
    }
    co_return nodes;
}

auto taskSelect(ruvia::db_executor database, std::string_view nodeId) {
    const auto result = entities::EdgeTaskEntity::column<"result">("task").to_expr();
    auto queryBuilder = database.repository<entities::EdgeTaskEntity>().query_builder("task");
    queryBuilder.select({ { "id", entities::EdgeTaskEntity::column<"id">("task").to_expr().cast(Type::text) }, entities::EdgeTaskEntity::column<"task_type">("task").select(), entities::EdgeTaskEntity::column<"status">("task").select(), { "message", textDefault(ruvia::pg_expr::json_get_text(result, "message")) }, { "progress_percent", safeBigInt(ruvia::pg_expr::json_get_text(result, "progressPercent"), 0) }, { "downloaded_bytes", safeBigInt(ruvia::pg_expr::json_get_text(result, "downloadedBytes"), 0) }, { "total_bytes", safeBigInt(ruvia::pg_expr::json_get_text(result, "totalBytes"), 0) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::EdgeTaskEntity::column<"created_at">("task").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::EdgeTaskEntity::column<"updated_at">("task").to_expr() }) } }).where(entities::EdgeTaskEntity::column<"node_id">("task").to_expr() == ruvia::db_expr::value(nodeId).cast(Type::uuid)).and_where(entities::EdgeTaskEntity::column<"task_type">("task").to_expr() != ruvia::db_expr::value(service::message::edge::kIoTaskType)).order_by(entities::EdgeTaskEntity::column<"created_at">("task").desc()).limit(50);
    return queryBuilder;
}

ruvia::task<ruvia::model_boxed_array<InterfaceDto>> interfaces(service::middleware::RequestContext& c, std::string_view id) {
    const auto name = entities::EdgeNodeInterfaceEntity::column<"name">("iface").to_expr();
    const auto displayName = entities::EdgeNodeInterfaceEntity::column<"display_name">("iface").to_expr();
    const auto mac = textDefault(entities::EdgeNodeInterfaceEntity::column<"mac">("iface").to_expr());
    const auto up = entities::EdgeNodeInterfaceEntity::column<"is_up">("iface").to_expr();
    const auto bridge = entities::EdgeNodeInterfaceEntity::column<"is_bridge">("iface").to_expr();
    const auto ipv4Expr = textDefault(entities::EdgeNodeInterfaceEntity::column<"ipv4">("iface").to_expr());
    const auto prefixLength = ruvia::db_expr::coalesce({ entities::EdgeNodeInterfaceEntity::column<"prefix_length">("iface").to_expr(), ruvia::db_expr::value(0).cast(Type::integer) });
    const auto gateway = textDefault(entities::EdgeNodeInterfaceEntity::column<"gateway">("iface").to_expr());
    const auto bridgePortsJson = ruvia::db_expr::coalesce({ entities::EdgeNodeInterfaceEntity::column<"bridge_ports">("iface").to_expr(), ruvia::db_expr::value("[]").cast(Type::jsonb) });
    const auto bridgeValue = ruvia::db_expr::table_column("bridge_value", kBridgePortColumn);
    const std::array<ruvia::db_order_term, 1> bridgeOrder{ { { bridgeValue, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
    const auto bridgePorts = ruvia::db_expr::coalesce({ ruvia::pg_expr::ordered_aggregate("string_agg", { bridgeValue, ruvia::db_expr::value(",").cast(Type::text) }, bridgeOrder), ruvia::db_expr::value("").cast(Type::text) });
    auto queryBuilder = db(c).repository<entities::EdgeNodeInterfaceEntity>().query_builder("iface");

    const std::array<ruvia::pg_source_column, 1> sourceColumns4{ { { .name_ = kBridgePortColumn } } };
    ruvia::pg_query_builder(queryBuilder.select({ { "name", name }, { "display_name", displayName }, { "mac", mac }, { "is_up", up }, { "is_bridge", bridge }, { "ipv4", ipv4Expr }, { "prefix_length", prefixLength }, { "gateway", gateway }, { "bridge_ports", bridgePorts } })).join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements_text", { bridgePortsJson }), "bridge_value", ruvia::db_expr::value(true).cast(Type::boolean).is_true(), { .lateral_ = true, .columns_ = sourceColumns4 }).builder().where(entities::EdgeNodeInterfaceEntity::column<"node_id">("iface").to_expr() == ruvia::db_expr::value(id).cast(Type::uuid)).group_by({ name, displayName, mac, up, bridge, ipv4Expr, prefixLength, gateway }).order_by(name);
    const auto rows = co_await queryBuilder.get_many();
    ruvia::model_boxed_array<InterfaceDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"name">(row.get<"name">())
            .set<"displayName">(row.get<"display_name">())
            .set<"mac">(row.get<"mac">())
            .set<"up">(row.get<"is_up">())
            .set<"bridge">(row.get<"is_bridge">())
            .set<"ipv4">(row.get<"ipv4">())
            .set<"prefixLength">(row.get<"prefix_length">())
            .set<"gateway">(row.get<"gateway">())
            .set<"bridgePorts">(splitList(row.get<"bridge_ports">()));
    }
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<NetworkDto>> networks(service::middleware::RequestContext& c, std::string_view id, bool supportsDhcpServer) {
    const auto name = entities::EdgeNodeNetworkEntity::column<"name">("network").to_expr();
    const auto mode = entities::EdgeNodeNetworkEntity::column<"address_mode">("network").to_expr();
    const auto device = entities::EdgeNodeNetworkEntity::column<"device">("network").to_expr();
    const auto up = entities::EdgeNodeNetworkEntity::column<"is_up">("network").to_expr();
    const auto bridge = entities::EdgeNodeNetworkEntity::column<"is_bridge">("network").to_expr();
    const auto ipv4Expr = textDefault(entities::EdgeNodeNetworkEntity::column<"ipv4">("network").to_expr());
    const auto prefixLength = ruvia::db_expr::coalesce({ entities::EdgeNodeNetworkEntity::column<"prefix_length">("network").to_expr(), ruvia::db_expr::value(0).cast(Type::integer) });
    const auto gateway = textDefault(entities::EdgeNodeNetworkEntity::column<"gateway">("network").to_expr());
    const auto dhcpServer = entities::EdgeNodeNetworkEntity::column<"dhcp_server">("network").to_expr();
    const auto bridgePortsJson = ruvia::db_expr::coalesce({ entities::EdgeNodeNetworkEntity::column<"bridge_ports">("network").to_expr(), ruvia::db_expr::value("[]").cast(Type::jsonb) });
    const auto bridgeValue = ruvia::db_expr::table_column("bridge_value", kBridgePortColumn);
    const std::array<ruvia::db_order_term, 1> bridgeOrder{ { { bridgeValue, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
    const auto bridgePorts = ruvia::db_expr::coalesce({ ruvia::pg_expr::ordered_aggregate("string_agg", { bridgeValue, ruvia::db_expr::value(",").cast(Type::text) }, bridgeOrder), ruvia::db_expr::value("").cast(Type::text) });
    auto queryBuilder = db(c).repository<entities::EdgeNodeNetworkEntity>().query_builder("network");

    const std::array<ruvia::pg_source_column, 1> sourceColumns5{ { { .name_ = kBridgePortColumn } } };
    ruvia::pg_query_builder(queryBuilder.select({ { "name", name }, { "address_mode", mode }, { "device", device }, { "is_up", up }, { "is_bridge", bridge }, { "ipv4", ipv4Expr }, { "prefix_length", prefixLength }, { "gateway", gateway }, { "bridge_ports", bridgePorts }, { "dhcp_server", dhcpServer } }))
        .join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements_text", { bridgePortsJson }), "bridge_value", ruvia::db_expr::value(true).cast(Type::boolean).is_true(), { .lateral_ = true, .columns_ = sourceColumns5 })
        .builder()
        .where(entities::EdgeNodeNetworkEntity::column<"node_id">("network").to_expr() == ruvia::db_expr::value(id).cast(Type::uuid))
        .group_by({ name, mode, device, up, bridge, ipv4Expr, prefixLength, gateway, dhcpServer })
        .order_by(name);
    const auto rows = co_await queryBuilder.get_many();
    ruvia::model_boxed_array<NetworkDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"name">(row.get<"name">())
            .set<"mode">(row.get<"address_mode">())
            .set<"device">(row.get<"device">())
            .set<"up">(row.get<"is_up">())
            .set<"bridge">(row.get<"is_bridge">())
            .set<"ipv4">(row.get<"ipv4">())
            .set<"prefixLength">(row.get<"prefix_length">())
            .set<"gateway">(row.get<"gateway">())
            .set<"bridgePorts">(splitList(row.get<"bridge_ports">()));
        if (supportsDhcpServer && !row.is_null<"dhcp_server">()) {
            item.set<"dhcpServer">(row.get<"dhcp_server">());
        }
    }
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<SerialDto>> serialPorts(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<entities::EdgeNodeSerialEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeSerialEntity::column<"path">().select(), entities::EdgeNodeSerialEntity::column<"display_name">().select(), entities::EdgeNodeSerialEntity::column<"available">().select(), entities::EdgeNodeSerialEntity::column<"rs485">().select() }).where(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"node_id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).order_by(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"path">()));
    const auto rows = co_await queryBuilder.get_many();
    ruvia::model_boxed_array<SerialDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"path">(row.get<"path">())
            .set<"displayName">(row.get<"display_name">())
            .set<"available">(row.get<"available">())
            .set<"rs485">(row.get<"rs485">());
    }
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<TaskDto>> tasks(service::middleware::RequestContext& c, std::string_view id) {
    const auto rows = co_await taskSelect(db(c), id).get_many<entities::EdgeTaskSummary>();
    ruvia::model_boxed_array<TaskDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"id">(row.get<"id">())
            .set<"taskType">(row.get<"task_type">())
            .set<"status">(row.get<"status">())
            .set<"message">(row.get<"message">())
            .set<"progressPercent">(row.get<"progress_percent">())
            .set<"downloadedBytes">(row.get<"downloaded_bytes">())
            .set<"totalBytes">(row.get<"total_bytes">())
            .set<"createdAt">(row.get<"created_at">())
            .set<"updatedAt">(row.get<"updated_at">());
    }
    co_return result;
}

} // namespace

ruvia::task<ruvia::model_boxed_array<EdgeNodeDto>> EdgeInventoryService::inventory(service::middleware::RequestContext& c) {
    auto query = nodeSelect(db(c));
    co_await EdgeAccessService::applyEdgeNodeScope(c, query);
    query.order_by(entities::EdgeNodeEntity::column<"sort_order">("node").asc())
        .add_order_by(entities::EdgeNodeEntity::column<"created_at">("node").desc())
        .add_order_by(entities::EdgeNodeEntity::column<"id">("node").asc());
    co_return co_await nodeRows(c, query);
}

ruvia::task<ruvia::model_boxed_array<EdgeNodeDto>> EdgeInventoryService::inventory(service::middleware::RequestContext& c, const service::message::live::ChangeSet::Ids& ids) {
    auto query = nodeSelect(db(c));
    const auto values = service::common::changeUuids(ids);
    if (values.empty()) {
        co_return ruvia::model_boxed_array<EdgeNodeDto>{};
    }
    query.where(entities::EdgeNodeEntity::column<"id">("node").in(values));
    co_await EdgeAccessService::applyEdgeNodeScope(c, query);
    query.order_by(entities::EdgeNodeEntity::column<"sort_order">("node").asc())
        .add_order_by(entities::EdgeNodeEntity::column<"created_at">("node").desc())
        .add_order_by(entities::EdgeNodeEntity::column<"id">("node").asc());
    co_return co_await nodeRows(c, query);
}

ruvia::task<std::optional<service::message::live::ChangeSet::Ids>> EdgeInventoryService::changedNodeIds(
    service::middleware::RequestContext& c,
    const service::message::live::ChangeSet& changes,
    const service::message::live::ChangeSet::Ids& vpnNodes
) {
    namespace topic = service::message::live::topic;
    service::message::live::ChangeSet::Ids result;
    if (const auto* ids = changes.find(topic::kEdge)) {
        if (!*ids) {
            co_return std::nullopt;
        }
        result.insert((*ids)->begin(), (*ids)->end());
    }
    if (const auto* ids = changes.find(topic::kEdgeGroup)) {
        if (!*ids) {
            co_return std::nullopt;
        }
        const auto groups = service::common::changeUuids(**ids);
        if (!groups.empty()) {
            auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
            queryBuilder.select({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()).cast(Type::text) } }).where(entities::EdgeNodeEntity::column<"group_id">().in(groups));
            for (auto& id : co_await queryBuilder.get_scalars<std::string>()) {
                result.emplace(std::move(id));
            }
        }
    }
    if (const auto* ids = changes.find(topic::kVpn)) {
        if (!*ids) {
            co_return std::nullopt;
        }
        result.insert(vpnNodes.begin(), vpnNodes.end());
        for (const auto& node : co_await networkNodes(c, **ids)) {
            result.insert(node);
        }
    }
    co_return result;
}

ruvia::task<service::message::live::ChangeSet::Ids> EdgeInventoryService::networkNodes(
    service::middleware::RequestContext& c,
    const service::message::live::ChangeSet::Ids& networks
) {
    service::message::live::ChangeSet::Ids result;
    const auto values = service::common::changeUuids(networks);
    if (values.empty()) {
        co_return result;
    }
    const auto node = ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">());
    auto queryBuilder = db(c).repository<service::vpn::entities::VpnPeerEntity>().query_builder();
    queryBuilder.select({ { "edge_node_id", ruvia::db_expr(node).cast(Type::text) } }).where(service::vpn::entities::VpnPeerEntity::column<"network_id">().in(values)).and_where(node.is_not_null());
    for (auto& id : co_await queryBuilder.get_scalars<std::string>()) {
        result.emplace(std::move(id));
    }
    co_return result;
}

ruvia::task<service::message::live::ChangeSet::Ids> EdgeInventoryService::nodeNetworks(
    service::middleware::RequestContext& c,
    std::string_view nodeId
) {
    service::message::live::ChangeSet::Ids result;
    auto queryBuilder = db(c).repository<service::vpn::entities::VpnPeerEntity>().query_builder();
    queryBuilder.select({ { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).cast(Type::text) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    for (auto& id : co_await queryBuilder.get_scalars<std::string>()) {
        result.emplace(std::move(id));
    }
    co_return result;
}

ruvia::task<std::string> EdgeInventoryService::vpnState(service::middleware::RequestContext& c, std::string_view nodeId) {
    co_await service::middleware::authPort(c).requirePermission(c, c.userId, "iot:vpn:query");
    co_await EdgeAccessService::requireNodeAccess(c, nodeId, "read");
    const auto peers = co_await service::vpn::VpnPeerService::list(c, std::nullopt, nodeId);
    const auto routes = co_await service::vpn::VpnRouteService::list(c, std::nullopt, nodeId);
    co_return "{\"peers\":" + peers + ",\"routes\":" + routes + "}";
}

ruvia::task<EdgePageDto> EdgeInventoryService::list(
    service::middleware::RequestContext& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> keyword,
    std::optional<std::string_view> status,
    std::optional<std::string_view> groupId
) {
    page = std::max<std::int64_t>(1, page);
    pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
    if (page - 1 > std::numeric_limits<std::int64_t>::max() / pageSize) {
        service::common::fail(17003, "分页范围无效", 400);
    }
    auto countBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder("node");
    countBuilder.join<entities::EdgeNodeGroupEntity>(ruvia::db_join_type::left, "group_item", entities::EdgeNodeEntity::column<"group_id">("node") == entities::EdgeNodeGroupEntity::column<"id">("group_item"));
    applyNodeFilters(countBuilder, keyword, status, groupId);
    co_await EdgeAccessService::applyEdgeNodeScope(c, countBuilder);
    const auto total = static_cast<std::int64_t>(co_await countBuilder.get_count());

    auto query = nodeSelect(db(c));
    applyNodeFilters(query, keyword, status, groupId);
    co_await EdgeAccessService::applyEdgeNodeScope(c, query);
    query.order_by(entities::EdgeNodeEntity::column<"sort_order">("node").asc())
        .add_order_by(entities::EdgeNodeEntity::column<"created_at">("node").desc())
        .add_order_by(entities::EdgeNodeEntity::column<"id">("node").asc())
        .limit(static_cast<std::uint64_t>(pageSize))
        .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
    auto nodes = co_await nodeRows(c, query);
    EdgePageDto result{};
    result.set<"list">(std::move(nodes))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total == 0 ? 0 : (total + pageSize - 1) / pageSize);
    co_return result;
}

ruvia::task<EdgeNodeDto> EdgeInventoryService::detail(service::middleware::RequestContext& c, std::string_view id) {
    co_await EdgeAccessService::requireNodeAccess(c, id, "read");
    auto query = nodeSelect(db(c));
    query.where(entities::EdgeNodeEntity::column<"id">("node").to_expr() == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
        .limit(1);
    auto nodes = co_await nodeRows(c, query);
    if (nodes.empty()) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    EdgeNodeDto node = std::move(nodes.front());
    node.set<"interfaces">(co_await interfaces(c, id));
    const auto& capability = *node.get<"capability">();
    const bool supportsDhcpServer = capability.get<"networkConfig">().value_or(false) &&
        capability.get<"networkConfigVersion">().value_or(0) >= kDhcpServerNetworkConfigVersion;
    node.set<"networks">(co_await networks(c, id, supportsDhcpServer));
    node.set<"serialPorts">(co_await serialPorts(c, id));
    node.set<"tasks">(co_await tasks(c, id));
    co_return node;
}

} // namespace service::edge_node
