#include "service/features/edge/node_snapshot/node_snapshot.processor.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <exception>
#include <google/protobuf/util/json_util.h>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/live/change.port.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/features/edge/config_snapshot/config_snapshot.entity.h"
#include "service/features/edge/config_snapshot/status.internal.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/node_snapshot/node_snapshot.entity.h"
#include "service/features/edge/task_result/task_result.processor.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/utils/expression.h"
#include "service/utils/network.h"

namespace service::edge::persistence {

ruvia::db_predicate ownsNode(const gateway::ConnectionIdentity& identity, ruvia::db_row_lock mode) {
    using Node = edge_node::entities::EdgeNodeEntity;
    ruvia::db_query owner;
    owner.select(Node::column<"id">().to_expr())
        .from(Node::table_name())
        .where(Node::column<"id">().to_expr() == common::database::uuid(identity.nodeId))
        .and_where(helloEpoch(identity.epoch))
        .lock({ .mode_ = mode });
    return ruvia::db_predicate::exists(owner);
}

} // namespace service::edge::persistence

namespace service::edge::projection {
namespace {

std::string_view simState(pb::ModemSimState state) {
    switch (state) {
        case pb::MODEM_SIM_READY:
            return "ready";
        case pb::MODEM_SIM_NOT_INSERTED:
            return "not_inserted";
        case pb::MODEM_SIM_PIN_REQUIRED:
            return "pin_required";
        case pb::MODEM_SIM_PUK_REQUIRED:
            return "puk_required";
        case pb::MODEM_SIM_BLOCKED:
            return "blocked";
        default:
            return "unknown";
    }
}

auto dtuStatusUpdate(
    ruvia::upgraded_context& context,
    std::string_view nodeId,
    std::string_view channelId,
    std::string_view json,
    std::string_view statusOnly
) {
    const auto projected = ruvia::db_expr::case_when(
        { { ruvia::pg_column<service::edge_node::entities::EdgeDtuEntity, "config">().json_text_equals("debugEnabled", "true"), ruvia::db_expr::value(json).cast(ruvia::db_data_type::jsonb) } },
        ruvia::db_expr::value(statusOnly).cast(ruvia::db_data_type::jsonb)
    );
    auto updateBuilder = ruvia::db(context).template repository<service::edge_node::entities::EdgeDtuEntity>().update_builder();
    updateBuilder
        .set(service::edge_node::entities::EdgeDtuEntity::column<"status">().set(projected))
        .where(ruvia::db_expr::column(service::edge_node::entities::EdgeDtuEntity::column<"node_id">().name()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(service::edge_node::entities::EdgeDtuEntity::column<"channel_id">().name()) == ruvia::db_expr::value(channelId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(service::edge_node::entities::EdgeDtuEntity::column<"status">().name()) != projected);
    return updateBuilder;
}

ruvia::db_expr receivedTimestamp(std::int64_t milliseconds) {
    return ruvia::db_expr::call("to_timestamp", { ruvia::db_expr::value(milliseconds).cast(ruvia::db_data_type::double_) / 1000.0 });
}

std::string mac(const pb::InterfaceCapability& item) {
    if (item.mac().size() != 6) {
        return {};
    }
    std::string output;
    output.reserve(17);
    for (std::size_t index = 0; index < 6; ++index) {
        if (index != 0) {
            output.push_back(':');
        }
        const auto byte = static_cast<std::uint8_t>(item.mac()[index]);
        output.push_back(ruvia::lower_hex_digit(byte >> 4U));
        output.push_back(ruvia::lower_hex_digit(byte));
    }
    return output;
}

using Resource = service::edge_node::entities::EdgeNodeResourceEntity;

void setNetworkFields(Resource& row, const auto& item) {
    row.set<"resource_key">(item.name());
    row.set<"is_up">(item.up());
    row.set<"is_bridge">(item.bridge());
    if (item.ipv4().empty()) {
        row.set_null<"ipv4">();
    } else {
        row.set<"ipv4">(item.ipv4());
    }
    // Keep the report even when the VPN cannot map the prefix.
    if (item.prefix_length() <= 32) {
        row.set<"prefix_length">(item.prefix_length());
    } else {
        row.set_null<"prefix_length">();
    }
    if (item.gateway().empty()) {
        row.set_null<"gateway">();
    } else {
        row.set<"gateway">(item.gateway());
    }
    ruvia::model_array<ruvia::model_string> names;
    names.reserve(item.bridge_ports_size());
    for (const auto& port : item.bridge_ports()) {
        names.emplace_back(port);
    }
    row.set<"bridge_ports">(ruvia::to_json(names));
}

ruvia::db_expr unsupportedExternalIo() {
    message::edge::ExternalIoCapability io;
    io.set<"supported">(false).set<"channels">(ruvia::model_array<message::edge::ExternalIoChannelCapability>{});
    return ruvia::db_expr::value(ruvia::to_json(io)).cast(ruvia::db_data_type::jsonb);
}

std::string_view addressMode(pb::NetworkAddressMode mode) {
    switch (mode) {
        case pb::NETWORK_ADDRESS_DHCP:
            return "dhcp";
        case pb::NETWORK_ADDRESS_STATIC:
            return "static";
        default:
            return "none";
    }
}

std::optional<service::message::edge::managed_network::Capability> managedNetwork(const pb::ManagedNetworkCapability& report) {
    service::message::edge::managed_network::Capability capability;
    switch (report.uplink_preference()) {
        case pb::NETWORK_UPLINK_4G_FIRST:
            capability.set<"uplinkPreference">(service::message::edge::managed_network::k4gFirst);
            break;
        case pb::NETWORK_UPLINK_WIRED_FIRST:
            capability.set<"uplinkPreference">(service::message::edge::managed_network::kWiredFirst);
            break;
        case pb::NETWORK_UPLINK_UNSPECIFIED:
            break;
        default:
            return std::nullopt;
    }
    if (report.switch_ports_size() > 8) {
        return std::nullopt;
    }
    ruvia::model_array<ruvia::model_string> ports;
    std::array<std::string_view, 8> seen;
    std::size_t count = 0;
    for (const auto& port : report.switch_ports()) {
        if (port.empty() || port.size() > 32 || !std::all_of(port.begin(), port.end(), [](char value) {
                return (value >= 'a' && value <= 'z') || (value >= 'A' && value <= 'Z') ||
                    (value >= '0' && value <= '9') || value == '_' || value == '-' || value == '.' || value == ':';
            }) ||
            std::find(seen.begin(), seen.begin() + count, port) != seen.begin() + count) {
            return std::nullopt;
        }
        seen[count++] = port;
        ports.emplace_back(port);
    }
    capability.set<"switchPorts">(std::move(ports)).set<"switchModeActive">(report.switch_mode_active());
    return capability;
}

struct InventoryChanges {
    bool any{};
    bool network{};

    void record(const std::vector<std::string>& kinds) {
        any |= !kinds.empty();
        network |= std::ranges::find(kinds, "network") != kinds.end();
    }
};

// The node lock covers the entire report. A key only protects a row of its
// own kind; a missing section removes all rows of that kind.
ruvia::task<InventoryChanges> syncInventory(ruvia::db_transaction& transaction, std::string_view nodeId, const pb::CapabilityReport& report) {
    const auto node = Resource::column<"node_id">();
    const auto kind = Resource::column<"kind">();
    const auto key = Resource::column<"resource_key">();
    auto remove = transaction.repository<Resource>().delete_builder();
    remove.where(node == nodeId);
    std::vector<Resource> resources;
    resources.reserve(report.interfaces_size() + report.networks_size() + report.serial_ports_size());
    const auto append = [&resources, &remove, nodeId, kind, key](std::string_view type, const auto& items, auto project) {
        if (items.empty()) {
            return;
        }
        std::vector<std::string_view> keys;
        keys.reserve(items.size());
        for (const auto& item : items) {
            auto& row = resources.emplace_back();
            row.set<"node_id">(nodeId).set<"kind">(type);
            project(row, item);
            keys.emplace_back(row.get<"resource_key">());
        }
        remove.and_where(kind != type || key.not_in(keys));
    };
    append("interface", report.interfaces(), [](Resource& row, const pb::InterfaceCapability& item) {
        setNetworkFields(row, item);
        row.set<"display_name">(item.display_name());
        if (auto address = mac(item); !address.empty()) {
            row.set<"mac">(std::move(address));
        } else {
            row.set_null<"mac">();
        }
    });
    append("network", report.networks(), [nodeId](Resource& row, const pb::NetworkCapability& item) {
        if (item.mode() == pb::NETWORK_ADDRESS_STATIC && !service::utils::network::networkCidr(item.ipv4(), item.prefix_length())) {
            LOG_WARN << "invalid static IPv4 report from EdgeNode " << nodeId << " on " << item.name();
        }
        setNetworkFields(row, item);
        row.set<"address_mode">(addressMode(item.mode())).set<"device">(item.device());
        if (item.has_dhcp_server()) {
            row.set<"dhcp_server">(item.dhcp_server());
        } else {
            row.set_null<"dhcp_server">();
        }
    });
    append("serial", report.serial_ports(), [](Resource& row, const pb::SerialCapability& item) {
        row.set<"resource_key">(item.path()).set<"display_name">(item.display_name()).set<"available">(item.available()).set<"rs485">(item.rs485());
    });

    InventoryChanges changes;
    remove.returning({ kind.select() });
    changes.record(co_await remove.get_scalars<std::string>());
    if (!resources.empty()) {
        const std::array<ruvia::borrowed_text, 3> target{ node.name(), kind.name(), key.name() };
        auto insert = transaction.repository<Resource>().insert_builder();
        insert.values(std::span<const Resource>(resources))
            .on_conflict(ruvia::db_do_update{ ruvia::db_conflict_columns{ target }, { .skip_update_if_no_values_changed_ = true } })
            .returning({ kind.select() });
        changes.record(co_await insert.get_scalars<std::string>());
    }
    co_return changes;
}

} // namespace

ruvia::task<void> NodeSnapshotProjection::saveDtuStatus(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::DtuStatus& status) {
    const auto& nodeId = identity.nodeId;
    if (status.channel_id().size() != 16) {
        co_return;
    }
    std::string json;
    if (!google::protobuf::util::MessageToJsonString(status, &json).ok()) {
        co_return;
    }
    auto withoutDebug = status;
    withoutDebug.clear_traces();
    withoutDebug.clear_omitted_traces();
    std::string statusOnly;
    if (!google::protobuf::util::MessageToJsonString(withoutDebug, &statusOnly).ok()) {
        co_return;
    }
    auto updateBuilder = dtuStatusUpdate(context, nodeId, service::common::uuidText(status.channel_id()), json, statusOnly);
    updateBuilder.and_where(persistence::ownsNode(identity));
    if ((co_await updateBuilder.execute()).affected_rows() != 0) {
        common::changed(context, message::live::topic::kEdgeDtu, nodeId);
    }
}

ruvia::task<gateway::Enrollment> NodeSnapshotProjection::saveHello(ruvia::upgraded_context& context, const pb::Hello& hello, std::uint64_t epoch, std::int64_t receivedAtMs) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    const auto candidate = service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>());
    using service::common::database::boolean;
    using service::common::database::text;
    using service::common::database::uuid;
    const auto integer = [](auto value) {
        return ruvia::db_expr::value(static_cast<std::int64_t>(value)).cast(ruvia::db_data_type::big_int);
    };
    const auto vpn = ruvia::pg_expr::jsonb_build_object({ text("supportsVpn"), boolean(false), text("wireguardVersion"), text(std::string_view{}), text("agentVersion"), text(std::string_view{}), text("publicKey"), text(std::string_view{}) });
    const auto capability = ruvia::pg_expr::jsonb_build_object({ text("helloEpoch"), text(std::to_string(epoch)), text("derivedOutputTypes"), boolean(hello.supports_derived_output_types()), text("modbusGatewayConfig"), boolean(hello.supports_modbus_gateway_config()), text("modbusGatewayOrder"), boolean(hello.supports_modbus_gateway_order()), text("modbusGateway"), boolean(hello.supports_modbus_gateway()), text("nodeIoControl"), boolean(hello.supports_node_io() && hello.supports_external_io() && hello.supports_external_io_milliamps() && hello.supports_raw_telemetry()), text("networkConfig"), boolean(hello.supports_network_config()), text("firmwareUpdate"), boolean(hello.supports_firmware_update()), text("firmwareStream"), boolean(hello.supports_firmware_stream()), text("platformConfig"), boolean(hello.supports_platform_config()), text("deviceConfig"), boolean(hello.supports_device_config()), text("networkConfigVersion"), integer(hello.network_config_version()), text("modemControl"), boolean(hello.supports_modem_control()), text("commandStartBefore"), boolean(hello.supports_command_start_before()), text("supportsExternalIo"), boolean(hello.supports_external_io() && hello.supports_external_io_milliamps() && hello.supports_raw_telemetry()), text("externalIo"), unsupportedExternalIo(), text("logs"), boolean(hello.supports_logs()), text("terminal"), boolean(false), text("serialDebug"), boolean(false), text("vpn"), vpn });
    const auto signal = ruvia::pg_expr::jsonb_build_object({ text("csq"), integer(hello.signal_csq()), text("rssiDbm"), integer(hello.signal_rssi_dbm()), text("percent"), integer(hello.signal_percent()) });
    const auto mobile = ruvia::pg_expr::jsonb_build_object({ text("available"), boolean(hello.modem_available()), text("simState"), text(simState(hello.sim_state())), text("iccid"), text(hello.iccid()), text("signal"), signal, text("registered"), boolean(hello.mobile_registered()), text("registrationStatus"), integer(hello.mobile_registration_status()), text("apn"), text(hello.apn()), text("operator"), text(hello.mobile_operator()), text("connected"), boolean(hello.mobile_connected()), text("ipv4"), text(hello.mobile_ipv4()) });
    const auto config = ruvia::pg_expr::jsonb_build_object({ text("activeVersion"), integer(hello.last_applied_config_version()), text("desiredVersion"), integer(0), text("state"), text("idle"), text("message"), text(std::string_view{}) });
    const auto outbox = ruvia::pg_expr::jsonb_build_object({ text("records"), integer(0), text("bytes"), integer(0) });
    const auto log = ruvia::pg_expr::jsonb_build_object({ text("level"), config::detail::textDefault(text(hello.log_level()), "info") });
    const auto status = ruvia::pg_expr::jsonb_build_object({ text("config"), config, text("outbox"), outbox, text("log"), log });
    const std::array<std::string_view, 13> queryColumns{ Node::column<"id">().name(), Node::column<"platform_id">().name(), Node::column<"imei">().name(), Node::column<"model">().name(), Node::column<"software_version">().name(), Node::column<"hostname">().name(), Node::column<"architecture">().name(), Node::column<"openwrt_release">().name(), Node::column<"capability">().name(), Node::column<"mobile">().name(), Node::column<"status">().name(), Node::column<"last_seen_at">().name(), Node::column<"updated_at">().name() };
    auto queryBuilder = ruvia::db(context).template repository<Node>().insert_builder();
    ruvia::db_values_builder queryValues(queryColumns);
    queryValues.row({ uuid(std::string_view(candidate)), uuid(context.template worker_state<service::edge::config::PlatformIdentity>().id), ruvia::db_expr::value(std::string_view(hello.imei())), ruvia::db_expr::value(std::string_view(hello.model())), ruvia::db_expr::value(std::string_view(hello.software_version())), ruvia::db_expr::value(std::string_view(hello.hostname())), ruvia::db_expr::value(std::string_view(hello.architecture())), ruvia::db_expr::value(std::string_view(hello.openwrt_release())), capability, mobile, status, receivedTimestamp(receivedAtMs), ruvia::db_expr::now() });

    const auto existingCapability = Node::column<"capability">("edge_node").to_expr();
    const auto existingMobile = Node::column<"mobile">("edge_node").to_expr();
    const auto existingStatus = Node::column<"status">("edge_node").to_expr();
    const auto excludedMobile = Node::column<"mobile">().excluded();
    const auto apn = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(excludedMobile, "apn"), ruvia::db_expr::value(std::string_view{})), ruvia::pg_expr::json_get_text(existingMobile, "apn"), ruvia::db_expr::value(std::string_view{}) });
    const auto operatorName = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(excludedMobile, "operator"), ruvia::db_expr::value(std::string_view{})), ruvia::pg_expr::json_get_text(existingMobile, "operator"), ruvia::db_expr::value(std::string_view{}) });
    const auto mobileWithApn = ruvia::pg_expr::jsonb_set(excludedMobile, { "apn" }, ruvia::db_expr::call("to_jsonb", { apn.cast(ruvia::db_data_type::text) }));
    const auto mobileUpdate = ruvia::pg_expr::jsonb_set(mobileWithApn, { "operator" }, ruvia::db_expr::call("to_jsonb", { operatorName.cast(ruvia::db_data_type::text) }));
    const auto reportedCapabilities = ruvia::pg_expr::json_concat(
        service::edge_node::entities::EdgeNodeEntity::column<"capability">().excluded(),
        ruvia::pg_expr::jsonb_build_object({ text("terminal"), config::detail::booleanText(ruvia::pg_expr::json_get_text(existingCapability, "terminal")), text("serialDebug"), config::detail::booleanText(ruvia::pg_expr::json_get_text(existingCapability, "serialDebug")), text("vpn"), ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(existingCapability, "vpn"), ruvia::pg_expr::json_get(Node::column<"capability">().excluded(), "vpn") }) })
    );
    const auto currentCapabilities =
        hello.supports_network_config() && hello.network_config_version() >= service::message::edge::managed_network::kConfigVersion
        ? existingCapability
        : existingCapability - text("managedNetwork");
    const auto capabilityUpdate = ruvia::pg_expr::json_concat(currentCapabilities, reportedCapabilities);
    const auto statusWithLog = ruvia::pg_expr::jsonb_set(existingStatus, { "log" }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(existingStatus, "log"), ruvia::db_expr::value(ruvia::json_object{}.take_string()).cast(ruvia::db_data_type::jsonb) }));
    const auto statusWithLevel = ruvia::pg_expr::jsonb_set(statusWithLog, { "log", "level" }, ruvia::db_expr::call("to_jsonb", { config::detail::textDefault(text(hello.log_level()), "info") }));
    auto statusUpdate = ruvia::pg_expr::jsonb_set(statusWithLevel, { "config", "activeVersion" }, ruvia::db_expr::call("to_jsonb", { integer(hello.last_applied_config_version()) }));
    if (hello.last_applied_config_version() == 0) {
        statusUpdate = ruvia::pg_expr::jsonb_set(statusUpdate, { "config", "lastActiveVersion" }, ruvia::db_expr::call("to_jsonb", { config::detail::lastActiveVersion(existingStatus) }));
    }
    const std::array<ruvia::borrowed_text, 2> target{ Node::column<"platform_id">().name(), Node::column<"imei">().name() };
    const std::array<ruvia::borrowed_text, 6> reported{
        Node::column<"model">().name(),
        Node::column<"software_version">().name(),
        Node::column<"hostname">().name(),
        Node::column<"architecture">().name(),
        Node::column<"openwrt_release">().name(),
        Node::column<"last_seen_at">().name()
    };
    const std::array<ruvia::db_assignment, 4> merged{
        Node::column<"capability">().set(capabilityUpdate),
        Node::column<"mobile">().set(mobileUpdate),
        Node::column<"status">().set(statusUpdate),
        Node::column<"updated_at">().set_now()
    };
    const auto lastSeen = Node::column<"last_seen_at">("edge_node");
    const ruvia::db_do_update conflict{
        ruvia::db_conflict_columns{ target },
        { .update_columns_ = reported, .update_set_ = merged, .update_where_ = lastSeen.is_null() || lastSeen.to_expr() <= Node::column<"last_seen_at">().excluded() }
    };

    queryBuilder.insert_from(queryColumns, queryValues.query()).on_conflict(conflict).returning({ Node::column<"id">().select(), Node::column<"enrollment_status">().select() });
    auto node = co_await queryBuilder.get_first();
    if (!node) {
        co_return gateway::Enrollment{};
    }
    common::changed(context, message::live::topic::kEdge, node->get<"id">());
    const bool approved = node->get<"enrollment_status">() == "approved";
    if (approved) {
        // Configuration restoration follows the capability report so a
        // changed firmware is validated against its current protocol set.
        co_await TaskResultProjection::confirmFirmwareReboot(context, node->get<"id">(), hello.software_version());
    }
    co_return gateway::Enrollment{ std::move(*node).take<"id">(), approved };
}

ruvia::task<void> NodeSnapshotProjection::saveHeartbeat(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::Heartbeat& heartbeat, std::int64_t receivedAtMs) {
    const std::string_view nodeId = identity.nodeId;
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using service::common::database::boolean;
    using service::common::database::text;
    using service::common::database::uuid;
    const auto integer = [](auto value) {
        return ruvia::db_expr::value(static_cast<std::int64_t>(value)).cast(ruvia::db_data_type::big_int);
    };
    const auto status = Node::column<"status">().to_expr();
    const auto desiredVersion = config::detail::configVersion(status, "desiredVersion");
    const auto receivedVersion = integer(heartbeat.active_config_version());
    const auto applied = (desiredVersion == receivedVersion) && (receivedVersion > integer(0));
    auto config = ruvia::pg_expr::jsonb_build_object({ text("activeVersion"), receivedVersion, text("desiredVersion"), desiredVersion, text("state"), ruvia::db_expr::case_when({ { applied, text("applied") } }, config::detail::configState(status)), text("message"), ruvia::db_expr::case_when({ { applied, text(std::string_view{}) } }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), ruvia::db_expr::value(std::string_view{}) })) });
    if (heartbeat.active_config_version() == 0) {
        config = ruvia::pg_expr::jsonb_set(config, { "lastActiveVersion" }, ruvia::db_expr::call("to_jsonb", { config::detail::lastActiveVersion(status) }));
    }
    const auto signal = ruvia::pg_expr::jsonb_build_object({ text("csq"), integer(heartbeat.signal_csq()), text("rssiDbm"), integer(heartbeat.signal_rssi_dbm()), text("percent"), integer(heartbeat.signal_percent()) });
    const auto existingMobile = Node::column<"mobile">().to_expr();
    const auto apn = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(text(heartbeat.apn()), ruvia::db_expr::value(std::string_view{})), ruvia::pg_expr::json_get_text(existingMobile, "apn"), ruvia::db_expr::value(std::string_view{}) });
    const auto operatorName = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(text(heartbeat.mobile_operator()), ruvia::db_expr::value(std::string_view{})), ruvia::pg_expr::json_get_text(existingMobile, "operator"), ruvia::db_expr::value(std::string_view{}) });
    const auto mobile = ruvia::pg_expr::jsonb_build_object({ text("available"), boolean(heartbeat.modem_available()), text("simState"), text(simState(heartbeat.sim_state())), text("iccid"), text(heartbeat.iccid()), text("signal"), signal, text("registered"), boolean(heartbeat.mobile_registered()), text("registrationStatus"), integer(heartbeat.mobile_registration_status()), text("apn"), apn, text("operator"), operatorName, text("connected"), boolean(heartbeat.mobile_connected()), text("ipv4"), text(heartbeat.mobile_ipv4()) });
    const auto receivedAt = receivedTimestamp(receivedAtMs);
    const auto utcReceived = ruvia::db_expr::call("timezone", { text("UTC"), receivedAt });
    const auto currentMonth = ruvia::db_expr::call("to_char", { utcReceived, text("YYYY-MM") });
    const auto currentDay = ruvia::db_expr::call("to_char", { utcReceived, text("YYYY-MM-DD") });
    const auto buildTraffic = [&](std::string_view fieldName, bool hasSample, const auto& sample) {
        auto existingTraffic = ruvia::pg_expr::json_get(status, fieldName);
        if (!hasSample) {
            return existingTraffic;
        }
        const auto trafficText = [&existingTraffic](std::string_view key) {
            return ruvia::pg_expr::json_get_text(existingTraffic, key);
        };
        const auto sameSample = trafficText("sampleId") == text(std::to_string(sample.sample_id()));
        const auto sameMonth = trafficText("month") == currentMonth;
        const auto monthMissing = ruvia::db_expr::null_if(trafficText("month"), ruvia::db_expr::value(std::string_view{})).is_null();
        const auto continueMonth = sameMonth || monthMissing;
        const auto sameDay = trafficText("day") == currentDay;
        const auto dayMissing = ruvia::db_expr::null_if(trafficText("day"), ruvia::db_expr::value(std::string_view{})).is_null();
        const auto continueDay = sameDay || dayMissing;
        const auto periodTotal = [&](std::string_view key, const auto& continuePeriod, std::uint64_t bytes) {
            const auto kept = ruvia::db_expr::coalesce({ (ruvia::db_expr::null_if(trafficText(key), ruvia::db_expr::value(std::string_view{}))).cast(ruvia::db_data_type::big_int), integer(0) });
            const auto added = kept + integer(bytes);
            return (ruvia::db_expr::case_when(
                        { { sameSample, kept },
                          { continuePeriod, added } },
                        integer(bytes)
                    ))
                .cast(ruvia::db_data_type::text);
        };
        const auto monthValue = ruvia::db_expr::case_when(
            { { sameSample, ruvia::db_expr::coalesce({ trafficText("month"), currentMonth }) } },
            currentMonth
        );
        const auto dayValue = ruvia::db_expr::case_when(
            { { sameSample, ruvia::db_expr::coalesce({ trafficText("day"), currentDay }) } },
            currentDay
        );
        return ruvia::pg_expr::jsonb_build_object({ text("uploadBytes"), text(std::to_string(sample.upload_bytes())), text("downloadBytes"), text(std::to_string(sample.download_bytes())), text("intervalMs"), text(std::to_string(sample.interval_ms())), text("sampleId"), text(std::to_string(sample.sample_id())), text("month"), monthValue, text("monthlyUploadBytes"), periodTotal("monthlyUploadBytes", continueMonth, sample.upload_bytes()), text("monthlyDownloadBytes"), periodTotal("monthlyDownloadBytes", continueMonth, sample.download_bytes()), text("day"), dayValue, text("dailyUploadBytes"), periodTotal("dailyUploadBytes", continueDay, sample.upload_bytes()), text("dailyDownloadBytes"), periodTotal("dailyDownloadBytes", continueDay, sample.download_bytes()) });
    };
    const auto tcpTraffic = buildTraffic("tcpTraffic", heartbeat.has_tcp_traffic(), heartbeat.tcp_traffic());
    const auto vpnTraffic = buildTraffic("vpnTraffic", heartbeat.has_vpn_traffic(), heartbeat.vpn_traffic());
    // 同一条语句在行锁下比较实际状态，时间戳、流量、信号和积压计数不触发逐心跳刷新。
    using Expr = ruvia::db_expr;
    const auto modem = ruvia::pg_expr::json_get(Node::column<"capability">().to_expr(), "modemControl");
    const auto connection = existingMobile - text("signal");
    const auto configuration = ruvia::pg_expr::json_get(status, "config");
    const auto log = ruvia::pg_expr::json_get(status, "log");
    ruvia::db_query previous;
    const auto confirmed = applied && (config::detail::configState(status) != "applied" || config::detail::configVersion(status, "activeVersion") != receivedVersion);
    previous.select({ Node::column<"id">().as("node_id"), modem.as("old_modem"), connection.as("old_connection"), configuration.as("old_config"), log.as("old_log"), { "confirmed", confirmed } })
        .from(Node::table_name())
        .where(Node::column<"id">().to_expr() == uuid(nodeId))
        .and_where(persistence::helloEpoch(identity.epoch))
        .and_where(Node::column<"last_seen_at">().is_null() || Node::column<"last_seen_at">().to_expr() <= receivedAt)
        .lock({ .mode_ = ruvia::db_row_lock::update });
    const auto changed = modem.is_distinct_from(Expr::table_column("previous", "old_modem")) ||
        connection.is_distinct_from(Expr::table_column("previous", "old_connection")) ||
        configuration.is_distinct_from(Expr::table_column("previous", "old_config")) ||
        log.is_distinct_from(Expr::table_column("previous", "old_log"));
    auto queryBuilder = ruvia::db(context).repository<Node>().update_builder();
    queryBuilder.with("previous", previous);
    if (heartbeat.active_config_version() != 0) {
        // 仅在已锁定的节点行确认一次版本跃迁，回执和节点状态必须一同提交。
        using Revision = service::edge::persistence::EdgeConfigRevisionEntity;
        auto revision = ruvia::db(context).repository<Revision>().update_builder("revision");
        revision.set(Revision::column<"status">().set(std::string_view{ "applied" }))
            .set(Revision::column<"message">().set(std::string_view{}))
            .set(Revision::column<"completed_at">().set(Expr::coalesce({ Revision::column<"completed_at">("revision").to_expr(), Expr::now() })));
        ruvia::pg_write_query_builder(revision).update_from_cte("previous").builder().where(Expr::table_column("previous", "confirmed") == boolean(true)).and_where(Revision::column<"node_id">("revision").to_expr() == Expr::table_column("previous", "node_id")).and_where(Revision::column<"revision">("revision").to_expr() == receivedVersion);
        queryBuilder.with("confirmed_revision", revision.query());
    }
    queryBuilder.set(Node::column<"status">().set(ruvia::pg_expr::jsonb_build_object({ text("config"), config, text("outbox"), ruvia::pg_expr::jsonb_build_object({ text("records"), integer(heartbeat.outbox_records()), text("bytes"), integer(heartbeat.outbox_bytes()) }), text("tcpTraffic"), tcpTraffic, text("vpnTraffic"), vpnTraffic, text("log"), ruvia::pg_expr::jsonb_build_object({ text("level"), config::detail::textDefault(text(heartbeat.log_level()), "info") }) })))
        .set(Node::column<"mobile">().set(mobile))
        .set(Node::column<"capability">().set(ruvia::pg_expr::jsonb_set(Node::column<"capability">().to_expr(), { "modemControl" }, ruvia::db_expr::call("to_jsonb", { boolean(heartbeat.supports_modem_control()) }))))
        .set(Node::column<"last_seen_at">().set(receivedAt))
        .set(Node::column<"updated_at">().set_now());
    ruvia::pg_write_query_builder(queryBuilder).update_from_cte("previous").builder().where(Node::column<"id">().to_expr() == Expr::table_column("previous", "node_id")).returning({ { "changed", changed } });
    // 心跳状态会被下一次心跳覆盖，不等待落盘。
    auto pipeline = ruvia::db(context).pipeline();
    pipeline.query(queryBuilder.query());
    pipeline.query(service::infra::database::kDeferFlush);
    const auto results = co_await pipeline.flush();
    const auto& rows = results.front().rows();
    if (rows.empty()) {
        co_return;
    }
    const bool nodeChanged = rows.front().at("changed").as<bool>().value();
    if (nodeChanged) {
        common::changed(context, message::live::topic::kEdge, nodeId);
    }
}

ruvia::task<bool> NodeSnapshotProjection::saveCapabilities(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::CapabilityReport& report, std::int64_t receivedAtMs) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    const std::string_view nodeId = identity.nodeId;
    const auto vpnPublicKey = report.has_vpn() && service::common::wireguard::validManagedKey(report.vpn().public_key())
        ? std::string_view(report.vpn().public_key())
        : std::string_view{};

    struct Outcome {
        bool nodeChanged{};
        bool configurationChanged{};
    };

    bool enqueued = false;
    const auto project = [&context, nodeId, &report, &identity, receivedAtMs, vpnPublicKey, &enqueued](ruvia::db_transaction& transaction) -> ruvia::task<Outcome> {
        enqueued = false;
        using ruvia::db_expr;
        using ruvia::db_data_type;
        const auto capabilityColumn = Node::column<"capability">().to_expr();
        const auto epoch = std::to_string(identity.epoch);
        ruvia::model_array<ruvia::model_string> supported;
        supported.reserve(report.supported_protocols_size());
        for (const auto protocol : report.supported_protocols()) {
            auto name = protocol::TelemetryValues::protocolName(static_cast<pb::Protocol>(protocol));
            if (!name.empty()) {
                supported.emplace_back(std::move(name));
            }
        }
        // Firmware without the level field reports 0: derived support means level 1.
        const std::int64_t derivedLevel = report.supports_derived_points() ? (std::max)(report.derived_function_level(), std::uint32_t{ service::utils::Expression::kBasicFunctionLevel }) : 0;
        message::edge::ExternalIoCapability io;
        ruvia::model_array<message::edge::ExternalIoChannelCapability> channels;
        std::set<std::string> channelNames;
        if (report.external_io_channels_size() > 15) {
            throw std::runtime_error("too many external IO channels");
        }
        for (const auto& source : report.external_io_channels()) {
            const std::string kind = source.kind() == pb::EXTERNAL_IO_DI ? "DI" : source.kind() == pb::EXTERNAL_IO_DO ? "DO"
                : source.kind() == pb::EXTERNAL_IO_AI                                                                 ? "AI"
                                                                                                                      : "";
            const std::string prefix = kind == "DI" ? "di" : kind == "DO" ? "do"
                                                                          : "AI";
            if (kind.empty() || !source.channel().starts_with(prefix) || source.channel().size() <= prefix.size() || source.channel().size() > 16 ||
                !std::all_of(source.channel().begin() + static_cast<std::ptrdiff_t>(prefix.size()), source.channel().end(), [](char value) {
                    return value >= '0' && value <= '9';
                }) ||
                !channelNames.insert(source.channel()).second || (kind != "DO" && source.controllable())) {
                throw std::runtime_error("invalid external IO capability");
            }
            auto& channel = channels.emplace_back();
            channel.set<"channel">(source.channel()).set<"kind">(kind).set<"available">(source.available()).set<"controllable">(source.controllable());
        }
        io.set<"supported">(report.supports_external_io()).set<"channels">(std::move(channels));
        using service::common::database::text;
        const auto negotiated = ruvia::pg_expr::json_text_equals(capabilityColumn, "supportsExternalIo", "true");
        const auto ioValue = db_expr::case_when({ { negotiated, db_expr::value(ruvia::to_json(io)).cast(db_data_type::jsonb) } }, unsupportedExternalIo());
        const auto acquisition = ruvia::pg_expr::jsonb_build_object({
            text("protocols"),
            db_expr::value(ruvia::to_json(supported)).cast(db_data_type::jsonb),
            text("dtu"),
            (ruvia::db_expr::value(report.supports_dtu())).cast(ruvia::db_data_type::boolean),
            text("derivedPoints"),
            (ruvia::db_expr::value(report.supports_derived_points())).cast(ruvia::db_data_type::boolean),
            text("derivedFunctionLevel"),
            (ruvia::db_expr::value(derivedLevel)).cast(ruvia::db_data_type::integer),
            text("externalIo"),
            ioValue,
        });
        const auto withAcquisition = ruvia::pg_expr::json_concat(capabilityColumn, acquisition);
        std::vector<ruvia::db_expr> capabilityFields{
            text("terminal"),
            (ruvia::db_expr::value(report.ttyd_available())).cast(ruvia::db_data_type::boolean),
            text("serialDebug"),
            (ruvia::db_expr::value(report.supports_serial_debug())).cast(ruvia::db_data_type::boolean),
        };
        if (report.has_vpn()) {
            capabilityFields.push_back(text("vpn"));
            capabilityFields.push_back(ruvia::pg_expr::jsonb_build_object({ text("supportsVpn"), ruvia::db_expr::value(report.vpn().supports_vpn()).cast(ruvia::db_data_type::boolean), text("wireguardVersion"), text(report.vpn().wireguard_version()), text("agentVersion"), text(report.vpn().agent_version()), text("publicKey"), text(vpnPublicKey) }));
        }
        // The report replaces this section in full. Missing or invalid data no longer authorizes network presets.
        const auto withoutManagedNetwork = withAcquisition - text("managedNetwork");
        auto updatedCapability = withoutManagedNetwork;
        if (const auto reported = report.has_managed_network() ? managedNetwork(report.managed_network()) : std::nullopt) {
            using Type = ruvia::db_data_type;
            const auto version = ruvia::pg_expr::json_get(capabilityColumn, "networkConfigVersion");
            const auto minimum = ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::value(service::message::edge::managed_network::kConfigVersion).cast(Type::big_int) });
            const auto negotiatedManagedNetwork = ruvia::pg_expr::json_text_equals(capabilityColumn, "networkConfig", "true") &&
                (ruvia::db_expr::call("jsonb_typeof", { version }) == "number") && (version >= minimum);
            const auto managed = ruvia::pg_expr::jsonb_build_object({
                text("managedNetwork"),
                ruvia::db_expr::value(ruvia::to_json(*reported)).cast(Type::jsonb),
            });
            updatedCapability = ruvia::db_expr::case_when(
                { { negotiatedManagedNetwork, ruvia::pg_expr::json_concat(withoutManagedNetwork, managed) } },
                withoutManagedNetwork
            );
        }
        const auto proposed = ruvia::pg_expr::json_concat(updatedCapability, ruvia::pg_expr::jsonb_build_object(capabilityFields));
        // 每次重连都重发 VPN 能力，隧道配置须绑定实际接收它的会话。
        const auto newSession = ruvia::pg_expr::json_get_text(capabilityColumn, "reportEpoch").is_distinct_from(text(epoch));
        const auto vpnChanged = newSession || ruvia::pg_expr::json_path_text(capabilityColumn, { "vpn", "supportsVpn" }).is_distinct_from(text("true")) ||
            ruvia::pg_expr::json_path_text(capabilityColumn, { "vpn", "publicKey" }).is_distinct_from(text(vpnPublicKey));
        auto current = transaction.repository<Node>().query_builder();
        current.select({
                           { "new_session", newSession },
                           { "changed", capabilityColumn.is_distinct_from(proposed) },
                           { "configuration_changed", capabilityColumn.is_distinct_from(withAcquisition) },
                           { "vpn_changed", vpnChanged },
                       })
            .where(Node::column<"id">() == nodeId)
            .and_where(persistence::helloEpoch(identity.epoch))
            .and_where(Node::column<"last_seen_at">().is_null() || Node::column<"last_seen_at">().to_expr() <= receivedTimestamp(receivedAtMs))
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto delta = co_await current.get_first<persistence::CapabilityDelta>();
        if (!delta) {
            co_return Outcome{};
        }

        const auto inventory = co_await syncInventory(transaction, nodeId, report);
        const bool changed = delta->get<"changed">();
        const bool configurationChanged = delta->get<"configuration_changed">() || delta->get<"new_session">();
        if (changed || delta->get<"new_session">()) {
            auto update = transaction.repository<Node>().update_builder();
            update.set(Node::column<"capability">().set(ruvia::pg_expr::json_concat(changed ? proposed : capabilityColumn, ruvia::pg_expr::jsonb_build_object({ text("reportEpoch"), text(epoch) }))))
                .where(Node::column<"id">() == nodeId);
            if (changed) {
                update.set(Node::column<"updated_at">().set_now());
            }
            (void)co_await update.execute();
        }
        const bool notifyVpn = report.has_vpn() && report.vpn().supports_vpn() && !vpnPublicKey.empty() &&
            (inventory.network || delta->get<"vpn_changed">() || co_await VpnTaskEvents::vpnNeedsRetry(transaction, nodeId, epoch, vpnPublicKey));
        if (notifyVpn) {
            service::message::vpn::EdgeCapability capability;
            capability.set<"nodeId">(nodeId).set<"publicKey">(vpnPublicKey).set<"sessionEpoch">(epoch);
            co_await VpnTaskEvents::enqueueVpn(context, transaction, nodeId, service::message::vpn::kEdgeCapabilityOperation, ruvia::to_json(capability));
        }
        enqueued = notifyVpn;
        co_return Outcome{ changed || inventory.any, configurationChanged };
    };
    const auto outcome = co_await infra::database::commitAndNotify(infra::database::onRow<Node>(context, nodeId), project, [&](const Outcome& result) {
        if (enqueued) {
            common::vpnOutboxReady(context);
        }
        if (result.nodeChanged) {
            common::changed(context, message::live::topic::kEdge, nodeId);
        }
    });
    co_return outcome.configurationChanged;
}

ruvia::task<void> NodeSnapshotProjection::saveIoState(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, std::uint64_t sequence, const pb::ExternalIoStatus& status) {
    if (status.channels_size() > 15 || status.observed_at_ms() <= 0) {
        throw std::runtime_error("invalid IO status");
    }
    const std::string_view nodeId = identity.nodeId;
    service::message::edge::IoSnapshot snapshot;
    ruvia::model_array<service::message::edge::IoChannelState> channels;
    std::set<std::string> names;
    for (const auto& channel : status.channels()) {
        const auto kind = channel.kind() == pb::EXTERNAL_IO_DI ? "DI" : channel.kind() == pb::EXTERNAL_IO_DO ? "DO"
            : channel.kind() == pb::EXTERNAL_IO_AI                                                           ? "AI"
                                                                                                             : "";
        if (!*kind || channel.channel().empty() || channel.channel().size() > 16 || !names.insert(channel.channel()).second) {
            throw std::runtime_error("invalid IO channel");
        }
        auto& row = channels.emplace_back();
        row.set<"channel">(channel.channel()).set<"kind">(kind).set<"available">(channel.available()).set<"controllable">(channel.controllable() && channel.kind() == pb::EXTERNAL_IO_DO);
        if (channel.available()) {
            if (channel.kind() == pb::EXTERNAL_IO_AI) {
                if (channel.value_case() != pb::ExternalIoChannel::kMilliamps || !std::isfinite(channel.milliamps())) {
                    throw std::runtime_error("invalid IO current");
                }
                row.set<"value">(ruvia::to_json(channel.milliamps()));
            } else {
                if (channel.value_case() != pb::ExternalIoChannel::kDigitalValue) {
                    throw std::runtime_error("invalid IO digital state");
                }
                row.set<"value">(channel.digital_value() ? "1" : "0");
            }
        } else if (channel.value_case() != pb::ExternalIoChannel::VALUE_NOT_SET) {
            throw std::runtime_error("unavailable IO channel has a value");
        }
    }
    snapshot.set<"channels">(std::move(channels));
    const auto json = ruvia::to_json(snapshot);
    const auto key = service::message::edge::ioStateKey(nodeId);
    service::edge_node::entities::IoStateEntity stored;
    stored.set<"sequence">(std::to_string(sequence)).set<"node_id">(nodeId).set<"session">(identity.lease).set<"observed_at_ms">(status.observed_at_ms()).set<"snapshot">(std::string_view(json.data(), json.size()));
    const auto document = ruvia::to_json(stored);
    const std::string_view keys[]{ key, identity.sessionKey };
    const auto order = std::to_string(sequence);
    const std::string_view args[]{ identity.lease, std::string_view(json.data(), json.size()), std::string_view(document.data(), document.size()), order };
    static const ruvia::redis_script script{ persistence::kSaveIoStateScript };
    const auto saved = co_await ruvia::redis(context).eval_script(script, keys, args);
    if (!saved.is_integer()) {
        service::infra::redis::throwReplyError("save edge IO snapshot", saved);
    }
    if (saved.integer() != 0) {
        common::changed(context, message::live::topic::kEdgeIo, nodeId);
    }
}

ruvia::task<void> NodeSnapshotProjection::saveDeviceStatus(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, std::uint64_t sequence, const pb::DeviceStatusReport& report) {
    auto redis = ruvia::redis(context);
    const std::string_view nodeId = identity.nodeId;
    const auto order = std::to_string(sequence);
    const auto received = std::to_string(service::message::utcNowMilliseconds());
    std::string updated;
    static const ruvia::redis_script script{ persistence::kSaveDeviceStatusScript };
    for (const auto& status : report.devices()) {
        if (status.device_id().size() != 16) {
            continue;
        }
        auto deviceId = service::common::uuidText(status.device_id());
        std::string clients;
        for (const auto& client : status.clients()) {
            if (!clients.empty()) {
                clients.push_back(',');
            }
            clients += client;
        }
        const auto key = service::message::edge::deviceStatusKey(nodeId, deviceId);
        const auto count = std::to_string(status.client_count());
        const auto activity = std::to_string(status.last_activity_at_ms());
        const std::string_view keys[]{ key, identity.sessionKey };
        const std::string_view args[]{ nodeId, deviceId, status.state(), status.reason(), count, clients, activity, received, identity.lease, order };
        const auto saved = co_await redis.eval_script(script, keys, args);
        if (!saved.is_integer()) {
            service::infra::redis::throwReplyError("save edge device status", saved);
        }
        if (saved.integer() != 0) {
            if (!updated.empty()) {
                updated.push_back(',');
            }
            updated += deviceId;
        }
    }
    if (!updated.empty()) {
        common::changed(context, message::live::topic::kDeviceState, updated);
    }
}

} // namespace service::edge::projection
