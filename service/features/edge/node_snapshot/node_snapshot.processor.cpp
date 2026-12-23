#include "service/features/edge/node_snapshot/node_snapshot.processor.h"

#include <algorithm>
#include <array>
#include <cmath>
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
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/common/worker/identity.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/edge/config_snapshot/config_snapshot.entity.h"
#include "service/features/edge/config_snapshot/config_snapshot.processor.h"
#include "service/features/edge/config_snapshot/status.internal.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/node_snapshot/node_snapshot.entity.h"
#include "service/features/edge/session/session.entity.h"
#include "service/features/edge/task_result/task_result.processor.h"
#include "service/features/live/live.processor.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/utils/expression.h"
#include "service/utils/network.h"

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
    ruvia::web_worker_context& context,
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

struct InventoryDelta {
    bool changed{};
    bool networksChanged{};

    void record(const std::vector<std::string>& kinds) {
        changed |= !kinds.empty();
        networksChanged |= std::find(kinds.begin(), kinds.end(), "network") != kinds.end();
    }
};

// The node lock covers the entire report. A key only protects a row of its
// own kind; a missing section removes all rows of that kind.
ruvia::task<InventoryDelta> syncInventory(ruvia::db_transaction& transaction, std::string_view nodeId, const pb::CapabilityReport& report) {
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

    InventoryDelta delta;
    remove.returning({ kind.select() });
    delta.record(co_await remove.get_scalars<std::string>());
    if (!resources.empty()) {
        const std::array<ruvia::borrowed_text, 3> target{ node.name(), kind.name(), key.name() };
        auto insert = transaction.repository<Resource>().insert_builder();
        insert.values(std::span<const Resource>(resources))
            .on_conflict({ .conflict_target_ = target, .skip_update_if_no_values_changed_ = true })
            .returning({ kind.select() });
        delta.record(co_await insert.get_scalars<std::string>());
    }
    co_return delta;
}

} // namespace

ruvia::task<void> NodeSnapshotProjection::hydrateAuth(ruvia::web_worker_context& context) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto queryBuilder = ruvia::db(context).repository<Node>().query_builder();
    queryBuilder.select({ Node::column<"imei">().select(), Node::column<"id">().to_expr().cast(ruvia::db_data_type::text).as("id"), Node::column<"enrollment_status">().select() });
    const auto rows = co_await queryBuilder.get_many<persistence::EdgeAuthorization>();
    if (rows.empty()) {
        co_return;
    }
    auto pipeline = ruvia::redis(context).pipeline();
    for (const auto& row : rows) {
        const auto key = service::message::edge::authKey(row.get<"imei">());
        const auto value = row.get<"id">() + "|" + row.get<"enrollment_status">();
        pipeline.set(key, value);
    }
    (void)co_await std::move(pipeline).exec_each<ruvia::redis_set_result>();
}

ruvia::task<void> NodeSnapshotProjection::saveDtuStatus(ruvia::web_worker_context& context, std::string_view nodeId, const pb::DtuStatus& status) {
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
    if ((co_await updateBuilder.execute()).affected_rows() > 0) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
}

ruvia::task<void> NodeSnapshotProjection::saveHello(ruvia::web_worker_context& context, const pb::Hello& hello, std::int64_t receivedAtMs) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    if (!protocol::validImei(hello.imei())) {
        co_return;
    }
    const auto candidate = service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>());
    using service::common::database::boolean;
    using service::common::database::text;
    using service::common::database::uuid;
    const auto integer = [](auto value) {
        return ruvia::db_expr::value(static_cast<std::int64_t>(value)).cast(ruvia::db_data_type::big_int);
    };
    const auto vpn = ruvia::pg_expr::jsonb_build_object({ text("supportsVpn"), boolean(false), text("wireguardVersion"), text(std::string_view{}), text("agentVersion"), text(std::string_view{}), text("publicKey"), text(std::string_view{}) });
    const auto capability = ruvia::pg_expr::jsonb_build_object({ text("derivedOutputTypes"), boolean(hello.supports_derived_output_types()), text("modbusGatewayConfig"), boolean(hello.supports_modbus_gateway_config()), text("modbusGatewayOrder"), boolean(hello.supports_modbus_gateway_order()), text("modbusGateway"), boolean(hello.supports_modbus_gateway()), text("nodeIoControl"), boolean(hello.supports_node_io() && hello.supports_external_io() && hello.supports_external_io_milliamps() && hello.supports_raw_telemetry()), text("networkConfig"), boolean(hello.supports_network_config()), text("firmwareUpdate"), boolean(hello.supports_firmware_update()), text("firmwareStream"), boolean(hello.supports_firmware_stream()), text("platformConfig"), boolean(hello.supports_platform_config()), text("deviceConfig"), boolean(hello.supports_device_config()), text("networkConfigVersion"), integer(hello.network_config_version()), text("modemControl"), boolean(hello.supports_modem_control()), text("commandStartBefore"), boolean(hello.supports_command_start_before()), text("supportsExternalIo"), boolean(hello.supports_external_io() && hello.supports_external_io_milliamps() && hello.supports_raw_telemetry()), text("externalIo"), unsupportedExternalIo(), text("logs"), boolean(hello.supports_logs()), text("terminal"), boolean(false), text("serialDebug"), boolean(false), text("vpn"), vpn });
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
    const auto statusUpdate = ruvia::pg_expr::jsonb_set(statusWithLevel, { "config", "activeVersion" }, ruvia::db_expr::call("to_jsonb", { integer(hello.last_applied_config_version()) }));
    ruvia::db_conflict_options conflict;

    const std::array<ruvia::borrowed_text, 2> conflictColumns1{ { Node::column<"platform_id">().name(), Node::column<"imei">().name() } };
    conflict.conflict_target_ = conflictColumns1;
    const std::array<ruvia::db_assignment, 10> conflictUpdates2{ { Node::column<"model">().set_excluded(),
                                                                   Node::column<"software_version">().set_excluded(),
                                                                   Node::column<"hostname">().set_excluded(),
                                                                   Node::column<"architecture">().set_excluded(),
                                                                   Node::column<"openwrt_release">().set_excluded(),
                                                                   Node::column<"capability">().set(capabilityUpdate),
                                                                   Node::column<"mobile">().set(mobileUpdate),
                                                                   Node::column<"status">().set(statusUpdate),
                                                                   Node::column<"last_seen_at">().set_excluded(),
                                                                   Node::column<"updated_at">().set_now() } };
    const std::array<ruvia::borrowed_text, 10> updatedColumns3{ { Node::column<"model">().name(), Node::column<"software_version">().name(), Node::column<"hostname">().name(), Node::column<"architecture">().name(), Node::column<"openwrt_release">().name(), Node::column<"capability">().name(), Node::column<"mobile">().name(), Node::column<"status">().name(), Node::column<"last_seen_at">().name(), Node::column<"updated_at">().name() } };
    conflict.update_columns_ = updatedColumns3;
    conflict.update_set_ = conflictUpdates2;
    const auto lastSeen = Node::column<"last_seen_at">("edge_node");
    conflict.update_where_ = lastSeen.is_null() || lastSeen.to_expr() <= Node::column<"last_seen_at">().excluded();

    queryBuilder.insert_from(queryColumns, queryValues.query()).on_conflict(conflict).returning({ Node::column<"id">().to_expr().cast(ruvia::db_data_type::text).as("id"), Node::column<"enrollment_status">().select() });
    const auto authorization = co_await queryBuilder.get_first<persistence::EdgeAuthorization>();
    if (!authorization) {
        co_return;
    }
    const auto key = service::message::edge::authKey(hello.imei());
    const auto& nodeId = authorization.value().get<"id">();
    const auto& enrollmentStatus = authorization->get<"enrollment_status">();
    const auto value = nodeId + "|" + enrollmentStatus;
    (void)co_await ruvia::redis(context).set(key, value);
    if (enrollmentStatus == "approved") {
        // Configuration restoration follows the capability report so a
        // changed firmware is validated against its current protocol set.
        co_await TaskResultProjection::confirmFirmwareReboot(context, nodeId, hello.software_version());
    }
    co_await service::live::notifyOutboxIfWorker(context);
}

ruvia::task<void> NodeSnapshotProjection::saveHeartbeat(ruvia::web_worker_context& context, std::string_view nodeId, const pb::Heartbeat& heartbeat, std::int64_t receivedAtMs) {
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
    const auto config = ruvia::pg_expr::jsonb_build_object({ text("activeVersion"), receivedVersion, text("desiredVersion"), desiredVersion, text("state"), ruvia::db_expr::case_when({ { applied, text("applied") } }, config::detail::configState(status)), text("message"), ruvia::db_expr::case_when({ { applied, text(std::string_view{}) } }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), ruvia::db_expr::value(std::string_view{}) })) });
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
    auto queryBuilder = ruvia::db(context).template repository<service::edge_node::entities::EdgeNodeEntity>().update_builder();
    queryBuilder.set(Node::column<"status">().set(ruvia::pg_expr::jsonb_build_object({ text("config"), config, text("outbox"), ruvia::pg_expr::jsonb_build_object({ text("records"), integer(heartbeat.outbox_records()), text("bytes"), integer(heartbeat.outbox_bytes()) }), text("tcpTraffic"), tcpTraffic, text("vpnTraffic"), vpnTraffic, text("log"), ruvia::pg_expr::jsonb_build_object({ text("level"), config::detail::textDefault(text(heartbeat.log_level()), "info") }) })))
        .set(Node::column<"mobile">().set(mobile))
        .set(Node::column<"capability">().set(ruvia::pg_expr::jsonb_set(Node::column<"capability">().to_expr(), { "modemControl" }, ruvia::db_expr::call("to_jsonb", { boolean(heartbeat.supports_modem_control()) }))))
        .set(Node::column<"last_seen_at">().set(receivedAt))
        .set(Node::column<"updated_at">().set_now())
        .where(Node::column<"id">().to_expr() == uuid(nodeId))
        .and_where(Node::column<"last_seen_at">().is_null() || Node::column<"last_seen_at">().to_expr() <= receivedAt);
    if ((co_await queryBuilder.execute()).affected_rows() == 0) {
        co_return;
    }
    if (heartbeat.active_config_version() != 0) {
        using Revision = service::edge::persistence::EdgeConfigRevisionEntity;
        auto revisionBuilder = ruvia::db(context).template repository<Revision>().update_builder("revision");
        ruvia::pg_write_query_builder(revisionBuilder.set(Revision::column<"status">().set(std::string_view{ "applied" }))
                                          .set(Revision::column<"message">().set(std::string_view{}))
                                          .set(Revision::column<"completed_at">().set(ruvia::db_expr::coalesce({ Revision::column<"completed_at">("revision").to_expr(), ruvia::db_expr::now() }))))
            .template update_from<Node>("node")
            .builder()
            .where(Revision::column<"node_id">("revision") == Node::column<"id">("node"))
            .and_where(Node::column<"id">("node").to_expr() == uuid(nodeId))
            .and_where(Revision::column<"revision">("revision").to_expr() == receivedVersion)
            .and_where(config::detail::configVersion(Node::column<"status">("node"), "desiredVersion") == receivedVersion);
        (void)co_await revisionBuilder.execute();
    }
    co_await service::live::notifyOutboxIfWorker(context);
}

ruvia::task<void> NodeSnapshotProjection::saveCapabilities(
    ruvia::web_worker_context& context,
    std::string_view nodeId,
    const pb::Envelope& envelope,
    std::int64_t receivedAtMs
) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    const auto& report = envelope.capability_report();
    const auto vpnPublicKey = report.has_vpn() && service::common::wireguard::validManagedKey(report.vpn().public_key())
        ? std::string_view(report.vpn().public_key())
        : std::string_view{};
    ConfigSnapshotPublisher::Recovery recovery;
    const bool notify = co_await service::configuration::lockAcquisition(context, [&context, nodeId, &report, &envelope, receivedAtMs, vpnPublicKey, &recovery](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        using ruvia::db_expr;
        using ruvia::db_data_type;
        const auto capabilityColumn = Node::column<"capability">().to_expr();
        const auto epoch = std::to_string(envelope.session_epoch());
        const auto sequence = std::to_string(envelope.sequence());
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
        std::vector<ruvia::db_expr> capabilityFields{
            text("protocols"),
            db_expr::value(ruvia::to_json(supported)).cast(db_data_type::jsonb),
            text("terminal"),
            (ruvia::db_expr::value(report.ttyd_available())).cast(ruvia::db_data_type::boolean),
            text("serialDebug"),
            (ruvia::db_expr::value(report.supports_serial_debug())).cast(ruvia::db_data_type::boolean),
            text("dtu"),
            (ruvia::db_expr::value(report.supports_dtu())).cast(ruvia::db_data_type::boolean),
            text("derivedPoints"),
            (ruvia::db_expr::value(report.supports_derived_points())).cast(ruvia::db_data_type::boolean),
            text("derivedFunctionLevel"),
            (ruvia::db_expr::value(derivedLevel)).cast(ruvia::db_data_type::integer),
            text("externalIo"),
            ioValue,
        };
        if (report.has_vpn()) {
            capabilityFields.push_back(text("vpn"));
            capabilityFields.push_back(ruvia::pg_expr::jsonb_build_object({ text("supportsVpn"), ruvia::db_expr::value(report.vpn().supports_vpn()).cast(ruvia::db_data_type::boolean), text("wireguardVersion"), text(report.vpn().wireguard_version()), text("agentVersion"), text(report.vpn().agent_version()), text("publicKey"), text(vpnPublicKey) }));
        }
        // The report replaces this section in full. Missing or invalid data no longer authorizes network presets.
        const auto withoutManagedNetwork = capabilityColumn - text("managedNetwork");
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
        const auto lastReport = ruvia::pg_expr::json_get_text(capabilityColumn, "reportReceivedAtMs").cast(db_data_type::big_int);
        const auto newSession = ruvia::pg_expr::json_get_text(capabilityColumn, "reportEpoch").is_distinct_from(text(epoch));
        const auto lastSequence = ruvia::pg_expr::json_get_text(capabilityColumn, "reportSequence").cast(db_data_type::numeric);
        const auto incoming = db_expr::value(sequence).cast(db_data_type::numeric);
        const auto vpnChanged = newSession || ruvia::pg_expr::json_path_text(capabilityColumn, { "vpn", "supportsVpn" }).is_distinct_from(text("true")) ||
            ruvia::pg_expr::json_path_text(capabilityColumn, { "vpn", "publicKey" }).is_distinct_from(text(vpnPublicKey));
        // A later receive timestamp cannot supersede a higher sequence from
        // the same session. Compare the business fields before merging the cursor.
        auto current = transaction.repository<Node>().query_builder();
        current.select({
                           { "replay", !newSession && lastSequence.is_not_distinct_from(incoming) },
                           { "changed", capabilityColumn.is_distinct_from(proposed) },
                           { "vpn_changed", vpnChanged },
                       })
            .where(Node::column<"id">() == nodeId)
            .and_where(Node::column<"last_seen_at">().is_null() || Node::column<"last_seen_at">().to_expr() <= receivedTimestamp(receivedAtMs))
            .and_where(lastReport.is_null() || lastReport <= receivedAtMs)
            .and_where(newSession || lastSequence.is_null() || lastSequence <= incoming)
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto delta = co_await current.get_first<persistence::CapabilityDelta>();
        if (!delta || delta->get<"replay">()) {
            co_return false;
        }

        const auto inventory = co_await syncInventory(transaction, nodeId, report);

        const auto cursor = ruvia::pg_expr::jsonb_build_object({
            text("reportReceivedAtMs"),
            db_expr::value(receivedAtMs).cast(db_data_type::big_int),
            text("reportEpoch"),
            text(epoch),
            text("reportSequence"),
            text(sequence),
        });
        const bool changed = delta->get<"changed">();
        auto capabilityBuilder = transaction.repository<Node>().update_builder();
        capabilityBuilder.set(Node::column<"capability">().set(ruvia::pg_expr::json_concat(changed ? proposed : capabilityColumn, cursor)))
            .where(Node::column<"id">() == nodeId);
        if (changed) {
            capabilityBuilder.set(Node::column<"updated_at">().set_now());
        }
        (void)co_await capabilityBuilder.execute();
        const bool notifyVpn = report.has_vpn() && report.vpn().supports_vpn() && !vpnPublicKey.empty() &&
            (inventory.networksChanged || delta->get<"vpn_changed">() || co_await VpnTaskEvents::vpnNeedsRetry(transaction, nodeId, epoch, vpnPublicKey));
        if (notifyVpn) {
            service::message::vpn::EdgeCapability capability;
            capability.set<"nodeId">(nodeId).set<"publicKey">(vpnPublicKey).set<"sessionEpoch">(epoch);
            co_await VpnTaskEvents::enqueueVpn(context, transaction, nodeId, service::message::vpn::kEdgeCapabilityOperation, ruvia::to_json(capability));
        }
        co_await ConfigSnapshotPublisher::stageReportRecovery(context, transaction, nodeId, recovery);
        co_return changed || inventory.changed || notifyVpn;
    });
    co_await ConfigSnapshotPublisher::finishRecovery(context, recovery, notify);
}

ruvia::task<void> NodeSnapshotProjection::saveIoState(ruvia::web_worker_context& context, std::string_view nodeId, std::uint64_t epoch, std::uint64_t sequence, const pb::ExternalIoStatus& status) {
    if (status.channels_size() > 15 || status.observed_at_ms() <= 0) {
        throw std::runtime_error("invalid IO status");
    }
    const auto lease = co_await ruvia::redis(context).get(service::message::edge::sessionKey(nodeId));
    const auto session = lease ? session_state::parse(*lease) : std::nullopt;
    if (!session || session->epoch != epoch) {
        co_return;
    }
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
    const auto leaseKey = service::message::edge::sessionKey(nodeId);
    const auto topic = service::message::live::channel(context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kEdgeIo);
    const auto timestamp = std::to_string(status.observed_at_ms());
    service::edge_node::entities::IoStateEntity stored;
    stored.set<"sequence">(std::to_string(sequence)).set<"node_id">(nodeId).set<"session">(*lease).set<"observed_at_ms">(status.observed_at_ms()).set<"snapshot">(std::string_view(json.data(), json.size()));
    const auto document = ruvia::to_json(stored);
    const std::string_view keys[]{ key, leaseKey, topic };
    const auto order = std::to_string(sequence);
    const std::string_view args[]{ nodeId, *lease, timestamp, std::string_view(json.data(), json.size()), std::string_view(document.data(), document.size()), order };
    static const ruvia::redis_script script{ persistence::kSaveIoStateScript };
    const auto saved = co_await ruvia::redis(context).eval_script(script, keys, args);
    if (!saved.is_integer()) {
        service::infra::redis::throwReplyError("save edge IO snapshot", saved);
    }
}

ruvia::task<void> NodeSnapshotProjection::saveDeviceStatus(ruvia::web_worker_context& context, std::string_view nodeId, const pb::DeviceStatusReport& report) {
    auto redis = ruvia::redis(context);
    std::vector<std::string> updated;
    updated.reserve(report.devices_size());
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
        (void)co_await redis.hset(
            key,
            "node_id",
            nodeId,
            "device_id",
            deviceId,
            "state",
            status.state(),
            "reason",
            status.reason(),
            "client_count",
            std::to_string(status.client_count()),
            "clients",
            clients,
            "last_activity_at_ms",
            std::to_string(status.last_activity_at_ms()),
            "updated_at_ms",
            std::to_string(service::message::utcNowMilliseconds())
        );
        (void)co_await redis.persist(key);
        updated.push_back(std::move(deviceId));
    }
    if (!updated.empty()) {
        co_await service::telemetry::latest::publishRealtimeChange(redis, context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, updated);
    }
}

} // namespace service::edge::projection
