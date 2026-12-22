#include "service/features/configuration/configuration.processor.h"

#include <cctype>

#include <ruvia/model_json.h>

#include "service/common/telemetry/defaults.h"
#include "service/features/collector/collector.config.h"
#include "service/features/configuration/configuration.protocol.h"
#include "service/features/derived/derived.protocol.h"
#include "service/infra/logging/log.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/utils/hex.h"
#include "service/utils/json.h"

namespace service::configuration {

std::vector<std::uint8_t> packetBytes(std::string_view mode, std::string_view content) {
    if (mode == "OFF" || content.empty()) {
        return {};
    }
    if (mode == "ASCII") {
        std::vector<std::uint8_t> bytes;
        bytes.reserve(content.size());
        for (std::size_t index = 0; index < content.size(); ++index) {
            if (content[index] != '\\' || index + 1 >= content.size()) {
                bytes.push_back(static_cast<std::uint8_t>(content[index]));
                continue;
            }
            switch (content[index + 1]) {
                case 'r':
                    bytes.push_back(0x0D);
                    ++index;
                    break;
                case 'n':
                    bytes.push_back(0x0A);
                    ++index;
                    break;
                case 't':
                    bytes.push_back(0x09);
                    ++index;
                    break;
                case '\\':
                    bytes.push_back('\\');
                    ++index;
                    break;
                default:
                    bytes.push_back(static_cast<std::uint8_t>(content[index]));
                    break;
            }
        }
        return bytes;
    }
    if (mode != "HEX") {
        throw std::runtime_error("Unsupported DTU registration mode: " + std::string(mode));
    }
    std::string normalized;
    normalized.reserve(content.size());
    for (const auto character : content) {
        if (!std::isspace(static_cast<unsigned char>(character))) {
            normalized.push_back(character);
        }
    }
    const auto bytes = utils::fromHex(normalized);
    if (bytes.empty() && !normalized.empty()) {
        throw std::runtime_error("Invalid HEX DTU registration content");
    }
    return bytes;
}

namespace detail {

std::int64_t integerInRange(std::string_view value, std::int64_t minimum, std::int64_t maximum, std::int64_t fallback) noexcept {
    const auto parsed = configIntegerText(value, fallback);
    return parsed < minimum || parsed > maximum ? fallback : parsed;
}

std::uint16_t port(std::string_view value) noexcept {
    return static_cast<std::uint16_t>(integerInRange(value, 0, (std::numeric_limits<std::uint16_t>::max)(), 0));
}

void selectDeviceModels(ruvia::db_query_builder<service::device::entities::DeviceEntity>& deviceQueryBuilder) {
    using Type = ruvia::db_data_type;
    using Device = service::device::entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    using Model = service::device::entities::DeviceModelEntity;

    const auto parameters = Device::column<"protocol_params">("d").to_expr();
    const auto config = Model::column<"config">("p").to_expr();
    const auto heartbeat = ruvia::pg_expr::json_get(parameters, "heartbeat");
    const auto registration = ruvia::pg_expr::json_get(parameters, "registration");
    const auto connection = ruvia::pg_expr::json_get(config, "connection");
    const auto packet = ruvia::pg_expr::json_get(config, "packet");
    deviceQueryBuilder.select({ { "id", Device::column<"id">("d").to_expr().cast(Type::text) }, { "device_code", defaultText(parameters, "device_code", "") }, Device::column<"name">("d").select(), { "link_id", Device::column<"link_id">("d").to_expr().cast(Type::text) }, { "target_id", defaultText(parameters, "target_id", "") }, Model::column<"protocol">("p").coalesce(""), { "timezone", defaultText(parameters, "timezone", service::message::device::kDefaultTimezone) }, { "online_timeout", defaultText(parameters, "online_timeout", "300") }, { "heartbeat_mode", defaultText(heartbeat, "mode", "OFF") }, { "heartbeat_content", defaultText(heartbeat, "content", "") }, { "registration_mode", defaultText(registration, "mode", "OFF") }, { "registration_content", defaultText(registration, "content", "") }, { "modbus_mode", defaultText(parameters, "modbus_mode", "TCP") }, { "slave_id", defaultText(parameters, "slave_id", "1") }, { "s7_mode", defaultText(connection, "mode", "RACK_SLOT") }, { "s7_connection_type", defaultText(connection, "connectionType", "PG") }, { "s7_rack", defaultText(connection, "rack", "0") }, { "s7_slot", defaultText(connection, "slot", "1") }, { "s7_local_tsap", defaultText(connection, "localTSAP", "0100") }, { "s7_remote_tsap", defaultText(connection, "remoteTSAP", "0101") }, { "s7_handshake_timeout", defaultText(connection, "handshakeTimeout", "5000") }, { "s7_probe_timeout", defaultText(connection, "directProbeTimeout", "5000") }, { "s7_probe_mode", defaultText(connection, "probeMode", "STANDARD") }, { "read_interval", defaultText(config, "readInterval", "300") }, { "storage_policy", defaultText(config, "storagePolicy", "report") }, { "storage_interval", defaultText(config, "storageIntervalSeconds", "0") }, { "command_fast_read_duration", defaultText(config, "commandFastReadDuration", "60") }, { "command_fast_read_interval", defaultText(config, "commandFastReadInterval", "1") }, { "modbus_merge_gap", defaultText(packet, "mergeGap", "100") }, { "modbus_max_quantity", defaultText(packet, "maxQuantity", "125") }, Model::column<"id">("p").coalesce_text("", "model_id"), { "sl651_response_mode", defaultText(config, "responseMode", "M1") }, Device::column<"debug_enabled">("d").select(), { "mc_frame", defaultText(connection, "frame", "3E") }, { "dlt645_version", defaultText(connection, "version", "2007") }, { "mc_network", defaultText(connection, "network", "0") }, { "mc_station", defaultText(connection, "station", "255") }, { "mc_module_io", defaultText(connection, "moduleIo", "1023") }, { "mc_multidrop", defaultText(connection, "multidrop", "0") }, { "mc_monitoring_timer", defaultText(connection, "monitoringTimer", "16") }, { "fins_destination_network", defaultText(connection, "destinationNetwork", "0") }, { "fins_destination_node", defaultText(connection, "destinationNode", "0") }, { "fins_destination_unit", defaultText(connection, "destinationUnit", "0") }, { "fins_source_network", defaultText(connection, "sourceNetwork", "0") }, { "fins_source_node", defaultText(connection, "sourceNode", "0") }, { "fins_source_unit", defaultText(connection, "sourceUnit", "0") }, { "dlt645_wakeup_bytes", defaultText(connection, "wakeupBytes", "4") }, { "dlt645_write_password", defaultText(connection, "writePassword", "") }, { "dlt645_operator_code", defaultText(connection, "operatorCode", "") }, { "config", ruvia::db_expr::coalesce({ config.cast(Type::text), ruvia::db_expr::value("") }) }, { "parameters", defaultText(parameters, "parameters", "{}") }, { "endpoint", Link::column<"endpoint">("l").to_expr().cast(Type::text) }, Link::column<"name">("l").as("link_name"), Link::column<"status">("l").as("link_status"), Link::column<"debug_enabled">("l").as("link_debug_enabled"), Device::column<"status">("d").as("device_status"), { "enabled", Model::column<"enabled">("p").is_true() }, Link::column<"execution">("l").select(), { "available", Link::column<"deleted_at">("l").is_null() && Model::column<"deleted_at">("p").is_null() } });
    deviceQueryBuilder.template join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"device_id">("p") == Device::column<"id">("d"))
        .and_where(Device::column<"deleted_at">("d").is_null());
    deviceQueryBuilder.add_order_by(Device::column<"link_id">("d").asc()).add_order_by(Device::column<"id">("d").asc());
}

void applyExternalIo(DeviceModel& model) {
    const auto parsedIo = ruvia::json_value::parse(model.externalIoConfig);
    if (!parsedIo.has_value()) {
        throw std::invalid_argument("invalid external IO configuration");
    }
    const auto& io = parsedIo.value();
    const auto ioPoints = io.template get<ruvia::json_value>("points").take_value();
    if (!ioPoints) {
        throw std::runtime_error("external IO model has no points");
    }
    (void)ioPoints->for_each_element([&](const ruvia::json_value& point) {
        const auto id = point.get<ruvia::model_string>("id").take_value();
        for (auto& bound : model.externalIo) {
            if (id && bound.id == id->view()) {
                const auto name = point.get<ruvia::model_string>("name").take_value();
                const auto unit = point.get<ruvia::model_string>("unit").take_value();
                bound.name = name ? std::string(name->view()) : bound.id;
                bound.unit = bound.kind == "AI"
                    ? unit && !unit->view().empty() ? std::string(unit->view()) : "uA"
                    : unit ? std::string(unit->view())
                           : std::string{};
                bound.visible = point.get<bool>("visible").take_value().value_or(true);
                model.points.push_back({ bound.id, bound.name, bound.unit });
            }
        }
        return true;
    });
    model.calculation.config = model.deviceDerivedConfig;
    model.calculation.sources = model.device.protocol == "ExternalIO"
        ? std::vector<std::string>{ model.externalIoConfig }
        : std::vector<std::string>{ model.device.calculationConfig, model.externalIoConfig };
    std::vector<ruvia::json_value> sources;
    for (const auto& source : model.calculation.sources) {
        auto parsedSource = ruvia::json_value::parse(source);
        if (!parsedSource.has_value()) {
            throw std::invalid_argument("invalid derived source configuration");
        }
        sources.push_back(std::move(parsedSource).value());
    }
    const auto parsedDerivedConfig = ruvia::json_value::parse(model.deviceDerivedConfig);
    if (!parsedDerivedConfig.has_value()) {
        throw std::invalid_argument("invalid derived configuration");
    }
    model.derivedPoints = service::derived::orderDerivedPoints(parsedDerivedConfig.value(), sources);
    for (const auto& point : model.derivedPoints) {
        if (std::ranges::none_of(model.points, [&](const auto& existing) {
                return existing.id == point.id;
            })) {
            model.points.push_back({ point.id, point.name, point.unit });
        }
    }
}

std::vector<DeviceModel> decodeDeviceModels(ruvia::entity_rows<persistence::RuntimeDevice> rows) {
    std::vector<DeviceModel> devices;
    devices.reserve(rows.size());
    for (auto& row : rows) {
        auto& model = devices.emplace_back();
        auto& device = model.device;
        device.id = std::move(row).template take<"id">();
        device.code = std::move(row).template take<"device_code">();
        device.name = std::move(row).template take<"name">();
        device.linkId = std::move(row).template take<"link_id">();
        device.targetId = std::move(row).template take<"target_id">();
        device.protocol = std::move(row).template take<"protocol">();
        device.timezone = std::move(row).template take<"timezone">();
        device.onlineTimeout = configIntegerText(row.template get<"online_timeout">(), 300);
        device.heartbeatMode = std::move(row).template take<"heartbeat_mode">();
        device.heartbeatBytes = packetBytes(device.heartbeatMode, row.template get<"heartbeat_content">());
        device.registrationMode = std::move(row).template take<"registration_mode">();
        device.registrationBytes = packetBytes(device.registrationMode, row.template get<"registration_content">());
        device.modbusMode = std::move(row).template take<"modbus_mode">();
        device.slaveId = static_cast<std::uint8_t>(detail::integerInRange(row.template get<"slave_id">(), 0, (std::numeric_limits<std::uint8_t>::max)(), 1));
        device.s7ConnectionMode = std::move(row).template take<"s7_mode">();
        device.s7ConnectionType = std::move(row).template take<"s7_connection_type">();
        device.s7Rack = configIntegerText(row.template get<"s7_rack">());
        device.s7Slot = configIntegerText(row.template get<"s7_slot">(), 1);
        device.s7LocalTsap = std::move(row).template take<"s7_local_tsap">();
        device.s7RemoteTsap = std::move(row).template take<"s7_remote_tsap">();
        device.s7HandshakeTimeoutMs = configIntegerText(row.template get<"s7_handshake_timeout">());
        device.s7DirectProbeTimeoutMs = configIntegerText(row.template get<"s7_probe_timeout">());
        device.s7ProbeMode = std::move(row).template take<"s7_probe_mode">();
        device.readInterval = std::clamp<std::int64_t>(configIntegerText(row.template get<"read_interval">(), 300), 1, (std::numeric_limits<std::uint32_t>::max)());
        device.calculationConfig = std::move(row).template take<"config">();
        device.parameters = std::move(row).template take<"parameters">();
        device.storagePolicy = std::move(row).template take<"storage_policy">();
        device.storageIntervalSeconds = std::clamp<std::int64_t>(configIntegerText(row.template get<"storage_interval">()), 0, service::message::kStorageIntervalSecondsMaximum);
        device.commandFastReadDuration = std::clamp<std::int64_t>(configIntegerText(row.template get<"command_fast_read_duration">(), 60), 0, 3600);
        device.commandFastReadInterval = std::clamp<std::int64_t>(configIntegerText(row.template get<"command_fast_read_interval">(), 1), 1, 3600);
        device.modbusMergeGap = configIntegerText(row.template get<"modbus_merge_gap">(), 100);
        device.modbusMaxQuantity = configIntegerText(row.template get<"modbus_max_quantity">(), 125);
        device.modelId = std::move(row).template take<"model_id">();
        device.sl651ResponseMode = std::move(row).template take<"sl651_response_mode">();
        device.debugEnabled = row.template get<"debug_enabled">();
        service::collector::ConnectionConfig::apply(device, { { "mc_frame", std::move(row).template take<"mc_frame">() }, { "dlt645_version", std::move(row).template take<"dlt645_version">() }, { "mc_network", std::move(row).template take<"mc_network">() }, { "mc_station", std::move(row).template take<"mc_station">() }, { "mc_module_io", std::move(row).template take<"mc_module_io">() }, { "mc_multidrop", std::move(row).template take<"mc_multidrop">() }, { "mc_monitoring_timer", std::move(row).template take<"mc_monitoring_timer">() }, { "fins_destination_network", std::move(row).template take<"fins_destination_network">() }, { "fins_destination_node", std::move(row).template take<"fins_destination_node">() }, { "fins_destination_unit", std::move(row).template take<"fins_destination_unit">() }, { "fins_source_network", std::move(row).template take<"fins_source_network">() }, { "fins_source_node", std::move(row).template take<"fins_source_node">() }, { "fins_source_unit", std::move(row).template take<"fins_source_unit">() }, { "dlt645_wakeup_bytes", std::move(row).template take<"dlt645_wakeup_bytes">() }, { "dlt645_write_password", std::move(row).template take<"dlt645_write_password">() }, { "dlt645_operator_code", std::move(row).template take<"dlt645_operator_code">() } });
        const auto parsedEndpoint = ruvia::parse_json<EndpointConfig>(row.template get<"endpoint">());
        if (!parsedEndpoint.has_value()) {
            throw std::invalid_argument("invalid endpoint configuration");
        }
        const auto& endpoint = parsedEndpoint.value();
        model.endpoint.name = std::move(row).template take<"link_name">();
        model.endpoint.enabled = row.template get<"link_status">() == "enabled";
        model.endpoint.debugEnabled = row.template get<"link_debug_enabled">();
        model.enabled = model.endpoint.enabled && row.template get<"device_status">() == "enabled" && row.template get<"enabled">();
        model.execution = std::move(row).template take<"execution">();
        model.available = row.template get<"available">();
        model.endpoint.transport = configText(endpoint.get<"transport">());
        model.endpoint.interfaceName = configText(endpoint.get<"interfaceName">());
        model.endpoint.mode = configText(endpoint.get<"mode">());
        device.linkMode = model.endpoint.mode;
        if (device.linkMode != "TCP Server" || device.protocol == "SL651") {
            device.heartbeatMode = "OFF";
            device.heartbeatBytes.clear();
            device.registrationMode = "OFF";
            device.registrationBytes.clear();
        }
        model.endpoint.ip = configText(endpoint.get<"ip">());
        model.endpoint.port = configInteger(endpoint.get<"port">());
        model.endpoint.baudRate = configInteger(endpoint.get<"baud_rate">(), 9600);
        model.endpoint.dataBits = configInteger(endpoint.get<"data_bits">(), 8);
        model.endpoint.stopBits = configInteger(endpoint.get<"stop_bits">(), 1);
        model.endpoint.parity = configText(endpoint.get<"parity">(), "none");
        try {
            decodeModelElements(model);
        } catch (const InvalidSl651Configuration& error) {
            LOG_WARN << "SL651 配置无效 device=" << device.id << " model=" << device.modelId << ": " << error.what();
            model.configurationInvalid = true;
            model.enabled = false;
            model.functions.clear();
            device.elements.clear();
            model.points.clear();
        }
        model.calculation.config = device.calculationConfig;
    }
    return devices;
}

ruvia::db_expr defaultText(const ruvia::db_expr& object, std::string_view key, std::string_view fallback) {
    return ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(object, key), ruvia::db_expr::value(fallback) });
}
} // namespace detail

std::string decryptTargetMqttConfig(
    std::string_view rawMqttJson,
    std::string_view masterKey,
    std::string_view linkId,
    std::string_view targetId
) {
    if (rawMqttJson.empty() || rawMqttJson == "{}") {
        return std::string(rawMqttJson);
    }
    const auto parsed = ruvia::json_value::parse(rawMqttJson);
    if (!parsed.has_value() || !parsed.value().is_object()) {
        return std::string(rawMqttJson);
    }
    const auto password = parsed.value().get<ruvia::model_string>("password").take_value();
    if (!password || password->view().empty()) {
        return std::string(rawMqttJson);
    }
    const auto decrypted = service::common::decryptPersistedSecret(
        masterKey,
        "link:mqtt_password:" + std::string(linkId) + ":" + std::string(targetId),
        password->view()
    );
    std::string out{ "{" };
    bool first = true;
    (void)parsed.value().for_each_field([&](std::string_view key, const ruvia::json_value& field) {
        if (!first) {
            out.push_back(',');
        }
        first = false;
        out += service::utils::jsonQuoted(key);
        out.push_back(':');
        if (key == "password") {
            out += service::utils::jsonQuoted(decrypted);
        } else {
            out.append(field.view());
        }
        return true;
    });
    out.push_back('}');
    return out;
}
} // namespace service::configuration
