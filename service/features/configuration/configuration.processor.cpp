#include "service/features/configuration/configuration.processor.h"

#include <cctype>
#include <memory>
#include <unordered_map>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

#include "service/common/security/secret_key.h"
#include "service/common/telemetry/defaults.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/configuration/configuration.protocol.h"
#include "service/features/derived/derived.protocol.h"
#include "service/infra/logging/log.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/utils/hex.h"

namespace service::configuration {

namespace {
RUVIA_MODEL(TargetMqttPassword, RUVIA_REQUIRED_FIELD(password, ruvia::model_string));
RUVIA_MODEL(ExternalIoName, RUVIA_REQUIRED_FIELD(name, ruvia::model_string));
RUVIA_MODEL(ExternalIoVisibility, RUVIA_REQUIRED_FIELD(visible, bool));
} // namespace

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

template <typename Executor>
void selectDeviceModels(ruvia::db_query_builder<service::device::entities::DeviceEntity, Executor>& deviceQueryBuilder) {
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

template void selectDeviceModels(ruvia::db_query_builder<service::device::entities::DeviceEntity>&);
template void selectDeviceModels(ruvia::db_query_builder<service::device::entities::DeviceEntity, ruvia::db_transaction_operations>&);

void applyExternalIo(DeviceModel& model) {
    auto parsedIo = ruvia::json_value::parse(model.externalIoConfig);
    if (!parsedIo.has_value()) {
        throw std::invalid_argument("invalid external IO configuration");
    }
    const bool hasPoints = visitExternalIoPoints(*parsedIo, [&](std::string_view id, const ruvia::json_value& point) {
        for (auto& bound : model.externalIo) {
            if (bound.id != id) {
                continue;
            }
            const auto name = point.get<ExternalIoName>();
            const auto visibility = point.get<ExternalIoVisibility>();
            bound.name = name ? name->get<"name">().view() : id;
            bound.unit = externalIoUnit(point, bound.kind == "AI");
            bound.visible = !visibility || visibility->get<"visible">();
            model.points.push_back({ bound.id, bound.name, bound.unit });
        }
    });
    if (!hasPoints) {
        throw std::runtime_error("external IO model has no points");
    }
    model.calculation.config = model.deviceDerivedConfig;
    auto& documents = model.calculation.sources;
    documents.clear();
    const auto sourceCount = model.device.protocol == "ExternalIO" ? 1U : 2U;
    documents.reserve(sourceCount);
    std::vector<ruvia::json_value> sources;
    sources.reserve(sourceCount);
    if (model.device.protocol != "ExternalIO") {
        auto parsedSource = ruvia::json_value::parse(model.device.calculationConfig);
        if (!parsedSource.has_value()) {
            throw std::invalid_argument("invalid derived source configuration");
        }
        documents.push_back(model.device.calculationConfig);
        sources.push_back(std::move(parsedSource).value());
    }
    documents.push_back(model.externalIoConfig);
    sources.push_back(std::move(parsedIo).value());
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
        const auto integer = [](std::string_view text, int minimum, int maximum) {
            const auto value = ruvia::parse_integer<int>(text);
            if (!value || *value < minimum || *value > maximum) {
                throw std::invalid_argument("invalid connection configuration");
            }
            return *value;
        };
        const auto& frame = row.template get<"mc_frame">();
        const auto& version = row.template get<"dlt645_version">();
        if (frame != "3E" && frame != "4E") {
            throw std::invalid_argument("invalid MC frame format");
        }
        if (version != "1997" && version != "2007") {
            throw std::invalid_argument("invalid DLT645 edition");
        }
        auto& mc = device.mcConnection;
        mc.frame = frame == "4E" ? collector::mc::FrameFormat::Binary4E : collector::mc::FrameFormat::Binary3E;
        mc.network = static_cast<std::uint8_t>(integer(row.template get<"mc_network">(), 0, 255));
        mc.station = static_cast<std::uint8_t>(integer(row.template get<"mc_station">(), 0, 255));
        mc.moduleIo = static_cast<std::uint16_t>(integer(row.template get<"mc_module_io">(), 0, 65535));
        mc.multidrop = static_cast<std::uint8_t>(integer(row.template get<"mc_multidrop">(), 0, 255));
        mc.monitoringTimer = static_cast<std::uint16_t>(integer(row.template get<"mc_monitoring_timer">(), 1, 65535));
        auto& fins = device.finsConnection;
        fins.destinationNetwork = static_cast<std::uint8_t>(integer(row.template get<"fins_destination_network">(), 0, 127));
        fins.destinationNode = static_cast<std::uint8_t>(integer(row.template get<"fins_destination_node">(), 0, 254));
        fins.destinationUnit = static_cast<std::uint8_t>(integer(row.template get<"fins_destination_unit">(), 0, 255));
        fins.sourceNetwork = static_cast<std::uint8_t>(integer(row.template get<"fins_source_network">(), 0, 127));
        fins.sourceNode = static_cast<std::uint8_t>(integer(row.template get<"fins_source_node">(), 0, 254));
        fins.sourceUnit = static_cast<std::uint8_t>(integer(row.template get<"fins_source_unit">(), 0, 255));
        auto& meter = device.dlt645Connection;
        meter.version = version == "1997" ? collector::dlt645::Version::V1997 : collector::dlt645::Version::V2007;
        meter.wakeupBytes = static_cast<std::uint8_t>(integer(row.template get<"dlt645_wakeup_bytes">(), 0, 4));
        meter.writePassword = std::move(row).template take<"dlt645_write_password">();
        meter.operatorCode = std::move(row).template take<"dlt645_operator_code">();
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

namespace {

std::string decryptTargetMqttConfig(
    std::string_view rawMqttJson,
    std::string_view masterKey,
    std::string_view linkId,
    std::string_view targetId
) {
    if (rawMqttJson.empty() || rawMqttJson == "{}") {
        return std::string(rawMqttJson);
    }
    const auto document = ruvia::json_value::parse(rawMqttJson);
    auto credentials = document ? document->get<TargetMqttPassword>() : std::nullopt;
    if (!credentials || credentials->get<"password">().view().empty()) {
        return std::string(rawMqttJson);
    }
    // 只改写密码；保留目标自带的扩展字段及其原始数值。
    auto fields = document->get<ruvia::model_map<ruvia::json_value>>();
    if (!fields) {
        return std::string(rawMqttJson);
    }
    credentials->set<"password">(service::common::decryptPersistedSecret(
        masterKey,
        "link:mqtt_password:" + std::string(linkId) + ":" + std::string(targetId),
        credentials->get<"password">().view()
    ));
    ruvia::visit_model_fields(*credentials, [&](const auto&, const auto& slot) {
        fields->insert_or_assign(slot.wire_name(), ruvia::json_value::parse(ruvia::to_json(*slot.value())).value());
    });
    return ruvia::to_json(*fields);
}

ruvia::task<collector::RuntimeSnapshot> loadRuntimeSnapshot(ruvia::db_transaction& db, std::string_view masterKey) {
    using Type = ruvia::db_data_type;
    using Link = service::link::entities::LinkEntity;
    using detail::defaultText;
    collector::RuntimeSnapshot snapshot;
    const auto endpoint = Link::column<"endpoint">("l").to_expr();
    const auto collectorLinks = Link::column<"deleted_at">("l").is_null() && (Link::column<"execution">("l") == "collector");
    auto linkQueryBuilder = db.repository<Link>().query_builder("l");
    linkQueryBuilder.select({ { "id", Link::column<"id">("l").to_expr().cast(Type::text) }, Link::column<"name">("l").select(), { "mode", defaultText(endpoint, "mode") }, Link::column<"protocol">("l").select(), { "ip", defaultText(endpoint, "ip") }, { "port", defaultText(endpoint, "port", "0") }, Link::column<"status">("l").select(), Link::column<"debug_enabled">("l").select() }).where(collectorLinks).add_order_by(Link::column<"id">("l").asc());
    auto links = co_await linkQueryBuilder.get_many<persistence::RuntimeLink>();
    snapshot.links.reserve(links.size());
    std::unordered_map<std::string_view, std::size_t> linkIndexes;
    linkIndexes.reserve(links.size());
    for (auto& row : links) {
        auto& link = snapshot.links.emplace_back();
        link.id = std::move(row).take<"id">();
        link.name = std::move(row).take<"name">();
        link.mode = std::move(row).take<"mode">();
        link.protocol = std::move(row).take<"protocol">();
        link.ip = std::move(row).take<"ip">();
        link.port = detail::port(row.get<"port">());
        link.status = std::move(row).take<"status">();
        link.debugEnabled = row.get<"debug_enabled">();
        linkIndexes.emplace(link.id, snapshot.links.size() - 1);
    }

    const auto targetValue = ruvia::db_expr::column("target");
    auto targetQueryBuilder = db.repository<Link>().query_builder("l");
    targetQueryBuilder.select({ { "link_id", Link::column<"id">("l").to_expr().cast(Type::text) }, { "id", defaultText(targetValue, "id") }, { "name", defaultText(targetValue, "name") }, { "ip", defaultText(targetValue, "ip") }, { "port", defaultText(targetValue, "port", "0") }, { "status", defaultText(targetValue, "status", "enabled") }, { "mqtt", defaultText(targetValue, "mqtt", "{}") } });
    ruvia::pg_query_builder(targetQueryBuilder)
        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(endpoint, "targets"), ruvia::db_expr::value("[]").cast(Type::jsonb) }) }), "target", {}, { .lateral_ = true })
        .builder()
        .where(collectorLinks)
        .and_where(ruvia::pg_column(Link::column<"endpoint">("l")).json_text_equals("mode", "TCP Client"))
        .add_order_by(Link::column<"id">("l").asc());
    for (auto targets = co_await targetQueryBuilder.get_many<persistence::RuntimeTarget>(); auto& row : targets) {
        const auto& linkId = row.get<"link_id">();
        auto& target = snapshot.links[linkIndexes.at(linkId)].targets.emplace_back();
        target.id = std::move(row).take<"id">();
        target.name = std::move(row).take<"name">();
        target.ip = std::move(row).take<"ip">();
        target.port = detail::port(row.get<"port">());
        target.status = std::move(row).take<"status">();
        target.mqttConfig = decryptTargetMqttConfig(row.get<"mqtt">(), masterKey, linkId, target.id);
    }

    // 同一次模型投影分出采集执行上下文与完整实时读模型。
    auto models = co_await loadDeviceModels(db, deviceModelsQuery(db));
    snapshot.devices.reserve(models.size());
    snapshot.realtimeDevices.reserve(models.size());
    for (auto& model : models) {
        auto& realtime = snapshot.realtimeDevices.emplace_back();
        realtime.id = model.device.id;
        realtime.code = model.device.code;
        realtime.name = model.device.name;
        realtime.points = std::move(model.points);
        if (model.execution == "collector" && model.available && model.enabled) {
            snapshot.devices.push_back(std::move(model.device));
        }
    }
    std::ranges::sort(snapshot.realtimeDevices, {}, &collector::RealtimeDeviceDefinition::id);
    co_return snapshot;
}

} // namespace

ruvia::task<void> reloadRuntimeSnapshot(ruvia::web_worker_context& context) {
    auto snapshot = co_await ruvia::db(context).in_transaction(
        [&context](ruvia::db_transaction& transaction) {
            return loadRuntimeSnapshot(transaction, common::masterSecretKey(context));
        },
        ruvia::db_transaction_options{ .isolation_ = ruvia::db_transaction_isolation::repeatable_read, .access_mode_ = ruvia::db_transaction_access_mode::read_only }
    );
    context.worker_state<std::shared_ptr<collector::SnapshotStore>>()->publish(std::move(snapshot));
}

} // namespace service::configuration
