#pragma once

// 数据库配置读取与 Collector 配置投影编排。

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/advisory_lock.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/redis_scope.h"
#include "service/common/secret_key.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/features/collector/collector.service.h"
#include "service/features/collector/collector.types.h"
#include "service/features/configuration/configuration.entity.h"
#include "service/features/configuration/configuration.protocol.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.service.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/startup.h"
#include "service/utils/uuid.h"

namespace service::configuration {

// Configuration writers take the exclusive transaction lock in database triggers.
// Consumers retain this shared lock through their final database/Redis side effects.
template <typename Context, ruvia::db_transaction_callback Callback>
auto lockAcquisition(Context& context, Callback apply) {
    return db(context, "fence").in_transaction([apply = std::move(apply)](ruvia::db_transaction& transaction) mutable -> ruvia::task<ruvia::db_transaction_result_t<Callback>> {
        // pg_transaction::advisory_lock takes an exclusive lock; readers must share this one.
        ruvia::db_query singleton;
        singleton.values({ ruvia::db_expr::value(1) });
        auto lock = transaction.repository<persistence::AcquisitionEpochEntity>().query_builder();
        lock.with("singleton", singleton).from_cte("singleton").select({ { "locked", ruvia::db_expr::call("pg_advisory_xact_lock_shared", { (ruvia::db_expr::value(service::message::lock::kAcquisitionConfiguration)).cast(ruvia::db_data_type::big_int) }) } });
        (void)co_await lock.get_raw_many();
        co_return co_await apply(transaction);
    });
}

template <typename Database>
ruvia::task<std::int64_t> acquisitionEpoch(Database& database, std::string_view nodeId) {
    using Epoch = persistence::AcquisitionEpochEntity;
    auto query = database.template repository<Epoch>().query_builder();
    query.select({ { "epoch", Epoch::column<"epoch">().to_expr() } }).where(Epoch::column<"node_id">() == nodeId);
    co_return (co_await query.template get_scalar<std::int64_t>()).value_or(-1);
}

// Without a consumer, release the lock as soon as the messages have been classified.
template <typename Context, typename Consumer = std::nullptr_t>
ruvia::task<void> fenceAcquisition(Context& context, std::vector<service::message::ParsedDeviceMessage>& messages, Consumer consume = nullptr) {
    if (std::ranges::none_of(messages, [](const auto& value) {
            return !value.configurationDigest.empty();
        })) {
        if constexpr (!std::is_same_v<Consumer, std::nullptr_t>) {
            co_await consume();
        }
        co_return;
    }
    co_await lockAcquisition(context, [&messages, &consume](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        std::map<std::string, std::int64_t, std::less<>> epochs;
        for (auto& value : messages) {
            if (value.configurationDigest.empty() || value.historyOnly) {
                continue;
            }
            auto found = epochs.find(value.connectionId);
            if (found == epochs.end()) {
                found = epochs.emplace(value.connectionId, co_await acquisitionEpoch(transaction, value.connectionId)).first;
            }
            value.historyOnly = value.configurationEpoch < 0 || value.configurationEpoch != found->second;
        }
        if constexpr (!std::is_same_v<Consumer, std::nullptr_t>) {
            co_await consume();
        }
    });
}

// DTU 注册包/心跳包内容 → 字节。
inline std::vector<std::uint8_t> packetBytes(std::string_view mode, std::string_view content) {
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
    const auto bytes = message::fromHex(normalized);
    if (bytes.empty() && !normalized.empty()) {
        throw std::runtime_error("Invalid HEX DTU registration content");
    }
    return bytes;
}

namespace detail {

inline std::int64_t integerInRange(std::string_view value, std::int64_t minimum, std::int64_t maximum, std::int64_t fallback) noexcept {
    const auto parsed = configIntegerText(value, fallback);
    return parsed < minimum || parsed > maximum ? fallback : parsed;
}

inline std::uint16_t port(std::string_view value) noexcept {
    return static_cast<std::uint16_t>(integerInRange(value, 0, (std::numeric_limits<std::uint16_t>::max)(), 0));
}

inline ruvia::db_expr defaultText(const ruvia::db_expr& object, std::string_view key, std::string_view fallback = "") {
    return ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(object, key), ruvia::db_expr::value(fallback) });
}

} // namespace detail

// 设备参数与协议默认值的唯一数据库投影；调用方追加真实执行上下文的筛选。
template <typename Database>
auto deviceModelsQuery(Database&& database) {
    using Type = ruvia::db_data_type;
    using Device = persistence::DeviceEntity;
    using Link = persistence::LinkEntity;
    using Model = persistence::DeviceModelEntity;

    const auto parameters = Device::column<"protocol_params">("d").to_expr();
    const auto config = Model::column<"config">("p").to_expr();
    using detail::defaultText;
    const auto heartbeat = ruvia::pg_expr::json_get(parameters, "heartbeat");
    const auto registration = ruvia::pg_expr::json_get(parameters, "registration");
    const auto connection = ruvia::pg_expr::json_get(config, "connection");
    const auto packet = ruvia::pg_expr::json_get(config, "packet");
    auto deviceQueryBuilder = database.template repository<Device>().query_builder("d");
    deviceQueryBuilder.select({ { "id", Device::column<"id">("d").to_expr().cast(Type::text) }, { "device_code", defaultText(parameters, "device_code", "") }, { "name", Device::column<"name">("d").to_expr() }, { "link_id", Device::column<"link_id">("d").to_expr().cast(Type::text) }, { "target_id", defaultText(parameters, "target_id", "") }, { "protocol", ruvia::db_expr::coalesce({ Model::column<"protocol">("p").to_expr(), ruvia::db_expr::value("") }) }, { "timezone", defaultText(parameters, "timezone", service::message::device::kDefaultTimezone) }, { "online_timeout", defaultText(parameters, "online_timeout", "300") }, { "heartbeat_mode", defaultText(heartbeat, "mode", "OFF") }, { "heartbeat_content", defaultText(heartbeat, "content", "") }, { "registration_mode", defaultText(registration, "mode", "OFF") }, { "registration_content", defaultText(registration, "content", "") }, { "modbus_mode", defaultText(parameters, "modbus_mode", "TCP") }, { "slave_id", defaultText(parameters, "slave_id", "1") }, { "s7_mode", defaultText(connection, "mode", "RACK_SLOT") }, { "s7_connection_type", defaultText(connection, "connectionType", "PG") }, { "s7_rack", defaultText(connection, "rack", "0") }, { "s7_slot", defaultText(connection, "slot", "1") }, { "s7_local_tsap", defaultText(connection, "localTSAP", "0100") }, { "s7_remote_tsap", defaultText(connection, "remoteTSAP", "0101") }, { "s7_handshake_timeout", defaultText(connection, "handshakeTimeout", "5000") }, { "s7_probe_timeout", defaultText(connection, "directProbeTimeout", "5000") }, { "s7_probe_mode", defaultText(connection, "probeMode", "STANDARD") }, { "read_interval", defaultText(config, "readInterval", "300") }, { "storage_policy", defaultText(config, "storagePolicy", "report") }, { "storage_interval", defaultText(config, "storageIntervalSeconds", "0") }, { "command_fast_read_duration", defaultText(config, "commandFastReadDuration", "60") }, { "command_fast_read_interval", defaultText(config, "commandFastReadInterval", "1") }, { "modbus_merge_gap", defaultText(packet, "mergeGap", "100") }, { "modbus_max_quantity", defaultText(packet, "maxQuantity", "125") }, { "model_id", ruvia::db_expr::coalesce({ Model::column<"id">("p").to_expr().cast(Type::text), ruvia::db_expr::value("") }) }, { "sl651_response_mode", defaultText(config, "responseMode", "M1") }, { "debug_enabled", Device::column<"debug_enabled">("d").to_expr() }, { "mc_frame", defaultText(connection, "frame", "3E") }, { "dlt645_version", defaultText(connection, "version", "2007") }, { "mc_network", defaultText(connection, "network", "0") }, { "mc_station", defaultText(connection, "station", "255") }, { "mc_module_io", defaultText(connection, "moduleIo", "1023") }, { "mc_multidrop", defaultText(connection, "multidrop", "0") }, { "mc_monitoring_timer", defaultText(connection, "monitoringTimer", "16") }, { "fins_destination_network", defaultText(connection, "destinationNetwork", "0") }, { "fins_destination_node", defaultText(connection, "destinationNode", "0") }, { "fins_destination_unit", defaultText(connection, "destinationUnit", "0") }, { "fins_source_network", defaultText(connection, "sourceNetwork", "0") }, { "fins_source_node", defaultText(connection, "sourceNode", "0") }, { "fins_source_unit", defaultText(connection, "sourceUnit", "0") }, { "dlt645_wakeup_bytes", defaultText(connection, "wakeupBytes", "4") }, { "dlt645_write_password", defaultText(connection, "writePassword", "") }, { "dlt645_operator_code", defaultText(connection, "operatorCode", "") }, { "config", ruvia::db_expr::coalesce({ config.cast(Type::text), ruvia::db_expr::value("") }) }, { "parameters", defaultText(parameters, "parameters", "{}") }, { "endpoint", Link::column<"endpoint">("l").to_expr().cast(Type::text) }, { "link_name", Link::column<"name">("l").to_expr() }, { "link_status", Link::column<"status">("l").to_expr() }, { "link_debug_enabled", Link::column<"debug_enabled">("l").to_expr() }, { "device_status", Device::column<"status">("d").to_expr() }, { "enabled", Model::column<"enabled">("p").is_true() }, { "execution", Link::column<"execution">("l").to_expr() }, { "available", Link::column<"deleted_at">("l").is_null() && Model::column<"deleted_at">("p").is_null() } });
    deviceQueryBuilder.template join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l").to_expr() == Device::column<"link_id">("d").to_expr())
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"device_id">("p").to_expr() == Device::column<"id">("d").to_expr())
        .and_where(Device::column<"deleted_at">("d").is_null());
    deviceQueryBuilder.add_order_by(Device::column<"link_id">("d").to_expr()).add_order_by(Device::column<"id">("d").to_expr());

    return deviceQueryBuilder;
}

namespace detail {

inline std::vector<DeviceModel> decodeDeviceModels(ruvia::entity_rows<persistence::RuntimeDevice> rows) {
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

} // namespace detail

template <typename Database, typename Query>
ruvia::task<std::vector<DeviceModel>> loadDeviceModels(Database& database, const Query& deviceQuery) {
    auto devices = detail::decodeDeviceModels(co_await deviceQuery.template get_many<persistence::RuntimeDevice>());
    if (devices.empty()) {
        co_return devices;
    }
    using Source = persistence::ExternalIoSourceEntity;
    using Binding = persistence::ExternalIoBindingEntity;
    using Protocol = persistence::ProtocolConfigEntity;
    using Op = ruvia::db_binary_operator;
    std::vector<ruvia::db_expr> ids;
    ids.reserve(devices.size());
    std::map<std::string_view, DeviceModel*, std::less<>> byId;
    for (auto& model : devices) {
        ids.push_back((ruvia::db_expr::value(model.device.id)).cast(ruvia::db_data_type::uuid));
        byId.emplace(model.device.id, &model);
    }
    auto ioBuilder = database.template repository<Source>().query_builder("s");
    ioBuilder.select({ { "device", (Source::column<"device_id">("s").to_expr()).cast(ruvia::db_data_type::text) }, { "model", (Source::column<"protocol_config_id">("s").to_expr()).cast(ruvia::db_data_type::text) }, { "derived", Source::column<"derived_config">("s").to_expr() }, { "config", Protocol::column<"config">("p").to_expr() }, { "point", (Binding::column<"point_id">("b").to_expr()).cast(ruvia::db_data_type::text) }, { "kind", Binding::column<"kind">("b").to_expr() }, { "channel", Binding::column<"channel">("b").to_expr() } })
        .template join<Protocol>(ruvia::db_join_type::inner, "p", Protocol::column<"id">("p").to_expr() == Source::column<"protocol_config_id">("s").to_expr())
        .template join_using<Binding>(ruvia::db_join_type::inner, "b", { Binding::column<"device_id">().name() })
        .where(ruvia::db_expr::binary(Source::column<"device_id">("s").to_expr(), Op::in, ruvia::db_expr::list(ids)).is_true())
        .add_order_by(Source::column<"device_id">("s").to_expr())
        .add_order_by(Binding::column<"point_id">("b").to_expr());
    for (auto rows = co_await ioBuilder.template get_many<persistence::ExternalIoPointBinding>(); auto& row : rows) {
        auto& model = *byId.at(row.template get<"device">());
        if (model.configurationInvalid) {
            continue;
        }
        if (model.externalIo.empty()) {
            model.externalIoModelId = std::move(row).template take<"model">();
            model.deviceDerivedConfig = std::move(row).template take<"derived">();
            model.externalIoConfig = std::move(row).template take<"config">();
        }
        model.externalIo.push_back({ .id = std::move(row).template take<"point">(), .channel = std::move(row).template take<"channel">(), .kind = std::move(row).template take<"kind">() });
    }
    for (auto& model : devices) {
        if (model.externalIo.empty()) {
            continue;
        }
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
            const auto id = point.get<ruvia::string>("id").take_value();
            for (auto& bound : model.externalIo) {
                if (id && bound.id == id->view()) {
                    const auto name = point.get<ruvia::string>("name").take_value();
                    const auto unit = point.get<ruvia::string>("unit").take_value();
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
        const auto combined = service::common::orderDerivedPoints(parsedDerivedConfig.value(), sources);
        model.derivedPoints = combined;
        for (const auto& point : combined) {
            if (std::ranges::none_of(model.points, [&](const auto& existing) {
                    return existing.id == point.id;
                })) {
                model.points.push_back({ point.id, point.name, point.unit });
            }
        }
    }
    co_return devices;
}

// Collector 执行边界：停用设备/链路/模型不参与采集；Edge 则必须下发 enabled=false。
template <typename Database>
ruvia::task<std::vector<service::collector::DeviceDefinition>> loadDeviceDefinitions(Database& db, std::string_view deviceId = {}) {
    using Device = persistence::DeviceEntity;
    using Link = persistence::LinkEntity;
    using Model = persistence::DeviceModelEntity;
    auto query = deviceModelsQuery(db);
    query.and_where(Link::column<"execution">("l").to_expr() == ruvia::db_expr::value("collector"))
        .and_where(Device::column<"status">("d").to_expr() == ruvia::db_expr::value("enabled"))
        .and_where(Link::column<"status">("l").to_expr() == ruvia::db_expr::value("enabled"))
        .and_where(Model::column<"enabled">("p").is_true())
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Model::column<"deleted_at">("p").is_null());
    if (!deviceId.empty()) {
        query.and_where(Device::column<"id">("d").to_expr() == (ruvia::db_expr::value(deviceId)).cast(ruvia::db_data_type::uuid));
    }
    auto models = co_await loadDeviceModels(db, query);
    std::vector<service::collector::DeviceDefinition> devices;
    devices.reserve(models.size());
    for (auto& model : models) {
        if (model.enabled) {
            devices.push_back(std::move(model.device));
        }
    }
    co_return devices;
}

[[nodiscard]] inline std::string decryptTargetMqttConfig(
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
    const auto password = parsed.value().get<ruvia::string>("password").take_value();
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

// Collector 运行快照：collector 链路与目标、启用的 collector 设备，以及全部未删除设备的实时点位读模型。
template <typename Database>
ruvia::task<service::collector::RuntimeSnapshot> loadRuntimeSnapshot(Database& db, std::string_view masterKey = {}) {
    using Type = ruvia::db_data_type;
    using Link = persistence::LinkEntity;
    service::collector::RuntimeSnapshot snapshot;
    const auto endpoint = Link::column<"endpoint">("l").to_expr();
    using detail::defaultText;
    const auto collector = Link::column<"deleted_at">("l").is_null() && (Link::column<"execution">("l") == "collector");
    auto linkQueryBuilder = db.template repository<Link>().query_builder("l");
    linkQueryBuilder.select({ { "id", Link::column<"id">("l").to_expr().cast(Type::text) }, { "name", Link::column<"name">("l").to_expr() }, { "mode", defaultText(endpoint, "mode") }, { "protocol", Link::column<"protocol">("l").to_expr() }, { "ip", defaultText(endpoint, "ip") }, { "port", defaultText(endpoint, "port", "0") }, { "status", Link::column<"status">("l").to_expr() }, { "debug_enabled", Link::column<"debug_enabled">("l").to_expr() } }).where(collector).add_order_by(Link::column<"id">("l").to_expr());
    auto links = co_await linkQueryBuilder.template get_many<persistence::RuntimeLink>();
    snapshot.links.reserve(links.size());
    for (auto& row : links) {
        auto& link = snapshot.links.emplace_back();
        link.id = std::move(row).template take<"id">();
        link.name = std::move(row).template take<"name">();
        link.mode = std::move(row).template take<"mode">();
        link.protocol = std::move(row).template take<"protocol">();
        link.ip = std::move(row).template take<"ip">();
        link.port = detail::port(row.template get<"port">());
        link.status = std::move(row).template take<"status">();
        link.debugEnabled = row.template get<"debug_enabled">();
    }
    std::unordered_map<std::string_view, std::size_t> linkIndexes;
    linkIndexes.reserve(snapshot.links.size());
    for (std::size_t index = 0; index < snapshot.links.size(); ++index) {
        linkIndexes.emplace(snapshot.links[index].id, index);
    }

    const auto targetValue = ruvia::db_expr::column("target");
    auto targetQueryBuilder = db.template repository<Link>().query_builder("l");
    targetQueryBuilder.select({ { "link_id", Link::column<"id">("l").to_expr().cast(Type::text) }, { "id", defaultText(targetValue, "id") }, { "name", defaultText(targetValue, "name") }, { "ip", defaultText(targetValue, "ip") }, { "port", defaultText(targetValue, "port", "0") }, { "status", defaultText(targetValue, "status", "enabled") }, { "mqtt", defaultText(targetValue, "mqtt", "{}") } });
    ruvia::pg_query_builder(targetQueryBuilder)
        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(endpoint, "targets"), ruvia::db_expr::value("[]").cast(Type::jsonb) }) }), "target", {}, { .lateral_ = true })
        .builder()
        .where(collector)
        .and_where(ruvia::pg_column(Link::column<"endpoint">("l")).json_text_equals("mode", "TCP Client"))
        .add_order_by(Link::column<"id">("l").to_expr());
    for (auto targets = co_await targetQueryBuilder.template get_many<persistence::RuntimeTarget>(); auto& row : targets) {
        const auto& linkId = row.template get<"link_id">();
        const auto link = linkIndexes.find(linkId);
        if (link == linkIndexes.end()) {
            continue;
        }
        auto& target = snapshot.links[link->second].targets.emplace_back();
        target.id = std::move(row).template take<"id">();
        target.name = std::move(row).template take<"name">();
        target.ip = std::move(row).template take<"ip">();
        target.port = detail::port(row.template get<"port">());
        target.status = std::move(row).template take<"status">();
        target.mqttConfig = decryptTargetMqttConfig(row.template get<"mqtt">(), masterKey, linkId, target.id);
    }

    // 同一次模型投影分出采集执行上下文与完整实时读模型；不再另行展开协议 JSON。
    auto models = co_await loadDeviceModels(db, deviceModelsQuery(db));
    snapshot.devices.reserve(models.size());
    snapshot.realtimeDevices.reserve(models.size());
    for (auto& model : models) {
        service::collector::RealtimeDeviceDefinition realtime;
        realtime.id = model.device.id;
        realtime.code = model.device.code;
        realtime.name = model.device.name;
        realtime.points = std::move(model.points);
        snapshot.realtimeDevices.push_back(std::move(realtime));
        if (model.execution == "collector" && model.available && model.enabled) {
            snapshot.devices.push_back(std::move(model.device));
        }
    }
    std::ranges::sort(snapshot.realtimeDevices, {}, &service::collector::RealtimeDeviceDefinition::id);

    co_return snapshot;
}

class ConfigurationService final {
  public:
    template <typename Context>
    static ruvia::task<void> initialize(Context& context) {
        const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value();
        co_await service::utils::initializeOnce(
            context,
            service::message::lock::kConfigurationStartup,
            service::message::configuration::startupProjectionKey(identity.instanceId),
            [](Context& owner) -> ruvia::task<void> {
                (void)co_await project(owner);
            }
        );
    }

    template <typename Context>
    static ruvia::task<std::string> project(Context& context, bool notify = false) {
        auto version = co_await db(context).in_transaction([&context](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
            // Load only after earlier projections finish, so a slower request cannot overwrite newer state.
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kConfigurationProjection);
            auto snapshot = co_await service::configuration::loadRuntimeSnapshot(transaction, service::common::masterSecretKey(context));
            co_return co_await service::collector::config::project(redis(context), snapshot, context.template worker_state<service::common::UuidV7State>());
        });
        if (notify) {
            co_await service::live::publish(redis(context), context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kRuntimeConfig);
        }
        co_return version;
    }

    // Serialize retirement with publication, so an active generation cannot be
    // removed while another Worker switches the pointer. Return the next real
    // inactive generation deadline instead of scheduling a periodic scan.
    template <typename Context>
    static ruvia::task<std::optional<std::int64_t>> retireSnapshots(Context& context) {
        return db(context).in_transaction([&context](ruvia::db_transaction& transaction) -> ruvia::task<std::optional<std::int64_t>> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kConfigurationProjection);
            const auto redisExecutor = redis(context);
            const auto active = co_await redisExecutor.get(service::message::projection::kRuntimeActiveVersionKey);
            if (!active) {
                co_return std::nullopt;
            }
            co_await service::collector::config::eraseExpiredSnapshots(redisExecutor, service::message::utcNowMilliseconds(), *active);
            const auto generations = co_await redisExecutor.zrange_with_scores(service::message::projection::kRuntimeVersionsKey, 0, 1);
            for (const auto& generation : generations) {
                if (generation.value() == *active) {
                    continue;
                }
                const auto createdAt = service::utils::redis::deadlineScore(generation.score());
                constexpr auto grace = service::collector::config::kSnapshotGraceMilliseconds;
                if (createdAt > (std::numeric_limits<std::int64_t>::max)() - grace) {
                    throw std::runtime_error("invalid runtime snapshot deadline");
                }
                co_return createdAt + grace;
            }
            co_return std::nullopt;
        });
    }

    // 处理一批运行配置变更流条目：按持久回执跳过已处理事件；link/device/protocol 变更重新投影运行配置，
    // device 变更另向告警元数据变更流发布一条通知（alert 运行时消费后刷新元数据），最后写入回执。
    // 返回是否执行了投影；回执写入后才由调用方确认（XACK/XDEL）这些条目。
    template <typename Context>
    static ruvia::task<bool> applyRuntimeChanges(Context& context, std::string_view consumer, const std::vector<service::message::StreamMessage>& messages) {
        const auto eventIds = service::messaging::idempotency::eventIds(messages);
        const auto pendingIds = co_await service::messaging::idempotency::pending(context, consumer, eventIds);
        bool projectionRequired = false;
        bool deviceChanged = false;
        for (const auto& message : messages) {
            if (!service::messaging::idempotency::shouldProcess(message, pendingIds)) {
                continue;
            }
            const auto aggregate = message.get("aggregate");
            projectionRequired = projectionRequired || aggregate == "link" || aggregate == "device" || aggregate == "protocol";
            deviceChanged = deviceChanged || aggregate == "device";
        }
        if (projectionRequired) {
            (void)co_await project(context, true);
        }
        if (deviceChanged) {
            const std::vector<service::message::StreamField> fields{ { "aggregate", "device" } };
            (void)co_await service::messaging::stream::publishAndWake(
                redis(context),
                context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                service::message::alert::kMetadataChangesStream,
                fields,
                std::nullopt,
                service::message::WorkerStreamTask::FreshnessAlerts,
                10000,
                context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId
            );
        }
        co_await service::messaging::idempotency::markProcessed(context, consumer, eventIds);
        co_return projectionRequired;
    }
};

} // namespace service::configuration
