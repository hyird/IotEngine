#pragma once

// 数据库配置读取与 Collector 配置投影编排。

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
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
#include "service/utils/number.h"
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
    ruvia::db_find_options options;
    options.where_ = persistence::AcquisitionEpochEntity::column<"node_id">() == nodeId;
    const auto row = co_await database.template repository<persistence::AcquisitionEpochEntity>().find_first(options);
    co_return row ? row->template get<"epoch">() : -1;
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

template <typename Row>
std::string cell(const Row& row, std::size_t column) {
    return row[column].template as<std::string>().value_or(std::string{});
}

// JSON ->> returns text; configuration also accepts integral decimal and exponent tokens.
template <typename Row>
std::int64_t cellInt(const Row& row, std::size_t column, std::int64_t fallback = 0) {
    return configIntegerText(row[column].template as<std::string_view>().value_or(std::string_view{}), fallback);
}

template <typename Row>
std::uint16_t cellPort(const Row& row, std::size_t column, std::uint16_t fallback = 0) {
    return static_cast<std::uint16_t>(integerInRange(
        row[column].template as<std::string_view>().value_or(std::string_view{}),
        0,
        std::numeric_limits<std::uint16_t>::max(),
        fallback
    ));
}

template <typename Row>
std::uint8_t cellUInt8(const Row& row, std::size_t column, std::uint8_t fallback = 0) {
    return static_cast<std::uint8_t>(integerInRange(
        row[column].template as<std::string_view>().value_or(std::string_view{}),
        0,
        std::numeric_limits<std::uint8_t>::max(),
        fallback
    ));
}

template <typename Row>
bool cellBool(const Row& row, std::size_t column) {
    return row[column].template as<bool>().value_or(false);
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
    const auto defaultText = [](const ruvia::db_expr& object, std::string_view key, std::string_view fallback) {
        return ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(object, key), ruvia::db_expr::value(fallback) });
    };
    const auto heartbeat = ruvia::pg_expr::json_get(parameters, "heartbeat");
    const auto registration = ruvia::pg_expr::json_get(parameters, "registration");
    const auto connection = ruvia::pg_expr::json_get(config, "connection");
    const auto packet = ruvia::pg_expr::json_get(config, "packet");
    auto deviceQueryBuilder = database.template repository<Device>().query_builder("d");
    deviceQueryBuilder.select({ { "id", (Device::column<"id">("d").to_expr()).cast(Type::text) }, { "value1", ruvia::pg_expr::json_get_text(parameters, "device_code") }, { "name", Device::column<"name">("d").to_expr() }, { "link_id", (Device::column<"link_id">("d").to_expr()).cast(Type::text) }, { "endpoint", ruvia::pg_expr::json_get_text(Link::column<"endpoint">("l").to_expr(), "mode") }, { "value5", defaultText(parameters, "target_id", "") }, { "protocol", Model::column<"protocol">("p").to_expr() }, { "value7", defaultText(parameters, "timezone", service::message::device::kDefaultTimezone) }, { "value8", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(parameters, "online_timeout"), ruvia::db_expr::value("")), ruvia::db_expr::value("300") }) }, { "value9", defaultText(heartbeat, "mode", "OFF") }, { "value10", defaultText(heartbeat, "content", "") }, { "value11", defaultText(registration, "mode", "OFF") }, { "value12", defaultText(registration, "content", "") }, { "value13", defaultText(parameters, "modbus_mode", "TCP") }, { "value14", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(parameters, "slave_id"), ruvia::db_expr::value("")), ruvia::db_expr::value("1") }) }, { "value15", defaultText(connection, "mode", "RACK_SLOT") }, { "value16", defaultText(connection, "connectionType", "PG") }, { "value17", defaultText(connection, "rack", "0") }, { "value18", defaultText(connection, "slot", "1") }, { "value19", defaultText(connection, "localTSAP", "0100") }, { "value20", defaultText(connection, "remoteTSAP", "0101") }, { "value21", defaultText(connection, "handshakeTimeout", "5000") }, { "value22", defaultText(connection, "directProbeTimeout", "5000") }, { "value23", defaultText(connection, "probeMode", "STANDARD") }, { "value24", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(config, "readInterval"), ruvia::db_expr::value("")), ruvia::db_expr::value("300") }) }, { "value25", defaultText(config, "storagePolicy", "report") }, { "value26", defaultText(config, "commandFastReadDuration", "60") }, { "value27", defaultText(config, "commandFastReadInterval", "1") }, { "value28", defaultText(packet, "mergeGap", "100") }, { "value29", defaultText(packet, "maxQuantity", "125") }, { "value30", (Model::column<"id">("p").to_expr()).cast(Type::text) }, { "value31", defaultText(config, "responseMode", "M1") }, { "debug_enabled", Device::column<"debug_enabled">("d").to_expr() }, { "value33", defaultText(connection, "frame", "3E") }, { "value34", defaultText(connection, "version", "2007") }, { "value35", defaultText(connection, "network", "0") }, { "value36", defaultText(connection, "station", "255") }, { "value37", defaultText(connection, "moduleIo", "1023") }, { "value38", defaultText(connection, "multidrop", "0") }, { "value39", defaultText(connection, "monitoringTimer", "16") }, { "value40", defaultText(connection, "destinationNetwork", "0") }, { "value41", defaultText(connection, "destinationNode", "0") }, { "value42", defaultText(connection, "destinationUnit", "0") }, { "value43", defaultText(connection, "sourceNetwork", "0") }, { "value44", defaultText(connection, "sourceNode", "0") }, { "value45", defaultText(connection, "sourceUnit", "0") }, { "value46", defaultText(connection, "wakeupBytes", "4") }, { "value47", defaultText(connection, "writePassword", "") }, { "value48", defaultText(connection, "operatorCode", "") }, { "value49", (config).cast(Type::text) }, { "value50", defaultText(parameters, "parameters", "{}") }, { "value51", (Link::column<"endpoint">("l").to_expr()).cast(Type::text) }, { "value52", Link::column<"name">("l").to_expr() }, { "status", Link::column<"status">("l").to_expr() }, { "value54", Link::column<"debug_enabled">("l").to_expr() }, { "value55", Device::column<"status">("d").to_expr() }, { "enabled", Model::column<"enabled">("p").to_expr() }, { "execution", Link::column<"execution">("l").to_expr() }, { "deleted_at", Link::column<"deleted_at">("l").is_null() && Model::column<"deleted_at">("p").is_null() } });
    deviceQueryBuilder.add_select({ { "storage_interval", defaultText(config, "storageIntervalSeconds", "0") } });
    deviceQueryBuilder.template join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l").to_expr() == Device::column<"link_id">("d").to_expr())
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"device_id">("p").to_expr() == Device::column<"id">("d").to_expr())
        .and_where(Device::column<"deleted_at">("d").is_null());
    deviceQueryBuilder.add_order_by(Device::column<"link_id">("d").to_expr()).add_order_by(Device::column<"id">("d").to_expr());

    return deviceQueryBuilder;
}

template <typename Database, typename Query>
ruvia::task<std::vector<DeviceModel>> loadDeviceModels(Database& database, const Query& deviceQuery) {
    using detail::cell;
    using detail::cellBool;
    using detail::cellInt;
    const auto rows = co_await deviceQuery.get_raw_many();
    std::vector<DeviceModel> devices;
    devices.reserve(rows.size());
    for (const auto& row : rows) {
        DeviceModel model;
        auto& device = model.device;
        device.id = cell(row, 0);
        device.code = cell(row, 1);
        device.name = cell(row, 2);
        device.linkId = cell(row, 3);
        device.linkMode = cell(row, 4);
        device.targetId = cell(row, 5);
        device.protocol = cell(row, 6);
        device.timezone = cell(row, 7);
        device.onlineTimeout = cellInt(row, 8, 300);
        device.heartbeatMode = cell(row, 9);
        device.heartbeatBytes = packetBytes(device.heartbeatMode, row[10].template as<std::string_view>().value_or(std::string_view{}));
        device.registrationMode = cell(row, 11);
        device.registrationBytes = packetBytes(device.registrationMode, row[12].template as<std::string_view>().value_or(std::string_view{}));
        if (device.linkMode != "TCP Server" || device.protocol == "SL651") {
            device.heartbeatMode = "OFF";
            device.heartbeatBytes.clear();
            device.registrationMode = "OFF";
            device.registrationBytes.clear();
        }
        device.modbusMode = cell(row, 13);
        device.slaveId = detail::cellUInt8(row, 14, 1);
        device.s7ConnectionMode = cell(row, 15);
        device.s7ConnectionType = cell(row, 16);
        device.s7Rack = cellInt(row, 17);
        device.s7Slot = cellInt(row, 18, 1);
        device.s7LocalTsap = cell(row, 19);
        device.s7RemoteTsap = cell(row, 20);
        device.s7HandshakeTimeoutMs = cellInt(row, 21);
        device.s7DirectProbeTimeoutMs = cellInt(row, 22);
        device.s7ProbeMode = cell(row, 23);
        device.readInterval = std::clamp<std::int64_t>(cellInt(row, 24, 300), 1, std::numeric_limits<std::uint32_t>::max());
        device.calculationConfig = cell(row, 49);
        device.parameters = cell(row, 50);
        device.storagePolicy = cell(row, 25);
        device.storageIntervalSeconds = std::clamp<std::int64_t>(cellInt(row, 59, 0), 0, service::message::kStorageIntervalSecondsMaximum);
        device.commandFastReadDuration = std::clamp<std::int64_t>(cellInt(row, 26, 60), 0, 3600);
        device.commandFastReadInterval = std::clamp<std::int64_t>(cellInt(row, 27, 1), 1, 3600);
        device.modbusMergeGap = cellInt(row, 28, 100);
        device.modbusMaxQuantity = cellInt(row, 29, 125);
        device.modelId = cell(row, 30);
        device.sl651ResponseMode = cell(row, 31);
        device.debugEnabled = cellBool(row, 32);
        service::collector::ConnectionConfig::apply(device, { { "mc_frame", cell(row, 33) }, { "dlt645_version", cell(row, 34) }, { "mc_network", cell(row, 35) }, { "mc_station", cell(row, 36) }, { "mc_module_io", cell(row, 37) }, { "mc_multidrop", cell(row, 38) }, { "mc_monitoring_timer", cell(row, 39) }, { "fins_destination_network", cell(row, 40) }, { "fins_destination_node", cell(row, 41) }, { "fins_destination_unit", cell(row, 42) }, { "fins_source_network", cell(row, 43) }, { "fins_source_node", cell(row, 44) }, { "fins_source_unit", cell(row, 45) }, { "dlt645_wakeup_bytes", cell(row, 46) }, { "dlt645_write_password", cell(row, 47) }, { "dlt645_operator_code", cell(row, 48) } });
        const std::string_view endpointJson = row[51].template as<std::string_view>().value_or(std::string_view{});
        const auto parsedEndpoint = ruvia::parse_json<EndpointConfig>(endpointJson);
        if (!parsedEndpoint.has_value()) {
            throw std::invalid_argument("invalid endpoint configuration");
        }
        const auto& endpoint = parsedEndpoint.value();

        model.endpoint.name = cell(row, 52);
        model.endpoint.enabled = cell(row, 53) == "enabled";
        model.endpoint.debugEnabled = cellBool(row, 54);
        model.enabled = model.endpoint.enabled && cell(row, 55) == "enabled" && cellBool(row, 56);
        model.execution = cell(row, 57);
        model.available = cellBool(row, 58);
        model.endpoint.transport = configText(endpoint.get<"transport">());
        model.endpoint.interfaceName = configText(endpoint.get<"interfaceName">());
        model.endpoint.mode = configText(endpoint.get<"mode">());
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
        devices.push_back(std::move(model));
    }
    if (devices.empty()) {
        co_return devices;
    }
    using Source = persistence::ExternalIoSourceEntity;
    using Binding = persistence::ExternalIoBindingEntity;
    using Protocol = persistence::ProtocolConfigEntity;
    using Op = ruvia::db_binary_operator;
    std::vector<ruvia::db_expr> ids;
    std::map<std::string, DeviceModel*, std::less<>> byId;
    for (auto& model : devices) {
        ids.push_back((ruvia::db_expr::value(model.device.id)).cast(ruvia::db_data_type::uuid));
        byId.emplace(model.device.id, &model);
    }
    auto ioBuilder = database.template repository<Source>().query_builder("s");
    ioBuilder.select({ { "device", (Source::column<"device_id">("s").to_expr()).cast(ruvia::db_data_type::text) }, { "model", (Source::column<"protocol_config_id">("s").to_expr()).cast(ruvia::db_data_type::text) }, { "derived", Source::column<"derived_config">("s").to_expr() }, { "config", Protocol::column<"config">("p").to_expr() }, { "point", (Binding::column<"point_id">("b").to_expr()).cast(ruvia::db_data_type::text) }, { "kind", Binding::column<"kind">("b").to_expr() }, { "channel", Binding::column<"channel">("b").to_expr() } })
        .template join<Protocol>(ruvia::db_join_type::inner, "p", Protocol::column<"id">("p").to_expr() == Source::column<"protocol_config_id">("s").to_expr())
        .template join<Binding>(ruvia::db_join_type::inner, "b", Binding::column<"device_id">("b").to_expr() == Source::column<"device_id">("s").to_expr())
        .where(ruvia::db_expr::binary(Source::column<"device_id">("s").to_expr(), Op::in, ruvia::db_expr::list(ids)).is_true())
        .add_order_by(Source::column<"device_id">("s").to_expr())
        .add_order_by(Binding::column<"point_id">("b").to_expr());
    for (const auto& row : co_await ioBuilder.get_raw_many()) {
        auto& model = *byId.at(cell(row, 0));
        if (model.configurationInvalid) {
            continue;
        }
        model.externalIoModelId = cell(row, 1);
        model.deviceDerivedConfig = cell(row, 2);
        model.externalIoConfig = cell(row, 3);
        model.externalIo.push_back({ .id = cell(row, 4), .channel = cell(row, 6), .kind = cell(row, 5) });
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
        const auto ioPoints = io.get<ruvia::json_value>("points").take_value();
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
    using detail::cell;
    using detail::cellBool;
    using detail::cellInt;
    service::collector::RuntimeSnapshot snapshot;

    using Type = ruvia::db_data_type;
    const auto endpointText = [&](std::string_view key) {
        return ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"endpoint">().name()), key);
    };
    auto linkQueryBuilder = db.template repository<service::configuration::persistence::LinkEntity>().query_builder();
    linkQueryBuilder.select({ { "id", (ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"id">().name())).cast(Type::text) }, { "name", ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"name">().name()) }, { "value2", endpointText("mode") }, { "protocol", ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"protocol">().name()) }, { "value4", ruvia::db_expr::coalesce({ endpointText("ip"), ruvia::db_expr::value("") }) }, { "value5", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(endpointText("port"), ruvia::db_expr::value("")), ruvia::db_expr::value("0") }) }, { "status", ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"status">().name()) }, { "debug_enabled", ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"debug_enabled">().name()) } }).and_where(ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"deleted_at">().name()).is_null()).and_where(ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"execution">().name()) == ruvia::db_expr::value("collector")).add_order_by(ruvia::db_expr::column(service::configuration::persistence::LinkEntity::column<"id">().name()));
    const auto links = co_await linkQueryBuilder.get_raw_many();
    for (const auto& row : links) {
        service::collector::LinkDefinition link;
        link.id = cell(row, 0);
        link.name = cell(row, 1);
        link.mode = cell(row, 2);
        link.protocol = cell(row, 3);
        link.ip = cell(row, 4);
        link.port = detail::cellPort(row, 5);
        link.status = cell(row, 6);
        link.debugEnabled = cellBool(row, 7);
        snapshot.links.push_back(std::move(link));
    }
    std::unordered_map<std::string_view, std::size_t> linkIndexes;
    linkIndexes.reserve(snapshot.links.size());
    for (std::size_t index = 0; index < snapshot.links.size(); ++index) {
        linkIndexes.emplace(snapshot.links[index].id, index);
    }

    const auto targetText = [&](std::string_view key) {
        return ruvia::pg_expr::json_get_text(ruvia::db_expr::column("target"), key);
    };
    auto targetQueryBuilder = db.template repository<service::configuration::persistence::LinkEntity>().query_builder("l");
    ruvia::pg_query_builder(targetQueryBuilder.select({ { "id", (ruvia::db_expr::table_column("l", service::configuration::persistence::LinkEntity::column<"id">().name())).cast(Type::text) }, { "value1", targetText("id") }, { "value2", targetText("name") }, { "value3", targetText("ip") }, { "value4", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(targetText("port"), ruvia::db_expr::value("")), ruvia::db_expr::value("0") }) }, { "value5", ruvia::db_expr::coalesce({ targetText("status"), ruvia::db_expr::value("enabled") }) }, { "value6", ruvia::db_expr::coalesce({ targetText("mqtt"), ruvia::db_expr::value("{}") }) } })).join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("l", service::configuration::persistence::LinkEntity::column<"endpoint">().name()), "targets"), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) }), "target", {}, { .lateral_ = true }).builder().and_where(ruvia::db_expr::table_column("l", service::configuration::persistence::LinkEntity::column<"deleted_at">().name()).is_null()).and_where(ruvia::db_expr::table_column("l", service::configuration::persistence::LinkEntity::column<"execution">().name()) == ruvia::db_expr::value("collector")).and_where(ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("l", service::configuration::persistence::LinkEntity::column<"endpoint">().name()), "mode") == ruvia::db_expr::value("TCP Client")).add_order_by(ruvia::db_expr::table_column("l", service::configuration::persistence::LinkEntity::column<"id">().name()));
    const auto targets = co_await targetQueryBuilder.get_raw_many();
    for (const auto& row : targets) {
        const auto linkId = cell(row, 0);
        const auto link = linkIndexes.find(linkId);
        if (link == linkIndexes.end()) {
            continue;
        }
        service::collector::LinkTargetDefinition target;
        target.id = cell(row, 1);
        target.name = cell(row, 2);
        target.ip = cell(row, 3);
        target.port = detail::cellPort(row, 4);
        target.status = cell(row, 5);
        target.mqttConfig = decryptTargetMqttConfig(cell(row, 6), masterKey, linkId, target.id);
        snapshot.links[link->second].targets.push_back(std::move(target));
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

} // namespace service::configuration

namespace service::configuration {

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
        co_return co_await db(context).in_transaction([&context](ruvia::db_transaction& transaction) -> ruvia::task<std::optional<std::int64_t>> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kConfigurationProjection);
            const auto redisExecutor = redis(context);
            const auto active = co_await redisExecutor.get(service::message::projection::kRuntimeActiveVersionKey);
            if (!active) {
                co_return std::nullopt;
            }
            co_await service::collector::config::eraseExpiredSnapshots(redisExecutor, service::message::utcNowMilliseconds(), *active);
            const auto generations = co_await redisExecutor.command("ZRANGE", service::message::projection::kRuntimeVersionsKey, "0", "1", "WITHSCORES");
            if (generations.kind() != ruvia::redis_value::kind_type::array) {
                service::utils::redis::throwValue("runtime snapshot deadlines", generations);
            }
            std::optional<std::int64_t> deadline;
            const auto values = generations.array();
            for (std::size_t index = 0; index + 1 < values.size(); index += 2) {
                if (!values[index].is_string() ||
                    !values[index + 1].is_string()) {
                    service::utils::redis::throwValue("runtime snapshot deadline entry", generations);
                }
                if (values[index].string() == *active) {
                    continue;
                }
                const auto text = values[index + 1].string();
                std::int64_t createdAt{};
                const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), createdAt);
                if (error != std::errc{} || end != text.data() + text.size()) {
                    throw std::runtime_error("invalid runtime snapshot deadline");
                }
                deadline = createdAt + service::collector::config::kSnapshotGraceMilliseconds;
                break;
            }
            co_return deadline;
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
