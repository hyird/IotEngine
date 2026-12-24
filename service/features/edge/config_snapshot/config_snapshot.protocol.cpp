#include "service/features/edge/config_snapshot/config_snapshot.protocol.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <limits>
#include <set>
#include <span>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/model_json.h>

#include "service/common/edge/edge.message.h"
#include "service/common/telemetry/defaults.h"
#include "service/common/telemetry/derived_point.h"
#include "service/common/types/uuid.h"
#include "service/features/configuration/configuration.protocol.h"
#include "service/features/derived/derived.protocol.h"
#include "service/utils/base64.h"
#include "service/utils/number.h"

namespace service::edge {
namespace {

RUVIA_MODEL(DeclaredProtocols, RUVIA_OPTIONAL_FIELD(protocols, ruvia::model_array<ruvia::model_string>, RUVIA_NULLABLE));
RUVIA_MODEL(StorageIntervalConfig, RUVIA_OPTIONAL_FIELD(storageIntervalSeconds, std::int64_t, RUVIA_NULLABLE));

} // namespace

std::string ConfigSnapshotCodec::snapshotDocument(const Snapshot& snapshot) {
    SnapshotDocument document;
    auto& wires = document.ensure<"wires">();
    wires.reserve(snapshot.wires.size());
    for (const auto& wire : snapshot.wires) {
        wires.emplace_back(ruvia::base64_encode(wire));
    }
    auto& references = document.ensure<"references">();
    references.reserve(snapshot.configuration.references.size());
    for (const auto& id : snapshot.configuration.references) {
        references.emplace_back(id);
    }
    auto& calculations = document.ensure<"calculations">();
    calculations.reserve(snapshot.configuration.calculations.size());
    for (const auto& [deviceId, definition] : snapshot.configuration.calculations) {
        auto& calculation = calculations.emplace_back();
        calculation.set<"deviceId">(deviceId).set<"config">(definition.config);
        auto& sources = calculation.ensure<"sources">();
        sources.reserve(definition.sources.size());
        for (const auto& source : definition.sources) {
            sources.emplace_back(source);
        }
    }
    return ruvia::to_json(document);
}

ConfigSnapshotCodec::Snapshot ConfigSnapshotCodec::decodeSnapshot(std::string_view nodeId, std::uint64_t revision, std::string_view digest, std::string content, std::string_view payload) {
    const auto parsedDocument = ruvia::parse_json<SnapshotDocument>(payload);
    if (!parsedDocument.has_value()) {
        throw std::runtime_error("invalid persisted edge acquisition snapshot");
    }
    const auto& document = parsedDocument.value();
    const auto& wires = document.get<"wires">();
    if (wires.size() < 2 || wires.size() > 514 || digest.size() != 64) {
        throw std::runtime_error("invalid persisted edge acquisition snapshot");
    }
    Snapshot snapshot;
    snapshot.revision = revision;
    snapshot.digest = digest;
    auto& configuration = snapshot.configuration;
    configuration.content = std::move(content);
    const auto itemCount = wires.size() - 2;
    ruvia::sha256 itemDigests;
    std::array<char, 2 * ruvia::sha256_digest_size> hex;
    snapshot.wires.reserve(wires.size());
    configuration.items.reserve(itemCount);
    for (std::size_t index = 0; index < wires.size(); ++index) {
        auto wire = service::utils::decode_base64(wires[index].view(), service::message::edge::kMaxMessageSize);
        pb::Envelope envelope;
        if (!protocol::decode(wire, envelope) || envelope.node_id().size() != 16 || service::common::uuidText(envelope.node_id()) != nodeId) {
            throw std::runtime_error("invalid persisted edge snapshot envelope");
        }
        if (index == 0) {
            if (!envelope.has_config_begin() || envelope.config_begin().revision() != revision || envelope.config_begin().item_count() != itemCount ||
                envelope.config_begin().sha256().size() != ruvia::sha256_digest_size || ruvia::encode_lower_hex(hex, envelope.config_begin().sha256()) != digest) {
                throw std::runtime_error("invalid persisted edge snapshot begin");
            }
        } else if (index + 1 == wires.size()) {
            if (!envelope.has_config_commit() || envelope.config_commit().revision() != revision || envelope.config_commit().sha256().size() != ruvia::sha256_digest_size ||
                ruvia::encode_lower_hex(hex, envelope.config_commit().sha256()) != digest) {
                throw std::runtime_error("invalid persisted edge snapshot commit");
            }
        } else {
            if (!envelope.has_config_item() || envelope.config_item().revision() != revision || envelope.config_item().index() != index - 1 || envelope.config_item().sha256().size() != 32) {
                throw std::runtime_error("invalid persisted edge snapshot item");
            }
            auto& item = *envelope.mutable_config_item();
            auto expected = std::move(*item.mutable_sha256());
            item.clear_sha256();
            std::string canonical;
            if (!encodeItem(item, canonical)) {
                throw std::runtime_error("invalid persisted edge snapshot encoding");
            }
            const auto actual = itemDigest(canonical);
            if (expected != ruvia::as_chars(actual)) {
                throw std::runtime_error("edge snapshot item digest mismatch");
            }
            itemDigests.update(actual);
            item.set_sha256(std::move(expected));
            configuration.items.push_back(std::move(item));
        }
        snapshot.wires.push_back(std::move(wire));
    }
    if (ruvia::encode_lower_hex(hex, itemDigests.finish()) != digest) {
        throw std::runtime_error("edge snapshot digest mismatch");
    }
    for (const auto& calculation : document.get<"calculations">()) {
        service::configuration::DerivedConfiguration value;
        value.config = calculation.get<"config">().view();
        for (const auto& source : calculation.get<"sources">()) {
            value.sources.emplace_back(source.view());
        }
        if (value.sources.size() > 2 || !configuration.calculations.emplace(std::string(calculation.get<"deviceId">().view()), std::move(value)).second) {
            throw std::runtime_error("invalid persisted edge calculation snapshot");
        }
    }
    configuration.devices = deviceProfiles(configuration);
    if (const auto& references = document.get<"references">()) {
        for (const auto& id : *references) {
            configuration.references.emplace(id.view());
        }
    } else {
        // 早期快照没有保存引用索引。主协议 ID 不在旧版报文中，仍由当前业务配置补全。
        for (const auto& [id, device] : configuration.devices) {
            configuration.references.insert(id);
            configuration.references.insert(device.linkId);
        }
        for (const auto& item : configuration.items) {
            if (item.has_external_io()) {
                configuration.references.insert(service::common::uuidText(item.external_io().model_id()));
            }
        }
    }
    return snapshot;
}

pb::Protocol ConfigSnapshotCodec::protocolValue(std::string_view value) {
    if (value == "Modbus") {
        return pb::PROTOCOL_MODBUS;
    }
    if (value == "S7") {
        return pb::PROTOCOL_S7;
    }
    if (value == "SL651") {
        return pb::PROTOCOL_SL651;
    }
    if (value == "MC") {
        return pb::PROTOCOL_MC;
    }
    if (value == "FINS") {
        return pb::PROTOCOL_FINS;
    }
    if (value == "DLT645") {
        return pb::PROTOCOL_DLT645;
    }
    if (value == "ExternalIO") {
        return pb::PROTOCOL_EXTERNAL_IO;
    }
    return pb::PROTOCOL_UNSPECIFIED;
}

bool ConfigSnapshotCodec::setUuid(std::string* field, std::string_view text) {
    const auto uuid = ruvia::uuid::try_parse(text);
    if (!uuid) {
        return false;
    }
    field->assign(ruvia::as_chars(uuid->bytes()));
    return true;
}

bool ConfigSnapshotCodec::encodeItem(const pb::ConfigItem& item, std::string& output) {
    const auto size = item.ByteSizeLong();
    if (size > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        return false;
    }
    output.assign(size, '\0');
    google::protobuf::io::ArrayOutputStream raw(output.data(), static_cast<int>(size));
    google::protobuf::io::CodedOutputStream coded(&raw);
    coded.SetSerializationDeterministic(true);
    return item.SerializeToCodedStream(&coded) && !coded.HadError();
}

ruvia::sha256_digest ConfigSnapshotCodec::itemDigest(std::string_view canonical) {
    ruvia::sha256_digest digest;
    if (!ruvia::compute_sha256(ruvia::as_bytes(canonical), digest)) {
        throw std::runtime_error("SHA-256 failed");
    }
    return digest;
}

std::string ConfigSnapshotCodec::encodeWire(const pb::Envelope& envelope) {
    auto wire = protocol::encode(envelope);
    if (wire.empty()) {
        throw std::runtime_error("cannot encode edge configuration envelope");
    }
    return wire;
}

std::map<std::string, DeviceProfile, std::less<>> ConfigSnapshotCodec::deviceProfiles(const NodeConfiguration& configuration) {
    std::map<std::string, DeviceProfile, std::less<>> result;
    for (const auto& item : configuration.items) {
        if (!item.has_device()) {
            continue;
        }
        const auto& device = item.device();
        if (device.device_id().size() != 16 || device.endpoint_id().size() != 16) {
            throw std::runtime_error("invalid snapshot device identity");
        }
        auto id = service::common::uuidText(device.device_id());
        const auto calculation = configuration.calculations.find(id);
        if (calculation == configuration.calculations.end()) {
            throw std::runtime_error("snapshot device calculation is missing");
        }
        const auto& primary = calculation->second.sources.empty() ? calculation->second.config : calculation->second.sources.front();
        const auto config = ruvia::json_value::parse(primary);
        const auto policy = config ? config->get<service::configuration::StoragePolicyConfig>() : std::nullopt;
        auto protocol = protocol::TelemetryValues::protocolName(device.protocol());
        if (!policy || protocol.empty()) {
            throw std::runtime_error("invalid snapshot device policy");
        }
        result.emplace(std::move(id), DeviceProfile{ service::common::uuidText(device.endpoint_id()), device.device_code(), std::move(protocol), std::string(policy->get<"storagePolicy">().view()), onlineWindowMilliseconds(device.online_timeout_sec()), storageIntervalSeconds(*config) });
    }
    return result;
}

std::string ConfigSnapshotCodec::contentDigest(const NodeConfiguration& configuration) {
    ruvia::sha256 hash;
    // 每段带长度，不同字段划分不会得到相同摘要。
    const auto append = [&hash](std::string_view value) {
        hash.update_u64_le(value.size());
        hash.update(value);
    };
    std::string wire;
    hash.update_u64_le(configuration.items.size());
    for (const auto& item : configuration.items) {
        if (!encodeItem(item, wire)) {
            throw std::runtime_error("cannot encode edge config item");
        }
        append(wire);
    }
    for (const auto& [id, calculation] : configuration.calculations) {
        append(id);
        append(calculation.config);
        hash.update_u64_le(calculation.sources.size());
        for (const auto& source : calculation.sources) {
            append(source);
        }
    }
    return ruvia::encode_lower_hex(hash.finish());
}

void ConfigSnapshotCodec::requireSupport(std::string_view capability, const std::vector<pb::ConfigItem>& items) {
    std::set<std::string_view> required;
    for (const auto& item : items) {
        if (!item.has_device()) {
            continue;
        }
        switch (item.device().protocol()) {
            case pb::PROTOCOL_MC:
                required.emplace("MC");
                break;
            case pb::PROTOCOL_FINS:
                required.emplace("FINS");
                break;
            case pb::PROTOCOL_DLT645:
                required.emplace("DLT645");
                break;
            case pb::PROTOCOL_EXTERNAL_IO:
                required.emplace("ExternalIO");
                break;
            default:
                break;
        }
    }
    if (!required.empty()) {
        const auto document = ruvia::json_value::parse(capability);
        const auto declared = document ? service::common::derivedRecord<DeclaredProtocols>(*document) : DeclaredProtocols{};
        if (const auto& protocols = declared.get<"protocols">()) {
            for (const auto& protocol : *protocols) {
                required.erase(protocol.view());
            }
        }
        if (!required.empty()) {
            throw UnsupportedConfiguration("边缘固件尚未声明支持协议 " + std::string(*required.begin()));
        }
    }
    if (items.size() > 512) {
        throw UnsupportedConfiguration("配置条目超过 nanopb v1 的 512 条上限");
    }
}

NodeConfiguration ConfigSnapshotCodec::configuration(std::string_view capability, std::span<const std::string> channels, const std::vector<service::configuration::DeviceModel>& devices) {
    const auto supported = capability.empty() ? service::common::DeviceConfigCapability{} : service::common::deviceConfigCapability(capability);
    const auto& externalIo = supported.get<"externalIo">();
    const bool externalIoSupported = externalIo && externalIo->get<"supported">().value_or(false);
    NodeConfiguration result;
    for (const auto& model : devices) {
        const auto& device = model.device;
        result.devices.emplace(device.id, DeviceProfile{ device.linkId, device.code, device.protocol, device.storagePolicy, onlineWindowMilliseconds(device.onlineTimeout), device.storageIntervalSeconds });
        result.calculations.emplace(device.id, externalIoSupported ? model.calculation : service::configuration::DerivedConfiguration{ device.calculationConfig, {} });
        for (const auto* id : { &device.id, &device.linkId, &device.modelId, &model.externalIoModelId }) {
            if (!id->empty()) {
                result.references.insert(*id);
            }
        }
    }
    try {
        if (!channels.empty() && !supported.get<"dtu">().value_or(false)) {
            throw UnsupportedConfiguration("边缘固件尚未声明支持 DTU 透传，不能下发透传配置");
        }
        for (std::string_view encoded : channels) {
            // 历史 DTU 记录只消费完整字节，末尾孤立的半字节不参与解码。
            encoded.remove_suffix(encoded.size() % 2);
            std::string wire(encoded.size() / 2, '\0');
            auto& item = result.items.emplace_back();
            item.set_kind(pb::CONFIG_ITEM_DTU);
            if (!ruvia::decode_hex(encoded, ruvia::as_mutable_bytes(std::span(wire))) || !item.mutable_dtu()->ParseFromString(wire)) {
                throw std::runtime_error("invalid DTU configuration");
            }
        }
        appendConfiguredDevices(result.items, devices, service::common::derivedFunctionLevel(supported), externalIoSupported, supported.get<"derivedOutputTypes">().value_or(false));
        requireSupport(capability, result.items);
        result.content = contentDigest(result);
    } catch (const std::exception& error) {
        result.items.clear();
        result.rejection = error.what();
    }
    return result;
}

std::int64_t ConfigSnapshotCodec::onlineWindowMilliseconds(std::int64_t seconds) noexcept {
    if (seconds < 1) {
        seconds = 300;
    }
    if (seconds > std::numeric_limits<std::int64_t>::max() / 1000) {
        return std::numeric_limits<std::int64_t>::max();
    }
    return seconds * 1000;
}

std::int64_t ConfigSnapshotCodec::storageIntervalSeconds(std::string_view field) {
    const auto value = service::utils::parseInt64(field);
    return std::clamp<std::int64_t>(value.value_or(0), 0, service::message::kStorageIntervalSecondsMaximum);
}

std::int64_t ConfigSnapshotCodec::storageIntervalSeconds(const ruvia::json_value& config) {
    const auto fields = config.get<StorageIntervalConfig>();
    const auto value = fields ? fields->get<"storageIntervalSeconds">().value_or(0) : 0;
    return std::clamp<std::int64_t>(value, 0, service::message::kStorageIntervalSecondsMaximum);
}

void ConfigSnapshotCodec::appendConfiguredDevices(std::vector<pb::ConfigItem>& items, const std::vector<service::configuration::DeviceModel>& devices, unsigned derivedFunctionLevel, bool externalIoSupported, bool derivedOutputTypes) {
    std::set<std::string> endpoints;
    for (const auto& model : devices) {
        const auto& definition = model.device;
        const auto& link = model.endpoint;
        const auto protocol = protocolValue(definition.protocol);
        if (protocol == pb::PROTOCOL_UNSPECIFIED) {
            throw std::invalid_argument("unsupported edge device protocol: " + definition.protocol);
        }
        if (endpoints.emplace(definition.linkId).second) {
            pb::ConfigItem item;
            item.set_kind(pb::CONFIG_ITEM_ENDPOINT);
            auto* value = item.mutable_endpoint();
            if (!setUuid(value->mutable_endpoint_id(), definition.linkId)) {
                throw std::runtime_error("invalid edge link UUID");
            }
            value->set_name(link.name);
            value->set_interface_name(link.interfaceName);
            value->set_protocol(protocol);
            value->set_debug_enabled(link.debugEnabled);
            value->set_enabled(link.enabled);
            if (link.transport == "io") {
                if (protocol != pb::PROTOCOL_EXTERNAL_IO || !externalIoSupported) {
                    throw UnsupportedConfiguration("边缘固件尚未声明支持外部 IO，不能下发独立 IO 设备");
                }
                value->set_transport(pb::TRANSPORT_EXTERNAL_IO);
            } else if (link.transport == "serial") {
                value->set_transport(pb::TRANSPORT_SERIAL);
                value->set_mode(pb::LINK_MODE_SERIAL);
                auto* serial = value->mutable_serial();
                serial->set_channel(link.interfaceName);
                serial->set_baud_rate(static_cast<std::uint32_t>(link.baudRate));
                serial->set_data_bits(static_cast<std::uint32_t>(link.dataBits));
                serial->set_stop_bits(static_cast<std::uint32_t>(link.stopBits));
                serial->set_parity(link.parity);
            } else {
                value->set_transport(pb::TRANSPORT_ETHERNET);
                value->set_mode(link.mode == "TCP Server" ? pb::LINK_MODE_TCP_SERVER : pb::LINK_MODE_TCP_CLIENT);
                value->set_ip(link.ip);
                value->set_port(static_cast<std::uint32_t>(link.port));
            }
            items.push_back(std::move(item));
        }
        pb::ConfigItem device;
        device.set_kind(pb::CONFIG_ITEM_DEVICE);
        auto* value = device.mutable_device();
        setUuid(value->mutable_device_id(), definition.id);
        setUuid(value->mutable_endpoint_id(), definition.linkId);
        value->set_device_code(definition.code);
        value->set_name(definition.name);
        value->set_protocol(protocol);
        value->set_debug_enabled(definition.debugEnabled);
        value->set_timezone(definition.timezone);
        if (protocol == pb::PROTOCOL_MC || protocol == pb::PROTOCOL_FINS || protocol == pb::PROTOCOL_DLT645) {
            auto* connection = value->mutable_industrial();
            const auto& mc = definition.mcConnection;
            const auto& fins = definition.finsConnection;
            const auto& dlt = definition.dlt645Connection;
            connection->set_mc_four_e(mc.frame == service::collector::mc::FrameFormat::Binary4E);
            connection->set_mc_network(mc.network);
            connection->set_mc_station(mc.station);
            connection->set_mc_module_io(mc.moduleIo);
            connection->set_mc_multidrop(mc.multidrop);
            connection->set_mc_monitoring_timer(mc.monitoringTimer);
            connection->set_fins_destination_network(fins.destinationNetwork);
            connection->set_fins_destination_node(fins.destinationNode);
            connection->set_fins_destination_unit(fins.destinationUnit);
            connection->set_fins_source_network(fins.sourceNetwork);
            connection->set_fins_source_node(fins.sourceNode);
            connection->set_fins_source_unit(fins.sourceUnit);
            connection->set_dlt645_version(dlt.version == service::collector::dlt645::Version::V1997 ? 1997 : 2007);
            connection->set_dlt645_wakeup_bytes(dlt.wakeupBytes);
            protocol::packet(connection->mutable_dlt645_write_password(), "HEX", dlt.writePassword, "meter password");
            protocol::packet(connection->mutable_dlt645_operator_code(), "HEX", dlt.operatorCode, "meter operator");
        }
        if (protocol == pb::PROTOCOL_SL651) {
            const auto& mode = definition.sl651ResponseMode;
            if (mode.size() != 2 || mode[0] != 'M' || mode[1] < '1' || mode[1] > '4') {
                throw std::invalid_argument("invalid SL651 response mode");
            }
            value->set_sl651_response_mode(static_cast<std::uint32_t>(mode[1] - '0'));
        }
        // 新固件 0 跟随 report_interval_sec；旧固件保留其兼容的一秒调度。
        value->set_io_interval_ms(0);
        value->set_report_interval_sec(static_cast<std::uint32_t>(definition.readInterval));
        value->set_online_timeout_sec(static_cast<std::uint32_t>(definition.onlineTimeout));
        value->set_modbus_slave_id(definition.slaveId);
        value->set_modbus_mode(definition.modbusMode);
        value->set_modbus_merge_gap(static_cast<std::uint32_t>(definition.modbusMergeGap));
        value->set_modbus_max_quantity(static_cast<std::uint32_t>(definition.modbusMaxQuantity));
        value->set_s7_connection_mode(definition.s7ConnectionMode);
        value->set_s7_connection_type(definition.s7ConnectionType);
        value->set_s7_rack(static_cast<std::uint32_t>(definition.s7Rack));
        value->set_s7_slot(static_cast<std::uint32_t>(definition.s7Slot));
        value->set_s7_local_tsap(definition.s7LocalTsap);
        value->set_s7_remote_tsap(definition.s7RemoteTsap);
        value->set_command_fast_read_duration_sec(static_cast<std::uint32_t>(definition.commandFastReadDuration));
        value->set_command_fast_read_interval_sec(static_cast<std::uint32_t>(definition.commandFastReadInterval));
        value->set_heartbeat_payload(protocol::bytes(definition.heartbeatBytes.data(), definition.heartbeatBytes.size()));
        value->set_enabled(model.enabled);
        items.push_back(std::move(device));
        if (externalIoSupported && model.enabled) {
            for (const auto& point : model.externalIo) {
                pb::ConfigItem io;
                io.set_kind(pb::CONFIG_ITEM_EXTERNAL_IO);
                auto* target = io.mutable_external_io();
                setUuid(target->mutable_device_id(), definition.id);
                setUuid(target->mutable_model_id(), model.externalIoModelId);
                target->set_point_id(point.id);
                target->set_channel(point.channel);
                target->set_kind(point.kind == "DI" ? pb::EXTERNAL_IO_DI : point.kind == "DO" ? pb::EXTERNAL_IO_DO
                                                                                              : pb::EXTERNAL_IO_AI);
                target->set_name(point.name);
                target->set_unit(point.kind == "AI" ? "mA" : point.unit);
                target->set_hidden(!point.visible);
                items.push_back(std::move(io));
            }
        }
        for (const auto& point : model.derivedPoints) {
            // 停用时外部 IO 点不下发，派生定义也不能引用被省略的输入。
            if (!model.enabled && !model.externalIo.empty()) {
                continue;
            }
            if (derivedFunctionLevel == 0) {
                throw UnsupportedConfiguration("边缘固件尚不支持派生点，请先升级固件");
            }
            const auto required = service::derived::derivedFunctionRequirements(point, derivedFunctionLevel);
            if (required.level > derivedFunctionLevel) {
                throw UnsupportedConfiguration("设备「" + definition.name + "」的派生点「" + point.name + "」使用的 " + required.names + " 需要公式函数级别 " + std::to_string(required.level) + "，固件仅支持级别 " + std::to_string(derivedFunctionLevel) + "，请先升级边缘固件");
            }
            if (!derivedOutputTypes && service::derived::hasExtendedDerivedOutput(point)) {
                throw UnsupportedConfiguration("设备「" + definition.name + "」的派生点「" + point.name + "」的输出数据类型需要升级边缘固件至 0.3.89 或更新版本");
            }
            pb::ConfigItem item;
            item.set_kind(pb::CONFIG_ITEM_DERIVED_POINT);
            auto* target = item.mutable_derived_point();
            setUuid(target->mutable_device_id(), definition.id);
            target->set_point_id(point.id);
            target->set_name(point.name);
            target->set_unit(point.unit);
            target->set_kind(point.kind);
            target->set_expression(point.expression);
            target->set_boolean_result(point.valueType == "boolean");
            if (derivedOutputTypes) {
                target->set_data_type(std::string(service::derived::derivedDataType(point)));
                target->set_rounding(point.rounding);
            }
            target->set_source_alias(point.sourceAlias);
            target->set_window_seconds(static_cast<std::uint32_t>(point.windowSeconds));
            target->set_max_age_seconds(static_cast<std::uint32_t>(point.maxAgeSeconds));
            target->set_hidden(!point.visible);
            for (const auto& [alias, id] : point.inputs) {
                auto* input = target->add_inputs();
                input->set_alias(alias);
                input->set_point_id(id);
            }
            for (const auto& rule : point.unitRules) {
                auto* unit = target->add_unit_rules();
                unit->set_condition(rule.condition);
                unit->set_unit(rule.unit);
            }
            items.push_back(std::move(item));
        }
        for (const auto& function : model.functions) {
            pb::ConfigItem item;
            item.set_kind(pb::CONFIG_ITEM_SL651_FUNCTION);
            auto* target = item.mutable_sl651_function();
            setUuid(target->mutable_device_id(), definition.id);
            target->set_function_code(function.code);
            target->set_name(function.name);
            target->set_direction(function.direction);
            items.push_back(std::move(item));
        }
        for (const auto& element : definition.elements) {
            pb::ConfigItem item;
            if (protocol == pb::PROTOCOL_MODBUS) {
                item.set_kind(pb::CONFIG_ITEM_MODBUS_REGISTER);
                auto* target = item.mutable_modbus_register();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_element_id(element.id);
                target->set_name(element.name);
                target->set_unit(element.unit);
                target->set_register_type(element.registerType);
                target->set_data_type(element.dataType);
                target->set_byte_order(element.byteOrder);
                target->set_address(static_cast<std::uint32_t>(element.address));
                target->set_quantity(static_cast<std::uint32_t>(element.quantity));
                target->set_scale(1.0);
                target->set_decimals(static_cast<std::int32_t>(element.decimals));
                target->set_writable(element.writable);
            } else if (protocol == pb::PROTOCOL_S7) {
                item.set_kind(pb::CONFIG_ITEM_S7_AREA);
                auto* target = item.mutable_s7_area();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_element_id(element.id);
                target->set_name(element.name);
                target->set_unit(element.unit);
                target->set_area(element.area);
                target->set_db_number(static_cast<std::uint32_t>(element.dbNumber));
                target->set_start(static_cast<std::uint32_t>(element.start));
                target->set_start_bit(static_cast<std::uint32_t>(element.startBit));
                target->set_size(static_cast<std::uint32_t>(element.size));
                target->set_data_type(element.dataType);
                target->set_scale(1.0);
                target->set_decimals(static_cast<std::int32_t>(element.decimals));
                target->set_writable(element.writable);
            } else if (protocol == pb::PROTOCOL_SL651) {
                item.set_kind(pb::CONFIG_ITEM_SL651_ELEMENT);
                auto* target = item.mutable_sl651_element();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_function_code(element.functionCode);
                target->set_element_id(element.id);
                target->set_name(element.name);
                target->set_unit(element.unit);
                target->set_encoding(element.encoding);
                target->set_length(static_cast<std::uint32_t>(element.length));
                target->set_digits(static_cast<std::uint32_t>(element.digits));
                const auto guide = protocol::packetBytes("HEX", element.guideHex, "sl651_guide");
                target->set_guide(protocol::bytes(guide.data(), guide.size()));
                target->set_fixed_position(element.positionMode == "OFFSET");
                target->set_byte_offset(static_cast<std::uint32_t>(element.byteOffset));
                target->set_response_element(element.responseElement);
                target->set_writable(element.writable);
            } else {
                item.set_kind(pb::CONFIG_ITEM_INDUSTRIAL_POINT);
                auto* target = item.mutable_industrial_point();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_element_id(element.id);
                target->set_name(element.name);
                target->set_unit(element.unit);
                target->set_area(element.area);
                target->set_data_type(element.dataType);
                target->set_byte_order(element.byteOrder);
                target->set_address(static_cast<std::uint32_t>(element.address));
                target->set_bit(static_cast<std::uint32_t>(element.startBit));
                target->set_scale(1.0);
                target->set_decimals(static_cast<std::int32_t>(element.decimals));
                target->set_identifier(element.guideHex);
                target->set_length(static_cast<std::uint32_t>(element.length));
                target->set_digits(static_cast<std::uint32_t>(element.digits));
                target->set_writable(element.writable);
            }
            items.push_back(std::move(item));
        }
    }
}

} // namespace service::edge
