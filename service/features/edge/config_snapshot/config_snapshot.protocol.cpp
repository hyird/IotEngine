#include "service/features/edge/config_snapshot/config_snapshot.protocol.h"

#include <array>
#include <cstddef>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <limits>
#include <set>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/model_json.h>

#include "service/common/edge/edge.message.h"
#include "service/common/types/uuid.h"
#include "service/features/configuration/configuration.protocol.h"
#include "service/features/derived/derived.protocol.h"
#include "service/features/edge/metadata/metadata.protocol.h"
#include "service/utils/base64.h"

namespace service::edge {

std::string ConfigSnapshotCodec::snapshotDocument(const Snapshot& snapshot) {
    SnapshotDocument document;
    document.set<"epoch">(snapshot.epoch);
    auto& wires = document.ensure<"wires">();
    wires.reserve(snapshot.wires.size());
    for (const auto& wire : snapshot.wires) {
        wires.emplace_back(ruvia::base64_encode(wire));
    }
    auto& calculations = document.ensure<"calculations">();
    calculations.reserve(snapshot.calculations.size());
    for (const auto& [deviceId, definition] : snapshot.calculations) {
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

ConfigSnapshotCodec::Snapshot ConfigSnapshotCodec::decodeSnapshot(std::string_view nodeId, std::uint64_t revision, std::string_view digest, std::string_view payload) {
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
    snapshot.epoch = document.get<"epoch">();
    snapshot.digest = digest;
    snapshot.itemCount = wires.size() - 2;
    ruvia::sha256 itemDigests;
    std::array<char, 2 * ruvia::sha256_digest_size> hex;
    snapshot.wires.reserve(wires.size());
    snapshot.items.reserve(snapshot.itemCount);
    for (std::size_t index = 0; index < wires.size(); ++index) {
        auto wire = service::utils::decode_base64(wires[index].view(), service::message::edge::kMaxMessageSize);
        pb::Envelope envelope;
        if (!protocol::decode(wire, envelope) || envelope.node_id().size() != 16 || service::common::uuidText(envelope.node_id()) != nodeId) {
            throw std::runtime_error("invalid persisted edge snapshot envelope");
        }
        if (index == 0) {
            if (!envelope.has_config_begin() || envelope.config_begin().revision() != revision || envelope.config_begin().item_count() != snapshot.itemCount ||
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
            snapshot.items.push_back(std::move(item));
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
        if (value.sources.size() > 2 || !snapshot.calculations.emplace(std::string(calculation.get<"deviceId">().view()), std::move(value)).second) {
            throw std::runtime_error("invalid persisted edge calculation snapshot");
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

void ConfigSnapshotCodec::appendWire(std::vector<std::string>& output, const pb::Envelope& envelope) {
    auto wire = protocol::encode(envelope);
    if (wire.empty()) {
        throw std::runtime_error("cannot encode edge configuration envelope");
    }
    output.push_back(std::move(wire));
}

bool ConfigSnapshotCodec::snapshotMatches(const AcquisitionSnapshot& snapshot, const std::vector<pb::ConfigItem>& current, const std::map<std::string, service::configuration::DerivedConfiguration>& calculations) {
    if (snapshot.items.size() != current.size() || snapshot.calculations.size() != calculations.size()) {
        return false;
    }
    for (std::size_t index = 0; index < current.size(); ++index) {
        auto previous = snapshot.items[index];
        auto now = current[index];
        previous.clear_revision();
        previous.clear_index();
        previous.clear_sha256();
        now.clear_revision();
        now.clear_index();
        now.clear_sha256();
        if (previous.SerializeAsString() != now.SerializeAsString()) {
            return false;
        }
    }
    for (const auto& [id, previous] : snapshot.calculations) {
        const auto found = calculations.find(id);
        if (found == calculations.end() || previous.config != found->second.config || previous.sources != found->second.sources) {
            return false;
        }
    }
    return true;
}

metadata::NodeSnapshot ConfigSnapshotCodec::snapshotCatalog(const AcquisitionSnapshot& snapshot) {
    metadata::NodeSnapshot result;
    for (const auto& item : snapshot.items) {
        if (!item.has_device()) {
            continue;
        }
        const auto& device = item.device();
        if (device.device_id().size() != 16 || device.endpoint_id().size() != 16) {
            throw std::runtime_error("invalid snapshot device identity");
        }
        const auto id = service::common::uuidText(device.device_id());
        const auto calculation = snapshot.calculations.find(id);
        if (calculation == snapshot.calculations.end()) {
            throw std::runtime_error("snapshot device calculation is missing");
        }
        const auto& primary = calculation->second.sources.empty() ? calculation->second.config : calculation->second.sources.front();
        const auto parsedConfig = ruvia::json_value::parse(primary);
        if (!parsedConfig.has_value()) {
            throw std::runtime_error("invalid snapshot device policy");
        }
        const auto& config = parsedConfig.value();
        const auto policy = config.get<service::configuration::StoragePolicyConfig>();
        const auto protocol = protocol::TelemetryValues::protocolName(device.protocol());
        if (!policy || protocol.empty()) {
            throw std::runtime_error("invalid snapshot device policy");
        }
        result.emplace(id, metadata::Device{ service::common::uuidText(device.endpoint_id()), device.device_code(), protocol, std::string(policy->get<"storagePolicy">().view()), metadata::onlineWindowMilliseconds(device.online_timeout_sec()), metadata::storageIntervalSeconds(config) });
    }
    return result;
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
                    throw std::invalid_argument("external IO endpoint requires node capability");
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
                throw DerivedFunctionsUnsupported("边缘固件尚不支持派生点，请先升级固件");
            }
            const auto required = service::derived::derivedFunctionRequirements(point, derivedFunctionLevel);
            if (required.level > derivedFunctionLevel) {
                throw DerivedFunctionsUnsupported("设备「" + definition.name + "」的派生点「" + point.name + "」使用的 " + required.names + " 需要公式函数级别 " + std::to_string(required.level) + "，固件仅支持级别 " + std::to_string(derivedFunctionLevel) + "，请先升级边缘固件");
            }
            if (!derivedOutputTypes && service::derived::hasExtendedDerivedOutput(point)) {
                throw DerivedFunctionsUnsupported("设备「" + definition.name + "」的派生点「" + point.name + "」的输出数据类型需要升级边缘固件至 0.3.89 或更新版本");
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
