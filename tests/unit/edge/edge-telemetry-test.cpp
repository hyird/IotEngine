#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_pool.h>
#include <ruvia/worker_timer.h>

#include "service/common/types/uuid.h"
#include "service/features/collector/dlt645/dlt645.protocol.h"
#include "service/features/collector/fins/fins.protocol.h"
#include "service/features/collector/mc/mc.protocol.h"
#include "service/features/configuration/configuration.protocol.h"
#include "service/features/derived/derived.processor.h"
#include "service/features/edge/acquisition/acquisition.processor.h"
#include "service/features/edge/acquisition/acquisition.protocol.h"
#include "service/features/edge/config_snapshot/config_snapshot.protocol.h"
#include "service/features/edge/gateway/commit_window.h"
#include "service/features/edge/node_snapshot/node_snapshot.entity.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/infra/worker/wake.h"
#include "service/utils/hex.h"

#include "tests/fixtures/redis/redis_server.fixture.h"
#include "tests/fixtures/telemetry/report.fixture.h"

namespace {

namespace acquisition = service::edge::acquisition;
namespace collector = service::collector;
namespace pb = service::edge::pb;
using service::edge::ConfigSnapshotCodec;
using service::message::ParsedDeviceMessage;
using Frames = std::vector<std::vector<std::uint8_t>>;

constexpr std::string_view kNode = "019f8c99-913c-7a0c-b6ad-c43bb9b12764";
constexpr std::string_view kDevice = "019f91bf-6f83-7491-8a53-cd4fde034b72";
constexpr std::string_view kLink = "019f91bf-6f83-7491-8a53-cd4fde034b73";
constexpr std::string_view kModel = "019f91bf-6f83-7491-8a53-cd4fde034b74";
constexpr std::string_view kPoint = "00000000-0000-4000-8000-000000000001";
constexpr std::int64_t kReceivedAt = 1784856700000;

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

template <typename Error, typename Function>
void requireThrows(Function function, std::string_view message) {
    try {
        (void)function();
    } catch (const Error&) {
        return;
    }
    throw std::runtime_error(std::string(message));
}

template <typename Test>
void runOnWorker(Test test) {
    ruvia::worker_pool pool({ .loop_count_ = 1 });
    pool.start();
    std::exception_ptr failure;
    try {
        std::move(pool.loop(0).submit(test(pool.loop(0))).take_value()).take_value();
    } catch (...) {
        failure = std::current_exception();
    }
    pool.request_stop();
    pool.join();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

std::string uuidBytes(std::string_view text) {
    std::uint8_t bytes[16]{};
    require(service::common::uuidBytes(text, bytes), "invalid UUID fixture");
    return { reinterpret_cast<const char*>(bytes), sizeof(bytes) };
}

std::vector<std::uint8_t> bytes(std::string_view text) {
    return { text.begin(), text.end() };
}

std::uint16_t crc16(std::span<const std::uint8_t> bytes) {
    std::uint16_t crc = 0xFFFFU;
    for (const auto byte : bytes) {
        crc ^= byte;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc & 1U) != 0 ? static_cast<std::uint16_t>((crc >> 1U) ^ 0xA001U)
                                  : static_cast<std::uint16_t>(crc >> 1U);
        }
    }
    return crc;
}

std::vector<std::uint8_t> withModbusCrc(std::vector<std::uint8_t> frame) {
    const auto crc = crc16(frame);
    frame.push_back(static_cast<std::uint8_t>(crc));
    frame.push_back(static_cast<std::uint8_t>(crc >> 8U));
    return frame;
}

std::vector<std::uint8_t> s7ReadRequest(std::uint16_t reference) {
    return {
        0x03,
        0x00,
        0x00,
        0x1F,
        0x02,
        0xF0,
        0x80,
        0x32,
        0x01,
        0x00,
        0x00,
        static_cast<std::uint8_t>(reference >> 8U),
        static_cast<std::uint8_t>(reference),
        0x00,
        0x0E,
        0x00,
        0x00,
        0x04,
        0x01,
        0x12,
        0x0A,
        0x10,
        0x02,
        0x00,
        0x01,
        0x00,
        0x01,
        0x84,
        0x00,
        0x00,
        0x00
    };
}

std::vector<std::uint8_t> s7ReadResponse(std::uint16_t reference) {
    return {
        0x03,
        0x00,
        0x00,
        0x1B,
        0x02,
        0xF0,
        0x80,
        0x32,
        0x03,
        0x00,
        0x00,
        static_cast<std::uint8_t>(reference >> 8U),
        static_cast<std::uint8_t>(reference),
        0x00,
        0x02,
        0x00,
        0x06,
        0x00,
        0x00,
        0x04,
        0x01,
        0xFF,
        0x04,
        0x00,
        0x10,
        0x12,
        0x34
    };
}

void testRawAcquisitionProtocols() {
    using Raw = service::edge::acquisition::RawAcquisition;
    collector::DeviceDefinition device;
    device.id = "device";
    device.code = "000000000001";
    device.linkId = "link";
    device.protocol = "Modbus";
    device.modbusMode = "TCP";
    device.slaveId = 1;
    device.elements.push_back({ .id = "point", .name = "Value", .dataType = "UINT16", .byteOrder = "BIG_ENDIAN", .registerType = "HOLDING_REGISTER", .address = 100, .quantity = 1, .decimals = -1, .area = "D", .size = 2 });
    pb::TelemetryRecord record;
    record.set_record_id(std::string(16, 1));
    record.set_device_id(std::string(16, 2));
    record.set_observed_at_ms(1789582200000);
    record.set_protocol(pb::PROTOCOL_MODBUS);
    const auto append = [&](std::span<const std::uint8_t> request, std::span<const std::uint8_t> response) {
        record.add_raw_requests(request.data(), request.size());
        record.add_raw_payloads(response.data(), response.size());
    };
    const auto check = [&](std::string_view value) {
        const auto decoded = Raw::decode(record, device);
        require(ruvia::to_json(*decoded.report).find("\"value\":" + std::string(value)) != std::string::npos, "edge request address/config did not decode the business response");
    };
    const auto reject = [&] {
        bool rejected = false;
        try {
            (void)Raw::decode(record, device);
        } catch (const std::exception&) {
            rejected = true;
        }
        require(rejected, "edge accepted an abnormal or mismatched business exchange");
    };
    append(std::array<std::uint8_t, 12>{ 0, 7, 0, 0, 0, 6, 1, 3, 0, 100, 0, 1 }, std::array<std::uint8_t, 11>{ 0, 7, 0, 0, 0, 5, 1, 3, 2, 0x12, 0x34 });
    check("4660");
    (*record.mutable_raw_payloads(0))[1] = 8;
    reject();
    record.clear_raw_requests();
    record.clear_raw_payloads();
    device.modbusMode = "RTU";
    auto request = withModbusCrc({ 1, 3, 0, 100, 0, 1 });
    auto response = withModbusCrc({ 1, 3, 2, 0x12, 0x34 });
    append(request, response);
    check("4660");
    response.back() ^= 1;
    record.set_raw_payloads(0, response.data(), response.size());
    reject();
    record.clear_raw_requests();
    record.clear_raw_payloads();
    device.protocol = "S7";
    record.set_protocol(pb::PROTOCOL_S7);
    device.elements[0].area = "DB";
    device.elements[0].dbNumber = 1;
    device.elements[0].start = 0;
    request = s7ReadRequest(12);
    request[24] = 2;
    response = s7ReadResponse(12);
    append(request, response);
    check("4660");
    device.elements[0].decimals = 1;
    check("4660");
    device.elements[0].decimals = -1;
    (*record.mutable_raw_payloads(0))[12] = 13;
    reject();
    const auto checkS7Number = [&](std::string_view type, std::vector<std::uint8_t> bytes, std::int64_t decimals, std::string_view expected) {
        record.clear_raw_requests();
        record.clear_raw_payloads();
        device.elements[0].dataType = type;
        device.elements[0].size = bytes.size();
        device.elements[0].decimals = decimals;
        request = s7ReadRequest(12);
        request[24] = static_cast<std::uint8_t>(bytes.size());
        response = s7ReadResponse(12);
        response.resize(25);
        response.insert(response.end(), bytes.begin(), bytes.end());
        response[3] = static_cast<std::uint8_t>(response.size());
        response[16] = static_cast<std::uint8_t>(4 + bytes.size());
        response[24] = static_cast<std::uint8_t>(bytes.size() * 8);
        append(request, response);
        check(expected);
    };
    checkS7Number("REAL", { 0x40, 0x20, 0, 0 }, 1, "2.5");
    checkS7Number("LREAL", { 0x40, 4, 0, 0, 0, 0, 0, 0 }, 1, "2.5");
    checkS7Number("UINT64", { 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff }, 1, "18446744073709551615");
    device.elements[0].decimals = -1;
    record.clear_raw_requests();
    record.clear_raw_payloads();
    device.elements[0].dataType = "BOOL";
    device.elements[0].startBit = 5;
    device.elements[0].size = 1;
    request = s7ReadRequest(14);
    request[22] = 1;
    request[30] = 5;
    response = s7ReadResponse(14);
    response.pop_back();
    response[3] = 26;
    response[16] = 5;
    response[22] = 3;
    response[24] = 1;
    response[25] = 1;
    append(request, response);
    check("1");
    record.clear_raw_requests();
    record.clear_raw_payloads();
    device.elements[0].dataType = "UINT16";
    device.elements[0].size = 2;
    device.elements[0].startBit = 0;
    device.protocol = "MC";
    device.elements[0].area = "D";
    device.elements[0].byteOrder = "LITTLE_ENDIAN";
    record.set_protocol(pb::PROTOCOL_MC);
    for (bool four : { false, true }) {
        collector::mc::Connection connection;
        connection.frame = four ? collector::mc::FrameFormat::Binary4E : collector::mc::FrameFormat::Binary3E;
        request = collector::mc::FrameCodec::read(connection, { .deviceCode = 0xa8, .number = 100, .count = 1 }, 7);
        response = { 0xd0, 0, 0, 0xff, 0xff, 3, 0, 4, 0, 0, 0, 0x34, 0x12 };
        if (four) {
            response[0] = 0xd4;
            response.insert(response.begin() + 2, { 7, 0, 0, 0 });
        }
        append(request, response);
        check("4660");
        (*record.mutable_raw_payloads(0))[four ? 13 : 9] = 1;
        reject();
        record.clear_raw_requests();
        record.clear_raw_payloads();
    }
    device.protocol = "FINS";
    device.elements[0].byteOrder = "BIG_ENDIAN";
    record.set_protocol(pb::PROTOCOL_FINS);
    collector::fins::Connection fins{ .destinationNode = 20, .sourceNode = 10 };
    request = collector::fins::FrameCodec::read(fins, { .memoryArea = 0x82, .word = 100, .count = 1 }, 7);
    response = { 'F', 'I', 'N', 'S', 0, 0, 0, 24, 0, 0, 0, 2, 0, 0, 0, 0, 0xc0, 0, 2, 0, 10, 0, 0, 20, 0, 7, 1, 1, 0, 0, 0x12, 0x34 };
    append(request, response);
    check("4660");
    (*record.mutable_raw_payloads(0))[25] = 8;
    reject();
    record.clear_raw_requests();
    record.clear_raw_payloads();
    device.protocol = "DLT645";
    record.set_protocol(pb::PROTOCOL_DLT645);
    device.elements[0].dataType = "BCD";
    device.elements[0].length = 4;
    device.elements[0].digits = 2;
    for (bool legacy : { false, true }) {
        device.dlt645Connection.version = legacy ? collector::dlt645::Version::V1997 : collector::dlt645::Version::V2007;
        device.elements[0].guideHex = legacy ? "9010" : "00000000";
        const auto di = collector::dlt645::FrameCodec::identifier(device.elements[0].guideHex, device.dlt645Connection.version);
        auto data = di;
        data.insert(data.end(), { 0x78, 0x56 });
        request = collector::dlt645::FrameCodec::read(device.dlt645Connection, device.code, device.elements[0].guideHex);
        response = collector::dlt645::FrameCodec::frame(device.code, legacy ? 0xa1 : 0xb1, data);
        append(request, response);
        data = di;
        data.insert(data.end(), { 0x34, 0x12, 1 });
        request = collector::dlt645::FrameCodec::read(device.dlt645Connection, device.code, device.elements[0].guideHex, 1);
        response = collector::dlt645::FrameCodec::frame(device.code, legacy ? 0x82 : 0x92, data);
        append(request, response);
        check("123456.78");
        record.mutable_raw_requests()->RemoveLast();
        reject();
        record.clear_raw_requests();
        record.clear_raw_payloads();
    }
    device.protocol = "SL651";
    device.code = "0001000102";
    device.sl651ResponseMode = "M2";
    device.elements.clear();
    device.elements.push_back({ .id = "point", .name = "Water", .functionCode = "32", .guideHex = "3923", .encoding = "BCD", .length = 4, .digits = 3 });
    record.set_protocol(pb::PROTOCOL_SL651);
    record.set_function_code("32");
    response = service::utils::fromHex("7E7E010001000102FFFA320031020076260917021000F1F1000100010249F0F02609170210392300001521371B000654272B0000001458FFB02800000000190330CE");
    append({}, response);
    check("\"00001.521\"");
    (*record.mutable_raw_payloads(0)).back() ^= 1;
    reject();
    record.clear_raw_requests();
    record.clear_raw_payloads();
    request = { 0x7e, 0x7e, 0, 1, 0, 1, 2, 1, 0xff, 0xfa, 0x32, 0x80, 8, 2, 0, 0, 0x26, 9, 0x17, 2, 0x10, 0, 5 };
    const auto queryCrc = crc16(request);
    request.push_back(static_cast<std::uint8_t>(queryCrc >> 8));
    request.push_back(static_cast<std::uint8_t>(queryCrc));
    append(request, response);
    check("\"00001.521\"");
}

service::configuration::DeviceModel deviceModel(std::string_view protocol, std::string_view config) {
    service::configuration::DeviceModel model;
    model.device.id = kDevice;
    model.device.linkId = kLink;
    model.device.modelId = kModel;
    model.device.code = "PCS7";
    model.device.protocol = protocol;
    model.device.calculationConfig = config;
    model.device.storagePolicy = "report";
    model.device.onlineTimeout = 60;
    model.execution = "edge";
    model.enabled = true;
    model.endpoint.transport = "ethernet";
    model.endpoint.ip = "192.0.2.10";
    model.endpoint.port = 102;
    service::configuration::decodeModelElements(model);
    return model;
}

constexpr std::string_view kS7Config = R"({"storagePolicy":"report","areas":[{"id":"word","name":"Word","area":"DB","dbNumber":1,"start":0,"size":2,"dataType":"UINT16"}],
    "derivedPoints":[{"id":"double","name":"Double","kind":"expression","valueType":"number","expression":"p * 2","inputs":[{"alias":"p","pointId":"word"}]}]})";

service::edge::NodeConfiguration s7Configuration(std::string_view config = kS7Config) {
    auto configuration = ConfigSnapshotCodec::configuration(R"({"derivedPoints":true})", {}, { deviceModel("S7", config) });
    require(configuration.rejection.empty() && configuration.content.size() == 64, "S7 configuration fixture was rejected: " + configuration.rejection);
    return configuration;
}

pb::TelemetryRecord record(pb::Protocol protocol) {
    pb::TelemetryRecord result;
    result.set_record_id(std::string(16, '\x01'));
    result.set_device_id(uuidBytes(kDevice));
    result.set_protocol(protocol);
    result.set_observed_at_ms(kReceivedAt);
    return result;
}

pb::TelemetryRecord s7Record() {
    auto result = record(pb::PROTOCOL_S7);
    auto request = s7ReadRequest(22);
    request[24] = 2;
    const auto response = s7ReadResponse(22);
    result.add_raw_requests(request.data(), request.size());
    result.add_raw_payloads(response.data(), response.size());
    result.add_raw_packet_ids(std::string(16, '\x09'));
    return result;
}

void testExternalIoUnits() {
    auto telemetry = record(pb::PROTOCOL_EXTERNAL_IO);
    telemetry.set_model_id(uuidBytes(kModel));
    auto& point = *telemetry.add_values();
    point.set_element_id(std::string(kPoint));
    point.mutable_value()->set_kind(pb::VALUE_DOUBLE);
    point.mutable_value()->set_double_value(12.345);
    const auto decode = [&](std::string_view unit) {
        service::edge::NodeConfiguration configuration;
        configuration.devices.emplace(kDevice, service::edge::DeviceProfile{ .linkId = std::string(kLink), .deviceCode = "IO", .protocol = "ExternalIO", .onlineWindowMs = 60000 });
        auto& binding = *configuration.items.emplace_back().mutable_external_io();
        binding.set_device_id(telemetry.device_id());
        binding.set_model_id(telemetry.model_id());
        binding.set_point_id(point.element_id());
        binding.set_kind(pb::EXTERNAL_IO_AI);
        binding.set_name("current");
        binding.set_unit("mA");
        configuration.calculations[std::string(kDevice)].sources = {
            R"({"storagePolicy":"report","points":[{"id":"00000000-0000-4000-8000-000000000001","kind":"AI","unit":")" + std::string(unit) + "\"}]}"
        };
        acquisition::SampleDecoder decoder(std::move(configuration), {});
        return ruvia::to_json(*decoder.decode(kNode, kReceivedAt, telemetry).value().report);
    };
    const auto milliamps = decode("mA");
    require(milliamps.find("\"value\":12.345") != std::string::npos && milliamps.find("\"unit\":\"mA\"") != std::string::npos, "mA sample was changed during decoding");
    const auto existing = decode("uA");
    require(existing.find("\"value\":12345") != std::string::npos && existing.find("\"unit\":\"uA\"") != std::string::npos, "existing configured unit changed its formula input");
    point.mutable_value()->set_kind(pb::VALUE_SIGNED);
    point.mutable_value()->set_signed_value(12345);
    requireThrows<std::runtime_error>([&] {
        return decode("mA");
    },
                                      "old firmware IO scalar was accepted");
}

void testRawFrameIdentity() {
    acquisition::SampleDecoder decoder(s7Configuration(), {});
    const auto decode = [&](const pb::TelemetryRecord& telemetry) {
        return decoder.decode(kNode, kReceivedAt, telemetry).value();
    };
    auto legacy = record(pb::PROTOCOL_S7);
    const std::string frame("\x7e\x7e\x00\xff", 4);
    legacy.add_raw_payloads(frame);
    legacy.add_raw_packet_ids(std::string(16, '\x05'));
    require(test::samePackets(decode(legacy).rawPayloads, Frames{ bytes(frame) }), "legacy record did not preserve the exact response");
    require(!decode(legacy).plan, "values computed on the node were scheduled for platform derivation");
    legacy.clear_raw_packet_ids();
    legacy.add_raw_payloads(std::string("\x01\x02", 2));
    const auto first = decode(legacy);
    require(test::samePackets(first.rawPayloads, Frames{ bytes(frame), { 1, 2 } }), "legacy frames lost their original order");
    require(decode(legacy).acquisitionId == first.acquisitionId && first.acquisitionId == service::common::uuidText(legacy.record_id()), "redelivery changed the acquisition identity");
    legacy.add_raw_packet_ids(std::string(16, '\x05'));
    requireThrows<acquisition::InvalidTelemetry>([&] {
        return decode(legacy);
    },
                                                 "missing frame ID accepted");
    legacy.add_raw_packet_ids(std::string(15, '\x06'));
    requireThrows<acquisition::InvalidTelemetry>([&] {
        return decode(legacy);
    },
                                                 "malformed frame ID accepted");

    const auto telemetry = s7Record();
    const auto sample = decode(telemetry);
    require(test::samePackets(sample.rawPayloads, Frames{ bytes(telemetry.raw_requests(0)), bytes(telemetry.raw_payloads(0)) }), "paired original requests and responses were not retained");
    require(ruvia::to_json(*sample.report).find("4660") != std::string::npos && sample.plan, "raw acquisition was not decoded with its derived plan");
    require(sample.connectionId == kNode && sample.linkId == kLink && sample.deviceCode == "PCS7" && sample.protocol == "S7" && sample.source == "edge" && sample.deduplicate && sample.onlineWindowMs == 60000, "sample lost its device identity");
}

// 样本始终按产生它的配置解码；只有该配置仍是当前配置时才影响实时态。
void testStaleConfigurationIsHistoryOnly() {
    const std::string digest(64, 'a');
    acquisition::NodeAcquisition node{ std::string(kNode), 42 };
    auto telemetry = s7Record();
    telemetry.set_configuration_sha256(std::string(32, '\xaa'));
    node.adopt({ .candidate = s7Configuration() }, node.changes());
    requireThrows<std::runtime_error>([&] {
        return node.decode(kReceivedAt, telemetry);
    },
                                      "a sample with an unknown configuration was decoded");

    node.adopt(service::edge::AcquisitionSnapshot{ .revision = 1, .digest = digest, .wires = {}, .configuration = s7Configuration() });
    const auto live = node.decode(kReceivedAt, telemetry).value();
    require(!live.historyOnly && live.sessionEpoch == 42 && live.configurationDigest == digest, "a sample produced by the current configuration was not live");

    // 重新读取得到相同内容，不影响实时。
    node.invalidate();
    require(node.stale(), "invalidation did not expire the current configuration");
    node.adopt({ .candidate = s7Configuration() }, node.changes());
    require(!node.stale() && !node.decode(kReceivedAt, telemetry).value().historyOnly, "an unchanged configuration made its samples historical");

    std::string changed(kS7Config);
    changed.replace(changed.find("p * 2"), 5, "p * 3");
    node.adopt({ .candidate = s7Configuration(changed) }, node.changes());
    const auto stale = node.decode(kReceivedAt, telemetry).value();
    require(stale.historyOnly && stale.plan == live.plan && ruvia::to_json(*stale.report) == ruvia::to_json(*live.report) && stale.plan, "a sample from an older configuration lost its own derived plan");

    // 设备已从当前配置移除，历史仍按原配置补全。
    node.adopt({ .candidate = ConfigSnapshotCodec::configuration({}, {}, {}) }, node.changes());
    require(node.decode(kReceivedAt, telemetry).value().historyOnly, "a sample of a removed device affected live state");
    telemetry.clear_configuration_sha256();
    require(!node.decode(kReceivedAt, telemetry), "an unversioned sample of an unknown device was accepted");
}

void testRejectedDecoder() {
    const auto unsupported = [] {
        return ConfigSnapshotCodec::configuration({}, {}, { deviceModel("S7", kS7Config) });
    };
    auto rejected = unsupported();
    require(!rejected.rejection.empty(), "old firmware accepted derived points");
    rejected.references.emplace(kPoint);
    acquisition::NodeAcquisition node{ std::string(kNode), 12 };
    node.adopt({ .candidate = s7Configuration() }, node.changes());
    const auto original = node.configuration().content;
    node.invalidate();
    node.adopt({ .candidate = std::move(rejected) }, node.changes());
    auto telemetry = s7Record();
    require(!node.stale() && node.references().contains(kPoint) && !node.candidate().rejection.empty(), "the rejected candidate was lost to recovery");
    require(node.configuration().content == original && node.decode(kReceivedAt, telemetry).value().plan, "a rejected candidate replaced the legacy decoder");
    node.invalidate();
    node.adopt({ .candidate = ConfigSnapshotCodec::configuration(R"({"dtu":true})", std::vector<std::string>(513), {}) }, node.changes());
    require(node.references().contains(kDevice) && node.decode(kReceivedAt, telemetry).value().plan, "oversized configuration dropped an effective device");

    acquisition::NodeAcquisition cold{ std::string(kNode), 13 };
    cold.adopt({ .candidate = unsupported() }, cold.changes());
    requireThrows<std::runtime_error>([&] {
        return cold.decode(kReceivedAt, telemetry);
    },
                                      "a cold rejected candidate decoded an unversioned record");
    telemetry.set_configuration_sha256(std::string(32, '\xaa'));
    cold.adopt(service::edge::AcquisitionSnapshot{ .revision = 7, .digest = std::string(64, 'a'), .wires = {}, .configuration = s7Configuration() });
    require(cold.decode(kReceivedAt, telemetry).value().historyOnly && !cold.hasDecoder(), "the first replayed digest was promoted to current");
    cold.invalidate();
    cold.adopt({ .candidate = unsupported(), .applied = s7Configuration() }, cold.changes());
    require(!cold.decode(kReceivedAt, telemetry).value().historyOnly && !cold.candidate().rejection.empty(), "an applied snapshot was treated as history because publication failed");
    telemetry.clear_configuration_sha256();
    require(cold.decode(kReceivedAt, telemetry).value().plan != nullptr, "the restored decoder did not serve legacy records");
}

void testResentSnapshotWindow() {
    constexpr auto config = R"({"storagePolicy":"report","areas":[{"id":"word","name":"Word","area":"DB","dbNumber":1,"start":0,"size":2,"dataType":"UINT16"}],
        "derivedPoints":[{"id":"avg","name":"Average","kind":"average","sourceAlias":"x","windowSeconds":10,"maxAgeSeconds":60,"inputs":[{"alias":"x","pointId":"word"}]}]})";
    const auto sample = [&](char digest, char value, std::int64_t at, bool changed = false) {
        auto model = deviceModel("S7", config);
        model.device.debugEnabled = changed;
        auto configuration = ConfigSnapshotCodec::configuration(R"({"derivedPoints":true,"derivedFunctionLevel":3})", {}, { model });
        require(configuration.rejection.empty(), configuration.rejection);
        acquisition::SampleDecoder decoder(std::move(configuration), std::string(64, digest));
        auto telemetry = s7Record();
        telemetry.set_record_id(std::string(16, value));
        telemetry.set_observed_at_ms(at);
        auto& bytes = *telemetry.mutable_raw_payloads(0);
        bytes[bytes.size() - 2] = 0;
        bytes.back() = value;
        return decoder.decode(kNode, at, telemetry).value();
    };
    const auto average = [](const ParsedDeviceMessage& output) {
        const auto point = ruvia::json_value(output.report->get<"values">().at("avg"));
        return point.get<double>("value").take_value();
    };
    service::derived::Checkpoint first;
    auto one = sample('a', 10, kReceivedAt);
    require(average(first.advance(one).value()) == 10, "initial average was not computed");
    service::derived::Checkpoint resumed;
    resumed.restore(first.encode());
    auto two = sample('b', 20, kReceivedAt + 1000);
    const auto result = resumed.advance(two).value();
    require(average(result) == 15 && result.configurationDigest == std::string(64, 'b'), "a manual resend reset the window or lost wire provenance");
    auto three = sample('c', 30, kReceivedAt + 2000, true);
    require(average(resumed.advance(three).value()) == 30, "different effective versions shared a window");

    // 旧检查点只记录报文摘要。相同报文可安全迁移，不同报文不能猜测版本等价。
    auto old = sample('d', 10, kReceivedAt);
    old.plan = service::derived::DerivedPointProcessor::project(kDevice, config, {}, old.configurationDigest);
    service::derived::Checkpoint legacy;
    (void)legacy.advance(old);
    auto stored = ruvia::parse_json<service::derived::persistence::StoredCalculation>(legacy.encode()).value();
    stored.ensure<"trigger">().reset<"content">();
    const auto document = ruvia::to_json(stored);
    resumed.restore(document);
    auto same = sample('d', 20, kReceivedAt + 1000);
    require(average(resumed.advance(same).value()) == 15, "upgrade lost a window from the same immutable snapshot");
    resumed.restore(document);
    auto other = sample('e', 30, kReceivedAt + 1000, true);
    require(average(resumed.advance(other).value()) == 30, "upgrade merged unverified snapshots");
}

void testConfigurationInvalidation() {
    acquisition::NodeAcquisition node{ std::string(kNode), 1 };
    require(node.stale(), "a new session started without reading its configuration");
    node.adopt({ .candidate = s7Configuration() }, node.changes());
    const std::array<std::string_view, 1> unrelated{ kPoint };
    node.invalidate(unrelated);
    require(!node.stale(), "a change of an unrelated object reloaded the node configuration");
    for (const auto id : { kDevice, kLink, kModel }) {
        const std::array ids{ unrelated[0], id };
        node.invalidate(ids);
        require(node.stale(), "a change of a referenced object was ignored");
        node.adopt({ .candidate = s7Configuration() }, node.changes());
    }
    node.invalidate(std::span<const std::string_view>{});
    require(node.stale(), "a change of unknown scope was ignored");
    const auto started = node.changes();
    node.invalidate();
    const auto previous = node.configuration().content;
    node.adopt({ .candidate = ConfigSnapshotCodec::configuration({}, {}, {}) }, started);
    require(node.stale() && node.configuration().content == previous, "a candidate invalidated during the read was installed");
    const auto invalidated = [](const auto&) {
        return false;
    };
    node.adopt({ .candidate = ConfigSnapshotCodec::configuration({}, {}, {}) }, node.changes(), invalidated);
    require(node.stale() && node.configuration().content == previous, "a candidate missing a directory change was published");
}

std::vector<pb::TelemetryRecord> uploadParts() {
    auto part = record(pb::PROTOCOL_SL651);
    part.set_report_id(std::string(16, '\x04'));
    part.set_part_count(3);
    part.set_configuration_sha256(std::string(32, '\x0a'));
    std::vector parts(3, part);
    for (std::size_t index = 0; index < parts.size(); ++index) {
        parts[index].set_record_id(std::string(16, static_cast<char>(index + 1)));
        parts[index].set_part_index(static_cast<std::uint32_t>(index));
    }
    auto& value = *parts[0].add_values();
    value.set_element_id("temperature");
    value.mutable_value()->set_double_value(12.5);
    parts[1].add_raw_payloads(std::string("\x7e\x7e\x01\x00", 4));
    parts[2].add_raw_payloads(std::string("\x7e\x7e\x02\xff", 4));
    parts[1].add_raw_packet_ids(std::string(16, '\x06'));
    parts[2].add_raw_packet_ids(std::string(16, '\x07'));
    return parts;
}

void testUploadAssembly() {
    using acquisition::InvalidTelemetry;
    using acquisition::TelemetryUploads;
    const auto parts = uploadParts();
    const auto assembled = TelemetryUploads::assemble(parts);
    require(assembled.values_size() == 1 && assembled.values(0).element_id() == "temperature" && assembled.raw_payloads_size() == 2 && assembled.raw_payloads(0) == parts[1].raw_payloads(0) && assembled.raw_payloads(1) == parts[2].raw_payloads(0) && assembled.record_id() == parts[0].report_id() && assembled.report_id().empty() && assembled.part_count() == 0, "upload did not reconstruct one complete record with ordered raw frames");
    auto invalid = parts;
    invalid.pop_back();
    requireThrows<InvalidTelemetry>([&] {
        return TelemetryUploads::assemble(invalid);
    },
                                    "incomplete upload became a record");
    invalid = parts;
    invalid[2].set_device_id(std::string(16, '\x09'));
    requireThrows<InvalidTelemetry>([&] {
        return TelemetryUploads::assemble(invalid);
    },
                                    "upload mixed raw frames from different devices");
    invalid = parts;
    invalid[2].set_configuration_sha256(std::string(32, '\x0b'));
    requireThrows<InvalidTelemetry>([&] {
        return TelemetryUploads::assemble(invalid);
    },
                                    "upload mixed different acquisition snapshots");
}

ruvia::task<void> verifyDeviceLease(const ruvia::redis_executor& redis) {
    static const ruvia::redis_script script{ service::edge::persistence::kSaveDeviceStatusScript };
    const std::string_view keys[]{ "status", "session" };
    const auto write = [&](std::string_view lease, std::string_view order, std::string_view state) {
        const std::string_view args[]{ kNode, kDevice, state, "", "1", "", "100", "101", lease, order };
        return redis.eval_script(script, keys, args);
    };
    (void)co_await redis.set(keys[1], "old");
    require((co_await write("old", "42", "connected")).integer() == 1, "first status was suppressed");
    (void)co_await redis.set(keys[1], "new");
    require((co_await write("old", "43", "offline")).integer() == 0 && (co_await redis.hget(keys[0], "state")) == "connected", "a retired lease overwrote the status");
    require((co_await write("new", "1", "connected")).integer() == 1 && (co_await redis.hget(keys[0], "session")) == "new", "a new connection inherited its predecessor's sequence or missed notification");
    (void)co_await write("new", "9007199254740992", "connected");
    (void)co_await write("new", "9007199254740993", "offline");
    (void)co_await write("new", "9007199254740992", "connected");
    require((co_await redis.hget(keys[0], "state")) == "offline", "a delayed status regressed the session sequence");
}

ruvia::task<void> verifyUploadStorage(const ruvia::redis_executor& redis) {
    using acquisition::TelemetryUploads;
    const auto parts = uploadParts();
    const auto key = TelemetryUploads::key(kNode, parts[0]);
    auto otherDevice = parts[1];
    otherDevice.set_device_id(std::string(16, '\x09'));
    require((co_await TelemetryUploads::store(redis, key, parts[2])).empty(), "last part alone completed an upload");
    require((co_await TelemetryUploads::store(redis, TelemetryUploads::key(kNode, otherDevice), otherDevice)).empty(), "partial upload crossed devices");
    require((co_await TelemetryUploads::store(redis, key, parts[0])).empty(), "incomplete upload was completed");
    auto contradiction = parts[0];
    contradiction.mutable_values(0)->mutable_value()->set_double_value(13);
    bool rejected = false;
    try {
        (void)co_await TelemetryUploads::store(redis, key, contradiction);
    } catch (const acquisition::InvalidTelemetry&) {
        rejected = true;
    }
    require(rejected, "a contradicting part replaced the stored one");
    const auto complete = co_await TelemetryUploads::store(redis, key, parts[1]);
    require(TelemetryUploads::assemble(complete).SerializeAsString() == TelemetryUploads::assemble(parts).SerializeAsString(), "out-of-order upload lost frames or device isolation");
    // 提交前崩溃时节点重传最后一块，仍要得到完整记录。
    require((co_await TelemetryUploads::store(redis, key, parts[1])).size() == parts.size(), "an uncommitted upload could not be submitted again");
    co_await TelemetryUploads::finish(redis, key, TelemetryUploads::Outcome::Committed);
    require((co_await TelemetryUploads::store(redis, key, parts[1])).empty(), "a committed upload was emitted on replay");
}

ruvia::task<void> withRedis(ruvia::event_loop_ref loop, std::uint16_t port, ruvia::task<void> (*test)(const ruvia::redis_executor&)) {
    ruvia::redis_config configuration;
    configuration.host_ = "127.0.0.1";
    configuration.port_ = port;
    configuration.tls_.mode_ = ruvia::client_tls_mode::disabled;
    configuration.pool_size_per_worker_ = 1;
    configuration.command_timeout_ = std::chrono::seconds(3);
    ruvia::redis_client client(loop, configuration);
    co_await client.connect();
    std::exception_ptr error;
    try {
        co_await test(client.executor());
    } catch (...) {
        error = std::current_exception();
    }
    co_await client.shutdown();
    if (error) {
        std::rethrow_exception(error);
    }
}

// 单 Worker 上的归属方：测试决定何时提交、何时拒绝。
struct Owner final {
    explicit Owner(const ruvia::worker_ref& worker, std::shared_ptr<service::telemetry::WriteDirectory> directory = std::make_shared<service::telemetry::WriteDirectory>()) : wake(worker) {
        buffer.open(wake, std::move(directory));
    }

    void settle(bool accepted) {
        for (auto& delivery : buffer.take(1)) {
            delivery.settle(accepted);
        }
        buffer.release();
    }

    service::infra::WakeLatch wake;
    service::telemetry::Buffer buffer;
};

ruvia::task<void> count(std::size_t& confirmed) {
    ++confirmed;
    co_return;
}

ruvia::task<void> submit(service::edge::gateway::CommitWindow& window, std::size_t& confirmed, std::string id = {}) {
    std::optional<ParsedDeviceMessage> sample(std::in_place);
    sample->deviceId = kDevice;
    sample->acquisitionId = std::move(id);
    co_await window.track(sample, count(confirmed));
}

// 回执经事件循环送达，让出一次即可观察结果。
ruvia::task<void> drain(const ruvia::worker_ref& worker) {
    (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(5));
}

ruvia::task<void> verifyCommitOrder(ruvia::event_loop_ref loop) {
    const auto& worker = loop.worker();
    Owner owner(worker);
    std::size_t confirmed = 0;
    std::size_t failures = 0;
    ruvia::task_group scope(worker);
    service::edge::gateway::CommitWindow window(worker, scope, owner.buffer, [&](std::string_view) {
        ++failures;
    });
    co_await submit(window, confirmed);
    co_await submit(window, confirmed);
    co_await drain(worker);
    require(confirmed == 0 && failures == 0, "a sample was settled before its commit");
    owner.settle(true);
    co_await drain(worker);
    require(confirmed == 1 && failures == 0, "a committed sample was not confirmed");
    owner.settle(false);
    co_await drain(worker);
    require(confirmed == 1 && failures == 1, "a rejected sample was confirmed or its failure was lost");
    std::optional<ParsedDeviceMessage> empty;
    co_await window.track(empty, count(confirmed));
    require(confirmed == 2, "a record without a sample was not confirmed immediately");
    scope.request_stop();
    co_await scope.join();
}

ruvia::task<void> verifyCommitFailureStopsSession(ruvia::event_loop_ref loop) {
    const auto& worker = loop.worker();
    Owner owner(worker);
    std::size_t confirmed = 0;
    std::size_t failures = 0;
    ruvia::task_group scope(worker);
    service::edge::gateway::CommitWindow window(worker, scope, owner.buffer, [&](std::string_view) {
        ++failures;
        scope.request_stop();
    });
    for (int index = 0; index < 3; ++index) {
        co_await submit(window, confirmed);
    }
    owner.settle(false);
    owner.settle(true);
    co_await scope.join();
    require(confirmed == 0 && failures == 1, "samples were confirmed after an earlier commit failure");
}

ruvia::task<void> verifyHandoff(ruvia::event_loop_ref loop) {
    const auto& worker = loop.worker();
    auto directory = std::make_shared<service::telemetry::WriteDirectory>();
    Owner previous(worker, directory);
    Owner current(worker, directory);
    require(previous.buffer.claim(std::string(kDevice)), "initial ownership failed");
    ruvia::task_group scope(worker);
    service::edge::gateway::CommitWindow window(worker, scope, current.buffer, [&](std::string_view) {
        scope.request_stop();
    });
    std::size_t confirmed = 0;
    co_await submit(window, confirmed, "first");
    require(co_await previous.wake.wait({ .timeout_ = std::chrono::seconds(1) }) == ruvia::wait_status::value, "handoff did not reach the previous owner");
    ruvia::task_group reader(worker);
    reader.spawn(submit(window, confirmed, "second"));
    require(current.buffer.backlog().samples == 0 && confirmed == 0, "handoff bypassed the old writer");
    previous.buffer.retireReady([](const std::string&) {
    });
    co_await reader.join();
    auto batch = current.buffer.take(2);
    require(batch.size() == 2 && batch[0].sample.acquisitionId == "first" && batch[1].sample.acquisitionId == "second", "handoff reordered samples");
    require(confirmed == 0, "handoff acknowledged before commit");
    for (auto& delivery : batch) {
        delivery.settle(true);
    }
    current.buffer.release();
    co_await scope.join();
    require(confirmed == 2, "handoff lost a confirmation");
}

ruvia::task<void> verifyCancelledHandoff(ruvia::event_loop_ref loop) {
    const auto& worker = loop.worker();
    auto directory = std::make_shared<service::telemetry::WriteDirectory>();
    Owner previous(worker, directory);
    Owner current(worker, directory);
    require(previous.buffer.claim(std::string(kDevice)), "initial ownership failed");
    ruvia::task_group scope(worker);
    std::size_t confirmed = 0;
    std::size_t failures = 0;
    service::edge::gateway::CommitWindow window(worker, scope, current.buffer, [&](std::string_view) {
        ++failures;
    });
    co_await submit(window, confirmed);
    require(co_await previous.wake.wait({ .timeout_ = std::chrono::seconds(1) }) == ruvia::wait_status::value, "handoff did not start");
    scope.request_stop();
    previous.buffer.retireReady([](const std::string&) {
    });
    co_await scope.join();
    require(!confirmed && !failures && !current.buffer.backlog().samples, "a cancelled connection submitted or acknowledged a sample");
    require(previous.buffer.claim(std::string(kDevice)), "a cancelled connection took ownership");
}

ruvia::task<void> verifyBackpressure(ruvia::event_loop_ref loop) {
    const auto& worker = loop.worker();
    using service::edge::gateway::CommitWindow;
    Owner owner(worker);
    std::size_t confirmed = 0;
    ruvia::task_group scope(worker);
    CommitWindow window(worker, scope, owner.buffer, [](std::string_view) {
    });
    for (std::size_t index = 0; index < CommitWindow::kCapacity; ++index) {
        co_await window.available({});
        co_await submit(window, confirmed);
    }
    ruvia::task_group reader(worker);
    bool resumed = false;
    const auto read = [&]() -> ruvia::task<void> {
        co_await window.available({});
        resumed = true;
    };
    reader.spawn(read());
    co_await drain(worker);
    require(!resumed, "reading continued beyond the in-flight limit");
    owner.settle(true);
    co_await reader.join();
    require(resumed && confirmed == 1, "reading did not resume after a commit");

    co_await submit(window, confirmed);
    scope.request_stop();
    co_await window.available({});
    co_await scope.join();
    require(confirmed == 1, "stopping the session confirmed uncommitted samples");
}

} // namespace

int main() {
    try {
        testRawAcquisitionProtocols();
        testExternalIoUnits();
        testRawFrameIdentity();
        testStaleConfigurationIsHistoryOnly();
        testRejectedDecoder();
        testResentSnapshotWindow();
        testConfigurationInvalidation();
        testUploadAssembly();
        runOnWorker(verifyCommitOrder);
        runOnWorker(verifyCommitFailureStopsSession);
        runOnWorker(verifyHandoff);
        runOnWorker(verifyCancelledHandoff);
        runOnWorker(verifyBackpressure);
        if (std::string_view(IOT_TEST_REDIS_SERVER).empty()) {
            std::cerr << "edge telemetry test skipped: redis-server is not installed\n";
            return 77;
        }
        const test::RedisServer redis(IOT_TEST_REDIS_SERVER, IOT_TEST_BUILD_DIRECTORY);
        runOnWorker([&](ruvia::event_loop_ref loop) {
            return withRedis(std::move(loop), redis.port(), verifyDeviceLease);
        });
        runOnWorker([&](ruvia::event_loop_ref loop) {
            return withRedis(std::move(loop), redis.port(), verifyUploadStorage);
        });
        std::cout << "edge telemetry tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "edge telemetry test failed: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
