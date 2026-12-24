#include <array>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <vector>

#include "service/features/collector/dlt645/dlt645.protocol.h"
#include "service/features/collector/fins/fins.protocol.h"
#include "service/features/collector/mc/mc.protocol.h"

#include "tests/fixtures/telemetry/report.fixture.h"

namespace {
void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename Function>
void rejects(Function&& function, const char* message) {
    try {
        function();
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error(message);
}

void testMcFrames() {
    using namespace service::collector::mc;
    Connection connection;
    Address address{ .deviceCode = 0xa8, .number = 100, .count = 2 };
    const std::vector<std::uint8_t> request{ 0x50, 0, 0, 0xff, 0xff, 3, 0, 12, 0, 16, 0, 1, 4, 0, 0, 100, 0, 0, 0xa8, 2, 0 };
    require(FrameCodec::read(connection, address, 1) == request, "MC 3E read golden frame mismatch");
    const std::vector<std::uint8_t> response{ 0xd0, 0, 0, 0xff, 0xff, 3, 0, 6, 0, 0, 0, 0x34, 0x12, 0x78, 0x56 };
    const auto decoded = FrameCodec::response(connection, address, 1, false, response);
    require(decoded.endCode == 0 && decoded.data == std::vector<std::uint8_t>({ 0x34, 0x12, 0x78, 0x56 }), "MC words changed byte order");
    for (std::size_t i = 0; i < 9; ++i) {
        require(!FrameCodec::frameLength(std::span(response).first(i), connection.frame), "MC partial header treated as complete");
    }
    auto corrupt = response;
    corrupt[6] = 1;
    rejects([&] {
        FrameCodec::response(connection, address, 1, false, corrupt);
    },
            "MC accepted wrong station");
    corrupt = response;
    corrupt[7] = 1;
    rejects([&] {
        FrameCodec::frameLength(corrupt, connection.frame);
    },
            "MC accepted impossible length");
    corrupt = response;
    corrupt[9] = 0x59;
    corrupt[10] = 0xc0;
    require(FrameCodec::response(connection, address, 1, false, corrupt).endCode == 0xc059, "MC lost device error code");
    connection.frame = FrameFormat::Binary4E;
    const auto request4 = FrameCodec::read(connection, address, 0x1234);
    require(request4[0] == 0x54 && request4[2] == 0x34 && request4[3] == 0x12 && request4.size() == request.size() + 4, "MC 4E serial encoding invalid");
    auto response4 = response;
    response4[0] = 0xd4;
    response4.insert(response4.begin() + 2, { 0x34, 0x12, 0, 0 });
    require(FrameCodec::response(connection, address, 0x1234, false, response4).data == decoded.data, "MC 4E response invalid");
    rejects([&] {
        FrameCodec::response(connection, address, 0x1235, false, response4);
    },
            "MC accepted late serial");
    address = { .deviceCode = 0x90, .number = 0, .count = 3, .bitAccess = true };
    const std::array<std::uint8_t, 3> bits{ 1, 0, 1 };
    const auto write = FrameCodec::write(connection, address, 7, bits);
    require(write[write.size() - 2] == 0x10 && write.back() == 0x10, "MC bit packing invalid");
}

void testFinsFrames() {
    using namespace service::collector::fins;
    const std::vector<std::uint8_t> handshake{ 'F', 'I', 'N', 'S', 0, 0, 0, 12, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    require(FrameCodec::nodeRequest(0) == handshake, "FINS node request golden mismatch");
    const std::vector<std::uint8_t> handshakeReply{ 'F', 'I', 'N', 'S', 0, 0, 0, 16, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 20 };
    auto connection = FrameCodec::nodeResponse({}, handshakeReply);
    require(connection.sourceNode == 10 && connection.destinationNode == 20, "FINS node negotiation mismatch");
    Address address{ .memoryArea = 0x82, .word = 100, .count = 2 };
    const auto request = FrameCodec::read(connection, address, 7);
    const std::vector<std::uint8_t> expected{ 'F', 'I', 'N', 'S', 0, 0, 0, 26, 0, 0, 0, 2, 0, 0, 0, 0, 0x80, 0, 2, 0, 20, 0, 0, 10, 0, 7, 1, 1, 0x82, 0, 100, 0, 0, 2 };
    require(request == expected, "FINS memory read golden mismatch");
    std::vector<std::uint8_t> response{ 'F', 'I', 'N', 'S', 0, 0, 0, 26, 0, 0, 0, 2, 0, 0, 0, 0, 0xc0, 0, 2, 0, 10, 0, 0, 20, 0, 7, 1, 1, 0, 0, 0x12, 0x34, 0x56, 0x78 };
    require(FrameCodec::response(connection, address, 7, false, response).data == std::vector<std::uint8_t>({ 0x12, 0x34, 0x56, 0x78 }), "FINS read word order mismatch");
    rejects([&] {
        FrameCodec::response(connection, address, 8, false, response);
    },
            "FINS accepted stale SID");
    response[23] = 21;
    rejects([&] {
        FrameCodec::response(connection, address, 7, false, response);
    },
            "FINS accepted another source node");
    response[23] = 20;
    response[28] = 0x11;
    response[29] = 3;
    require(FrameCodec::response(connection, address, 7, false, response).endCode == 0x1103, "FINS discarded error code");
    auto huge = handshakeReply;
    huge[4] = 0x7f;
    rejects([&] {
        FrameCodec::frameLength(huge);
    },
            "FINS accepted unbounded frame");
}

void testDlt645Frames() {
    using namespace service::collector::dlt645;
    Connection connection{ .version = Version::V2007, .wakeupBytes = 0 };
    const std::vector<std::uint8_t> expected{ 0x68, 1, 0, 0, 0, 0, 0, 0x68, 0x11, 4, 0x33, 0x33, 0x33, 0x33, 0xb2, 0x16 };
    require(FrameCodec::read(connection, "000000000001", "00000000") == expected, "645-2007 read golden mismatch");
    require(FrameCodec::identifier("01Ab00fF", Version::V2007) == std::vector<std::uint8_t>{ 0xff, 0, 0xab, 1 }, "645 changed mixed-case identifier byte order");
    rejects([&] {
        FrameCodec::read(connection, "000000000001", "00AABB0G");
    },
            "645 accepted a partial hex identifier");
    rejects([&] {
        FrameCodec::read(connection, "0000000000+1", "00000000");
    },
            "645 accepted a signed address pair");
    connection.version = Version::V1997;
    const auto legacy = FrameCodec::read(connection, "000000000001", "9010");
    require(legacy[8] == 1 && legacy[9] == 2 && legacy[10] == 0x43 && legacy[11] == 0xc3, "645-1997 identifier mismatch");
    const std::array<std::uint8_t, 8> data{ 0, 0, 0, 0, 0x78, 0x56, 0x34, 0x12 };
    auto response = FrameCodec::frame("000000000001", 0x91, data);
    const auto parsed = FrameCodec::parse(response);
    require(parsed.address == "000000000001" && parsed.control == 0x91 && parsed.data == std::vector(data.begin(), data.end()), "645 address or 33H conversion mismatch");
    require(FrameCodec::bcdValue(std::span(data).subspan(4), 2, false) == "123456.78", "645 BCD decimal mismatch");
    const std::array<std::uint8_t, 2> negative{ 0x23, 0x81 };
    require(FrameCodec::bcdValue(negative, 2, true) == "-1.23", "645 signed BCD mismatch");
    response[10] ^= 1;
    rejects([&] {
        FrameCodec::parse(response);
    },
            "645 accepted corrupt checksum");
    rejects([&] {
        FrameCodec::read(connection, "000000000001", "00000000");
    },
            "645 mixed identifier editions");
}
} // namespace

namespace {
using namespace service::collector;

const ProtocolAction& action(const std::vector<ProtocolAction>& actions, ProtocolActionKind kind) {
    const auto found = std::find_if(actions.begin(), actions.end(), [=](const auto& item) {
        return item.kind == kind;
    });
    if (found == actions.end()) {
        throw std::runtime_error("expected protocol action missing");
    }
    return *found;
}

bool contains(const std::vector<ProtocolAction>& actions, ProtocolActionKind kind) {
    return std::any_of(actions.begin(), actions.end(), [=](const auto& item) {
        return item.kind == kind;
    });
}

std::shared_ptr<RuntimeSnapshot> snapshot(std::string protocol) {
    auto result = std::make_shared<RuntimeSnapshot>();
    result->links.push_back({ .id = "link", .mode = "TCP Client", .protocol = protocol });
    result->devices.push_back({ .id = "device", .modelId = "model", .code = "000000000001", .linkId = "link", .targetId = "target", .protocol = protocol });
    result->devices[0].elements.push_back({ .id = "point", .name = "Point", .dataType = "UINT16", .byteOrder = protocol == "MC" ? "LITTLE_ENDIAN" : "BIG_ENDIAN", .address = 100, .quantity = 1, .area = "D", .writable = true });
    return result;
}

std::vector<ProtocolAction> receive(ProtocolSession& session, std::span<const std::uint8_t> bytes) {
    return session.consume({ .messageId = "packet", .linkId = "link", .connectionId = "connection", .receivedAtMs = 1700000000000, .bytes = bytes });
}

void testPhasedClientPoll() {
    using namespace std::chrono_literals;
    const auto check = [](const ProtocolSessionFactory& factory) {
        auto config = snapshot(std::string(factory.definition().name));
        auto& device = config->devices.front();
        device.readInterval = 1;
        if (device.protocol == "DLT645") {
            auto& point = device.elements.front();
            point.dataType = "BCD";
            point.guideHex = "00000000";
            point.length = 4;
        }
        config->devices.push_back({ .id = "other", .linkId = "link", .targetId = "other", .protocol = device.protocol, .readInterval = 1 });
        auto session = factory.createSession(config->links.front(), "connection", "target", config);
        auto actions = session->connected();
        const auto& phase = action(actions, ProtocolActionKind::ScheduleDeadline);
        require(contains(actions, ProtocolActionKind::BindDevice) && !contains(actions, ProtocolActionKind::Send) && phase.pollAt && *phase.pollAt <= ruvia::deadline_after(1s), "industrial client did not spread its first request");
        const auto token = phase.deadlineToken;
        auto* deadlines = session->deadlineCapability();
        actions = deadlines->deadline(token);
        const auto& request = action(actions, ProtocolActionKind::ScheduleDeadline);
        require(contains(actions, ProtocolActionKind::Send) && request.deadlineAfter > 1s && request.deadlineToken != token, "industrial phase replaced its response timeout");
        require(deadlines->deadline(token).empty(), "industrial poll timer fired twice");
        const auto expired = deadlines->deadline(request.deadlineToken);
        require(contains(expired, ProtocolActionKind::Close), "industrial request timeout was lost");
    };
    check(mc::SessionFactory{});
    check(fins::SessionFactory{});
    check(dlt645::SessionFactory{});
}

void testMcSession() {
    auto config = snapshot("MC");
    config->devices.front().readInterval = 1;
    auto session = mc::SessionFactory{}.createSession(config->links[0], "connection", "target", config);
    auto actions = session->connected();
    require(contains(actions, ProtocolActionKind::BindDevice), "MC client did not bind");
    require(action(actions, ProtocolActionKind::Send).bytes[11] == 1, "MC did not start polling");
    const std::vector<std::uint8_t> response{ 0xd0, 0, 0, 0xff, 0xff, 3, 0, 4, 0, 0, 0, 0x34, 0x12 };
    actions = receive(*session, std::span(response).first(4));
    require(actions.empty(), "MC published a partial frame");
    actions = receive(*session, std::span(response).subspan(4));
    require(ruvia::to_json(*action(actions, ProtocolActionKind::PublishParsed).parsed.report).find("4660") != std::string::npos, "MC session value decode failed");
    auto* commands = dynamic_cast<CommandCapabilitySession*>(session.get());
    actions = commands->execute({ .id = "write", .deviceId = "device", .elements = { { "point", "12" } } });
    const auto& write = action(actions, ProtocolActionKind::Send).bytes;
    require(write[12] == 0x14 && write[21] == 12, "MC point write not compiled");
    require(!contains(actions, ProtocolActionKind::CompleteCommand), "MC completed before write ack");
    const std::vector<std::uint8_t> ack{ 0xd0, 0, 0, 0xff, 0xff, 3, 0, 2, 0, 0, 0 };
    actions = receive(*session, ack);
    require(contains(actions, ProtocolActionKind::Send) && !contains(actions, ProtocolActionKind::CompleteCommand), "MC write did not require readback");
    auto readback = response;
    readback[11] = 12;
    readback[12] = 0;
    actions = receive(*session, readback);
    require(action(actions, ProtocolActionKind::CompleteCommand).commandId == "write", "MC readback did not complete write");
    const auto& parsed = action(actions, ProtocolActionKind::PublishParsed).parsed;
    require(test::samePackets(parsed.rawPayloads, std::vector{ ack, readback }) && parsed.rawPacketIds.size() == 2 && parsed.rawPacketIds[0] != parsed.rawPacketIds[1], "MC lost write acknowledgement or readback identity");
    const auto token = action(actions, ProtocolActionKind::ScheduleDeadline).deadlineToken;
    auto* deadlines = dynamic_cast<DeadlineCapabilitySession*>(session.get());
    actions = deadlines->deadline(token);
    require(contains(actions, ProtocolActionKind::Close), "MC timed-out request retained ambiguous connection");
    require(receive(*session, response).empty(), "MC closed session accepted stale frame");
}

void testPollingReceiveWindow() {
    auto config = snapshot("MC");
    config->links[0].mode = "TCP Server";
    auto& device = config->devices[0];
    device.registrationMode = "HEX";
    device.registrationBytes = { 0xff, 0, 1 };
    device.readInterval = 1;
    device.heartbeatMode = "HEX";
    device.heartbeatBytes = { 0xab, 0 };
    config->devices.push_back({ .id = "other", .linkId = "link", .protocol = "MC", .registrationMode = "HEX", .registrationBytes = { 0xde, 0xad } });
    auto session = mc::SessionFactory{}.createSession(config->links[0], "connection", "", config);
    require(session->connected().empty(), "polling bound before registration");
    require(receive(*session, std::array<std::uint8_t, 2>{ 0xff, 0 }).empty(), "polling rejected partial registration");
    auto actions = receive(*session, std::array<std::uint8_t, 4>{ 1, 0xab, 0, 0xab });
    require(contains(actions, ProtocolActionKind::BindDevice) && contains(actions, ProtocolActionKind::Send), "polling lost registration before split heartbeat");
    const std::vector<std::uint8_t> response{ 0xd0, 0, 0, 0xff, 0xff, 3, 0, 4, 0, 0, 0, 0x34, 0x12 };
    require(receive(*session, std::array<std::uint8_t, 3>{ 0, 0xd0, 0 }).empty(), "polling lost split heartbeat or partial header");
    std::vector<std::uint8_t> tail(response.begin() + 2, response.end());
    tail.insert(tail.end(), { 0xab, 0, 0xab, 0 });
    actions = receive(*session, tail);
    const auto& parsed = action(actions, ProtocolActionKind::PublishParsed).parsed;
    require(parsed.rawPayloads.size() == 1 && *parsed.rawPayloads.front() == response, "polling included registration or heartbeat in raw frame");

    actions = session->commandCapability()->execute({ .id = "write", .deviceId = "device", .elements = { { "point", "4660" } } });
    require(contains(actions, ProtocolActionKind::Send), "polling did not issue write");
    std::vector<std::uint8_t> unsolicited{ 0xd0, 0, 0, 0xff, 0xff, 3, 0, 2, 0, 0, 0, 0xab, 0 };
    unsolicited.insert(unsolicited.end(), response.begin(), response.end());
    actions = receive(*session, unsolicited);
    require(action(actions, ProtocolActionKind::Close).reason == "polling_unexpected_trailing_response" && action(actions, ProtocolActionKind::FailCommand).commandId == "write" && !contains(actions, ProtocolActionKind::Send) && !contains(actions, ProtocolActionKind::CompleteCommand), "polling accepted readback before its request");
}

void testFinsSession() {
    auto config = snapshot("FINS");
    auto session = fins::SessionFactory{}.createSession(config->links[0], "connection", "target", config);
    auto actions = session->connected();
    require(action(actions, ProtocolActionKind::Send).bytes.size() == 20, "FINS did not negotiate nodes first");
    const std::vector<std::uint8_t> handshake{ 'F', 'I', 'N', 'S', 0, 0, 0, 16, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 20 };
    require(receive(*session, std::span(handshake).first(3)).empty(), "FINS accepted a partial handshake");
    actions = receive(*session, std::span(handshake).subspan(3));
    const auto request = action(actions, ProtocolActionKind::Send).bytes;
    require(request[20] == 20 && request[23] == 10, "FINS session ignored negotiated nodes");
    const std::vector<std::uint8_t> response{ 'F', 'I', 'N', 'S', 0, 0, 0, 24, 0, 0, 0, 2, 0, 0, 0, 0, 0xc0, 0, 2, 0, 10, 0, 0, 20, 0, request[25], 1, 1, 0, 0, 0x12, 0x34 };
    actions = receive(*session, response);
    require(ruvia::to_json(*action(actions, ProtocolActionKind::PublishParsed).parsed.report).find("4660") != std::string::npos, "FINS session did not publish words");
    auto* commands = dynamic_cast<CommandCapabilitySession*>(session.get());
    actions = commands->execute({ .id = "fins-write-lost-ack", .deviceId = "device", .elements = { { "point", "12" } } });
    const auto writeDeadline = action(actions, ProtocolActionKind::ScheduleDeadline).deadlineToken;
    auto* deadlines = dynamic_cast<DeadlineCapabilitySession*>(session.get());
    actions = deadlines->deadline(writeDeadline);
    const auto& lostAck = action(actions, ProtocolActionKind::FailCommand);
    require(lostAck.reason == "polling_write_result_unknown", "FINS write timeout was not retained as an unknown, non-retryable outcome");

    auto readbackConfig = snapshot("FINS");
    auto readbackSession = fins::SessionFactory{}.createSession(
        readbackConfig->links[0],
        "connection",
        "target",
        readbackConfig
    );
    (void)readbackSession->connected();
    actions = receive(*readbackSession, handshake);
    const auto initialRead = action(actions, ProtocolActionKind::Send).bytes;
    auto initialResponse = response;
    initialResponse[25] = initialRead[25];
    (void)receive(*readbackSession, initialResponse);
    auto* readbackCommands = dynamic_cast<CommandCapabilitySession*>(readbackSession.get());
    actions = readbackCommands->execute({ .id = "fins-write-readback-timeout", .deviceId = "device", .elements = { { "point", "12" } } });
    const auto writeRequest = action(actions, ProtocolActionKind::Send).bytes;
    const std::vector<std::uint8_t> writeAck{
        'F',
        'I',
        'N',
        'S',
        0,
        0,
        0,
        22,
        0,
        0,
        0,
        2,
        0,
        0,
        0,
        0,
        0xc0,
        0,
        2,
        0,
        10,
        0,
        0,
        20,
        0,
        writeRequest[25],
        1,
        2,
        0,
        0
    };
    actions = receive(*readbackSession, writeAck);
    auto* readbackDeadlines = dynamic_cast<DeadlineCapabilitySession*>(readbackSession.get());
    const auto readbackToken = action(actions, ProtocolActionKind::ScheduleDeadline).deadlineToken;
    actions = readbackDeadlines->deadline(readbackToken);
    const auto& readbackFailure = action(actions, ProtocolActionKind::FailCommand);
    require(readbackFailure.reason == "polling_readback_timeout", "FINS readback failure after a write response was rejected or retried");
}

void testDlt645Session() {
    auto config = snapshot("DLT645");
    auto& point = config->devices[0].elements[0];
    point.dataType = "BCD";
    point.guideHex = "00000000";
    point.length = 4;
    point.digits = 2;
    point.writable = false;
    auto session = dlt645::SessionFactory{}.createSession(config->links[0], "connection", "target", config);
    (void)session->connected();
    const std::vector<std::uint8_t> firstData{ 0, 0, 0, 0, 0x78, 0x56 };
    const auto firstFrame = dlt645::FrameCodec::frame("000000000001", 0xb1, firstData);
    std::vector<std::uint8_t> wakeup(65536, 0xfe);
    wakeup.back() = firstFrame.front();
    require(receive(*session, wakeup).empty(), "645 rejected a full receive window ending in a partial frame");
    auto actions = receive(*session, std::span(firstFrame).subspan(1));
    require(!contains(actions, ProtocolActionKind::PublishParsed), "645 published unfinished segmented data");
    const auto& next = action(actions, ProtocolActionKind::Send).bytes;
    const auto parsed = dlt645::FrameCodec::parse(std::span(next).subspan(4));
    require(parsed.control == 0x12 && parsed.data.back() == 1, "645 subsequent request sequence wrong");
    const std::vector<std::uint8_t> lastData{ 0, 0, 0, 0, 0x34, 0x12, 1 };
    const auto lastFrame = dlt645::FrameCodec::frame("000000000001", 0x92, lastData);
    actions = receive(*session, lastFrame);
    const auto& published = action(actions, ProtocolActionKind::PublishParsed).parsed;
    require(ruvia::to_json(*published.report).find("123456.78") != std::string::npos && test::samePackets(published.rawPayloads, std::vector{ firstFrame, lastFrame }), "645 segmented value or raw frame boundaries lost");

    auto overflow = dlt645::SessionFactory{}.createSession(config->links[0], "connection", "target", config);
    (void)overflow->connected();
    require(receive(*overflow, std::span(firstFrame).first(1)).empty(), "645 rejected partial header");
    actions = receive(*overflow, wakeup);
    require(action(actions, ProtocolActionKind::Close).reason == "polling_receive_buffer_overflow", "645 ignored retained bytes in receive limit");
    require(dlt645::FrameCodec::bcdBytes("-1.23", 2, 2, true) == std::vector<std::uint8_t>({ 0x23, 0x81 }), "645 signed BCD encoding incorrect");
    rejects([] {
        dlt645::FrameCodec::bcdBytes("8000", 2, 0, true);
    },
            "645 signed overflow accepted");
    rejects([] {
        dlt645::FrameCodec::bcdBytes("1.234", 2, 2, false);
    },
            "645 write silently rounded precision");
    rejects([] {
        dlt645::FrameCodec::bcdBytes("1.", 2, 2, false);
    },
            "645 accepted incomplete decimal");
}
} // namespace

int main() {
    try {
        testMcFrames();
        testFinsFrames();
        testDlt645Frames();
        testPhasedClientPoll();
        testMcSession();
        testPollingReceiveWindow();
        testFinsSession();
        testDlt645Session();
        std::cout << "industrial protocol frame tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
