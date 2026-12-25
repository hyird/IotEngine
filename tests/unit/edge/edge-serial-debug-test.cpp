#include <cstdlib>
#include <iostream>

#include <ruvia/model_json.h>

#include "service/features/edge/serial_debug/serial_debug.entity.h"
#include "service/features/edge/serial_debug/serial_debug.protocol.h"

static void require(bool value, const char* message) {
    if (!value) {
        std::cerr << message << '\n';
        std::exit(1);
    }
}

int main() {
    using namespace service::edge::serial_debug;
    using service::message::serial_debug::Command;
    const auto write = ruvia::parse_json<Command>(R"({"action":"write","requestId":2,"hex":"00FF0A80"})").value();
    const auto request = decodeRequest(write, "/dev/ttyS1", 1);
    require(request && request->data() == std::string("\0\xff\x0a\x80", 4), "binary bytes changed");
    require(!decodeRequest(write, "/dev/ttyS1", 2), "replayed write accepted");
    const auto invalidHex = ruvia::parse_json<Command>(R"({"action":"write","requestId":3,"hex":"0G"})").value();
    require(!decodeRequest(invalidHex, "/dev/ttyS1", 2), "invalid hex accepted");
    require(!ruvia::parse_json<Command>(R"({"action":"open","requestId":3})"), "browser can replace session");
    require(!ruvia::parse_json<Command>(R"({"action":"write","requestId":9007199254740992,"hex":"FF"})"), "unsafe sequence accepted");
    const auto settings = ruvia::parse_json<Command>(R"({"action":"manual","requestId":3,"baudRate":115200,"dataBits":8,"stopBits":1,"parity":"none","rs485":true})").value();
    const auto manual = decodeRequest(settings, "/dev/ttyS1", 2);
    require(manual && manual->settings().channel() == "/dev/ttyS1" && manual->settings().rs485(), "manual settings lost");
    const auto overflow = ruvia::parse_json<Command>(R"({"action":"manual","requestId":3,"baudRate":4294976896,"dataBits":8,"stopBits":1,"parity":"none"})").value();
    require(!decodeRequest(overflow, "/dev/ttyS1", 2), "baud overflow accepted");
    require(!decodeHex(std::string(2050, '0')), "oversize manual payload accepted");
    require(!decodeHex("0"), "half byte accepted");
    wire::SerialDebugEvent event;
    event.set_kind("data");
    event.set_direction("RX");
    event.set_data("\0\xff", 2);
    event.set_sequence(8);
    event.mutable_settings()->set_channel("/dev/ttyS1");
    const auto encoded = eventJson(event);
    require(encoded.find("\"hex\":\"00FF\"") != std::string::npos, "event lost binary bytes");
    require(ruvia::json_value::parse(encoded).value().is_object(), "event JSON is invalid");
    require(encoded == R"({"kind":"data","requestId":0,"manual":false,"direction":"RX","hex":"00FF","timestamp":0,"sequence":8,"droppedBytes":0,"message":"","settings":{"path":"/dev/ttyS1","baudRate":0,"dataBits":0,"stopBits":0,"parity":"","rs485":false}})", "serial event wire shape changed");
    const auto ticket = SerialTargetRecord::decode("00000000-0000-7000-8000-000000000001\n1|2|owner\n/dev/ttyS1");
    require(ticket && ticket->path == "/dev/ttyS1", "ticket mapping failed");
    require(!SerialTargetRecord::decode("00000000-0000-7000-8000-000000000001\nowner\n/dev/ttyS1\nextra"), "multiline path accepted");
    require(!SerialTargetRecord::decode("00000000-0000-7000-8000-000000000001\n\n/dev/ttyS1"), "serial ticket missing its node lease was accepted");
    const BrowserBindingRecord binding{
        "00000000-0000-7000-8000-000000000002",
        "00000000-0000-7000-8000-000000000003",
        *ticket
    };
    const auto restored = BrowserBindingRecord::decode(binding.encode());
    require(restored && restored->userId == binding.userId && restored->connectionId == binding.connectionId && restored->ticket.nodeSession == binding.ticket.nodeSession && restored->ticket.path == binding.ticket.path, "browser binding lost connection ownership");
    require(restored->matches(binding.userId, binding.connectionId, ticket->nodeId, ticket->nodeSession), "original serial connection lost access");
    require(!restored->matches(binding.userId, binding.connectionId, ticket->nodeId, "1|3|owner"), "serial binding survived a worker handoff with the same epoch");
    require(!restored->matches(binding.userId, binding.connectionId, ticket->nodeId, "1|2|next"), "serial binding survived a process handoff with the same epoch");
    require(!restored->matches(binding.userId, "00000000-0000-7000-8000-000000000004", ticket->nodeId, ticket->nodeSession), "another socket of the same user inherited the serial session");
    require(!BrowserBindingRecord::decode("other-user\n" + binding.connectionId + "\n" + binding.encode()), "invalid browser owner accepted");
    std::cout << "serial debug protocol tests passed\n";
}
