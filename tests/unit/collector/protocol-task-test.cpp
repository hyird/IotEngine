#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/collector/protocol_task.h"

namespace {
void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

void testMessageEnvelope() {
    service::message::ProtocolTask task;
    task.messageId = "event-1";
    task.groupKey = "group-1";
    task.protocol = "Modbus";
    task.transport = "TCP";
    task.kind = "command";
    task.linkId = "link-1";
    task.connectionId = "connection-1";
    task.payload = "01";
    const auto fields = service::message::protocolTaskFields(task);
    const auto field = [&](std::string_view name) {
        for (const auto& item : fields) {
            if (item.name == name) {
                return item.value;
            }
        }
        return std::string{};
    };
    require(field("event_id") == task.messageId, "message envelope has no event id");
    require(field("schema_version") == "2", "message envelope has no schema version");
    require(field("event_type") == "protocol.task", "message envelope has no event type");
}

} // namespace

int main() {
    try {
        testMessageEnvelope();
        std::cout << "protocol task tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "protocol task test failed: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
