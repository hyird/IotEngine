#include <iostream>
#include <stdexcept>
#include <string>

#include "service/common/message_edge.h"
#include "service/common/message_rpc.h"
#include "service/common/redis_scope.h"

namespace {

// Requests stay on the accepting worker. Replies/frames have independent
// operation/session channels rather than a worker-wide notification stream.
void verifyDirectedAddresses() {
    using service::message::rpc::Contract;
    const service::message::RedisChannelScope scope(3);
    const service::message::RedisChannelScope otherScope(4);
    if (Contract::requests("instance", 0) == Contract::requests("instance", 1) ||
        Contract::requests("instance", 0) == Contract::requests("other", 0) ||
        Contract::replyChannel(scope, "request-a") == Contract::replyChannel(scope, "request-b") ||
        Contract::replyChannel(scope, "request-a") == Contract::replyChannel(otherScope, "request-a") ||
        service::message::terminal::terminalEventTopic(scope, "node", "session-a") ==
            service::message::terminal::terminalEventTopic(scope, "node", "session-b") ||
        service::message::terminal::terminalEventTopic(scope, "node", "session-a") ==
            service::message::terminal::terminalEventTopic(otherScope, "node", "session-a") ||
        service::message::terminal::terminalEventTopic(scope, "node", "session-a") ==
            service::message::terminal::terminalAckTopic(scope, "node", "session-a")) {
        throw std::runtime_error("directed requests or operation channels overlap");
    }
}
} // namespace

int main() {
    try {
        verifyDirectedAddresses();
        std::cout << "worker isolation tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "worker isolation test failed: " << error.what() << '\n';
        return 1;
    }
}
