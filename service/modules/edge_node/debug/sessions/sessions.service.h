#pragma once

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/modules/edge_node/debug/debug.service.h"

namespace service::edge_node {

class DebugSessionService final {
  public:
    static ruvia::task<service::common::Result<debug::EventResult>> openSerial(debug::EventContext& c, const NodeSerialOpenInput& body);

    static ruvia::task<service::common::Result<debug::EventResult>> sendSerialCommand(debug::EventContext& c, NodeSerialCommandInput&& body);

    static ruvia::task<service::common::Result<debug::EventResult>> serialEvents(debug::EventContext& c, const NodeSerialSessionInput& body);

    static ruvia::task<service::common::Result<debug::EventResult>> closeSerial(debug::EventContext& c, const NodeSerialSessionInput& body);

    static ruvia::task<service::common::Result<debug::EventResult>> openTerminal(debug::EventContext& c, const TerminalOpenInput& body);

    static ruvia::task<service::common::Result<debug::EventResult>> terminalEvents(debug::EventContext& c, const TerminalSessionInput& body);

    static ruvia::task<service::common::Result<debug::EventResult>> writeTerminal(debug::EventContext& c, const TerminalWriteInput& body);

    static ruvia::task<service::common::Result<debug::EventResult>> resizeTerminal(debug::EventContext& c, const TerminalResizeInput& body);

    static ruvia::task<service::common::Result<debug::EventResult>> keepTerminalAlive(debug::EventContext& c, const TerminalSessionInput& body);

    static ruvia::task<service::common::Result<debug::EventResult>> acknowledgeTerminalOutput(debug::EventContext& c, const TerminalAckInput& body);

    static ruvia::task<service::common::Result<debug::EventResult>> closeTerminal(debug::EventContext& c, const TerminalSessionInput& body);
};

} // namespace service::edge_node
