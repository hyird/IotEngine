#pragma once

#include <ruvia/task.h>

#include "service/modules/edge_node/debug/debug.service.h"

namespace service::edge_node {

class DebugSessionService final {
  public:
    static ruvia::task<debug::EventResult> openSerial(debug::EventContext& c, const NodeSerialOpenInput& body);

    static ruvia::task<debug::EventResult> sendSerialCommand(debug::EventContext& c, const NodeSerialCommandInput& body);

    static ruvia::task<debug::EventResult> serialEvents(debug::EventContext& c, const NodeSerialSessionInput& body);

    static ruvia::task<debug::EventResult> closeSerial(debug::EventContext& c, const NodeSerialSessionInput& body);

    static ruvia::task<debug::EventResult> openTerminal(debug::EventContext& c, const TerminalOpenInput& body);

    static ruvia::task<debug::EventResult> terminalEvents(debug::EventContext& c, const TerminalSessionInput& body);

    static ruvia::task<debug::EventResult> writeTerminal(debug::EventContext& c, const TerminalWriteInput& body);

    static ruvia::task<debug::EventResult> resizeTerminal(debug::EventContext& c, const TerminalResizeInput& body);

    static ruvia::task<debug::EventResult> keepTerminalAlive(debug::EventContext& c, const TerminalSessionInput& body);

    static ruvia::task<debug::EventResult> acknowledgeTerminalOutput(debug::EventContext& c, const TerminalAckInput& body);

    static ruvia::task<debug::EventResult> closeTerminal(debug::EventContext& c, const TerminalSessionInput& body);
};

} // namespace service::edge_node
