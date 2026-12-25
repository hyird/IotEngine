#pragma once

#include <string>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/terminal/terminal.types.h"

namespace service::edge::terminal_state {

class TerminalProcessor final {
  public:
    static ruvia::task<common::Result<std::string>> executeBrowserOperation(ruvia::upgraded_context& c, common::EdgeDebugOperation operation, const service::message::terminal::Request& input);
    static ruvia::task<void> saveTerminalData(ruvia::upgraded_context& c, const ConnectionIdentity& session, const pb::TerminalData& data);
    static ruvia::task<void> saveTerminalDataAck(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& session,
        const pb::TerminalDataAck& ack
    );
    static ruvia::task<void> saveTerminalOpened(ruvia::upgraded_context& c, const ConnectionIdentity& session, const pb::TerminalOpened& opened);
    static ruvia::task<void> saveTerminalClose(ruvia::upgraded_context& c, const ConnectionIdentity& session, const pb::TerminalClose& close);
};

[[nodiscard]] common::EdgeTerminalPort terminalPort();

} // namespace service::edge::terminal_state
