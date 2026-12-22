#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/terminal/terminal.types.h"

namespace service::edge::terminal_state {

class TerminalProcessor final {
  public:
    static ruvia::task<std::string> executeBrowserOperation(ruvia::upgraded_context& c, std::string_view operation, const service::message::terminal::Request& input, ruvia::stop_token stop = {});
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
