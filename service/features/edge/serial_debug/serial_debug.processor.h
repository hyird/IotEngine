#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/features/edge/serial_debug/serial_debug.protocol.h"

namespace service::edge::serial_debug {

class SerialDebugProcessor final {
  public:
    static ruvia::task<common::Result<std::string>> executeBrowserOperation(ruvia::upgraded_context& c, common::EdgeDebugOperation operation, const service::message::serial_debug::Request& input);
    static ruvia::task<void> saveEvent(ruvia::upgraded_context& c, std::string_view nodeId, std::string_view nodeSession, const wire::SerialDebugEvent& event);
};

[[nodiscard]] common::EdgeSerialPort serialPort();

} // namespace service::edge::serial_debug
