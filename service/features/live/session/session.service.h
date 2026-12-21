#pragma once

#include "service/common/live_session_port.h"

namespace service::live::session {

[[nodiscard]] service::common::LiveSessionPort port() noexcept;

} // namespace service::live::session
