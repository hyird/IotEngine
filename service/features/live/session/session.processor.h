#pragma once

#include "service/common/live/session.port.h"

namespace service::live::session {

[[nodiscard]] service::common::LiveSessionPort port() noexcept;

} // namespace service::live::session
