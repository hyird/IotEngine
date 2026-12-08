#pragma once

#include <filesystem>

#include "../../common/json.h"

namespace modbus_server::gui {

std::filesystem::path clientLogPath();

// Only pass diagnostics constructed from local event names, counts, flags and error codes.
void writeClientLog(iotvpn::Json event) noexcept;

} // namespace modbus_server::gui
