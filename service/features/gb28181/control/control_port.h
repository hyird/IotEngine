#pragma once

#include "service/common/gb28181/gb28181.port.h"

namespace service::gb28181 {

[[nodiscard]] common::Gb28181ControlPort controlPort();

} // namespace service::gb28181
