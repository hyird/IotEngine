#pragma once

#include <string>

#include "../common/json.h"

namespace modbus_server {
using iotvpn::Json;

std::wstring installedOwner();
Json loadConfiguration();
void saveConfiguration(const Json& config);
std::string loadRefresh();
void saveRefresh(std::string_view refresh);
void clearRefresh();
} // namespace modbus_server
