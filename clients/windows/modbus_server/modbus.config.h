#pragma once

#include <string>

#include "../common/json.h"
#include "modbus.mapping.h"
#include "modbus.transport.h"

namespace modbus_server {
using iotvpn::Json;

struct PlatformAddress {
    std::wstring host;
    unsigned short port;
    bool tls;
};

struct Settings {
    PlatformAddress platform;
    TcpSettings tcp;
    unsigned char unit;
    unsigned int writeTimeout;
    std::vector<PointMapping> mappings;
};

Settings parseSettings(const Json& source);
PlatformAddress platformAddress();
bool isPlatformOrigin(std::string_view origin);
Json defaultSettings();
bool uuid(std::string_view id);
} // namespace modbus_server
