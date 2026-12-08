#pragma once

#include <string>
#include <vector>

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

struct SlaveSettings {
    std::string name;
    TcpSettings tcp;
    unsigned char unit;
    std::string deviceId;
    std::vector<PointMapping> mappings;
};

struct Settings {
    PlatformAddress platform;
    unsigned int writeTimeout;
    std::vector<SlaveSettings> slaves;
};

enum class SettingsMode { Start,
                          Save };

Settings parseSettings(const Json& source, SettingsMode mode = SettingsMode::Start);
PlatformAddress platformAddress();
bool isPlatformOrigin(std::string_view origin);
Json defaultSettings();
bool uuid(std::string_view id);
} // namespace modbus_server
