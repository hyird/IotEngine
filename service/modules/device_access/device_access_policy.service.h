#pragma once

#include <cstdint>
#include <string_view>

#include "service/modules/device_access/device_access.types.h"

namespace service::device {

struct DeviceAccessCapabilities final {
    bool canEdit{};
    bool canDelete{};
    bool canShare{};
    bool canCommand{};
    std::string_view accessLevel{ "none" };
};

class DeviceAccessPolicy final {
  public:
    static constexpr auto kCommandLevel = DeviceAccessLevel::operate;

    static DeviceAccessLevel rank(std::int64_t value);
    static DeviceAccessLevel rank(std::string_view value);
    static bool ownsGroup(const DeviceActor& actor, std::string_view ownerId);
    static bool canCommand(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl);
    static DeviceAccessCapabilities capabilities(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl);
};

} // namespace service::device
