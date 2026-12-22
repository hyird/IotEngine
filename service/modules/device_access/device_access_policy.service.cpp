#include "service/modules/device_access/device_access_policy.service.h"

#include "service/utils/number.h"

namespace service::device {

namespace {

constexpr std::string_view accessLevelName(DeviceAccessLevel level) {
    switch (level) {
        case DeviceAccessLevel::owner:
            return "owner";
        case DeviceAccessLevel::operate:
            return "operate";
        case DeviceAccessLevel::view:
            return "view";
        case DeviceAccessLevel::none:
            return "none";
    }
    return "none";
}

} // namespace

DeviceAccessLevel DeviceAccessPolicy::rank(std::int64_t value) {
    if (value >= static_cast<std::int64_t>(DeviceAccessLevel::owner)) {
        return DeviceAccessLevel::owner;
    }
    if (value == static_cast<std::int64_t>(DeviceAccessLevel::operate)) {
        return DeviceAccessLevel::operate;
    }
    if (value == static_cast<std::int64_t>(DeviceAccessLevel::view)) {
        return DeviceAccessLevel::view;
    }
    return DeviceAccessLevel::none;
}

DeviceAccessLevel DeviceAccessPolicy::rank(std::string_view value) {
    return rank(service::utils::parseInt64(value).value_or(0));
}

bool DeviceAccessPolicy::ownsGroup(const DeviceActor& actor, std::string_view ownerId) {
    return actor.superadmin || actor.userId == ownerId;
}

bool DeviceAccessPolicy::canCommand(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl) {
    return actor.canCommand && remoteControl && level >= kCommandLevel;
}

DeviceAccessCapabilities DeviceAccessPolicy::capabilities(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl) {
    const bool owner = level == DeviceAccessLevel::owner;
    return {
        .canEdit = actor.canEdit && owner,
        .canDelete = actor.canDelete && owner,
        .canShare = actor.canShare && owner,
        .canCommand = canCommand(actor, level, remoteControl),
        .accessLevel = accessLevelName(level),
    };
}

} // namespace service::device
