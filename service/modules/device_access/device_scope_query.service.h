#pragma once

#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device_access/device_access.types.h"

namespace service::device {

class DeviceScopeQuery final {
  public:
    // The source is already filtered; callers may set their own WHERE, joins and projection.
    static ruvia::db_query_builder<entities::DeviceEntity> visibleDevices(ruvia::db_executor database, const DeviceActor& actor, std::string_view alias, DeviceAccessLevel minimum = DeviceAccessLevel::view);
    static ruvia::db_query visibleIds(const DeviceActor& actor);
    // Active groups, including ancestors, with each group's direct visible device_count.
    static ruvia::db_query visibleGroups(const DeviceActor& actor);

    static ruvia::db_expr accessRank(std::string_view alias);
    static ruvia::db_expr remoteControlEnabled(const ruvia::db_expr& params);
    // Access keys have their own command permission; do not apply the user's menu permission here.
    static ruvia::db_expr allowsKeyCommand(std::string_view alias);
};

} // namespace service::device
