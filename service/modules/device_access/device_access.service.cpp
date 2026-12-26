#include "service/modules/device_access/device_access.service.h"

#include <algorithm>
#include <cstdint>
#include <utility>
#include <vector>

#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/entities/device.entity.h"
#include "service/modules/device_access/device_access.entity.h"
#include "service/modules/device_access/device_access_policy.service.h"
#include "service/modules/device_access/device_scope_query.service.h"
#include "service/modules/system/role/role.service.h"

namespace service::device {

namespace {

namespace sql = service::common::database;
using Device = service::entities::DeviceEntity;

ruvia::task<service::common::Result<DeviceActor>> resolveActor(service::middleware::RequestContext& c) {
    using Roles = role::RoleService;
    auto access = co_await Roles::authority(db(c), c.userId, Roles::Scope::Device);
    if (!access) {
        co_return service::common::err(std::move(access.error()));
    }
    co_return DeviceActor{
        .userId = c.userId,
        .departmentPath = std::move(access->departmentPath),
        .superadmin = access->superadmin,
        .canEdit = access->allows("iot:device:edit"),
        .canDelete = access->allows("iot:device:delete"),
        .canShare = access->allows("iot:device:share"),
        .canCommand = access->allows("iot:device:command"),
        .canGroupShare = access->allows("iot:device-group:share"),
    };
}

service::common::Result<DeviceAccessLevel> requireLevel(std::int64_t rank, DeviceAccessLevel minimum) {
    const auto level = DeviceAccessPolicy::rank(rank);
    if (level == DeviceAccessLevel::none) {
        return service::common::err(18001, "设备不存在", 404);
    }
    if (level < minimum) {
        return service::common::err(18005, "设备权限不足", 403);
    }
    return level;
}

} // namespace

ruvia::task<service::common::Result<DeviceActor>> DeviceAccessService::actor(service::middleware::RequestContext& c) {
    if (const auto* cached = c.requestDeviceActor(c.userId)) {
        co_return DeviceActor{
            .userId = cached->userId,
            .departmentPath = cached->departmentPath,
            .superadmin = cached->superadmin,
            .canEdit = cached->canEdit,
            .canDelete = cached->canDelete,
            .canShare = cached->canShare,
            .canCommand = cached->canCommand,
            .canGroupShare = cached->canGroupShare,
        };
    }
    auto loaded = co_await c.authorization<service::common::Result<DeviceActor>>("device-actor:" + c.userId, [&c]() {
        return resolveActor(c);
    });
    if (loaded) {
        c.bindRequestDeviceActor(service::middleware::RequestDeviceActorSnapshot{
            .userId = loaded->userId,
            .departmentPath = loaded->departmentPath,
            .superadmin = loaded->superadmin,
            .canEdit = loaded->canEdit,
            .canDelete = loaded->canDelete,
            .canShare = loaded->canShare,
            .canCommand = loaded->canCommand,
            .canGroupShare = loaded->canGroupShare,
        });
    }
    co_return loaded;
}

ruvia::task<service::common::Result<void>> DeviceAccessService::requireGroupOwner(service::middleware::RequestContext& c, std::string_view groupId) {
    const auto currentActor = co_await actor(c);
    if (!currentActor) {
        co_return service::common::err(currentActor.error());
    }
    using Group = service::entities::DeviceGroupEntity;
    auto query = db(c).repository<Group>().query_builder();
    query.select({ { "created_by", sql::text(Group::column<"created_by">().to_expr()) } }).where(sql::activeId<Group>(groupId));
    const auto ownerId = co_await query.get_scalar<std::string>();
    if (!ownerId) {
        co_return service::common::err(18007, "设备分组不存在", 404);
    }
    if (!DeviceAccessPolicy::ownsGroup(*currentActor, *ownerId)) {
        co_return service::common::err(18015, "只能分享自己创建的设备分组", 403);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> DeviceAccessService::require(service::middleware::RequestContext& c, std::string_view deviceId, DeviceAccessLevel minimum) {
    const auto currentActor = co_await actor(c);
    if (!currentActor) {
        co_return service::common::err(currentActor.error());
    }
    auto query = DeviceScopeQuery::visibleDevices(db(c), *currentActor, "d");
    query.select(DeviceScopeQuery::accessRank("d"), "access_rank").where(Device::column<"id">("d") == deviceId);
    const auto level = requireLevel((co_await query.get_scalar<std::int64_t>()).value_or(0), minimum);
    if (!level) {
        co_return service::common::err(level.error());
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> DeviceAccessService::requireAll(service::middleware::RequestContext& c, std::span<const std::string> deviceIds, DeviceAccessLevel minimum) {
    const auto currentActor = co_await actor(c);
    if (!currentActor) {
        co_return service::common::err(currentActor.error());
    }
    if (deviceIds.empty()) {
        co_return service::common::Result<void>{};
    }
    std::vector<std::string_view> uniqueIds(deviceIds.begin(), deviceIds.end());
    std::ranges::sort(uniqueIds);
    uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());
    auto query = DeviceScopeQuery::visibleDevices(db(c).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot), *currentActor, "d");
    query.select(DeviceScopeQuery::accessRank("d"), "access_rank").where(Device::column<"id">("d").in(uniqueIds));
    const auto ranks = co_await query.get_scalars<std::int64_t>();
    if (ranks.size() != uniqueIds.size()) {
        co_return service::common::err(18001, "设备不存在", 404);
    }
    for (const auto rank : ranks) {
        if (const auto level = requireLevel(rank, minimum); !level) {
            co_return service::common::err(level.error());
        }
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> DeviceAccessService::requireCommand(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view deniedMessage) {
    const auto currentActor = co_await actor(c);
    if (!currentActor) {
        co_return service::common::err(currentActor.error());
    }
    auto query = DeviceScopeQuery::visibleDevices(db(c), *currentActor, "d");
    query.select({ { "access_rank", DeviceScopeQuery::accessRank("d") }, { "remote_control", DeviceScopeQuery::remoteControlEnabled(Device::column<"protocol_params">("d").to_expr()) } })
        .where(Device::column<"id">("d") == deviceId);
    const auto access = co_await query.get_first<entities::CommandAccess>();
    if (!access) {
        co_return service::common::err(18001, "设备不存在", 404);
    }
    const auto level = requireLevel(access->get<"access_rank">(), DeviceAccessPolicy::kCommandLevel);
    if (!level) {
        co_return service::common::err(level.error());
    }
    if (!DeviceAccessPolicy::canCommand(*currentActor, *level, access->get<"remote_control">())) {
        co_return service::common::err(18005, deniedMessage, 403);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> DeviceAccessService::requireRemoteControl(ruvia::db_executor database, std::string_view deviceId) {
    auto query = database.repository<Device>().query_builder();
    query.select({ { "remote_control", DeviceScopeQuery::remoteControlEnabled(Device::column<"protocol_params">().to_expr()) } })
        .where(sql::activeId<Device>(deviceId));
    const auto enabled = co_await query.get_scalar<bool>();
    if (!enabled) {
        co_return service::common::err(18001, "设备不存在", 404);
    }
    if (!*enabled) {
        co_return service::common::err(18005, "设备未开启远程控制", 403);
    }
    co_return service::common::Result<void>{};
}

} // namespace service::device
