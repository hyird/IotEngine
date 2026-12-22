#pragma once

#include <array>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"

namespace service::device {

enum class DeviceAccessLevel : std::int64_t {
    none = 0,
    view = 1,
    operate = 2,
    owner = 4,
};

struct DeviceActor final {
    std::string userId;
    std::string departmentId;
    std::string departmentPath;
    bool superadmin{};
    bool canEdit{};
    bool canDelete{};
    bool canShare{};
    bool canCommand{};
    bool canGroupShare{};
};

struct DeviceAccessDecision final {
    DeviceActor actor;
    DeviceAccessLevel level{ DeviceAccessLevel::none };
};

struct DeviceAccessCapabilities final {
    bool canEdit{};
    bool canDelete{};
    bool canShare{};
    bool canCommand{};
    std::string_view accessLevel{ "none" };
};

// CTE 派生列（非实体列）。
inline constexpr std::string_view kAccessRankColumn = "access_rank";

class DeviceAccessService final {
  public:
    // The caller's data scope. Live connections share it until the next
    // authorization change; other requests resolve it per call.
    static ruvia::task<DeviceActor> actor(service::middleware::RequestContext& c, std::string_view userId);

    static ruvia::task<DeviceActor> requireGroupOwner(service::middleware::RequestContext& c, std::string_view groupId, std::string_view userId);

    static ruvia::task<DeviceAccessDecision> require(service::middleware::RequestContext& c, std::string_view deviceId, DeviceAccessLevel minimum, std::string_view userId);

    static ruvia::task<DeviceActor> requireAll(service::middleware::RequestContext& c, std::span<const std::string> deviceIds, DeviceAccessLevel minimum, std::string_view userId);

    static ruvia::task<void> requireCommand(service::middleware::RequestContext& c, std::string_view deviceId);

    // AccessKey 的设备范围由开放接口校验，此处只检查设备本身是否允许远程控制。
    static ruvia::task<void> requireRemoteControl(ruvia::db_executor database, std::string_view deviceId);

    // Append the actor-scoped device relations to a query. The CTEs are deliberately public
    // so callers can compose their own projection, ordering and pagination without embedding SQL.
    static void addScopedDevicesCtes(auto& target, const DeviceActor& actor) {
        auto ctes = buildScopedDevicesCtes(actor);
        const std::array<ruvia::borrowed_text, 2> sharedCols{ { "group_id", "access_rank" } };
        const std::array<ruvia::borrowed_text, 15> scopedCols{ { "id", "name", "link_id", "protocol_config_id", "group_id", "status", "protocol_params", "remark", "created_by", "created_at", "updated_at", "deleted_at", "protocol_address", "debug_enabled", "access_rank" } };
        target.with("shared_group_access", ctes.sharedGroupAccess, { .recursive_ = true, .columns_ = sharedCols })
            .with("group_access", ctes.groupAccess)
            .with("device_access", ctes.deviceAccess)
            .with("scoped_device", ctes.scopedDevice, { .columns_ = scopedCols });
    }

    static void addVisibleGroupsCtes(auto& target, const DeviceActor& actor) {
        addScopedDevicesCtes(target, actor);
        auto ctes = buildVisibleGroupsCtes(actor);
        const std::array<ruvia::borrowed_text, 1> idCols{ { "id" } };
        target.with("shared_group_tree", ctes.sharedGroupTree, { .recursive_ = true, .columns_ = idCols })
            .with("visible_group", ctes.visibleGroup, { .recursive_ = true, .columns_ = idCols });
    }

    static ruvia::db_expr remoteControlEnabled(const ruvia::db_expr& params);

    static DeviceAccessCapabilities capabilities(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl);

    static DeviceAccessLevel rank(std::string_view value);
    static DeviceAccessLevel rank(std::int64_t parsed);

  private:
    struct ScopedDevicesCtes final {
        ruvia::db_query sharedGroupAccess;
        ruvia::db_query groupAccess;
        ruvia::db_query deviceAccess;
        ruvia::db_query scopedDevice;
    };

    struct VisibleGroupsCtes final {
        ruvia::db_query sharedGroupTree;
        ruvia::db_query visibleGroup;
    };

    static ruvia::task<DeviceActor> resolveActor(service::middleware::RequestContext& c, std::string_view userId);

    static ScopedDevicesCtes buildScopedDevicesCtes(const DeviceActor& actor);
    static VisibleGroupsCtes buildVisibleGroupsCtes(const DeviceActor& actor);

    static ruvia::db_expr accessLevelRank(const ruvia::db_expr& level);
};

} // namespace service::device
