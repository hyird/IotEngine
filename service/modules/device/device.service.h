#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/db_query.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"

namespace service::device {

// CTE 派生列（非实体列）。
inline constexpr std::string_view kAccessRankColumn = "access_rank";

class DeviceAccessService final {
  public:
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

    // The caller's data scope. Live connections share it until the next
    // authorization change; other requests resolve it per call.
    static ruvia::task<DeviceActor> actor(service::middleware::RequestContext& c, std::string_view userId);

    static ruvia::task<DeviceActor> resolveActor(service::middleware::RequestContext& c, std::string_view userId);

    static ruvia::task<DeviceActor> requireGroupOwner(service::middleware::RequestContext& c, std::string_view groupId, std::string_view userId);

    static ruvia::task<DeviceAccessDecision> require(service::middleware::RequestContext& c, std::string_view deviceId, DeviceAccessLevel minimum, std::string_view userId);

    static ruvia::task<DeviceActor> requireAll(service::middleware::RequestContext& c, std::span<const std::string> deviceIds, DeviceAccessLevel minimum, std::string_view userId);

    static ScopedDevicesCtes buildScopedDevicesCtes(const DeviceActor& actor);
    static VisibleGroupsCtes buildVisibleGroupsCtes(const DeviceActor& actor);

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

    static ruvia::db_expr accessLevelRank(const ruvia::db_expr& level);

    static ruvia::db_expr remoteControlEnabled(const ruvia::db_expr& params);

    static DeviceAccessCapabilities capabilities(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl);

    static DeviceAccessLevel rank(std::string_view value);
    static DeviceAccessLevel rank(std::int64_t parsed);
};

// 命令状态与可写命令目录归 command 模块（command 依赖 device）。设备详情与设备事件流的
// commands 频道经应用入口按 Worker 注入的端口读取，device 不反向依赖 command。
struct DeviceCommandPort final {
    ruvia::task<DeviceCommandStatusesDto> (*statuses)(service::middleware::RequestContext&, std::string_view commandIds) = nullptr;
    ruvia::task<void> (*fillOperations)(service::middleware::RequestContext&, const DeviceItems&, std::optional<std::string_view> onlyDevice) = nullptr;
};

const DeviceCommandPort& deviceCommandPort(service::middleware::RequestContext& c);

class DeviceService final {
  public:
    // 续期设备调试空闲租约（调试事件流心跳）。
    static ruvia::task<void> touchDebug(ruvia::redis_executor redis, std::string_view id);

    static ruvia::task<void> create(service::middleware::RequestContext& c, const CreateDeviceBody& input);

    static ruvia::task<ruvia::model_boxed_array<service::debug::DebugAcquisitionDto>> debugPackets(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<void> setDebug(service::middleware::RequestContext& c, std::string_view id, bool enabled);

    static ruvia::task<void> reorder(service::middleware::RequestContext& c, const ReorderDevicesBody& body);

    static ruvia::task<void> update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceBody& input);

    static ruvia::task<void> remove(service::middleware::RequestContext& c, std::string_view id);
};

class DeviceHistoryService final {
  public:
    struct Page final {
        std::int64_t page;
        std::int64_t pageSize;
    };

    static ruvia::task<std::string> list(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body);

    [[nodiscard]] static ruvia::db_query query(std::string_view deviceId, std::string_view start, std::string_view end, std::optional<Page> page);

    [[nodiscard]] static ruvia::db_expr columnarPointJson(std::string_view alias = "point");
};

} // namespace service::device
