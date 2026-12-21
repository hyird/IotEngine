#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.error.h"
#include "service/modules/device/device.types.h"
#include "service/modules/link/link.service.h"

namespace service::device {

namespace sql = service::common::database;

// CTE/派生列名（非实体列）。
inline constexpr std::string_view kAccessRankColumn = "access_rank";
inline constexpr std::string_view kNormalizedValuesColumn = "normalized_values";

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

    static ruvia::db_expr subjectGrantPredicate(const DeviceActor& actor, std::string_view grantAlias, std::string_view deptAlias);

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

  private:
    static constexpr std::int64_t rankValueOf(DeviceAccessLevel level) {
        return static_cast<std::int64_t>(level);
    }

    static constexpr std::string_view name(DeviceAccessLevel level) {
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
};

// 命令状态与可写命令目录归 command 模块（command 依赖 device）。设备详情与设备事件流的
// commands 频道经应用入口按 Worker 注入的端口读取，device 不反向依赖 command。
struct DeviceCommandPort final {
    ruvia::task<DeviceCommandStatusesDto> (*statuses)(service::middleware::RequestContext&, std::string_view commandIds) = nullptr;
    ruvia::task<void> (*fillOperations)(service::middleware::RequestContext&, const DeviceItems&, std::optional<std::string_view> onlyDevice) = nullptr;
};

inline const DeviceCommandPort& deviceCommandPort(service::middleware::RequestContext& c) {
    const auto& port = c.template worker_state<DeviceCommandPort>();
    if (port.statuses == nullptr || port.fillOperations == nullptr) {
        service::common::fail(service::common::kServerErrorCode, "设备命令能力未装配", 500);
    }
    return port;
}

class DeviceService final {
  public:
    enum class RealtimeView : std::uint8_t { Devices,
                                             ModbusGateway };

    struct HistoryPage {
        std::int64_t page;
        std::int64_t pageSize;
    };

    static service::link::DebugIdleKeys debugIdleKeys(std::string_view id) {
        return { service::device::entities::debugLeaseKey(id), service::device::entities::debugWatchKey(id) };
    }

    // 续期设备调试空闲租约（调试事件流心跳）。
    static ruvia::task<void> touchDebug(ruvia::redis_executor redis, std::string_view id);

    // `onlyIds` re-reads just those devices through the same scoped query (live
    // updates), so rows keep exactly the snapshot row shape.
    static ruvia::task<DevicePageDataDto> list(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds = nullptr);

    static ruvia::task<DeviceRealtimePageDto> realtime(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds = nullptr, RealtimeView view = RealtimeView::Devices);

    // Devices whose list/realtime rows show data of the given links, protocol
    // configurations, edge nodes or groups (including descendants of a group:
    // shared access inherits down the tree). Visibility is checked afterwards
    // by the scoped list query.
    static ruvia::task<std::vector<std::string>> devicesReferencing(
        service::middleware::RequestContext& c,
        const std::vector<std::string>& linkIds,
        const std::vector<std::string>& protocolConfigIds,
        const std::vector<std::string>& edgeNodeIds,
        const std::vector<std::string>& groupIds
    );

    static ruvia::task<DeviceItemDto> detail(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<ruvia::model_boxed_array<ModbusPoint>> modbusPoints(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<std::string> history(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body);

    static ruvia::task<ruvia::model_boxed_array<DeviceOptionDto>> options(service::middleware::RequestContext& c);

    static ruvia::task<void> create(service::middleware::RequestContext& c, const CreateDeviceBody& input);

    static ruvia::task<ruvia::model_boxed_array<DeviceDebugAcquisitionDto>> debugPackets(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<void> setDebug(service::middleware::RequestContext& c, std::string_view id, bool enabled);

    static ruvia::task<void> reorder(service::middleware::RequestContext& c, const ReorderDevicesBody& body);

    static ruvia::task<void> disableExpiredDebug(ruvia::web_worker_context& c, std::string_view id);

    static ruvia::task<void> update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceBody& input);

    static ruvia::task<void> remove(service::middleware::RequestContext& c, std::string_view id);

    // ===== 设备分组（合并入同一 DeviceService 类）=====

    static ruvia::task<ruvia::model_boxed_array<DeviceGroupItemDto>> listGroups(service::middleware::RequestContext& c);

    static ruvia::task<void> createGroup(service::middleware::RequestContext& c, const CreateDeviceGroupBody& body);

    static ruvia::task<void> updateGroup(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceGroupBody& body);

    static ruvia::task<void> removeGroup(service::middleware::RequestContext& c, std::string_view id);

    [[nodiscard]] static ruvia::db_expr columnarPointJson(std::string_view alias = "point");

    // 分页：按上报时间倒序取一页，total 为范围内全部记录数。
    // 不分页：按上报时间升序取范围内全部记录；total 至多数到 kHistoryRangeRecordLimit + 1，
    // 超过上限时不聚合任何记录，由调用方按 total 拒绝。计数与记录在同一语句快照内取得。
    template <typename Database>
    static auto historyQuery(Database&& database, std::string_view deviceId, std::string_view start, std::string_view end, std::optional<HistoryPage> page) {
        using Acquisition = service::device::entities::DeviceDataAcquisitionEntity;
        using Data = service::device::entities::DeviceDataEntity;
        const auto inRange = [&] {
            const auto reportTime = Acquisition::column<"report_time">("record").to_expr();
            const auto timestamp = [&](std::string_view value) {
                return ruvia::db_expr::value(value).cast(ruvia::db_data_type::timestamp_tz);
            };
            return (Acquisition::column<"device_id">("record").to_expr() == sql::uuid(deviceId)) && reportTime.between(timestamp(start), timestamp(end));
        };
        const auto direction = page ? ruvia::order_direction::desc : ruvia::order_direction::asc;

        ruvia::db_query counted;
        if (page) {
            counted.select(ruvia::db_expr::count()).from(Acquisition::table_name(), "record").where(inRange());
        } else {
            ruvia::db_query bounded;
            bounded.select(sql::integer(1)).from(Acquisition::table_name(), "record").where(inRange()).limit(static_cast<std::uint64_t>(kHistoryRangeRecordLimit + 1));
            counted.select(ruvia::db_expr::count()).from(bounded, "bounded");
        }

        ruvia::db_query filtered;
        filtered
            .select({ Acquisition::column<"id">("record").to_expr(), Acquisition::column<"device_id">("record").to_expr(), Acquisition::column<"protocol">("record").to_expr(), Acquisition::column<"report_time">("record").to_expr(), Acquisition::column<"source">("record").to_expr(), Acquisition::column<"function_code">("record").to_expr(), Acquisition::column<"raw_payload_hex">("record").to_expr() })
            .from(Acquisition::table_name(), "record")
            .where(inRange())
            .order_by(Acquisition::column<"report_time">("record").to_expr(), direction)
            .add_order_by(Acquisition::column<"id">("record").to_expr(), direction);
        if (page) {
            filtered.limit(static_cast<std::uint64_t>(page->pageSize)).offset(static_cast<std::uint64_t>((page->page - 1) * page->pageSize));
        } else {
            filtered.and_where(ruvia::db_expr::subquery(counted) <= sql::integer(kHistoryRangeRecordLimit));
        }

        const auto pointIdCol = Data::column<"point_id">("point").to_expr();
        const auto pointEntry = ruvia::pg_expr::jsonb_build_object({ sql::text("name"), Data::column<"point_name">("point").to_expr(), sql::text("value"), columnarPointJson("point"), sql::text("unit"), Data::column<"unit">("point").to_expr(), sql::text("value_type"), Data::column<"value_type">("point").to_expr(), sql::text("quality"), Data::column<"quality">("point").to_expr() });
        const auto normalizedValues = ruvia::db_expr::coalesce(
            { ruvia::pg_expr::filter(ruvia::db_expr::aggregate("jsonb_object_agg", { pointIdCol, pointEntry }), pointIdCol.is_not_null()),
              ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }
        );
        const auto pointJoinCond = (Data::column<"device_id">("point") == Acquisition::column<"device_id">("filtered")) &&
            (Data::column<"report_time">("point") == Acquisition::column<"report_time">("filtered")) &&
            (Data::column<"acquisition_id">("point") == Acquisition::column<"id">("filtered"));

        ruvia::db_query normalized;
        normalized
            .select({ Acquisition::column<"id">("filtered").to_expr(), Acquisition::column<"protocol">("filtered").to_expr(), Acquisition::column<"report_time">("filtered").to_expr(), Acquisition::column<"source">("filtered").to_expr(), Acquisition::column<"function_code">("filtered").to_expr(), Acquisition::column<"raw_payload_hex">("filtered").to_expr(), normalizedValues.as(kNormalizedValuesColumn) })
            .from("filtered")
            .join(ruvia::db_join_type::left, Data::table_name(), "point", pointJoinCond)
            .group_by({ Acquisition::column<"id">("filtered").to_expr(), Acquisition::column<"protocol">("filtered").to_expr(), Acquisition::column<"report_time">("filtered").to_expr(), Acquisition::column<"source">("filtered").to_expr(), Acquisition::column<"function_code">("filtered").to_expr(), Acquisition::column<"raw_payload_hex">("filtered").to_expr() });

        auto queryBuilder = database.template repository<Acquisition>().query_builder("normalized");
        queryBuilder.with("counted", counted).with("filtered", filtered).with("normalized", normalized);
        const auto total = ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(counted), sql::integer(0) });
        const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), Acquisition::column<"id">("normalized").to_expr(), sql::text("protocol"), Acquisition::column<"protocol">("normalized").to_expr(), sql::text("reportTime"), ruvia::db_expr::call("iot_utc_timestamp", { Acquisition::column<"report_time">("normalized").to_expr() }), sql::text("source"), Acquisition::column<"source">("normalized").to_expr(), sql::text("functionCode"), Acquisition::column<"function_code">("normalized").to_expr(), sql::text("values"), ruvia::db_expr::table_column("normalized", kNormalizedValuesColumn), sql::text("rawPayloadHex"), ruvia::db_expr::coalesce({ Acquisition::column<"raw_payload_hex">("normalized").to_expr(), ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb) }) });
        const std::array<ruvia::db_order_term, 2> historyOrder{ { ruvia::db_order_term{ Acquisition::column<"report_time">("normalized").to_expr(), direction, ruvia::db_nulls_order::default_ },
                                                                  ruvia::db_order_term{ Acquisition::column<"id">("normalized").to_expr(), direction, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, historyOrder), ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb) });
        // 不分页时整个范围即唯一一页：page 为 1，pageSize 等于返回条数，totalPages 为 0（无记录）或 1。
        const auto bigint = [&](std::int64_t value) {
            return ruvia::db_expr::value(value).cast(ruvia::db_data_type::big_int);
        };
        const auto pageNumber = page ? bigint(page->page) : bigint(1);
        const auto pageSize = page ? bigint(page->pageSize) : total;
        const auto totalPages = page ? ruvia::db_expr::call("ceil", { ruvia::db_expr(total).cast(ruvia::db_data_type::numeric) / ruvia::db_expr(pageSize).cast(ruvia::db_data_type::numeric) }).cast(ruvia::db_data_type::big_int)
                                     : ruvia::db_expr::least({ total, bigint(1) });
        queryBuilder.select({ { "payload", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), pageNumber, sql::text("pageSize"), pageSize, sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) }, { "total", total } }).from_cte("normalized");
        return queryBuilder;
    }
};

class DeviceShareService final {
  public:
    static ruvia::task<ruvia::model_boxed_array<DeviceShareItemDto>> list(service::middleware::RequestContext& c, std::string_view deviceId);

    static ruvia::task<ruvia::model_boxed_array<DeviceShareTargetDto>> targets(service::middleware::RequestContext& c, std::string_view deviceId);

    static ruvia::task<void> replace(service::middleware::RequestContext& c, std::string_view deviceId, const ReplaceDeviceSharesBody& body);

    static ruvia::task<ruvia::model_boxed_array<DeviceShareItemDto>> listGroup(service::middleware::RequestContext& c, std::string_view groupId);

    static ruvia::task<ruvia::model_boxed_array<DeviceShareTargetDto>> groupTargets(service::middleware::RequestContext& c, std::string_view groupId);

    static ruvia::task<void> replaceGroup(service::middleware::RequestContext& c, std::string_view groupId, const ReplaceDeviceSharesBody& body);
};

} // namespace service::device
