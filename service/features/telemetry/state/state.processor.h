#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pipeline.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/model_scalars.h>
#include <ruvia/task.h>

#include "service/features/derived/derived.processor.h"
#include "service/features/telemetry/frame/frame.processor.h"

namespace service::telemetry {

// 历史保留策略与在线窗口，随每条样本从设备配置带来。
struct Retention final {
    bool everyReport{ true };
    std::int64_t intervalSeconds{};
    std::int64_t onlineWindowMs{};
};

// 归属 Worker 内存中的设备状态。提交失败即丢弃，重试时从库恢复，不做内存回滚。
struct DeviceState final {
    // 设备当前链路；空表示设备不存在。
    std::string link;
    // 认领时的来源会话，变化说明设备可能刚从别的实例回来。
    std::string connection;
    std::uint64_t session{};
    std::int64_t epoch{};
    std::map<std::string, Reading, std::less<>> points;
    // 各存储流最近一次入库的观测时间。
    std::map<std::string, std::int64_t, std::less<>> anchors;

    struct Acquisition {
        ruvia::uuid id;
        // 只有按顺序写入历史的上报才有可回放的位置。
        std::int64_t at{};
        std::int64_t received{};
    };

    std::deque<Acquisition> recent;
    std::int64_t reported{};
    // 观测时间等于 reported 的样本中最大的接收时间。
    std::int64_t received{};
    std::int64_t until{};
    derived::Checkpoint calculation;
    // 只补历史的样本单独推进，不随快照保存。
    derived::Checkpoint backfill;
    std::vector<LayoutPtr> layouts;
    std::int64_t saveAt{};

    // 观测时间相同的上报以接收时间分先后；同毫秒到达时顺延接收时间，先后随历史一起保存。
    void sequence(message::ParsedDeviceMessage& sample) const noexcept;

    // 合并一帧，返回它是否应写入历史。没有点位的帧只刷新活动时间。
    bool observe(const FramePtr& frame, const Retention& retention);

    [[nodiscard]] bool processed(const ruvia::uuid& acquisitionId) const;
    void remember(Acquisition acquisition);
};

using DeviceStates = std::map<std::string, DeviceState, std::less<>>;

// 读视图不需要重投窗口、派生和存储锚点。重试沿用原代次，只有认领才递增代次。
enum class Restore { View,
                     Retry,
                     Claim };
ruvia::task<DeviceStates> loadStates(ruvia::db_executor database, LayoutCache& layouts, std::span<const std::string_view> ids, Restore mode);

namespace persistence {

RUVIA_MODEL(SourceFrame, RUVIA_REQUIRED_FIELD(layout, ruvia::model_string), RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(at, std::int64_t), RUVIA_REQUIRED_FIELD(received, std::int64_t), RUVIA_REQUIRED_FIELD(readings, ruvia::model_array<ruvia::json_value>), RUVIA_OPTIONAL_FIELD(points, ruvia::model_array<std::uint32_t>), RUVIA_OPTIONAL_FIELD(quality, message::telemetry::QualityMap));
RUVIA_MODEL(OwnerEpoch, RUVIA_REQUIRED_FIELD(id, ruvia::uuid), RUVIA_REQUIRED_FIELD(epoch, std::int64_t));
RUVIA_MODEL(ReplayWindow, RUVIA_OPTIONAL_FIELD(at, std::int64_t), RUVIA_OPTIONAL_FIELD(after, std::int64_t), RUVIA_OPTIONAL_FIELD(ids, ruvia::model_array<ruvia::uuid>));
RUVIA_MODEL(SnapshotRow, RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(latest, ruvia::model_array<SourceFrame>), RUVIA_REQUIRED_FIELD(anchors, ruvia::model_map<std::int64_t>), RUVIA_REQUIRED_FIELD(recent, ReplayWindow), RUVIA_REQUIRED_FIELD(last_report_at_ms, std::int64_t), RUVIA_REQUIRED_FIELD(online_until_ms, std::int64_t), RUVIA_REQUIRED_FIELD(derived, ruvia::json_value), RUVIA_OPTIONAL_FIELD(derived_due_ms, std::int64_t), RUVIA_OPTIONAL_FIELD(sync_sources, ruvia::json_value));

} // namespace persistence

// guard_telemetry 已在同一事务内锁住这些设备。
class SnapshotBatch final {
  public:
    void add(std::string_view deviceId, const DeviceState& state, std::optional<ruvia::json_value> sources);

    [[nodiscard]] std::size_t size() const noexcept { return rows_.size(); }

    template <typename Database>
    void append(Database& database, ruvia::db_pipeline& pipeline) const {
        auto update = database.template repository<device::entities::TelemetryStateEntity>().update_builder("s");
        save(update);
        pipeline.execute(update.query());
    }

  private:
    void save(ruvia::db_write_query_builder<device::entities::TelemetryStateEntity>& update) const;

    ruvia::model_array<persistence::SnapshotRow> rows_;
};

// 历史可推出的变化最多延迟这么久写入快照；按设备错开，避免同时落盘。
inline constexpr std::int64_t kSnapshotIntervalMs = 10'000;
[[nodiscard]] std::int64_t nextSnapshot(std::string_view deviceId, std::int64_t nowMs);

} // namespace service::telemetry
