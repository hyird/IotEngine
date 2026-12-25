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
    std::string link;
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
    // 只由归属方保留。迟到样本可以改变窗口，但不能清除上一次告警求值留下的截止。
    std::optional<std::int64_t> offlineAt;
    derived::Checkpoint calculation;
    // 只补历史的样本单独推进，不随快照保存。
    derived::Checkpoint backfill;
    std::vector<LayoutPtr> layouts;

    [[nodiscard]] bool snapshotDue(std::int64_t nowMs) const noexcept;
    void snapshotSaved(std::string_view deviceId, std::int64_t nowMs);

    // 观测时间相同的上报以接收时间分先后；同毫秒到达时顺延接收时间，先后随历史一起保存。
    void sequence(message::ParsedDeviceMessage& sample) const noexcept;

    // 合并一帧，返回它是否应写入历史。没有点位的帧只刷新活动时间。
    bool observe(const FramePtr& frame, const Retention& retention);

    [[nodiscard]] bool processed(const ruvia::uuid& acquisitionId) const;
    void remember(Acquisition acquisition);

  private:
    std::int64_t saveAt_{};
    std::size_t framesSinceSnapshot_{};
};

using DeviceStates = std::map<std::string, DeviceState, std::less<>>;

// 只有写入方需要重投窗口、派生和存储锚点。
enum class Restore { View,
                     Owner };
ruvia::task<DeviceStates> loadStates(ruvia::db_executor database, LayoutCache& layouts, std::span<const std::string_view> ids, Restore mode);

namespace persistence {

RUVIA_MODEL(SourceFrame, RUVIA_REQUIRED_FIELD(layout, ruvia::model_string), RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(at, std::int64_t), RUVIA_REQUIRED_FIELD(received, std::int64_t), RUVIA_REQUIRED_FIELD(readings, ruvia::model_array<ruvia::json_value>), RUVIA_OPTIONAL_FIELD(points, ruvia::model_array<std::uint32_t>), RUVIA_OPTIONAL_FIELD(quality, message::telemetry::QualityMap));
RUVIA_MODEL(ReplayWindow, RUVIA_OPTIONAL_FIELD(received, std::int64_t), RUVIA_OPTIONAL_FIELD(at, std::int64_t), RUVIA_OPTIONAL_FIELD(after, std::int64_t), RUVIA_OPTIONAL_FIELD(ids, ruvia::model_array<ruvia::uuid>));

void restoreSource(DeviceState& state, std::string_view deviceId, const SourceFrame& source, const LayoutCache& layouts);

} // namespace persistence

// 每台设备一条快照，首次写入和后续更新走同一条语句。
class SnapshotBatch final {
  public:
    void add(std::string_view deviceId, const DeviceState& state, std::optional<ruvia::json_value> sources);

    [[nodiscard]] std::size_t size() const noexcept { return count_; }

    [[nodiscard]] std::string finish();

    void append(const ruvia::db_executor& database, ruvia::db_pipeline& pipeline);

  private:
    std::string rows_{ "[" };
    std::vector<ruvia::uuid> syncDevices_;
    std::size_t count_{};
};

// 普通设备按时间错峰，高频设备还按帧数限制两次快照之间的回放量。
inline constexpr std::int64_t kSnapshotIntervalMs = 30'000;
inline constexpr std::size_t kSnapshotFrameLimit = 256;
[[nodiscard]] std::int64_t nextSnapshot(std::string_view deviceId, std::int64_t nowMs);

} // namespace service::telemetry
