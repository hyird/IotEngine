#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pipeline.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/types/uuid.h"
#include "service/features/telemetry/state/state.processor.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"

namespace service::alert {

// 规则引用到的点位最新标量文本；null 与结构值不参与比较。
using PointValues = std::map<std::string, std::string, std::less<>>;

class Conditions final {
  public:
    struct Result final {
        bool matched{};
        std::int64_t nextOfflineAtMs{};
        bool offlineReached{};
    };

    Conditions(std::string_view json, bool all);

    [[nodiscard]] bool usesOffline() const noexcept { return !durations_.empty(); }

    [[nodiscard]] bool needsPrevious() const noexcept { return needsPrevious_; }

    [[nodiscard]] const std::vector<std::int64_t>& durations() const noexcept { return durations_; }

    [[nodiscard]] std::vector<std::string_view> keys() const;

    [[nodiscard]] Result evaluate(const PointValues& sample, const PointValues& previous, std::int64_t activityAtMs, std::int64_t nowMs) const;

  private:
    struct Comparison final {
        std::string key;
        std::string op;
        std::string expected;
        std::optional<unsigned> bit;
        bool numeric{};
        [[nodiscard]] bool matches(const PointValues& sample, const PointValues& previous) const;
    };

    bool all_;
    bool needsPrevious_{};
    std::vector<Comparison> comparisons_;
    std::vector<std::int64_t> durations_;
};

// 一条规则的触发进度。只在内存中推进；从告警记录即可重建，因此不单独落库。
struct Progress final {
    bool open{};
    std::int64_t triggeredAt{};
    // 条件不再满足的起点；重启后重新计时。
    std::optional<std::int64_t> clearedAt;
};

enum class Transition : std::uint8_t { none,
                                       trigger,
                                       resolve };

struct Rule final {
    std::string id;
    std::string version;
    std::string name;
    std::string severity;
    std::int64_t silenceMs{};
    // 反向恢复：条件解除后持续的时长；定时恢复：触发后经过的时长；都为空则不自动恢复。
    std::optional<std::int64_t> reverseWaitMs;
    std::optional<std::int64_t> automaticMs;
    Conditions conditions;

    [[nodiscard]] Transition advance(Progress& progress, bool matched, std::int64_t nowMs) const;
};

struct DeviceRules final {
    std::string deviceCode;
    std::vector<Rule> entries;
    std::vector<std::string> keys;
    bool previous{};
    bool offline{};
    // 最短离线时长；样本间隔达到它，说明离线复核可能已经触发过告警。
    std::int64_t shortestOfflineMs{};
};

using RuleIndex = std::map<std::string, DeviceRules, std::less<>>;

[[nodiscard]] PointValues pointValues(const DeviceRules& rules, const std::map<std::string, telemetry::Reading, std::less<>>& points);

namespace persistence {

RUVIA_MODEL(TransitionRow, RUVIA_REQUIRED_FIELD(id, ruvia::uuid), RUVIA_REQUIRED_FIELD(event_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(rule_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(version, ruvia::model_string), RUVIA_REQUIRED_FIELD(severity, ruvia::model_string), RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_REQUIRED_FIELD(detail, ruvia::json_value), RUVIA_REQUIRED_FIELD(payload, ruvia::json_value), RUVIA_REQUIRED_FIELD(at, std::int64_t), RUVIA_REQUIRED_FIELD(occurred, std::int64_t));

} // namespace persistence

// 一个事务内的告警触发与恢复，连同对外事件一并写入。
class AlertBatch final {
  public:
    explicit AlertBatch(common::UuidV7State& uuids) : uuids_(uuids) {}

    void add(Transition transition, const Rule& rule, std::string_view deviceId, std::string_view deviceCode, const ruvia::json_value& detail, std::int64_t nowMs, std::int64_t occurredAtMs);

    [[nodiscard]] bool empty() const noexcept { return waves_.empty(); }

    template <typename Database>
    void append(Database& database, ruvia::db_pipeline& pipeline, bool returnRecordIds) const {
        for (const auto& wave : waves_) {
            if (!wave.triggered.empty()) {
                auto events = database.template repository<system::entities::OutboxEventEntity>().insert_builder();
                auto records = database.template repository<entities::AlertRecordEntity>().insert_builder();
                trigger(events, records, wave.triggered);
                appendEvents(pipeline, events, returnRecordIds);
            }
            if (!wave.resolved.empty()) {
                auto events = database.template repository<system::entities::OutboxEventEntity>().insert_builder();
                auto records = database.template repository<entities::AlertRecordEntity>().update_builder("record");
                resolve(events, records, wave.resolved);
                appendEvents(pipeline, events, returnRecordIds);
            }
        }
    }

  private:
    using Rows = ruvia::model_array<persistence::TransitionRow>;
    using Events = ruvia::db_write_query_builder<system::entities::OutboxEventEntity>;
    using Records = ruvia::db_write_query_builder<entities::AlertRecordEntity>;

    // 第 n 波只含各规则的第 n 次变化。同一规则在一批内反复触发和恢复时，按波次先后写入才能还原顺序。
    struct Wave final {
        Rows triggered;
        Rows resolved;
    };

    static void appendEvents(ruvia::db_pipeline& pipeline, Events& events, bool returnRecordIds);
    static void trigger(Events& events, Records& records, const Rows& rows);
    static void resolve(Events& events, Records& records, const Rows& rows);

    common::UuidV7State& uuids_;
    std::vector<Wave> waves_;
    std::unordered_map<std::string, std::size_t> transitions_;
};

// 归属 Worker 独占。规则按变更通知整表重编译，触发进度在设备首次求值前从告警记录重建。
class AlertEngine final {
  public:
    void invalidate() noexcept { stale_ = true; }

    ruvia::task<void> load(ruvia::db_executor database);

    [[nodiscard]] const DeviceRules* find(std::string_view deviceId) const;

    // 丢弃设备的触发进度：重新认领、提交失败，或离线复核可能改变了告警记录。
    void forget(std::string_view deviceId);

    ruvia::task<void> prepare(ruvia::db_executor database, std::span<const std::string_view> deviceIds);

    // frames 是本次上报带来的点位；为空表示只有活动时间变化，此时只评估离线规则。
    void evaluate(const DeviceRules& rules, std::string_view deviceId, const PointValues& previous, const PointValues& current, std::int64_t activityAtMs, std::int64_t occurredAtMs, std::span<const telemetry::FramePtr> frames, AlertBatch& batch);

  private:
    bool stale_{ true };
    RuleIndex rules_;
    std::unordered_map<std::string, Progress> progress_;
};

// 离线复核：每条启用的离线规则常驻一行截止时间，由单个协调者按设备实际活动时间改期或触发。
class OfflineMonitor final {
  public:
    static ruvia::task<std::optional<std::int64_t>> nextDeadline(ruvia::web_worker_context& context);
    static ruvia::task<void> evaluateDue(ruvia::web_worker_context& context);
};

} // namespace service::alert
