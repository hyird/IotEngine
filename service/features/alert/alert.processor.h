#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pipeline.h>
#include <ruvia/db_repository.h>
#include <ruvia/db_transaction.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/types/uuid.h"
#include "service/entities/alert.entity.h"
#include "service/entities/outbox.entity.h"
#include "service/features/telemetry/state/state.processor.h"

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

    [[nodiscard]] bool retains(const DeviceRules& prior, const Rule& rule) const;
};

using RuleIndex = std::map<std::string, DeviceRules, std::less<>>;

ruvia::task<std::shared_ptr<const RuleIndex>> loadRules(ruvia::db_transaction& database);

[[nodiscard]] PointValues pointValues(const DeviceRules& rules, const std::map<std::string, telemetry::Reading, std::less<>>& points);

namespace persistence {

RUVIA_MODEL(TransitionRow, RUVIA_REQUIRED_FIELD(id, ruvia::uuid), RUVIA_REQUIRED_FIELD(event_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(rule_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(version, ruvia::model_string), RUVIA_REQUIRED_FIELD(severity, ruvia::model_string), RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_REQUIRED_FIELD(detail, ruvia::json_value), RUVIA_REQUIRED_FIELD(payload, ruvia::json_value), RUVIA_REQUIRED_FIELD(at, std::int64_t), RUVIA_REQUIRED_FIELD(occurred, std::int64_t));

} // namespace persistence

// 仅隔离已明确回滚的纯截止；原始上报仍与全部告警一起提交。
using DeferredRules = std::map<std::string, std::int64_t, std::less<>>;

// 一个事务内的告警触发与恢复，连同对外事件一并写入。
class AlertBatch final {
  public:
    explicit AlertBatch(common::UuidV7State& uuids) : uuids_(uuids) {}

    void add(Transition transition, const Rule& rule, std::string_view deviceId, std::string_view deviceCode, const ruvia::json_value& detail, std::int64_t nowMs, std::int64_t occurredAtMs);

    [[nodiscard]] bool empty() const noexcept { return waves_.empty(); }

    [[nodiscard]] std::int64_t defer(DeferredRules& rules, std::int64_t retryAt, std::int64_t splitAt) const;
    ruvia::task<std::optional<std::string>> committedIds(ruvia::db_executor database) const;

    template <typename Database>
    void append(Database& database, ruvia::db_pipeline& pipeline) const {
        for (const auto& wave : waves_) {
            if (!wave.triggered.empty()) {
                auto events = database.template repository<service::entities::OutboxEventEntity>().insert_builder();
                auto records = database.template repository<service::entities::AlertRecordEntity>().insert_builder();
                trigger(events, records, wave.triggered);
                appendEvents(pipeline, events);
            }
            if (!wave.resolved.empty()) {
                auto events = database.template repository<service::entities::OutboxEventEntity>().insert_builder();
                auto records = database.template repository<service::entities::AlertRecordEntity>().update_builder("record");
                resolve(events, records, wave.resolved);
                appendEvents(pipeline, events);
            }
        }
    }

  private:
    using Rows = ruvia::model_array<persistence::TransitionRow>;
    using Events = ruvia::db_write_query_builder<service::entities::OutboxEventEntity>;
    using Records = ruvia::db_write_query_builder<service::entities::AlertRecordEntity>;

    // 第 n 波只含各规则的第 n 次变化。同一规则在一批内反复触发和恢复时，按波次先后写入才能还原顺序。
    struct Wave final {
        Rows triggered;
        Rows resolved;
    };

    static void appendEvents(ruvia::db_pipeline& pipeline, Events& events);
    static void trigger(Events& events, Records& records, const Rows& rows);
    static void resolve(Events& events, Records& records, const Rows& rows);

    struct StringHash final {
        using is_transparent = void;

        std::size_t operator()(std::string_view value) const noexcept { return std::hash<std::string_view>{}(value); }
    };

    common::UuidV7State& uuids_;
    std::vector<Wave> waves_;
    std::unordered_map<std::string, std::size_t, StringHash, std::equal_to<>> transitions_;
};

// 共享编译好的规则。触发进度在设备首次求值前从告警记录重建，由归属 Worker 独占。
class AlertEngine final {
  public:
    void bind(const std::shared_ptr<const RuleIndex>& rules);

    [[nodiscard]] const DeviceRules* find(std::string_view deviceId) const;

    // 重新认领、提交失败后从已提交的记录恢复进度。
    void forget(std::string_view deviceId);

    ruvia::task<void> prepare(ruvia::db_executor database, std::span<const std::string_view> deviceIds);

    // 无新点位时只处理离线规则。返回下一个尚未跨过的条件、静默或恢复边界。
    [[nodiscard]] std::optional<std::int64_t> evaluate(const DeviceRules& rules, std::string_view deviceId, const PointValues& previous, const telemetry::DeviceState& state, std::int64_t occurredAtMs, std::int64_t now, std::span<const telemetry::FramePtr> frames, AlertBatch& batch, const DeferredRules* deferred);

  public:
    struct StringHash final {
        using is_transparent = void;

        std::size_t operator()(std::string_view value) const noexcept { return std::hash<std::string_view>{}(value); }
    };

    using ProgressMap = std::unordered_map<std::string, Progress, StringHash, std::equal_to<>>;

  private:
    std::shared_ptr<const RuleIndex> rules_;
    ProgressMap progress_;
};

} // namespace service::alert
