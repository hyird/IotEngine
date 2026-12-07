#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/http_error.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/features/command/command.service.h"
#include "service/features/command/command.types.h"
#include "service/features/configuration/configuration.entity.h"
#include "service/features/configuration/configuration.service.h"
#include "service/features/sync/sync.entity.h"
#include "service/features/sync/sync.types.h"
#include "service/features/telemetry/telemetry.protocol.h"
#include "service/utils/redis.h"

namespace service::sync::projection {

// 启用规则的源设备集合是遥测批次的快速过滤器；规则内容始终在数据库中按行锁重新读取。
inline constexpr std::string_view kSourceDevicesKey{ "iot:sync:source-devices" };
inline constexpr std::string_view kReadyKey{ "iot:sync:ready" };

// KEYS[1]: 源设备集合，KEYS[2]: 就绪标记；ARGV: 源设备 ID。原子替换整个集合。
inline constexpr std::string_view kRefreshScript = R"lua(
redis.call('DEL', KEYS[1])
for index = 1, #ARGV do
  redis.call('SADD', KEYS[1], ARGV[index])
end
redis.call('SET', KEYS[2], '1')
return #ARGV
)lua";

// 在规则投影锁内读取权威快照并替换 Redis 集合，多实例刷新按提交顺序串行。
template <typename Context>
ruvia::task<void> refresh(Context& context) {
    using Type = ruvia::db_data_type;
    using Rule = persistence::DataSyncRuleEntity;
    using Device = service::configuration::persistence::DeviceEntity;
    auto transaction = co_await db(context, "background").begin_transaction();
    co_await transaction.advisory_lock(service::message::lock::kDataSyncProjection);
    auto builder = transaction.template repository<Rule>().query_builder("r");
    builder.select({ { "source_device_id", (Rule::column<"source_device_id">("r").to_expr()).cast(Type::text) } })
        .distinct()
        .template join<Device>(ruvia::db_join_type::inner, "s", Device::column<"id">("s").to_expr() == Rule::column<"source_device_id">("r").to_expr())
        .template join<Device>(ruvia::db_join_type::inner, "t", Device::column<"id">("t").to_expr() == Rule::column<"target_device_id">("r").to_expr())
        .and_where(Rule::column<"deleted_at">("r").is_null())
        .and_where((Rule::column<"status">("r").to_expr()).cast(Type::text) == ruvia::db_expr::value("enabled"))
        .and_where(Device::column<"deleted_at">("s").is_null())
        .and_where(Device::column<"deleted_at">("t").is_null());
    std::vector<std::string> devices;
    for (const auto& row : co_await builder.get_raw_many()) {
        devices.emplace_back(row[0].value().value_or(std::string_view{}));
    }
    const std::string_view keys[]{ kSourceDevicesKey, kReadyKey };
    const std::vector<std::string_view> arguments(devices.begin(), devices.end());
    const auto reply = co_await redis(context).eval(kRefreshScript, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("refresh data sync source devices", reply);
    }
    co_await transaction.commit();
}

inline ruvia::task<std::string> executeRefreshOperation(ruvia::web_worker_context& context, std::string_view operation, std::string_view, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "Data sync operation cancelled", 503);
    }
    if (operation != service::message::sync::kRefreshOperation) {
        service::common::fail(10002, "Unknown data sync operation", 400);
    }
    co_await refresh(context);
    co_return "{}";
}

// 返回批次中拥有启用规则的源设备；投影尚未就绪时先刷新。
template <typename Context>
ruvia::task<std::set<std::string, std::less<>>> activeSources(Context& context, const std::set<std::string, std::less<>>& deviceIds) {
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto pipeline = redis(context).pipeline();
        pipeline.exists(kReadyKey);
        for (const auto& deviceId : deviceIds) {
            pipeline.command("SISMEMBER", kSourceDevicesKey, deviceId);
        }
        const auto replies = co_await std::move(pipeline).exec();
        service::utils::redis::requirePipelineSuccess("read data sync source devices", replies);
        const bool ready = !replies.empty() && replies.front().kind() == ruvia::redis_value::kind_type::integer && replies.front().integer() != 0;
        if (!ready) {
            co_await refresh(context);
            continue;
        }
        std::set<std::string, std::less<>> active;
        std::size_t index = 1;
        for (const auto& deviceId : deviceIds) {
            if (index < replies.size() && replies[index].kind() == ruvia::redis_value::kind_type::integer && replies[index].integer() != 0) {
                active.insert(deviceId);
            }
            ++index;
        }
        co_return active;
    }
    throw std::runtime_error("data sync projection did not become ready");
}

} // namespace service::sync::projection

namespace service::sync {

// 消费遥测同步复制流：按源设备匹配启用规则，在规则与状态行锁内判定迟到、死区并经指令提交唯一实现写入目标点位。
class SynchronizationService final {
    using Op = ruvia::db_binary_operator;
    using Type = ruvia::db_data_type;
    using RuleEntity = persistence::DataSyncRuleEntity;
    using StateEntity = persistence::DataSyncStateEntity;

  public:
    // 失败时整批不确认；重放由状态表 (observed_at_ms, message_id) 与确定性幂等键保证不重复写入。
    static ruvia::task<void> synchronize(ruvia::web_worker_context& context, const std::vector<service::message::StreamMessage>& entries, ruvia::stop_token stop) {
        if (entries.empty()) {
            co_return;
        }
        std::vector<service::message::ParsedDeviceMessage> messages;
        messages.reserve(entries.size());
        for (const auto& entry : entries) {
            messages.push_back(service::message::parsedFrom(entry));
            service::telemetry::contract::repairInvalidUtf8(messages.back());
        }
        // 只用采集配置栅栏判定样本是否属于当前配置，随后立即释放共享锁：
        // 写指令提交会锁定目标设备行，持有栅栏会与配置写入方互相等待。
        if (auto fence = co_await service::configuration::fenceAcquisition(context, messages)) {
            co_await fence->commit();
        }
        std::erase_if(messages, [](const auto& value) {
            return value.historyOnly || service::telemetry::contract::isSl651EmptyReport(value);
        });
        std::set<std::string, std::less<>> deviceIds;
        for (const auto& message : messages) {
            deviceIds.insert(message.deviceId);
        }
        if (deviceIds.empty()) {
            co_return;
        }
        const auto active = co_await projection::activeSources(context, deviceIds);
        if (active.empty()) {
            co_return;
        }
        const auto rules = co_await enabledRules(context, active);
        std::vector<ruvia::db_expr> targetDeviceIds;
        std::set<std::string, std::less<>> seenTargets;
        for (const auto& message : messages) {
            const auto matched = rules.find(message.deviceId);
            if (matched == rules.end()) {
                continue;
            }
            for (const auto& rule : matched->second) {
                if (sourceValue(message.valuesJson, rule.sourcePointId) &&
                    seenTargets.insert(rule.targetDeviceId).second) {
                    targetDeviceIds.push_back((ruvia::db_expr::value(rule.targetDeviceId)).cast(Type::uuid));
                }
            }
        }
        std::unordered_map<std::string, service::configuration::DeviceModel> modelsByTarget;
        if (!targetDeviceIds.empty()) {
            using Device = service::configuration::persistence::DeviceEntity;
            auto executor = db(context, "background");
            auto builder = service::configuration::deviceModelsQuery(executor);
            builder.and_where(ruvia::db_expr::binary(Device::column<"id">("d").to_expr(), Op::in, ruvia::db_expr::list(targetDeviceIds)).is_true());
            for (auto& model : co_await service::configuration::loadDeviceModels(executor, builder)) {
                auto id = model.device.id;
                modelsByTarget.insert_or_assign(std::move(id), std::move(model));
            }
        }
        for (const auto& message : messages) {
            const auto matched = rules.find(message.deviceId);
            if (matched == rules.end()) {
                continue;
            }
            for (const auto& rule : matched->second) {
                if (const auto value = sourceValue(message.valuesJson, rule.sourcePointId)) {
                    co_await applyRule(context, rule, message, *value, stop, &modelsByTarget);
                }
            }
        }
    }

  private:
    struct LockedRule {
        RuleDefinition definition;
        bool active{};
    };

    template <typename Context>
    static ruvia::task<std::map<std::string, std::vector<Rule>, std::less<>>> enabledRules(Context& context, const std::set<std::string, std::less<>>& sourceIds) {
        using Device = service::configuration::persistence::DeviceEntity;
        std::vector<ruvia::db_expr> ids;
        for (const auto& id : sourceIds) {
            ids.push_back((ruvia::db_expr::value(id)).cast(Type::uuid));
        }
        auto builder = db(context, "background").template repository<RuleEntity>().query_builder("r");
        builder.select({ { "id", (RuleEntity::column<"id">("r").to_expr()).cast(Type::text) }, { "source_device_id", (RuleEntity::column<"source_device_id">("r").to_expr()).cast(Type::text) }, { "source_point_id", RuleEntity::column<"source_point_id">("r").to_expr() }, { "target_device_id", (RuleEntity::column<"target_device_id">("r").to_expr()).cast(Type::text) }, { "target_point_id", RuleEntity::column<"target_point_id">("r").to_expr() } })
            .template join<Device>(ruvia::db_join_type::inner, "s", Device::column<"id">("s").to_expr() == RuleEntity::column<"source_device_id">("r").to_expr())
            .template join<Device>(ruvia::db_join_type::inner, "t", Device::column<"id">("t").to_expr() == RuleEntity::column<"target_device_id">("r").to_expr())
            .and_where(ruvia::db_expr::binary(RuleEntity::column<"source_device_id">("r").to_expr(), Op::in, ruvia::db_expr::list(ids)).is_true())
            .and_where(RuleEntity::column<"deleted_at">("r").is_null())
            .and_where((RuleEntity::column<"status">("r").to_expr()).cast(Type::text) == ruvia::db_expr::value("enabled"))
            .and_where(Device::column<"deleted_at">("s").is_null())
            .and_where(Device::column<"deleted_at">("t").is_null())
            .order_by(RuleEntity::column<"created_at">("r").to_expr())
            .add_order_by(RuleEntity::column<"id">("r").to_expr());
        std::map<std::string, std::vector<Rule>, std::less<>> result;
        for (const auto& row : co_await builder.get_raw_many()) {
            const auto cell = [&row](std::size_t index) {
                return std::string(row[index].value().value_or(std::string_view{}));
            };
            Rule rule{ .id = cell(0), .sourceDeviceId = cell(1), .sourcePointId = cell(2), .targetDeviceId = cell(3), .targetPointId = cell(4) };
            result[rule.sourceDeviceId].push_back(std::move(rule));
        }
        co_return result;
    }

    // 规则行共享锁使规则修改与本次处理串行；规则已停用或删除时不写入。
    static ruvia::task<LockedRule> lockRule(ruvia::db_transaction& transaction, std::string_view ruleId) {
        const auto active = ruvia::db_expr::binary(
            ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, RuleEntity::column<"deleted_at">().to_expr()),
            Op::and_,
            ruvia::db_expr::binary((RuleEntity::column<"status">().to_expr()).cast(Type::text), Op::equal, ruvia::db_expr::value("enabled"))
        );
        const auto revision = ((ruvia::db_expr::binary((RuleEntity::column<"updated_at">().to_expr()).extract(ruvia::db_date_part::epoch), Op::multiply, ruvia::db_expr::value(1000000))).cast(Type::big_int)).cast(Type::text);
        auto builder = transaction.template repository<RuleEntity>().query_builder();
        builder.select({ { "expression", RuleEntity::column<"expression">().to_expr() }, { "deadband", (RuleEntity::column<"deadband">().to_expr()).cast(Type::text) }, { "revision", revision }, { "active", active }, { "lower_limit", (RuleEntity::column<"lower_limit">().to_expr()).cast(Type::text) }, { "upper_limit", (RuleEntity::column<"upper_limit">().to_expr()).cast(Type::text) } })
            .where(RuleEntity::column<"id">().to_expr() == (ruvia::db_expr::value(ruleId)).cast(Type::uuid))
            .lock({ .mode_ = ruvia::db_row_lock::share });
        const auto rows = co_await builder.get_raw_many();
        LockedRule result;
        if (rows.empty()) {
            co_return result;
        }
        const auto& row = rows.front();
        result.definition.expression = std::string(row[0].value().value_or(std::string_view{}));
        result.definition.deadband = parseNumber(row[1].value().value_or(std::string_view{})).value_or(0);
        result.definition.revision = std::string(row[2].value().value_or(std::string_view{}));
        result.active = row[3].value().value_or(std::string_view{}) == "t";
        if (row[4].value()) {
            result.definition.limits.lower = parseNumber(*row[4].value());
        }
        if (row[5].value()) {
            result.definition.limits.upper = parseNumber(*row[5].value());
        }
        co_return result;
    }

    struct LockedState {
        ProcessedSample processed;
        std::optional<std::string> syncedSource;
    };

    static ruvia::task<LockedState> lockState(ruvia::db_transaction& transaction, std::string_view ruleId) {
        const std::array<std::string_view, 1> columns{ StateEntity::column<"rule_id">().name() };
        ruvia::db_values_builder values(columns);
        values.row({ (ruvia::db_expr::value(ruleId)).cast(Type::uuid) });
        const std::array<ruvia::borrowed_text, 1> conflict{ { StateEntity::column<"rule_id">().name() } };
        auto insertBuilder = transaction.template repository<StateEntity>().insert_builder();
        insertBuilder.insert_from(columns, values.query()).on_conflict({ .conflict_target_ = conflict, .do_nothing_ = true });
        (void)co_await insertBuilder.execute();

        auto builder = transaction.template repository<StateEntity>().query_builder();
        builder.select({ { "observed_at_ms", (StateEntity::column<"observed_at_ms">().to_expr()).cast(Type::text) }, { "message_id", ruvia::db_expr::coalesce({ (StateEntity::column<"message_id">().to_expr()).cast(Type::text), ruvia::db_expr::value("") }) }, { "source_value", StateEntity::column<"source_value">().to_expr() } })
            .where(StateEntity::column<"rule_id">().to_expr() == (ruvia::db_expr::value(ruleId)).cast(Type::uuid))
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto rows = co_await builder.get_raw_many();
        if (rows.empty()) {
            throw std::runtime_error("data sync state row is missing");
        }
        LockedState result;
        result.processed.observedAtMs = service::utils::parseInt64(rows.front()[0].value()).value_or(0);
        result.processed.messageId = std::string(rows.front()[1].value().value_or(std::string_view{}));
        if (rows.front()[2].value().has_value()) {
            result.syncedSource = std::string(*rows.front()[2].value());
        }
        co_return result;
    }

    struct Outcome {
        std::string targetValue;
        bool clamped{};
        std::string commandId;
        std::string status;
        std::string error;
    };

    static ruvia::task<void> recordProcessed(ruvia::db_transaction& transaction, std::string_view ruleId, const service::message::ParsedDeviceMessage& message) {
        auto builder = transaction.template repository<StateEntity>().update_builder();
        builder.set({ StateEntity::column<"observed_at_ms">().name(), (ruvia::db_expr::value(message.observedAtMs)).cast(Type::big_int) })
            .set({ StateEntity::column<"message_id">().name(), (ruvia::db_expr::value(message.messageId)).cast(Type::uuid) })
            .set({ StateEntity::column<"updated_at">().name(), ruvia::db_expr::call("now") })
            .and_where(StateEntity::column<"rule_id">().to_expr() == (ruvia::db_expr::value(ruleId)).cast(Type::uuid));
        (void)co_await builder.execute();
    }

    static ruvia::task<void> recordSynced(ruvia::db_transaction& transaction, std::string_view ruleId, const service::message::ParsedDeviceMessage& message, const SourceValue& source, const Outcome& outcome) {
        auto builder = transaction.template repository<StateEntity>().update_builder();
        builder.set({ StateEntity::column<"observed_at_ms">().name(), (ruvia::db_expr::value(message.observedAtMs)).cast(Type::big_int) })
            .set({ StateEntity::column<"message_id">().name(), (ruvia::db_expr::value(message.messageId)).cast(Type::uuid) })
            .set({ StateEntity::column<"source_value">().name(), ruvia::db_expr::value(source.text) })
            .set({ StateEntity::column<"target_value">().name(), outcome.targetValue.empty() ? (ruvia::db_expr::null()).cast(Type::text) : ruvia::db_expr::value(outcome.targetValue) })
            .set({ StateEntity::column<"command_id">().name(), outcome.commandId.empty() ? (ruvia::db_expr::null()).cast(Type::uuid) : (ruvia::db_expr::value(outcome.commandId)).cast(Type::uuid) })
            .set({ StateEntity::column<"status">().name(), ruvia::db_expr::value(outcome.status) })
            .set({ StateEntity::column<"error">().name(), ruvia::db_expr::value(outcome.error) })
            .set({ StateEntity::column<"clamped">().name(), ruvia::db_expr::value(outcome.clamped) })
            .set({ StateEntity::column<"synced_at">().name(), ruvia::db_expr::call("now") })
            .set({ StateEntity::column<"updated_at">().name(), ruvia::db_expr::call("now") })
            .and_where(StateEntity::column<"rule_id">().to_expr() == (ruvia::db_expr::value(ruleId)).cast(Type::uuid));
        (void)co_await builder.execute();
    }

    static service::collector::ElementDefinition targetElementFromModel(
        const service::configuration::DeviceModel& model,
        std::string_view targetPointId
    ) {
        for (const auto& point : model.externalIo) {
            if (point.id != targetPointId) {
                continue;
            }
            if (point.kind != "DO") {
                throw std::invalid_argument("目标点位不可写");
            }
            // 外部 IO DO 的指令值为 0/1。
            service::collector::ElementDefinition element;
            element.id = point.id;
            element.name = point.name;
            element.dataType = "BOOL";
            element.writable = true;
            return element;
        }
        bool configured = false;
        for (const auto& element : model.device.elements) {
            if (element.id != targetPointId || element.responseElement) {
                continue;
            }
            configured = true;
            if (element.writable || (element.direction == "DOWN" && element.encoding != "JPEG")) {
                return element;
            }
        }
        throw std::invalid_argument(configured ? "目标点位不可写" : "目标点位不存在于设备协议配置");
    }

    // 目标要素定义与指令下发使用同一份设备协议配置（含长度、小数位、编码与可写性）；不存在或不可写时拒绝写入（fail closed）。
    static ruvia::task<service::collector::ElementDefinition> targetElement(
        ruvia::db_transaction& transaction,
        const Rule& rule,
        const std::unordered_map<std::string, service::configuration::DeviceModel>* preloadedModels = nullptr
    ) {
        if (preloadedModels != nullptr) {
            const auto found = preloadedModels->find(rule.targetDeviceId);
            if (found == preloadedModels->end()) {
                throw std::invalid_argument("目标设备协议配置不可用");
            }
            co_return targetElementFromModel(found->second, rule.targetPointId);
        }
        using Device = service::configuration::persistence::DeviceEntity;
        auto builder = service::configuration::deviceModelsQuery(transaction);
        builder.and_where(Device::column<"id">("d").to_expr() == (ruvia::db_expr::value(rule.targetDeviceId)).cast(Type::uuid));
        const auto models = co_await service::configuration::loadDeviceModels(transaction, builder);
        if (models.empty()) {
            throw std::invalid_argument("目标设备协议配置不可用");
        }
        co_return targetElementFromModel(models.front(), rule.targetPointId);
    }

    static ruvia::task<Outcome> write(
        ruvia::web_worker_context& context,
        ruvia::db_transaction& transaction,
        const Rule& rule,
        const RuleDefinition& definition,
        const service::message::ParsedDeviceMessage& message,
        const SourceValue& source,
        const service::command::SubmissionService::PrefetchedTarget& prefetched,
        ruvia::stop_token stop,
        const std::unordered_map<std::string, service::configuration::DeviceModel>* preloadedModels = nullptr
    ) {
        Outcome outcome;
        try {
            const auto expression = ruleExpression(definition.expression);
            const auto target = co_await targetElement(transaction, rule, preloadedModels);
            const auto written = targetValue(expression, definition.expression, source, target, definition.limits);
            outcome.targetValue = written.value;
            outcome.clamped = written.clamped;
        } catch (const std::invalid_argument& error) {
            outcome.status = "FAILED";
            outcome.error = error.what();
            co_return outcome;
        }
        service::command::CommandSubmission submission{
            .actor = commandActor(rule.id),
            .idempotencyKey = idempotencyKey(rule.id, definition.revision, message.messageId),
            .deviceId = rule.targetDeviceId,
            .mqttMessageId = {},
            .elements = { { rule.targetPointId, outcome.targetValue } },
        };
        try {
            const auto commandIds = co_await service::command::SubmissionService::submitInTransaction(context, transaction, submission, prefetched, stop);
            outcome.commandId = commandIds.empty() ? std::string{} : commandIds.front();
            outcome.status = "SUBMITTED";
        } catch (const ruvia::http_error& error) {
            if (stop.stop_requested()) {
                throw;
            }
            // 业务拒绝（目标离线、配置未生效、编译失败等）只记录，等待下一次源值变化，不重试。
            const auto info = error.info();
            outcome.status = "FAILED";
            outcome.error = std::string(info.message());
        }
        co_return outcome;
    }

    static ruvia::task<void> applyRule(
        ruvia::web_worker_context& context,
        const Rule& rule,
        const service::message::ParsedDeviceMessage& message,
        const SourceValue& value,
        ruvia::stop_token stop,
        const std::unordered_map<std::string, service::configuration::DeviceModel>* preloadedModels = nullptr
    ) {
        const auto prefetched = co_await service::command::SubmissionService::prefetchTarget(context, rule.targetDeviceId);
        auto transaction = co_await ruvia::db(context, "background").begin_transaction();
        const auto locked = co_await lockRule(transaction, rule.id);
        if (!locked.active) {
            co_await transaction.commit();
            co_return;
        }
        const auto state = co_await lockState(transaction, rule.id);
        if (!newerThan(state.processed, message.observedAtMs, message.messageId)) {
            co_await transaction.commit();
            co_return;
        }
        if (!changedBeyondDeadband(state.syncedSource, value, locked.definition.deadband)) {
            co_await recordProcessed(transaction, rule.id, message);
            co_await transaction.commit();
            co_return;
        }
        const auto outcome = co_await write(context, transaction, rule, locked.definition, message, value, prefetched, stop, preloadedModels);
        co_await recordSynced(transaction, rule.id, message, value, outcome);
        co_await transaction.commit();
    }
};

} // namespace service::sync
