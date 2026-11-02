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
#include <utility>
#include <vector>

#include <ruvia/core/stop_token.h>
#include <ruvia/core/task.h>
#include <ruvia/web/db/db_query.h>
#include <ruvia/web/db/db_repository.h>
#include <ruvia/web/error.h>
#include <ruvia/web/web_worker.h>

#include "service/common/http.h"
#include "service/common/message.h"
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
    using Op = ruvia::db_binary_operator;
    using Type = ruvia::db_data_type;
    using Rule = persistence::DataSyncRuleEntity;
    using Device = service::configuration::persistence::DeviceEntity;
    auto transaction = co_await context.db("data-sync").begin_transaction();
    co_await transaction.advisory_lock(service::message::lock::kDataSyncProjection);
    ruvia::db_query query;
    auto builder = transaction.template repository<Rule>().query_builder("r");
    builder.select({ { "source_device_id", query.cast(Rule::column<"source_device_id">().expression(query, "r"), Type::text) } })
        .distinct()
        .template join<Device>(ruvia::db_join_type::inner, "s", query.binary(Device::column<"id">().expression(query, "s"), Op::equal, Rule::column<"source_device_id">().expression(query, "r")))
        .template join<Device>(ruvia::db_join_type::inner, "t", query.binary(Device::column<"id">().expression(query, "t"), Op::equal, Rule::column<"target_device_id">().expression(query, "r")))
        .and_where(query.unary(ruvia::db_unary_operator::is_null, Rule::column<"deleted_at">().expression(query, "r")))
        .and_where(query.binary(query.cast(Rule::column<"status">().expression(query, "r"), Type::text), Op::equal, query.value("enabled")))
        .and_where(query.unary(ruvia::db_unary_operator::is_null, Device::column<"deleted_at">().expression(query, "s")))
        .and_where(query.unary(ruvia::db_unary_operator::is_null, Device::column<"deleted_at">().expression(query, "t")));
    std::vector<std::string> devices;
    for (const auto& row : co_await builder.get_raw_many()) {
        devices.emplace_back(row[0].value().value_or(std::string_view{}));
    }
    const std::string_view keys[]{ kSourceDevicesKey, kReadyKey };
    const std::vector<std::string_view> arguments(devices.begin(), devices.end());
    const auto reply = co_await context.redis().eval(kRefreshScript, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("refresh data sync source devices", reply);
    }
    co_await transaction.commit();
}

inline ruvia::task<std::string> executeRefreshOperation(ruvia::web_worker_context& context, std::string_view operation, std::string_view, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(10004, "Data sync operation cancelled", 503);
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
        auto pipeline = context.redis().pipeline();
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
        for (const auto& message : messages) {
            const auto matched = rules.find(message.deviceId);
            if (matched == rules.end()) {
                continue;
            }
            for (const auto& rule : matched->second) {
                if (const auto value = sourceValue(message.valuesJson, rule.sourcePointId)) {
                    co_await applyRule(context, rule, message, *value, stop);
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
        ruvia::db_query query;
        std::vector<ruvia::db_expression> ids;
        for (const auto& id : sourceIds) {
            ids.push_back(query.cast(query.value(id), Type::uuid));
        }
        auto builder = context.db("data-sync").template repository<RuleEntity>().query_builder("r");
        builder.select({ { "id", query.cast(RuleEntity::column<"id">().expression(query, "r"), Type::text) }, { "source_device_id", query.cast(RuleEntity::column<"source_device_id">().expression(query, "r"), Type::text) }, { "source_point_id", RuleEntity::column<"source_point_id">().expression(query, "r") }, { "target_device_id", query.cast(RuleEntity::column<"target_device_id">().expression(query, "r"), Type::text) }, { "target_point_id", RuleEntity::column<"target_point_id">().expression(query, "r") } })
            .template join<Device>(ruvia::db_join_type::inner, "s", query.binary(Device::column<"id">().expression(query, "s"), Op::equal, RuleEntity::column<"source_device_id">().expression(query, "r")))
            .template join<Device>(ruvia::db_join_type::inner, "t", query.binary(Device::column<"id">().expression(query, "t"), Op::equal, RuleEntity::column<"target_device_id">().expression(query, "r")))
            .and_where(query.binary(RuleEntity::column<"source_device_id">().expression(query, "r"), Op::in, query.list(ids)))
            .and_where(query.unary(ruvia::db_unary_operator::is_null, RuleEntity::column<"deleted_at">().expression(query, "r")))
            .and_where(query.binary(query.cast(RuleEntity::column<"status">().expression(query, "r"), Type::text), Op::equal, query.value("enabled")))
            .and_where(query.unary(ruvia::db_unary_operator::is_null, Device::column<"deleted_at">().expression(query, "s")))
            .and_where(query.unary(ruvia::db_unary_operator::is_null, Device::column<"deleted_at">().expression(query, "t")))
            .order_by(RuleEntity::column<"created_at">().expression(query, "r"))
            .add_order_by(RuleEntity::column<"id">().expression(query, "r"));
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
        ruvia::db_query query;
        const auto active = query.binary(
            query.unary(ruvia::db_unary_operator::is_null, RuleEntity::column<"deleted_at">().expression(query)),
            Op::and_value,
            query.binary(query.cast(RuleEntity::column<"status">().expression(query), Type::text), Op::equal, query.value("enabled"))
        );
        const auto revision = query.cast(query.cast(query.binary(query.extract(ruvia::db_date_part::epoch, RuleEntity::column<"updated_at">().expression(query)), Op::multiply, query.value(1000000)), Type::big_int), Type::text);
        auto builder = transaction.template repository<RuleEntity>().query_builder();
        builder.select({ { "expression", RuleEntity::column<"expression">().expression(query) }, { "deadband", query.cast(RuleEntity::column<"deadband">().expression(query), Type::text) }, { "revision", revision }, { "active", active }, { "lower_limit", query.cast(RuleEntity::column<"lower_limit">().expression(query), Type::text) }, { "upper_limit", query.cast(RuleEntity::column<"upper_limit">().expression(query), Type::text) } })
            .where(query.binary(RuleEntity::column<"id">().expression(query), Op::equal, query.cast(query.value(ruleId), Type::uuid)))
            .set_lock({ .mode_ = ruvia::db_row_lock::share });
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
        ruvia::db_query insert;
        const std::array<std::string_view, 1> columns{ StateEntity::column_name<"rule_id">() };
        ruvia::db_values_builder values(columns);
        values.row({ insert.cast(insert.value(ruleId), Type::uuid) });
        const std::array<ruvia::borrowed_text, 1> conflict{ { StateEntity::column_name<"rule_id">() } };
        auto insertBuilder = transaction.template repository<StateEntity>().insert_builder();
        insertBuilder.insert_from(columns, values.query()).on_conflict({ .conflict_paths_ = conflict, .do_nothing_ = true });
        (void)co_await insertBuilder.execute();

        ruvia::db_query query;
        auto builder = transaction.template repository<StateEntity>().query_builder();
        builder.select({ { "observed_at_ms", query.cast(StateEntity::column<"observed_at_ms">().expression(query), Type::text) }, { "message_id", query.coalesce({ query.cast(StateEntity::column<"message_id">().expression(query), Type::text), query.value("") }) }, { "source_value", StateEntity::column<"source_value">().expression(query) } })
            .where(query.binary(StateEntity::column<"rule_id">().expression(query), Op::equal, query.cast(query.value(ruleId), Type::uuid)))
            .set_lock({ .mode_ = ruvia::db_row_lock::update });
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
        ruvia::db_query query;
        auto builder = transaction.template repository<StateEntity>().update_builder();
        builder.set(StateEntity::column_name<"observed_at_ms">(), query.cast(query.value(message.observedAtMs), Type::big_int))
            .set(StateEntity::column_name<"message_id">(), query.cast(query.value(message.messageId), Type::uuid))
            .set(StateEntity::column_name<"updated_at">(), query.call("now"))
            .and_where(query.binary(StateEntity::column<"rule_id">().expression(query), Op::equal, query.cast(query.value(ruleId), Type::uuid)));
        (void)co_await builder.execute();
    }

    static ruvia::task<void> recordSynced(ruvia::db_transaction& transaction, std::string_view ruleId, const service::message::ParsedDeviceMessage& message, const SourceValue& source, const Outcome& outcome) {
        ruvia::db_query query;
        auto builder = transaction.template repository<StateEntity>().update_builder();
        builder.set(StateEntity::column_name<"observed_at_ms">(), query.cast(query.value(message.observedAtMs), Type::big_int))
            .set(StateEntity::column_name<"message_id">(), query.cast(query.value(message.messageId), Type::uuid))
            .set(StateEntity::column_name<"source_value">(), query.value(source.text))
            .set(StateEntity::column_name<"target_value">(), outcome.targetValue.empty() ? query.cast(query.null_value(), Type::text) : query.value(outcome.targetValue))
            .set(StateEntity::column_name<"command_id">(), outcome.commandId.empty() ? query.cast(query.null_value(), Type::uuid) : query.cast(query.value(outcome.commandId), Type::uuid))
            .set(StateEntity::column_name<"status">(), query.value(outcome.status))
            .set(StateEntity::column_name<"error">(), query.value(outcome.error))
            .set(StateEntity::column_name<"clamped">(), query.value(outcome.clamped))
            .set(StateEntity::column_name<"synced_at">(), query.call("now"))
            .set(StateEntity::column_name<"updated_at">(), query.call("now"))
            .and_where(query.binary(StateEntity::column<"rule_id">().expression(query), Op::equal, query.cast(query.value(ruleId), Type::uuid)));
        (void)co_await builder.execute();
    }

    // 目标要素定义与指令下发使用同一份设备协议配置（含长度、小数位、编码与可写性）；不存在或不可写时拒绝写入（fail closed）。
    static ruvia::task<service::collector::ElementDefinition> targetElement(ruvia::db_transaction& transaction, const Rule& rule) {
        using Device = service::configuration::persistence::DeviceEntity;
        ruvia::db_query query;
        auto builder = service::configuration::deviceModelsQuery(transaction);
        builder.and_where(query.binary(Device::column<"id">().expression(query, "d"), Op::equal, query.cast(query.value(rule.targetDeviceId), Type::uuid)));
        const auto models = co_await service::configuration::loadDeviceModels(transaction, builder);
        if (models.empty()) {
            throw std::invalid_argument("目标设备协议配置不可用");
        }
        const auto& model = models.front();
        for (const auto& point : model.externalIo) {
            if (point.id != rule.targetPointId) {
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
            co_return element;
        }
        bool configured = false;
        for (const auto& element : model.device.elements) {
            if (element.id != rule.targetPointId || element.responseElement) {
                continue;
            }
            configured = true;
            if (element.writable || (element.direction == "DOWN" && element.encoding != "JPEG")) {
                co_return element;
            }
        }
        throw std::invalid_argument(configured ? "目标点位不可写" : "目标点位不存在于设备协议配置");
    }

    static ruvia::task<Outcome> write(ruvia::web_worker_context& context, ruvia::db_transaction& transaction, const Rule& rule, const RuleDefinition& definition, const service::message::ParsedDeviceMessage& message, const SourceValue& source, ruvia::stop_token stop) {
        Outcome outcome;
        try {
            const auto expression = ruleExpression(definition.expression);
            const auto target = co_await targetElement(transaction, rule);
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
            const auto commandIds = co_await service::command::SubmissionService::submit(context, submission, stop);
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

    static ruvia::task<void> applyRule(ruvia::web_worker_context& context, const Rule& rule, const service::message::ParsedDeviceMessage& message, const SourceValue& value, ruvia::stop_token stop) {
        auto transaction = co_await context.db("data-sync").begin_transaction();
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
        const auto outcome = co_await write(context, transaction, rule, locked.definition, message, value, stop);
        co_await recordSynced(transaction, rule.id, message, value, outcome);
        co_await transaction.commit();
    }
};

} // namespace service::sync
