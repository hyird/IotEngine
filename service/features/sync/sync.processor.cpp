#include "service/features/sync/sync.processor.h"

#include <algorithm>
#include <cmath>
#include <memory>
#include <optional>
#include <stdexcept>
#include <unordered_map>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_result.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/features/collector/collector.types.h"
#include "service/features/command/command.types.h"
#include "service/features/command/submission/command_submitter.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/infra/database/commit.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/sync/sync.tables.entity.h"

namespace service::sync {
namespace {

using Type = ruvia::db_data_type;
using Expr = ruvia::db_expr;
using RuleEntity = entities::DataSyncRuleEntity;
using Device = device::entities::DeviceEntity;
using State = device::entities::TelemetryStateEntity;
RUVIA_MODEL(StoredSource, RUVIA_REQUIRED_FIELD(revision, ruvia::model_string), RUVIA_REQUIRED_FIELD(frame, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::model_string));
using Sources = ruvia::model_map<StoredSource>;
using Models = std::unordered_map<std::string, configuration::DeviceModel>;

struct LockedRule final {
    RuleDefinition definition;
    std::optional<std::string> synced;
};

struct Outcome final {
    std::string targetValue;
    bool clamped{};
    std::string commandId;
    std::string error;
};

void selectRoutes(ruvia::db_query_builder<RuleEntity>& query) {
    query.select({ { "id", RuleEntity::column<"id">("r").to_expr().cast(Type::text) }, { "source_device_id", RuleEntity::column<"source_device_id">("r").to_expr().cast(Type::text) }, RuleEntity::column<"source_point_id">("r").select(), { "target_device_id", RuleEntity::column<"target_device_id">("r").to_expr().cast(Type::text) }, RuleEntity::column<"target_point_id">("r").select(), RuleEntity::column<"deadband">("r").select(), RuleEntity::column<"updated_at">("r").select() })
        .join<Device>(ruvia::db_join_type::inner, "s", Device::column<"id">("s") == RuleEntity::column<"source_device_id">("r"))
        .join<Device>(ruvia::db_join_type::inner, "t", Device::column<"id">("t") == RuleEntity::column<"target_device_id">("r"))
        .and_where(RuleEntity::column<"deleted_at">("r").is_null())
        .and_where(RuleEntity::column<"status">("r") == "enabled")
        .and_where(Device::column<"deleted_at">("s").is_null())
        .and_where(Device::column<"deleted_at">("t").is_null());
}

void selectRule(ruvia::db_query_builder<RuleEntity>& query, const Rule& rule, std::string_view updatedAt) {
    const auto revision = (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, RuleEntity::column<"updated_at">().to_expr()) * 1000000).cast(Type::big_int).cast(Type::text);
    query.select({ RuleEntity::column<"expression">().select(), RuleEntity::column<"deadband">().select(), { "revision", revision }, RuleEntity::column<"lower_limit">().select(), RuleEntity::column<"upper_limit">().select(), RuleEntity::column<"synced_source">().select() })
        .where(RuleEntity::column<"id">() == rule.id)
        .and_where(RuleEntity::column<"updated_at">().to_expr() == Expr::value(updatedAt).cast(Type::timestamp_tz))
        .and_where(RuleEntity::column<"source_device_id">() == rule.sourceDeviceId)
        .and_where(RuleEntity::column<"source_point_id">() == rule.sourcePointId)
        .and_where(RuleEntity::column<"target_device_id">() == rule.targetDeviceId)
        .and_where(RuleEntity::column<"target_point_id">() == rule.targetPointId)
        .and_where(RuleEntity::column<"deleted_at">().is_null())
        .and_where(RuleEntity::column<"status">() == "enabled")
        .lock({ .mode_ = ruvia::db_row_lock::update });
}

// 配置变动与本次下发在规则行锁内串行；规则已修改、停用或删除时返回空。
ruvia::task<std::optional<LockedRule>> lockRule(ruvia::db_transaction& transaction, const Rule& rule, std::string_view updatedAt) {
    auto query = transaction.repository<RuleEntity>().query_builder();
    selectRule(query, rule, updatedAt);
    // 非有限或无法转换的历史数值按字段忽略，严格实体映射会拒绝整行。
    const auto rows = co_await query.get_raw_many();
    if (rows.empty()) {
        co_return std::nullopt;
    }
    const auto& row = rows.front();
    const auto finiteNumber = [&row](std::size_t column) -> std::optional<double> {
        const auto number = row[column].as<double>();
        return number && std::isfinite(*number) ? number : std::nullopt;
    };
    LockedRule result;
    result.definition.expression = row[0].as<std::string>().value_or(std::string{});
    result.definition.deadband = finiteNumber(1).value_or(0);
    result.definition.revision = row[2].as<std::string>().value_or(std::string{});
    result.definition.limits.lower = finiteNumber(3);
    result.definition.limits.upper = finiteNumber(4);
    result.synced = row[5].as<std::string>();
    co_return result;
}

service::collector::ElementDefinition targetElementFromModel(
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

// 目标要素定义与指令下发使用同一份设备协议配置（含长度、小数位、编码与可写性）；不存在或不可写时拒绝写入。
ruvia::task<Outcome> write(const command::CommandSubmitter& submitter, ruvia::db_transaction& transaction, const Rule& rule, const RuleDefinition& definition, const SourceValue& source, std::string_view frameId, const command::CommandSubmitter::PrefetchedTarget& prefetched, const Models& models, ruvia::stop_token stop) {
    Outcome outcome;
    try {
        const auto expression = ruleExpression(definition.expression);
        const auto model = models.find(rule.targetDeviceId);
        if (model == models.end()) {
            throw std::invalid_argument("目标设备协议配置不可用");
        }
        auto written = targetValue(expression, definition.expression, source, targetElementFromModel(model->second, rule.targetPointId), definition.limits);
        outcome.targetValue = std::move(written.value);
        outcome.clamped = written.clamped;
    } catch (const std::invalid_argument& error) {
        outcome.error = error.what();
        co_return outcome;
    }
    command::CommandSubmission submission{
        .actor = commandActor(rule.id),
        .idempotencyKey = idempotencyKey(rule.id, definition.revision, frameId),
        .deviceId = rule.targetDeviceId,
        .mqttMessageId = {},
        .elements = { { rule.targetPointId, outcome.targetValue } },
    };
    try {
        auto commandIds = co_await submitter.submitInTransaction(transaction, submission, prefetched);
        if (!commandIds.empty()) {
            outcome.commandId = std::move(commandIds.front());
        }
    } catch (const common::HttpError& error) {
        if (stop.stop_requested()) {
            throw;
        }
        // 业务拒绝（目标离线、配置未生效、编译失败等）只记录，等待下一次源值变化，不重试。
        outcome.error = std::string(error.view().message());
    }
    co_return outcome;
}

void recordOutcome(ruvia::db_write_query_builder<RuleEntity>& update, std::string_view ruleId, const SourceValue& source, const Outcome& outcome) {
    update.set(RuleEntity::column<"synced_source">().set(source.text))
        .set(RuleEntity::column<"synced_target">().set(outcome.targetValue.empty() ? Expr::null().cast(Type::text) : Expr::value(outcome.targetValue)))
        .set(RuleEntity::column<"synced_command_id">().set(outcome.commandId.empty() ? Expr::null().cast(Type::uuid) : common::database::uuid(outcome.commandId)))
        .set(RuleEntity::column<"synced_status">().set(outcome.error.empty() ? "SUBMITTED" : "FAILED"))
        .set(RuleEntity::column<"synced_error">().set(outcome.error))
        .set(RuleEntity::column<"synced_clamped">().set(outcome.clamped))
        .set(RuleEntity::column<"synced_at">().set_now())
        .where(RuleEntity::column<"id">() == ruleId);
}

} // namespace

void SynchronizationProcessor::forget(std::string_view deviceId) {
    if (const auto routes = routes_.find(deviceId); routes != routes_.end()) {
        for (const auto& route : routes->second) {
            route->values.forget();
        }
    }
}

ruvia::task<void> SynchronizationProcessor::load(ruvia::db_executor database) {
    if (!stale_) {
        co_return;
    }
    // 先清标记再查询，查询期间到达的变更留给下一批。
    stale_ = false;
    decltype(routes_) routes;
    try {
        auto query = database.repository<RuleEntity>().query_builder("r");
        selectRoutes(query);
        for (auto& row : co_await query.get_many()) {
            Rule rule{ .id = std::move(row).take<"id">(), .sourceDeviceId = std::move(row).take<"source_device_id">(), .sourcePointId = std::move(row).take<"source_point_id">(), .targetDeviceId = std::move(row).take<"target_device_id">(), .targetPointId = std::move(row).take<"target_point_id">() };
            auto& entries = routes[rule.sourceDeviceId];
            entries.push_back(std::make_shared<Route>(std::move(rule), std::move(row).take<"updated_at">(), row.get<"deadband">()));
        }
    } catch (...) {
        stale_ = true;
        throw;
    }
    routes_ = std::move(routes);
}

std::optional<ruvia::json_value> SynchronizationProcessor::capture(std::string_view deviceId, const Points& points, std::span<const message::telemetry::Frame* const> updated, std::vector<Update>& updates) const {
    const auto routes = routes_.find(deviceId);
    if (routes == routes_.end()) {
        return std::nullopt;
    }
    Sources sources;
    for (const auto& route : routes->second) {
        const auto found = points.find(route->rule.sourcePointId);
        if (found == points.end() || std::ranges::find(updated, found->second.frame.get()) == updated.end()) {
            continue;
        }
        auto value = sourceValue(found->second);
        if (!value) {
            continue;
        }
        const auto& frame = found->second.frame->id;
        StoredSource stored;
        stored.set<"revision">(route->updatedAt).set<"frame">(frame).set<"value">(value->text);
        sources.insert_or_assign(route->rule.id, std::move(stored));
        updates.push_back({ deviceId, route->rule.id, { std::move(*value), frame } });
    }
    if (sources.empty()) {
        return std::nullopt;
    }
    return ruvia::json_value::parse(ruvia::to_json(sources)).value();
}

void SynchronizationProcessor::compare(const std::shared_ptr<Route>& route, SourceQueue::Candidate value) {
    const bool queued = route->values.pending();
    route->values.compare(std::move(value.source), value.frameId, route->deadband);
    if (queued != route->values.pending()) {
        if (queued) {
            pending_.erase(route->rule.id);
        } else {
            pending_.insert_or_assign(route->rule.id, route);
        }
    }
}

void SynchronizationProcessor::committed(std::vector<Update>& updates) {
    // 路由只由归属任务在两批之间重载，提交期间通知只标记失效。
    for (auto& update : updates) {
        const auto& routes = routes_.find(update.device)->second;
        const auto route = std::ranges::find_if(routes, [&](const auto& entry) {
            return entry->rule.id == update.rule;
        });
        compare(*route, std::move(update.candidate));
    }
}

ruvia::task<void> SynchronizationProcessor::recover(ruvia::db_executor database, std::function<bool(std::string_view)> owns) {
    co_await load(database);
    std::vector<std::string_view> devices;
    for (const auto& [id, routes] : routes_) {
        if (owns(id)) {
            devices.push_back(id);
        }
    }
    if (devices.empty()) {
        co_return;
    }
    auto query = database.repository<State>().query_builder();
    query.select({ State::column<"device_id">().select(), State::column<"sync_sources">().select() })
        .where(State::column<"device_id">().in(devices))
        .and_where(State::column<"sync_sources">().is_not_null());
    for (const auto& row : co_await query.get_many()) {
        const auto sources = ruvia::parse_json<Sources>(row.get<"sync_sources">()).value();
        for (const auto& route : routes_.at(row.get<"device_id">())) {
            const auto* source = sources.find(route->rule.id);
            if (source && source->get<"revision">().view() == route->updatedAt) {
                compare(route, { sourceValueFromText(source->get<"value">().view()), std::string(source->get<"frame">().view()) });
            }
        }
    }
}

ruvia::task<void> SynchronizationProcessor::submit(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    // 只固定本轮路由，源值等取得规则行锁再取。重载时新路由可替换同 ID 的旧待办。
    std::vector<std::shared_ptr<Route>> work;
    std::vector<std::string_view> targets;
    work.reserve(pending_.size());
    targets.reserve(pending_.size());
    for (const auto& [id, route] : pending_) {
        work.push_back(route);
        targets.push_back(route->rule.targetDeviceId);
    }
    std::ranges::sort(targets);
    targets.erase(std::ranges::unique(targets).begin(), targets.end());
    const auto database = ruvia::db(context);
    Models models;
    auto query = configuration::deviceModelsQuery(database);
    query.and_where(Device::column<"id">("d").in(targets));
    for (auto& model : co_await configuration::loadDeviceModels(database, query)) {
        auto id = model.device.id;
        models.insert_or_assign(std::move(id), std::move(model));
    }
    const command::CommandSubmitter submitter(context, stop);
    for (const auto& route : work) {
        if (stop.stop_requested()) {
            break;
        }
        const auto& rule = route->rule;
        const auto current = [&] {
            const auto it = pending_.find(rule.id);
            return it != pending_.end() && it->second == route;
        };
        if (!current()) {
            continue;
        }
        // 等锁时库中基线也可能变化，期间的新值一律留给锁内比较。
        route->values.forget();
        std::optional<SourceQueue::Candidate> item;
        std::optional<std::string> skipped;
        try {
            const auto prefetched = co_await submitter.prefetchTarget(rule.targetDeviceId);
            co_await database.in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
                (void)co_await transaction.query(infra::database::kDeferFlush);
                auto locked = co_await lockRule(transaction, rule, route->updatedAt);
                if (!current()) {
                    co_return;
                }
                if (!locked) {
                    pending_.erase(rule.id);
                    route->values = {};
                    invalidate();
                    co_return;
                }
                item = route->values.take();
                // 另一实例可能在等锁期间接管设备。取得规则锁后用新语句读取最新已提交候选。
                auto latest = transaction.repository<State>().query_builder();
                latest.select(ruvia::pg_expr::json_get(State::column<"sync_sources">().to_expr(), rule.id).cast(Type::text), "source").where(State::column<"device_id">() == rule.sourceDeviceId);
                const auto stored = co_await latest.get_scalar<std::string>();
                if (!stored) {
                    item.reset();
                    if (!route->values.pending() && current()) {
                        pending_.erase(rule.id);
                    }
                    co_return;
                }
                const auto source = ruvia::parse_json<StoredSource>(*stored).value();
                if (source.get<"revision">().view() != route->updatedAt) {
                    item.reset();
                    if (!route->values.pending() && current()) {
                        pending_.erase(rule.id);
                    }
                    co_return;
                }
                if (source.get<"frame">().view() != item->frameId) {
                    item->source = sourceValueFromText(source.get<"value">().view());
                    item->frameId = source.get<"frame">().view();
                }
                route->deadband = locked->definition.deadband;
                if (!changedBeyondDeadband(locked->synced, item->source, route->deadband)) {
                    skipped = std::move(locked->synced);
                    co_return;
                }
                const auto outcome = co_await write(submitter, transaction, rule, locked->definition, item->source, item->frameId, prefetched, models, stop);
                auto update = transaction.repository<RuleEntity>().update_builder();
                recordOutcome(update, rule.id, item->source, outcome);
                (void)co_await update.execute();
            });
            if (!item) {
                continue;
            }
            if (!skipped) {
                co_await infra::database::flushCommitted(database);
            }
        } catch (...) {
            if (item) {
                route->values.retry(std::move(*item));
            }
            throw;
        }
        route->values.confirm(skipped ? std::move(*skipped) : std::move(item->source.text), route->deadband);
        if (!route->values.pending() && current()) {
            pending_.erase(rule.id);
        }
    }
}

} // namespace service::sync
