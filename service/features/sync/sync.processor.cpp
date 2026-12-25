#include "service/features/sync/sync.processor.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <system_error>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_result.h>
#include <ruvia/task_group.h>

#include "service/common/database/expression.h"
#include "service/common/live/change.port.h"
#include "service/entities/device.entity.h"
#include "service/entities/sync.entity.h"
#include "service/entities/telemetry.entity.h"
#include "service/features/collector/collector.types.h"
#include "service/features/command/command.types.h"
#include "service/features/command/submission/command_submitter.h"
#include "service/features/configuration/configuration.types.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"

namespace service::sync {
namespace {

using Type = ruvia::db_data_type;
using Expr = ruvia::db_expr;
using RuleEntity = service::entities::DataSyncRuleEntity;
using RuleQuery = ruvia::db_query_builder<RuleEntity, ruvia::db_transaction_operations>;
using Device = service::entities::DeviceEntity;
using State = service::entities::TelemetryStateEntity;
RUVIA_MODEL(StoredSource, RUVIA_REQUIRED_FIELD(revision, ruvia::model_string), RUVIA_REQUIRED_FIELD(frame, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::model_string));
using Sources = ruvia::model_map<StoredSource>;

using Clock = SubmissionWindow::Clock;

struct LockedRule final {
    RuleDefinition definition;
    std::optional<std::string> synced;
};

struct Outcome final {
    std::string targetValue;
    bool clamped{};
    std::string commandId;
    std::string idempotencyLock;
    std::string error;
};

void selectRoutes(RuleQuery& query) {
    query.select({ { "id", RuleEntity::column<"id">("r").to_expr().cast(Type::text) }, { "source_device_id", RuleEntity::column<"source_device_id">("r").to_expr().cast(Type::text) }, RuleEntity::column<"source_point_id">("r").select(), { "target_device_id", RuleEntity::column<"target_device_id">("r").to_expr().cast(Type::text) }, RuleEntity::column<"target_point_id">("r").select(), RuleEntity::column<"deadband">("r").select(), RuleEntity::column<"updated_at">("r").select() })
        .join<Device>(ruvia::db_join_type::inner, "s", Device::column<"id">("s") == RuleEntity::column<"source_device_id">("r"))
        .join<Device>(ruvia::db_join_type::inner, "t", Device::column<"id">("t") == RuleEntity::column<"target_device_id">("r"))
        .and_where(RuleEntity::column<"deleted_at">("r").is_null())
        .and_where(RuleEntity::column<"status">("r") == "enabled")
        .and_where(Device::column<"deleted_at">("s").is_null())
        .and_where(Device::column<"status">("s") == "enabled")
        .and_where(Device::column<"deleted_at">("t").is_null());
}

void selectRule(RuleQuery& query, const Rule& rule, std::string_view updatedAt) {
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
    // 即使全部名额都遇到长锁，也要及时还给本地池，让后到的独立目标和采集继续。
    auto pipeline = transaction.pipeline();
    pipeline.query("SELECT set_config('lock_timeout', '500ms', true)");
    pipeline.query(query.query());
    const auto results = co_await pipeline.flush();
    // 非有限或无法转换的历史数值按字段忽略，严格实体映射会拒绝整行。
    const auto& rows = results.back().rows();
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

// 下发按目标设备串行。不同点位允许 A→B、B→A 同时存在，设备行总按 UUID 顺序加锁；
// 源和目标是同一设备时直接取目标锁，避免两个事务从 SHARE 并发升级。
ruvia::task<bool> lockSource(ruvia::db_transaction& transaction, const Rule& rule) {
    auto locks = transaction.pipeline();
    if (rule.targetDeviceId < rule.sourceDeviceId) {
        auto target = transaction.repository<Device>().query_builder();
        target.select({ Device::column<"id">().select() }).where(Device::column<"id">() == rule.targetDeviceId);
        ruvia::pg_query_builder(target).lock({ .mode_ = ruvia::pg_row_lock::no_key_update });
        locks.query(target.query());
    }
    auto source = transaction.repository<Device>().query_builder();
    source.select({ Device::column<"id">().select() })
        .where(common::database::activeId<Device>(rule.sourceDeviceId))
        .and_where(Device::column<"status">() == "enabled");
    if (rule.sourceDeviceId == rule.targetDeviceId) {
        ruvia::pg_query_builder(source).lock({ .mode_ = ruvia::pg_row_lock::no_key_update });
    } else {
        // 共用源设备的不同目标只需共享源锁，与 UUID 的相对大小无关。
        source.lock({ .mode_ = ruvia::db_row_lock::share });
    }
    locks.query(source.query());
    const auto results = co_await locks.flush();
    co_return !results.back().rows().empty();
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
ruvia::task<Outcome> write(const command::CommandSubmitter& submitter, ruvia::db_transaction& transaction, const Rule& rule, const RuleDefinition& definition, const SourceValue& source, std::string_view frameId, const command::CommandSubmitter::PrefetchedTarget& prefetched, ruvia::stop_token stop) {
    Outcome outcome;
    const auto model = co_await submitter.lockTarget(transaction, rule.targetDeviceId);
    if (!model) {
        if (stop.stop_requested()) {
            throw std::system_error(std::make_error_code(std::errc::operation_canceled));
        }
        // 业务拒绝（目标离线、配置未生效、编译失败等）只记录，等待下一次源值变化，不重试。
        outcome.error = model.error().message;
        co_return outcome;
    }
    try {
        const auto expression = ruleExpression(definition.expression);
        auto written = targetValue(expression, definition.expression, source, targetElementFromModel(*model, rule.targetPointId), definition.limits);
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
    auto accepted = co_await submitter.submitInTransaction(transaction, submission, prefetched, &*model);
    if (!accepted) {
        if (stop.stop_requested()) {
            throw std::system_error(std::make_error_code(std::errc::operation_canceled));
        }
        // 业务拒绝（目标离线、配置未生效、编译失败等）只记录，等待下一次源值变化，不重试。
        outcome.error = accepted.error().message;
        co_return outcome;
    }
    outcome.commandId = std::move(accepted->ids.front());
    outcome.idempotencyLock = std::move(accepted->idempotencyLock);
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

ruvia::task<ruvia::entity_rows<State>> readSources(ruvia::db_executor database, const std::vector<std::string_view>& devices) {
    if (devices.empty()) {
        co_return ruvia::entity_rows<State>{};
    }
    auto query = database.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<State>().query_builder();
    query.select({ State::column<"device_id">().select(), State::column<"sync_sources">().select() })
        .where(State::column<"device_id">().in(devices))
        .and_where(State::column<"sync_sources">().is_not_null());
    co_return co_await query.get_many();
}

} // namespace

ruvia::task<std::shared_ptr<const RouteCatalog>> loadRoutes(ruvia::db_transaction& database) {
    auto routes = std::make_shared<RouteCatalog>();
    auto query = database.repository<RuleEntity>().query_builder("r");
    selectRoutes(query);
    for (auto& row : co_await query.get_many()) {
        Rule rule{ .id = std::move(row).take<"id">(), .sourceDeviceId = std::move(row).take<"source_device_id">(), .sourcePointId = std::move(row).take<"source_point_id">(), .targetDeviceId = std::move(row).take<"target_device_id">(), .targetPointId = std::move(row).take<"target_point_id">() };
        auto& entries = (*routes)[rule.sourceDeviceId];
        entries.push_back(std::make_shared<const RouteDefinition>(std::move(rule), std::move(row).take<"updated_at">(), row.get<"deadband">()));
    }
    co_return routes;
}

ruvia::task<StoredSources> loadSources(ruvia::db_executor database, const RouteCatalog& routes) {
    std::vector<std::string_view> devices;
    devices.reserve(routes.size());
    for (const auto& [id, entries] : routes) {
        devices.push_back(id);
    }
    StoredSources sources;
    for (auto& row : co_await readSources(database, devices)) {
        sources.emplace(std::move(row).take<"device_id">(), std::move(row).take<"sync_sources">());
    }
    co_return sources;
}

void SynchronizationProcessor::bind(const std::shared_ptr<const RouteCatalog>& routes) {
    if (routes_ == routes) {
        return;
    }
    if (!active_.empty()) {
        // 同源同版本沿用完整对象，包括已确认的死区基线、最近快照、在途与重试截止。
        LocalRoutes retained;
        for (const auto& [device, entries] : *routes) {
            for (const auto& entry : entries) {
                const auto previous = active_.find(entry->rule.id);
                if (previous != active_.end() && previous->second->definition->rule.sourceDeviceId == device && previous->second->definition->updatedAt == entry->updatedAt) {
                    retained.insert(active_.extract(previous));
                }
            }
        }
        for (const auto& [id, route] : active_) {
            retire(*route);
        }
        active_ = std::move(retained);
    }
    restored_.clear();
    routes_ = routes;
}

std::optional<ruvia::json_value> SynchronizationProcessor::capture(std::string_view deviceId, const Points& points, std::span<const message::telemetry::Frame* const> updated, std::vector<Update>& updates) const {
    const auto routes = routes_->find(deviceId);
    if (routes == routes_->end()) {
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
        if (const auto local = active_.find(route->rule.id); local != active_.end() && local->second->values.recorded(value->text)) {
            continue;
        }
        const auto& frame = found->second.frame->id;
        StoredSource stored;
        stored.set<"revision">(route->updatedAt).set<"frame">(frame).set<"value">(value->text);
        sources.insert_or_assign(route->rule.id, std::move(stored));
        updates.push_back({ route, { std::move(*value), frame } });
    }
    if (sources.empty()) {
        return std::nullopt;
    }
    return ruvia::json_value::parse(ruvia::to_json(sources)).value();
}

void SynchronizationProcessor::compare(const std::shared_ptr<const RouteDefinition>& definition, SourceQueue::Candidate value, SubmissionWindow::Time now) {
    auto& route = active_[definition->rule.id];
    if (!route) {
        route = std::make_shared<Route>(definition, definition->deadband);
    }
    route->values.compare(std::move(value.source), std::move(value.frameId), route->deadband);
    if (window_.update(route->slot, route->values.pending(), now) && wake_) {
        wake_->notify();
    }
}

void SynchronizationProcessor::committed(std::vector<Update>& updates) {
    if (updates.empty()) {
        return;
    }
    // 路由只由归属任务在两批之间重载，提交期间通知只标记失效。
    const auto now = Clock::now();
    for (auto& update : updates) {
        compare(update.route, std::move(update.candidate), now);
    }
}

void SynchronizationProcessor::retire(Route& route) {
    if (window_.update(route.slot, false, {}) && wake_) {
        wake_->notify();
    }
}

void SynchronizationProcessor::forget(std::string_view deviceId) {
    restored_.erase(deviceId);
    const auto found = routes_->find(deviceId);
    if (found == routes_->end()) {
        return;
    }
    for (const auto& route : found->second) {
        // 在途下发仍持有旧对象，重新接入时创建新队列。
        if (const auto local = active_.find(route->rule.id); local != active_.end()) {
            retire(*local->second);
            active_.erase(local);
        }
    }
}

void SynchronizationProcessor::replay(const std::string& deviceId, const std::string& stored) {
    const auto sources = ruvia::parse_json<Sources>(stored).value();
    const auto now = Clock::now();
    for (const auto& route : routes_->at(deviceId)) {
        const auto* source = sources.find(route->rule.id);
        if (source && source->get<"revision">().view() == route->updatedAt) {
            compare(route, { sourceValueFromText(source->get<"value">().view()), std::string(source->get<"frame">().view()) }, now);
        }
    }
}

void SynchronizationProcessor::restore(const std::string& deviceId, const std::string& sources) {
    if (const auto it = routes_->find(deviceId); it != routes_->end()) {
        // 键借用只读目录。首次到期或上报不重读；交接、重载或后续重试仍从库中恢复。
        restored_.insert(it->first);
        if (!sources.empty()) {
            replay(deviceId, sources);
        }
    }
}

ruvia::task<void> SynchronizationProcessor::recover(ruvia::db_executor database, std::span<const std::string_view> ids) {
    std::vector<std::string_view> devices;
    for (const auto id : ids) {
        if (!restored_.erase(id) && routes_->contains(id)) {
            devices.push_back(id);
        }
    }
    if (devices.empty()) {
        co_return;
    }
    for (const auto& row : co_await readSources(database, devices)) {
        replay(row.get<"device_id">(), row.get<"sync_sources">());
    }
}

bool SynchronizationProcessor::current(const Route& route) const {
    const auto it = active_.find(route.definition->rule.id);
    return it != active_.end() && it->second.get() == &route;
}

ruvia::task<bool> SynchronizationProcessor::submitOne(ruvia::web_worker_context& context, Route& route, ruvia::stop_token stop) {
    const auto& rule = route.definition->rule;
    const command::CommandSubmitter submitter(context, stop);
    const auto database = ruvia::db(context).with_options({ .stop_token_ = stop });
    std::optional<SourceQueue::Candidate> item;
    std::optional<std::string> skipped;
    Outcome outcome;
    bool prepared = false;
    bool uncertain = false;
    try {
        const std::string_view target[]{ rule.targetDeviceId };
        const auto prefetched = co_await submitter.prefetchTargets(target);
        if (stop.stop_requested() || !current(route)) {
            co_return false;
        }
        co_await database.in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            auto locked = co_await lockRule(transaction, rule, route.definition->updatedAt);
            if (!current(route)) {
                co_return;
            }
            if (!locked) {
                route.values = {};
                co_return;
            }
            item = route.values.take();
            route.deadband = locked->definition.deadband;
            if (!changedBeyondDeadband(locked->synced, item->source, route.deadband)) {
                skipped = std::move(locked->synced);
                co_return;
            }
            const bool valid = co_await lockSource(transaction, rule);
            if (!current(route)) {
                co_return;
            }
            if (!valid) {
                route.values = {};
                item.reset();
                co_return;
            }
            outcome = co_await write(submitter, transaction, rule, locked->definition, item->source, item->frameId, prefetched.front(), stop);
            auto update = transaction.repository<RuleEntity>().update_builder();
            recordOutcome(update, rule.id, item->source, outcome);
            (void)co_await update.execute();
            prepared = true;
        });
    } catch (const std::system_error& error) {
        if (item && current(route)) {
            route.values.retry(std::move(*item));
        }
        if (!stop.stop_requested()) {
            LOG_WARN << "sync submission failed: rule=" << rule.id << " target=" << rule.targetDeviceId << " error=" << error.what();
        }
        if (!prepared || !infra::database::commitUncertain(std::current_exception())) {
            co_return true;
        }
        uncertain = true;
    }
    if (uncertain) {
        // 只有原事务结束后页面才能读到实际基线。命令复查仍按原幂等键去重。
        if (co_await infra::database::awaitSettlement(infra::database::onRow<RuleEntity>(context, rule.id))) {
            if (!outcome.commandId.empty()) {
                submitter.uncertain(std::move(outcome.commandId), std::move(outcome.idempotencyLock));
            }
            common::changed(context, message::live::topic::kSync, rule.id);
        }
        co_return true;
    }
    if (item && current(route)) {
        route.values.confirm(skipped ? std::move(*skipped) : std::move(item->source.text), route.deadband);
    }
    if (!outcome.commandId.empty()) {
        submitter.announce(outcome.commandId, rule.targetDeviceId);
    }
    if (prepared) {
        common::changed(context, message::live::topic::kSync, rule.id);
    }
    co_return false;
}

ruvia::task<void> SynchronizationProcessor::submit(ruvia::web_worker_context& context, infra::WakeLatch& wake, ruvia::stop_token stop) {
    ruvia::task_group tasks(context.worker());
    const ruvia::stop_group lifetime({ stop, tasks.token() });
    const auto token = lifetime.token();
    const auto attempt = [&](std::shared_ptr<Route> route) -> ruvia::task<void> {
        try {
            const bool retry = co_await submitOne(context, *route, token);
            window_.finish(route->slot, current(*route) && route->values.pending(), retry, Clock::now());
            wake.notify();
        } catch (...) {
            tasks.request_stop();
            throw;
        }
    };

    std::exception_ptr failure;
    wake_ = &wake;
    try {
        while (!token.stop_requested()) {
            const auto next = window_.take(Clock::now());
            if (next.rule) {
                const auto& route = active_.at(next.rule->id);
                // 预取和等锁期间的回落也须保留，由规则行内的实际基线裁决。
                route->values.forget();
                tasks.spawn(attempt(route));
                continue;
            }
            ruvia::operation_options options{ .stop_token_ = token };
            if (next.deadline) {
                options.timeout_.emplace(*next.deadline);
            }
            const auto status = co_await wake.wait(std::move(options));
            if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
                break;
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }
    wake_ = nullptr;
    tasks.request_stop();
    co_await tasks.join();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::sync
