#include "service/modules/sync/sync.service.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <exception>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/telemetry/derived_point.h"
#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/entities/command.entity.h"
#include "service/entities/device.entity.h"
#include "service/entities/protocol.entity.h"
#include "service/entities/sync.entity.h"
#include "service/entities/telemetry.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.types.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_scope_query.service.h"
#include "service/modules/sync/sync.entity.h"
#include "service/modules/sync/sync.error.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/expression.h"
#include "service/utils/text.h"

namespace service::sync {

namespace {

using Expr = ruvia::db_expr;
using State = service::entities::TelemetryStateEntity;
using Type = ruvia::db_data_type;
using Rule = service::entities::DataSyncRuleEntity;
using Device = service::entities::DeviceEntity;

struct NormalizedRule {
    std::string name;
    std::string sourceDeviceId;
    std::string sourcePointId;
    std::string targetDeviceId;
    std::string targetPointId;
    std::string expression;
    double deadband{};
    std::optional<double> lowerLimit;
    std::optional<double> upperLimit;
    std::string status;
};

ruvia::task<service::common::Result<message::telemetry::LiveBatch>> readLive(service::middleware::RequestContext& c, std::span<const std::string_view> ids) {
    const auto& port = c.worker_state<common::TelemetryPort>();
    if (!port) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "Telemetry port is not registered", 503);
    }
    co_return co_await port.readLive(c.connection(), ids);
}

// 每个派生点的同设备输入点位。
using DerivedInputs = std::map<std::string, std::vector<std::string>, std::less<>>;

ruvia::db_expr limitValue(const std::optional<double>& limit) {
    return limit ? ruvia::db_expr::value(*limit).cast(Type::double_) : ruvia::db_expr::null().cast(Type::double_);
}

service::common::Result<void> validateExpression(std::string_view text) {
    try {
        const service::utils::Expression expression(text);
        if (expression.variables().size() != 1 || expression.variables().front() != "x") {
            return service::common::err(kSyncExpressionInvalid, "公式必须且只能引用变量 x", 400);
        }
    } catch (const std::invalid_argument& error) {
        return service::common::err(kSyncExpressionInvalid, error.what(), 400);
    }
    return {};
}

template <typename Database>
ruvia::task<service::common::Result<std::map<std::string, DerivedInputs, std::less<>>>> derivedPoints(Database&& database, const std::set<std::string, std::less<>>& deviceIds) {
    using Model = service::entities::ProtocolConfigEntity;
    using IoSource = service::entities::ExternalIoSourceEntity;
    const auto derivedArray = [](const ruvia::db_expr& config) {
        const auto points = ruvia::pg_expr::json_get(config, "derivedPoints");
        return ruvia::db_expr::case_when({ { ruvia::db_expr::call("jsonb_typeof", { points }) == "array", points } }, ruvia::db_expr::value("[]").cast(Type::jsonb));
    };
    const std::vector<std::string_view> ids(deviceIds.begin(), deviceIds.end());
    const auto combined = ruvia::pg_expr::json_concat(
        ruvia::pg_expr::json_concat(derivedArray(Model::column<"config">("p").to_expr()), derivedArray(Model::column<"config">("io").to_expr())),
        derivedArray(IoSource::column<"derived_config">("s").to_expr())
    );
    auto builder = database.template repository<Device>().query_builder("d");
    builder.select({ { "id", Device::column<"id">("d").to_expr().cast(Type::text) }, { "derived", ruvia::pg_expr::jsonb_build_object({ ruvia::db_expr::value("derivedPoints").cast(Type::text), combined }).cast(Type::text) } })
        .template join<Model>(ruvia::db_join_type::left, "p", Model::column<"id">("p") == Device::column<"protocol_config_id">("d"))
        .template join<IoSource>(ruvia::db_join_type::left, "s", IoSource::column<"device_id">("s") == Device::column<"id">("d"))
        .template join<Model>(ruvia::db_join_type::left, "io", Model::column<"id">("io") == IoSource::column<"protocol_config_id">("s"))
        .where(Device::column<"id">("d").in(ids));
    std::map<std::string, DerivedInputs, std::less<>> result;
    for (auto& row : co_await builder.template get_many<entities::DerivedPointConfig>()) {
        const std::string_view text = row.template get<"derived">();
        const auto parsed = ruvia::parse_json<service::common::DerivedElements>(text);
        if (!parsed) {
            co_return service::common::err(kSyncPointInvalid, "设备派生点配置无效", 400);
        }
        auto& inputs = result[std::move(row).template take<"id">()];
        const auto& points = parsed->get<"derivedPoints">();
        if (!points) {
            continue;
        }
        for (const auto& point : *points) {
            if (!point.get<"id">()) {
                continue;
            }
            auto& entry = inputs[std::string(point.get<"id">()->view())];
            if (point.get<"inputs">()) {
                for (const auto& input : *point.get<"inputs">()) {
                    if (input.get<"pointId">()) {
                        entry.emplace_back(input.get<"pointId">()->view());
                    }
                }
            }
        }
    }
    co_return result;
}

ruvia::task<service::common::Result<std::vector<std::string>>> pointNames(service::middleware::RequestContext& c, const std::vector<std::pair<std::string, std::string>>& points) {
    std::vector<std::string> names;
    names.reserve(points.size());
    if (points.empty()) {
        co_return names;
    }
    std::vector<std::string_view> ids;
    ids.reserve(points.size());
    for (const auto& point : points) {
        ids.push_back(point.first);
    }
    const auto snapshotsResult = co_await readLive(c, ids);
    if (!snapshotsResult) {
        co_return service::common::err(snapshotsResult.error());
    }
    const auto& snapshots = *snapshotsResult;
    for (std::size_t index = 0; index < points.size(); ++index) {
        const auto& id = points[index].second;
        const auto* point = snapshots[index] ? snapshots[index]->find(id) : nullptr;
        names.emplace_back(point ? point->name() : id);
    }
    co_return names;
}

ruvia::task<service::common::Result<void>> requireAccess(service::middleware::RequestContext& c, std::string_view sourceDeviceId, std::string_view targetDeviceId, bool requireCommand) {
    if (auto allowed = co_await service::device::DeviceAccessService::require(c, sourceDeviceId, service::device::DeviceAccessLevel::view); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    if (requireCommand) {
        co_return co_await service::device::DeviceAccessService::requireCommand(c, targetDeviceId, "目标设备未开启远程控制或当前账号无下发权限");
    }
    co_return co_await service::device::DeviceAccessService::require(c, targetDeviceId, service::device::DeviceAccessLevel::operate);
}

ruvia::task<service::common::Result<NormalizedRule>> validated(service::middleware::RequestContext& c, const SyncRuleInput& input) {
    NormalizedRule rule{
        .name = service::utils::trim(input.get<"name">().view()),
        .sourceDeviceId = ruvia::uuid{ input.get<"sourceDeviceId">().view() }.to_string(),
        .sourcePointId = std::string(input.get<"sourcePointId">().view()),
        .targetDeviceId = ruvia::uuid{ input.get<"targetDeviceId">().view() }.to_string(),
        .targetPointId = std::string(input.get<"targetPointId">().view()),
        .expression = service::utils::trim(input.get<"expression">().view()),
        .deadband = input.get<"deadband">().value_or(0.0),
        .lowerLimit = input.get<"lowerLimit">(),
        .upperLimit = input.get<"upperLimit">(),
        .status = std::string(input.get<"status">().view()),
    };
    if (rule.expression.empty()) {
        rule.expression = "x";
    }
    if (!std::isfinite(rule.deadband) || rule.deadband < 0) {
        co_return service::common::err(kSyncValidationError, "死区必须是不小于 0 的有限数值", 400);
    }
    if ((rule.lowerLimit && !std::isfinite(*rule.lowerLimit)) || (rule.upperLimit && !std::isfinite(*rule.upperLimit))) {
        co_return service::common::err(kSyncValidationError, "写入上下限必须是有限数值", 400);
    }
    if (rule.lowerLimit && rule.upperLimit && *rule.lowerLimit > *rule.upperLimit) {
        co_return service::common::err(kSyncValidationError, "写入下限不能大于上限", 400);
    }
    if (rule.sourceDeviceId == rule.targetDeviceId && rule.sourcePointId == rule.targetPointId) {
        co_return service::common::err(kSyncPointInvalid, "源点位与目标点位不能相同", 400);
    }
    if (auto expressionResult = validateExpression(rule.expression); !expressionResult) {
        co_return service::common::err(std::move(expressionResult.error()));
    }
    if (auto allowed = co_await requireAccess(c, rule.sourceDeviceId, rule.targetDeviceId, rule.status == "enabled"); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    const std::string_view ids[]{ rule.sourceDeviceId, rule.targetDeviceId };
    const auto snapshotsResult = co_await readLive(c, ids);
    if (!snapshotsResult) {
        co_return service::common::err(snapshotsResult.error());
    }
    const auto& snapshots = *snapshotsResult;
    if (!snapshots[0] || !snapshots[0]->find(rule.sourcePointId)) {
        co_return service::common::err(kSyncPointInvalid, "源点位不在源设备点位目录中", 400);
    }
    const auto* target = snapshots[1] ? snapshots[1]->find(rule.targetPointId) : nullptr;
    if (!target || !target->writable || target->derived) {
        co_return service::common::err(kSyncPointInvalid, "目标点位必须是目标设备的可写原生点位", 400);
    }
    co_return rule;
}

ruvia::task<service::common::Result<Rule>> requireRule(middleware::RequestContext& c, std::string_view id, std::string_view action) {
    auto builder = db(c).repository<Rule>().query_builder();
    builder.select({ Rule::column<"id">().select(), Rule::column<"source_device_id">().select(), Rule::column<"target_device_id">().select(), Rule::column<"source_point_id">().select(), Rule::column<"target_point_id">().select(), Rule::column<"expression">().select(), Rule::column<"deadband">().select(), Rule::column<"lower_limit">().select(), Rule::column<"upper_limit">().select(), Rule::column<"status">().select(), { "updated_at", Rule::column<"updated_at">().to_expr().cast(Type::text) } })
        .where(common::database::activeId<Rule>(id));
    auto rule = co_await builder.get_first();
    if (!rule) {
        co_return service::common::err(kSyncRuleMissing, "同步规则不存在", 404);
    }
    const auto aclActorResult = co_await auth::ResourceAcl::loadActor(c, c.userId);
    if (!aclActorResult) {
        co_return service::common::err(aclActorResult.error());
    }
    const auto& aclActor = *aclActorResult;
    if (!aclActor.superadmin && !co_await auth::ResourceAcl::hasAccess(c, aclActor, "sync_task", id, action)) {
        if (auto allowed = co_await requireAccess(c, rule->get<"source_device_id">(), rule->get<"target_device_id">(), false); !allowed) {
            co_return service::common::err(std::move(allowed.error()));
        }
    }
    co_return std::move(*rule);
}

bool definitionChanged(const Rule& old, const NormalizedRule& rule) {
    return old.get<"source_device_id">() != rule.sourceDeviceId || old.get<"source_point_id">() != rule.sourcePointId ||
        old.get<"target_device_id">() != rule.targetDeviceId || old.get<"target_point_id">() != rule.targetPointId ||
        old.get<"expression">() != rule.expression || old.get<"deadband">() != rule.deadband || old.get<"status">() != rule.status ||
        old.has_value<"lower_limit">() != rule.lowerLimit.has_value() || (rule.lowerLimit && old.get<"lower_limit">() != *rule.lowerLimit) ||
        old.has_value<"upper_limit">() != rule.upperLimit.has_value() || (rule.upperLimit && old.get<"upper_limit">() != *rule.upperLimit);
}

ruvia::db_predicate authorizedVersion(const Rule& rule) {
    return common::database::activeId<Rule>(rule.get<"id">()) &&
        (Rule::column<"updated_at">().to_expr() == Expr::value(rule.get<"updated_at">()).cast(Type::timestamp_tz));
}

ruvia::task<void> forgetSource(ruvia::db_transaction& transaction, const Rule& old) {
    // 与采集的首次 INSERT 也要互斥。冲突时即使没有该键，WHERE 仍会锁住这台设备的快照。
    const auto& id = old.get<"id">();
    const auto current = State::column<"sync_sources">(State::table_name()).to_expr();
    const std::array<ruvia::borrowed_text, 1> key{ "device_id" };
    const std::array updates{
        State::column<"sync_sources">().set(Expr::null_if(ruvia::pg_expr::json_delete(current, id), Expr::value("{}").cast(Type::jsonb)))
    };
    State state;
    state.set<"device_id">(old.get<"source_device_id">());
    auto prune = transaction.repository<State>().insert_builder();
    prune.values(state).on_conflict(ruvia::db_do_update{ ruvia::db_conflict_columns{ key }, { .update_set_ = updates, .update_where_ = ruvia::pg_expr::json_has_key(current, id) } });
    (void)co_await prune.execute();
}

void notify(middleware::RequestContext& c, std::string_view id, std::string_view previous, std::string_view next) {
    if (!previous.empty() && !next.empty() && previous != next) {
        common::policiesChanged(c, message::live::topic::kSync, std::string(previous).append(",").append(next));
    } else if (!previous.empty() || !next.empty()) {
        common::policiesChanged(c, message::live::topic::kSync, previous.empty() ? next : previous);
    }
    common::changed(c, message::live::topic::kSync, id);
}

ruvia::task<service::common::Result<void>> ensureConsistent(ruvia::db_transaction& transaction, const NormalizedRule& rule, std::optional<std::string_view> excluded) {
    co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kDataSyncRuleWrite);
    auto names = transaction.repository<Rule>().query_builder();
    names.where(Rule::column<"name">().to_expr() == ruvia::db_expr::value(rule.name))
        .and_where(Rule::column<"deleted_at">().is_null());
    if (excluded) {
        names.and_where(Rule::column<"id">().to_expr() != ruvia::db_expr::value(*excluded).cast(Type::uuid));
    }
    if (co_await names.get_exists()) {
        co_return service::common::err(kSyncRuleNameTaken, "同步规则名称已存在", 409);
    }
    if (rule.status != "enabled") {
        co_return service::common::Result<void>{};
    }
    auto enabled = transaction.repository<Rule>().query_builder();
    enabled.select({ { "source_device_id", Rule::column<"source_device_id">().to_expr().cast(Type::text) }, Rule::column<"source_point_id">().select(), { "target_device_id", Rule::column<"target_device_id">().to_expr().cast(Type::text) }, Rule::column<"target_point_id">().select() })
        .where(Rule::column<"deleted_at">().is_null())
        .and_where(Rule::column<"status">().to_expr().cast(Type::text) == "enabled");
    if (excluded) {
        enabled.and_where(Rule::column<"id">().to_expr() != ruvia::db_expr::value(*excluded).cast(Type::uuid));
    }
    SyncPropagationGraph graph;
    std::set<std::string, std::less<>> sourceDevices{ rule.sourceDeviceId };
    for (auto& row : co_await enabled.get_many()) {
        sourceDevices.insert(row.get<"source_device_id">());
        graph.ruleTargets[{ std::move(row).take<"source_device_id">(), std::move(row).take<"source_point_id">() }].push_back({ std::move(row).take<"target_device_id">(), std::move(row).take<"target_point_id">() });
    }
    const auto derivedResult = co_await derivedPoints(transaction, sourceDevices);
    if (!derivedResult) {
        co_return service::common::err(derivedResult.error());
    }
    for (const auto& [deviceId, derived] : *derivedResult) {
        for (const auto& [derivedId, inputs] : derived) {
            for (const auto& input : inputs) {
                graph.derivedDependents[{ deviceId, input }].push_back({ deviceId, derivedId });
            }
        }
    }
    if (graph.reaches({ rule.targetDeviceId, rule.targetPointId }, { rule.sourceDeviceId, rule.sourcePointId })) {
        co_return service::common::err(kSyncRuleCycle, "规则之间形成同步回路：目标点位的变化最终会回写源点位", 409);
    }
    co_return service::common::Result<void>{};
}

void visibleRules(auto& builder, const service::device::DeviceActor& actor, const service::auth::AclActor& aclActor, const SyncListQuery& parameters) {
    builder.template join<Device>(ruvia::db_join_type::inner, "sd", Device::column<"id">("sd") == Rule::column<"source_device_id">("r"))
        .template join<Device>(ruvia::db_join_type::inner, "td", Device::column<"id">("td") == Rule::column<"target_device_id">("r"))
        .and_where(Device::column<"deleted_at">("sd").is_null())
        .and_where(Device::column<"deleted_at">("td").is_null())
        .and_where(Rule::column<"deleted_at">("r").to_expr().is_null());
    if (!aclActor.superadmin) {
        builder.with("rule_devices", service::device::DeviceScopeQuery::visibleIds(actor));
        ruvia::db_query visible;
        visible.select(ruvia::db_expr::column("id")).from("rule_devices");
        const auto deviceScope = Rule::column<"source_device_id">("r").in(visible) && Rule::column<"target_device_id">("r").in(visible);
        const auto ruleGrant = ruvia::db_expr::binary(
                                   Rule::column<"id">("r").to_expr().cast(Type::text),
                                   ruvia::db_binary_operator::in,
                                   ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "sync_task", "read"))
        )
                                   .is_true();
        builder.and_where(deviceScope || ruleGrant);
    }
    if (const auto& keyword = parameters.get<"keyword">()) {
        const auto term = service::utils::trim(keyword->view());
        if (!term.empty()) {
            builder.and_where(ruvia::pg_column<Rule, "name">("r").ilike("%" + term + "%"));
        }
    }
}

auto rulePageQuery(service::middleware::RequestContext& c, const service::device::DeviceActor& actor, const service::auth::AclActor& aclActor, const SyncListQuery& parameters, std::int64_t page, std::int64_t pageSize) {
    using Operation = service::entities::CommandOperationEntity;
    auto builder = db(c).repository<Rule>().query_builder("r");
    const auto timestamp = [](const ruvia::db_expr& value) {
        return ruvia::db_expr::call("iot_utc_timestamp", { value });
    };
    builder.select({ { "id", Rule::column<"id">("r").to_expr().cast(Type::text) }, Rule::column<"name">("r").select(), { "source_device_id", Rule::column<"source_device_id">("r").to_expr().cast(Type::text) }, Device::column<"name">("sd").as("source_device_name"), Rule::column<"source_point_id">("r").select(), { "target_device_id", Rule::column<"target_device_id">("r").to_expr().cast(Type::text) }, Device::column<"name">("td").as("target_device_name"), Rule::column<"target_point_id">("r").select(), Rule::column<"expression">("r").select(), Rule::column<"deadband">("r").select(), { "status", Rule::column<"status">("r").to_expr().cast(Type::text) }, { "created_at", timestamp(Rule::column<"created_at">("r").to_expr()) }, { "updated_at", timestamp(Rule::column<"updated_at">("r").to_expr()) }, Rule::column<"synced_source">("r").select(), Rule::column<"synced_target">("r").select(), { "synced_at", timestamp(Rule::column<"synced_at">("r").to_expr()) }, Rule::column<"synced_status">("r").select(), Rule::column<"synced_error">("r").select(), { "command_id", Rule::column<"synced_command_id">("r").to_expr().cast(Type::text) }, Operation::column<"status">("co").as("command_status"), Operation::column<"reason">("co").as("command_reason"), { "total", ruvia::db_expr::count().over(ruvia::db_window_options{}) }, Rule::column<"lower_limit">("r").select(), Rule::column<"upper_limit">("r").select(), Rule::column<"synced_clamped">("r").select() })
        .join<Operation>(ruvia::db_join_type::left, "co", Operation::column<"id">("co") == Rule::column<"synced_command_id">("r"));
    visibleRules(builder, actor, aclActor, parameters);
    builder.order_by(Rule::column<"created_at">("r").desc())
        .add_order_by(Rule::column<"id">("r").desc())
        .limit(static_cast<std::uint64_t>(pageSize))
        .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
    return builder;
}

ruvia::task<std::int64_t> visibleCount(service::middleware::RequestContext& c, const service::device::DeviceActor& actor, const service::auth::AclActor& aclActor, const SyncListQuery& parameters) {
    auto builder = db(c).repository<Rule>().query_builder("r");
    builder.select({ { "total", ruvia::db_expr::count() } });
    visibleRules(builder, actor, aclActor, parameters);
    co_return (co_await builder.get_scalar<std::int64_t>()).value_or(0);
}

} // namespace

ruvia::task<service::common::Result<SyncRulePageDto>> SyncRuleService::list(service::middleware::RequestContext& c, const SyncListQuery& parameters) {
    const auto page = parameters.get<"page">();
    const auto pageSize = parameters.get<"pageSize">();
    if (page > INT64_MAX / pageSize) {
        co_return service::common::err(kSyncValidationError, "分页超出范围", 400);
    }
    const auto actorResult = co_await service::device::DeviceAccessService::actor(c);
    if (!actorResult) {
        co_return service::common::err(actorResult.error());
    }
    const auto& actor = *actorResult;
    const auto aclActorResult = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!aclActorResult) {
        co_return service::common::err(aclActorResult.error());
    }
    const auto& aclActor = *aclActorResult;
    auto builder = rulePageQuery(c, actor, aclActor, parameters, page, pageSize);
    const auto rows = co_await builder.get_many<entities::RulePageRow>();

    std::vector<std::pair<std::string, std::string>> points;
    points.reserve(rows.size() * 2);
    for (const auto& row : rows) {
        points.emplace_back(row.get<"source_device_id">(), row.get<"source_point_id">());
        points.emplace_back(row.get<"target_device_id">(), row.get<"target_point_id">());
    }
    const auto namesResult = co_await pointNames(c, points);
    if (!namesResult) {
        co_return service::common::err(namesResult.error());
    }
    const auto& names = *namesResult;

    ruvia::model_boxed_array<SyncRuleDto> list;
    std::int64_t total = rows.empty() ? 0 : rows.front().get<"total">();
    for (std::size_t index = 0; index < rows.size(); ++index) {
        const auto& row = rows[index];
        auto& item = list.emplace_back();
        item.set<"id">(row.get<"id">())
            .set<"name">(row.get<"name">())
            .set<"sourceDeviceId">(row.get<"source_device_id">())
            .set<"sourceDeviceName">(row.get<"source_device_name">())
            .set<"sourcePointId">(row.get<"source_point_id">())
            .set<"sourcePointName">(names[index * 2])
            .set<"targetDeviceId">(row.get<"target_device_id">())
            .set<"targetDeviceName">(row.get<"target_device_name">())
            .set<"targetPointId">(row.get<"target_point_id">())
            .set<"targetPointName">(names[index * 2 + 1])
            .set<"expression">(row.get<"expression">())
            .set<"deadband">(row.get<"deadband">())
            .set<"status">(row.get<"status">())
            .set<"createdAt">(row.get<"created_at">())
            .set<"updatedAt">(row.get<"updated_at">())
            .set<"syncStatus">(row.get<"synced_status">())
            .set<"syncError">(row.get<"synced_error">())
            .set<"clamped">(row.get<"synced_clamped">());
        if (row.has_value<"lower_limit">()) {
            item.set<"lowerLimit">(row.get<"lower_limit">());
        }
        if (row.has_value<"upper_limit">()) {
            item.set<"upperLimit">(row.get<"upper_limit">());
        }
        if (row.has_value<"synced_source">()) {
            item.set<"lastSourceValue">(row.get<"synced_source">());
        }
        if (row.has_value<"synced_target">()) {
            item.set<"lastTargetValue">(row.get<"synced_target">());
        }
        if (row.has_value<"synced_at">()) {
            item.set<"lastSyncedAt">(row.get<"synced_at">());
        }
        if (row.has_value<"command_id">()) {
            item.set<"commandId">(row.get<"command_id">());
        }
        if (row.has_value<"command_status">()) {
            item.set<"commandStatus">(row.get<"command_status">());
        }
        if (row.has_value<"command_reason">()) {
            item.set<"commandReason">(row.get<"command_reason">());
        }
    }
    if (rows.empty() && page > 1) {
        total = co_await visibleCount(c, actor, aclActor, parameters);
    }
    SyncRulePageDto result;
    result.set<"list">(std::move(list))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">((total + pageSize - 1) / pageSize);
    co_return result;
}

ruvia::task<service::common::Result<ruvia::model_boxed_array<SyncPointDto>>> SyncRuleService::points(service::middleware::RequestContext& c, std::string_view deviceId) {
    if (auto allowed = co_await service::device::DeviceAccessService::require(c, deviceId, service::device::DeviceAccessLevel::view); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    const std::string_view ids[]{ deviceId };
    const auto snapshotsResult = co_await readLive(c, ids);
    if (!snapshotsResult) {
        co_return service::common::err(snapshotsResult.error());
    }
    const auto& snapshots = *snapshotsResult;
    ruvia::model_boxed_array<SyncPointDto> result;
    const auto& device = snapshots.front();
    if (!device) {
        co_return result;
    }
    result.reserve(device->points.size());
    for (const auto& point : device->points) {
        result.emplace_back()
            .set<"id">(point.id)
            .set<"name">(point.name())
            .set<"kind">(point.derived ? "derived" : "native")
            .set<"dataType">(point.dataType())
            .set<"unit">(point.unit())
            .set<"writable">(!point.derived && point.writable);
    }
    co_return result;
}

ruvia::task<service::common::Result<void>> SyncRuleService::create(service::middleware::RequestContext& c, const SyncRuleInput& input) {
    auto ruleResult = co_await validated(c, input);
    if (!ruleResult) {
        co_return service::common::err(std::move(ruleResult.error()));
    }
    const auto& rule = *ruleResult;
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    co_return co_await infra::database::commitAndNotify(infra::database::onRow<Device>(c, rule.sourceDeviceId), [&](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<void>> {
        if (auto consistent = co_await ensureConsistent(transaction, rule, std::nullopt); !consistent) {
            co_return consistent;
        }
        const std::array<std::string_view, 12> columns{ Rule::column_name<"id">(), Rule::column_name<"name">(), Rule::column_name<"source_device_id">(), Rule::column_name<"source_point_id">(), Rule::column_name<"target_device_id">(), Rule::column_name<"target_point_id">(), Rule::column_name<"expression">(), Rule::column_name<"deadband">(), Rule::column_name<"lower_limit">(), Rule::column_name<"upper_limit">(), Rule::column_name<"status">(), Rule::column_name<"created_by">() };
        ruvia::db_values_builder values(columns);
        values.row({ ruvia::db_expr::value(id).cast(Type::uuid), ruvia::db_expr::value(rule.name), ruvia::db_expr::value(rule.sourceDeviceId).cast(Type::uuid), ruvia::db_expr::value(rule.sourcePointId), ruvia::db_expr::value(rule.targetDeviceId).cast(Type::uuid), ruvia::db_expr::value(rule.targetPointId), ruvia::db_expr::value(rule.expression), ruvia::db_expr::value(rule.deadband).cast(Type::double_), limitValue(rule.lowerLimit), limitValue(rule.upperLimit), ruvia::db_expr::value(rule.status).cast({ .custom_name_ = "status_enum" }), ruvia::db_expr::value(c.userId).cast(Type::uuid) });
        auto insert = transaction.repository<Rule>().insert_builder();
        insert.insert_from(columns, values.query());
        (void)co_await insert.execute();
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "sync_task",
            id
        );
        co_return service::common::Result<void>{};
    },
                                                        [&] {
                                                            common::changed(c, message::live::topic::kAuth);
                                                            notify(c, id, {}, rule.status == "enabled" ? std::string_view(rule.sourceDeviceId) : std::string_view{});
                                                        });
}

ruvia::task<service::common::Result<void>> SyncRuleService::update(service::middleware::RequestContext& c, std::string_view id, const SyncRuleInput& input) {
    auto existingResult = co_await requireRule(c, id, "write");
    if (!existingResult) {
        co_return service::common::err(std::move(existingResult.error()));
    }
    const auto& existing = *existingResult;
    auto ruleResult = co_await validated(c, input);
    if (!ruleResult) {
        co_return service::common::err(std::move(ruleResult.error()));
    }
    const auto& rule = *ruleResult;
    const bool changed = definitionChanged(existing, rule);
    co_return co_await infra::database::commitAndNotify(infra::database::onRow<Rule>(c, id), [&](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<void>> {
        if (auto consistent = co_await ensureConsistent(transaction, rule, id); !consistent) {
            co_return consistent;
        }
        auto updateBuilder = transaction.repository<Rule>().update_builder();
        updateBuilder.set(Rule::column<"name">().set(rule.name)).where(authorizedVersion(existing));
        // 名称仅供展示，不能擦除死区基线或使正在提交的版本失效。
        if (changed) {
            updateBuilder.set(Rule::column<"source_device_id">().set(ruvia::db_expr::value(rule.sourceDeviceId).cast(Type::uuid)))
                .set(Rule::column<"source_point_id">().set(rule.sourcePointId))
                .set(Rule::column<"target_device_id">().set(ruvia::db_expr::value(rule.targetDeviceId).cast(Type::uuid)))
                .set(Rule::column<"target_point_id">().set(rule.targetPointId))
                .set(Rule::column<"expression">().set(rule.expression))
                .set(Rule::column<"deadband">().set(ruvia::db_expr::value(rule.deadband).cast(Type::double_)))
                .set(Rule::column<"lower_limit">().set(limitValue(rule.lowerLimit)))
                .set(Rule::column<"upper_limit">().set(limitValue(rule.upperLimit)))
                .set(Rule::column<"status">().set(ruvia::db_expr::value(rule.status).cast({ .custom_name_ = "status_enum" })))
                // 规则变更后重新比较，首个有效样本即下发。
                .set(Rule::column<"synced_source">().set(ruvia::db_expr::null().cast(Type::text)))
                .set(Rule::column<"synced_target">().set(ruvia::db_expr::null().cast(Type::text)))
                .set(Rule::column<"synced_status">().set("IDLE"))
                .set(Rule::column<"synced_error">().set(""))
                .set(Rule::column<"synced_clamped">().set(false))
                .set(Rule::column<"synced_command_id">().set(ruvia::db_expr::null().cast(Type::uuid)))
                .set(Rule::column<"synced_at">().set(ruvia::db_expr::null().cast(Type::timestamp_tz)))
                .set(Rule::column<"updated_at">().set(ruvia::pg_expr::clock_timestamp()));
        }
        if ((co_await updateBuilder.execute()).affected_rows() == 0) {
            co_return service::common::err(kSyncRuleMissing, "同步规则不存在或已变更", 404);
        }
        if (changed) {
            co_await forgetSource(transaction, existing);
        }
        co_return service::common::Result<void>{};
    },
                                                        [&] {
                                                            notify(c, id, changed && existing.get<"status">() == "enabled" ? std::string_view(existing.get<"source_device_id">()) : std::string_view{}, changed && rule.status == "enabled" ? std::string_view(rule.sourceDeviceId) : std::string_view{});
                                                        });
}

ruvia::task<service::common::Result<void>> SyncRuleService::remove(service::middleware::RequestContext& c, std::string_view id) {
    auto existingResult = co_await requireRule(c, id, "manage");
    if (!existingResult) {
        co_return service::common::err(std::move(existingResult.error()));
    }
    const auto& existing = *existingResult;
    co_return co_await infra::database::commitAndNotify(infra::database::onRow<Rule>(c, id), [&](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<void>> {
        auto removal = transaction.repository<Rule>().update_builder();
        removal.set(Rule::column<"deleted_at">().set_now())
            .set(Rule::column<"updated_at">().set_now())
            .where(authorizedVersion(existing));
        if ((co_await removal.execute()).affected_rows() == 0) {
            co_return service::common::err(kSyncRuleMissing, "同步规则不存在或已变更", 404);
        }
        co_await forgetSource(transaction, existing);
        co_return service::common::Result<void>{};
    },
                                                        [&] {
                                                            notify(c, id, existing.get<"status">() == "enabled" ? std::string_view(existing.get<"source_device_id">()) : std::string_view{}, {});
                                                        });
}

} // namespace service::sync
