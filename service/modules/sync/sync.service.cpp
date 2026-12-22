#include "service/modules/sync/sync.service.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <exception>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/sync/sync.port.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/modules/command/command.tables.entity.h"
#include "service/modules/device/device.error.h"
#include "service/modules/device/device.service.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device/device.types.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/sync/sync.entity.h"
#include "service/modules/sync/sync.error.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/expression.h"
#include "service/utils/text.h"
#include "service/utils/uuid.h"

namespace service::sync {

namespace {

using Type = ruvia::db_data_type;
using Rule = entities::DataSyncRuleEntity;
using State = entities::DataSyncStateEntity;
using Device = service::device::entities::DeviceEntity;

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

struct CatalogPoint {
    std::string id;
    std::string name;
    std::string dataType;
    std::string unit;
    bool writable{};
    std::int64_t sort{};
};

// 每个派生点的同设备输入点位。
using DerivedInputs = std::map<std::string, std::vector<std::string>, std::less<>>;

ruvia::db_expr limitValue(const std::optional<double>& limit) {
    return limit ? ruvia::db_expr::value(*limit).cast(Type::double_) : ruvia::db_expr::null().cast(Type::double_);
}

void validateExpression(std::string_view text) {
    try {
        const service::utils::Expression expression(text);
        if (expression.variables().size() != 1 || expression.variables().front() != "x") {
            service::common::fail(kSyncExpressionInvalid, "公式必须且只能引用变量 x", 400);
        }
    } catch (const std::invalid_argument& error) {
        service::common::fail(kSyncExpressionInvalid, error.what(), 400);
    }
}

ruvia::task<std::map<std::string, CatalogPoint, std::less<>>> pointCatalog(service::middleware::RequestContext& c, std::string_view deviceId) {
    const auto key = service::message::telemetry::latestKey(deviceId);
    const auto entries = co_await redis(c).hget_all(key);
    std::map<std::string, CatalogPoint, std::less<>> result;
    std::set<std::string, std::less<>> configured;
    bool hasConfigured = false;
    for (const auto& entry : entries) {
        const auto field = entry.key();
        if (field == "_element_ids") {
            hasConfigured = true;
            const auto parsed = ruvia::json_value::parse(entry.value()).value();
            (void)parsed.for_each_field([&configured](std::string_view id, const ruvia::json_value&) {
                configured.emplace(id);
                return true;
            });
            continue;
        }
        if (field.empty() || field.front() == '_') {
            continue;
        }
        const auto parsed = ruvia::json_value::parse(entry.value()).value();
        if (!parsed.is_object()) {
            continue;
        }
        const auto text = [&parsed](std::string_view name) {
            const auto value = parsed.get<ruvia::model_string>(name).take_value();
            return value ? std::string(value->view()) : std::string{};
        };
        CatalogPoint point;
        point.id = std::string(field);
        auto name = text("name");
        point.name = name.empty() ? point.id : std::move(name);
        point.dataType = text("dataType");
        point.unit = text("unit");
        point.writable = text("access") == "rw";
        if (const auto sort = parsed.get<std::int64_t>("sort").take_value()) {
            point.sort = *sort;
        }
        result.insert_or_assign(point.id, std::move(point));
    }
    if (!hasConfigured) {
        result.clear();
    } else {
        std::erase_if(result, [&configured](const auto& entry) {
            return !configured.contains(entry.first);
        });
    }
    co_return result;
}

template <typename Database>
ruvia::task<std::map<std::string, DerivedInputs, std::less<>>> derivedPoints(Database&& database, const std::set<std::string, std::less<>>& deviceIds) {
    using Model = service::protocol::entities::ProtocolConfigEntity;
    using IoSource = service::device::entities::ExternalIoSourceEntity;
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
        const auto& text = row.template get<"derived">();
        SyncDerivedPoints parsed;
        try {
            parsed = ruvia::parse_json<SyncDerivedPoints>(text).value();
        } catch (const std::exception&) {
            service::common::fail(kSyncPointInvalid, "设备派生点配置无效", 400);
        }
        auto& inputs = result[std::move(row).template take<"id">()];
        if (!parsed.get<"derivedPoints">()) {
            continue;
        }
        for (const auto& point : *parsed.get<"derivedPoints">()) {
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

ruvia::task<std::vector<std::string>> pointNames(service::middleware::RequestContext& c, const std::vector<std::pair<std::string, std::string>>& points) {
    std::vector<std::string> names;
    names.reserve(points.size());
    if (points.empty()) {
        co_return names;
    }
    auto pipeline = redis(c).pipeline();
    for (const auto& [deviceId, pointId] : points) {
        pipeline.hget(service::message::telemetry::latestKey(deviceId), pointId);
    }
    const auto replies = co_await std::move(pipeline).exec_each<std::optional<std::string>>();
    for (std::size_t index = 0; index < points.size(); ++index) {
        std::string name = points[index].second;
        if (replies[index]) {
            const auto parsed = ruvia::json_value::parse(*replies[index]).value();
            if (const auto value = parsed.get<ruvia::model_string>("name").take_value(); value && !value->view().empty()) {
                name = std::string(value->view());
            }
        }
        names.push_back(std::move(name));
    }
    co_return names;
}

ruvia::task<void> requireAccess(service::middleware::RequestContext& c, std::string_view sourceDeviceId, std::string_view targetDeviceId, bool requireCommand) {
    (void)co_await service::device::DeviceAccessService::require(c, sourceDeviceId, service::device::DeviceAccessLevel::view, c.userId);
    const auto decision = co_await service::device::DeviceAccessService::require(c, targetDeviceId, service::device::DeviceAccessLevel::operate, c.userId);
    if (!requireCommand) {
        co_return;
    }
    auto builder = db(c).repository<Device>().query_builder();
    builder.select({ { "remote_control", service::device::DeviceAccessService::remoteControlEnabled(Device::column<"protocol_params">().to_expr()) } })
        .where(Device::column<"id">().to_expr() == ruvia::db_expr::value(targetDeviceId).cast(Type::uuid))
        .and_where(Device::column<"deleted_at">().is_null());
    const bool remoteControl = (co_await builder.get_scalar<bool>()).value_or(false);
    if (!service::device::DeviceAccessService::capabilities(decision.actor, decision.level, remoteControl).canCommand) {
        service::common::fail(service::device::kPermissionDeniedErrorCode, "目标设备未开启远程控制或当前账号无下发权限", 403);
    }
}

ruvia::task<NormalizedRule> validated(service::middleware::RequestContext& c, const SyncRuleInput& input) {
    NormalizedRule rule{
        .name = service::utils::trim(input.get<"name">().view()),
        .sourceDeviceId = std::string(input.get<"sourceDeviceId">().view()),
        .sourcePointId = std::string(input.get<"sourcePointId">().view()),
        .targetDeviceId = std::string(input.get<"targetDeviceId">().view()),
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
        service::common::fail(kSyncValidationError, "死区必须是不小于 0 的有限数值", 400);
    }
    if ((rule.lowerLimit && !std::isfinite(*rule.lowerLimit)) || (rule.upperLimit && !std::isfinite(*rule.upperLimit))) {
        service::common::fail(kSyncValidationError, "写入上下限必须是有限数值", 400);
    }
    if (rule.lowerLimit && rule.upperLimit && *rule.lowerLimit > *rule.upperLimit) {
        service::common::fail(kSyncValidationError, "写入下限不能大于上限", 400);
    }
    if (rule.sourceDeviceId == rule.targetDeviceId && rule.sourcePointId == rule.targetPointId) {
        service::common::fail(kSyncPointInvalid, "源点位与目标点位不能相同", 400);
    }
    validateExpression(rule.expression);
    co_await requireAccess(c, rule.sourceDeviceId, rule.targetDeviceId, rule.status == "enabled");
    const auto sourceCatalog = co_await pointCatalog(c, rule.sourceDeviceId);
    if (!sourceCatalog.contains(rule.sourcePointId)) {
        service::common::fail(kSyncPointInvalid, "源点位不在源设备点位目录中", 400);
    }
    const auto targetCatalog = co_await pointCatalog(c, rule.targetDeviceId);
    const auto target = targetCatalog.find(rule.targetPointId);
    if (target == targetCatalog.end() || !target->second.writable) {
        service::common::fail(kSyncPointInvalid, "目标点位必须是目标设备的可写原生点位", 400);
    }
    co_return rule;
}

ruvia::task<std::pair<std::string, std::string>> requireRule(service::middleware::RequestContext& c, std::string_view id) {
    auto builder = db(c).repository<Rule>().query_builder();
    builder.select({ { "source_device_id", Rule::column<"source_device_id">().to_expr().cast(Type::text) }, { "target_device_id", Rule::column<"target_device_id">().to_expr().cast(Type::text) } })
        .where(Rule::column<"id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(Rule::column<"deleted_at">().is_null());
    auto rule = co_await builder.get_first();
    if (!rule) {
        service::common::fail(kSyncRuleMissing, "同步规则不存在", 404);
    }
    co_return std::pair{ std::move(*rule).take<"source_device_id">(), std::move(*rule).take<"target_device_id">() };
}

ruvia::task<void> clearState(ruvia::db_transaction& transaction, std::string_view id) {
    auto removal = transaction.repository<State>().delete_builder();
    removal.where(State::column<"rule_id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid));
    (void)co_await removal.execute();
}

ruvia::task<void> ensureConsistent(ruvia::db_transaction& transaction, const NormalizedRule& rule, std::optional<std::string_view> excluded) {
    co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kDataSyncRuleWrite);
    auto names = transaction.repository<Rule>().query_builder();
    names.where(Rule::column<"name">().to_expr() == ruvia::db_expr::value(rule.name))
        .and_where(Rule::column<"deleted_at">().is_null());
    if (excluded) {
        names.and_where(Rule::column<"id">().to_expr() != ruvia::db_expr::value(*excluded).cast(Type::uuid));
    }
    if (co_await names.get_exists()) {
        service::common::fail(kSyncRuleNameTaken, "同步规则名称已存在", 409);
    }
    if (rule.status != "enabled") {
        co_return;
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
    for (const auto& [deviceId, derived] : co_await derivedPoints(transaction, sourceDevices)) {
        for (const auto& [derivedId, inputs] : derived) {
            for (const auto& input : inputs) {
                graph.derivedDependents[{ deviceId, input }].push_back({ deviceId, derivedId });
            }
        }
    }
    if (graph.reaches({ rule.targetDeviceId, rule.targetPointId }, { rule.sourceDeviceId, rule.sourcePointId })) {
        service::common::fail(kSyncRuleCycle, "规则之间形成同步回路：目标点位的变化最终会回写源点位", 409);
    }
}

void visibleRules(auto& builder, const service::device::DeviceActor& actor, const service::auth::AclActor& aclActor, const SyncListQuery& parameters) {
    const auto rank = std::string_view(service::device::kAccessRankColumn);
    service::device::DeviceAccessService::addScopedDevicesCtes(builder, actor);
    builder.join_cte(ruvia::db_join_type::inner, "scoped_device", "sd", Device::column<"id">("sd") == Rule::column<"source_device_id">("r"))
        .join_cte(ruvia::db_join_type::inner, "scoped_device", "td", Device::column<"id">("td") == Rule::column<"target_device_id">("r"))
        .and_where(Rule::column<"deleted_at">("r").to_expr().is_null());
    if (!aclActor.superadmin) {
        const auto deviceScope = (ruvia::db_expr::table_column("sd", rank) > 0) && (ruvia::db_expr::table_column("td", rank) > 0);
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
    using Operation = service::command::entities::CommandOperationEntity;
    auto builder = db(c).repository<Rule>().query_builder("r");
    const auto timestamp = [](const ruvia::db_expr& value) {
        return ruvia::db_expr::call("iot_utc_timestamp", { value });
    };
    builder.select({ { "id", Rule::column<"id">("r").to_expr().cast(Type::text) }, Rule::column<"name">("r").select(), { "source_device_id", Rule::column<"source_device_id">("r").to_expr().cast(Type::text) }, Device::column<"name">("sd").as("source_device_name"), Rule::column<"source_point_id">("r").select(), { "target_device_id", Rule::column<"target_device_id">("r").to_expr().cast(Type::text) }, Device::column<"name">("td").as("target_device_name"), Rule::column<"target_point_id">("r").select(), Rule::column<"expression">("r").select(), Rule::column<"deadband">("r").select(), { "status", Rule::column<"status">("r").to_expr().cast(Type::text) }, { "created_at", timestamp(Rule::column<"created_at">("r").to_expr()) }, { "updated_at", timestamp(Rule::column<"updated_at">("r").to_expr()) }, State::column<"source_value">("st").select(), State::column<"target_value">("st").select(), State::column<"observed_at_ms">("st").select(), { "synced_at", timestamp(State::column<"synced_at">("st").to_expr()) }, State::column<"status">("st").as("sync_status"), State::column<"error">("st").as("sync_error"), { "command_id", State::column<"command_id">("st").to_expr().cast(Type::text) }, Operation::column<"status">("co").as("command_status"), Operation::column<"reason">("co").as("command_reason"), { "total", ruvia::db_expr::count().over(ruvia::db_window_options{}) }, Rule::column<"lower_limit">("r").select(), Rule::column<"upper_limit">("r").select(), State::column<"clamped">("st").select() })
        .join<State>(ruvia::db_join_type::left, "st", State::column<"rule_id">("st") == Rule::column<"id">("r"))
        .join<Operation>(ruvia::db_join_type::left, "co", Operation::column<"id">("co") == State::column<"command_id">("st"));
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

ruvia::task<SyncRulePageDto> SyncRuleService::list(service::middleware::RequestContext& c, const SyncListQuery& parameters) {
    const auto page = parameters.get<"page">();
    const auto pageSize = parameters.get<"pageSize">();
    if (page > INT64_MAX / pageSize) {
        service::common::fail(kSyncValidationError, "分页超出范围", 400);
    }
    const auto actor = co_await service::device::DeviceAccessService::actor(c, c.userId);
    const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    auto builder = rulePageQuery(c, actor, aclActor, parameters, page, pageSize);
    const auto rows = co_await builder.get_many<entities::RulePageRow>();

    std::vector<std::pair<std::string, std::string>> points;
    points.reserve(rows.size() * 2);
    for (const auto& row : rows) {
        points.emplace_back(row.get<"source_device_id">(), row.get<"source_point_id">());
        points.emplace_back(row.get<"target_device_id">(), row.get<"target_point_id">());
    }
    const auto names = co_await pointNames(c, points);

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
            .set<"syncStatus">(row.has_value<"sync_status">() ? std::string_view(row.get<"sync_status">()) : "IDLE")
            .set<"syncError">(row.has_value<"sync_error">() ? std::string_view(row.get<"sync_error">()) : "")
            .set<"clamped">(row.has_value<"clamped">() && row.get<"clamped">());
        if (row.has_value<"lower_limit">()) {
            item.set<"lowerLimit">(row.get<"lower_limit">());
        }
        if (row.has_value<"upper_limit">()) {
            item.set<"upperLimit">(row.get<"upper_limit">());
        }
        if (row.has_value<"source_value">()) {
            item.set<"lastSourceValue">(row.get<"source_value">());
        }
        if (row.has_value<"target_value">()) {
            item.set<"lastTargetValue">(row.get<"target_value">());
        }
        if (row.has_value<"observed_at_ms">() && row.get<"observed_at_ms">() > 0) {
            item.set<"lastObservedAt">(service::common::utcTimestampFromMilliseconds(row.get<"observed_at_ms">()));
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

ruvia::task<ruvia::model_boxed_array<SyncPointDto>> SyncRuleService::points(service::middleware::RequestContext& c, std::string_view deviceId) {
    (void)co_await service::device::DeviceAccessService::require(c, deviceId, service::device::DeviceAccessLevel::view, c.userId);
    const auto catalog = co_await pointCatalog(c, deviceId);
    const auto derived = co_await derivedPoints(db(c), std::set<std::string, std::less<>>{ std::string(deviceId) });
    std::set<std::string, std::less<>> derivedIds;
    if (const auto found = derived.find(deviceId); found != derived.end()) {
        for (const auto& [id, inputs] : found->second) {
            derivedIds.insert(id);
        }
    }
    std::vector<const CatalogPoint*> ordered;
    ordered.reserve(catalog.size());
    for (const auto& [id, point] : catalog) {
        ordered.push_back(&point);
    }
    std::ranges::sort(ordered, [](const CatalogPoint* left, const CatalogPoint* right) {
        return std::tie(left->sort, left->id) < std::tie(right->sort, right->id);
    });
    ruvia::model_boxed_array<SyncPointDto> result;
    for (const auto* point : ordered) {
        const bool isDerived = derivedIds.contains(point->id);
        result.emplace_back()
            .set<"id">(point->id)
            .set<"name">(point->name)
            .set<"kind">(isDerived ? "derived" : "native")
            .set<"dataType">(point->dataType)
            .set<"unit">(point->unit)
            .set<"writable">(!isDerived && point->writable);
    }
    co_return result;
}

ruvia::task<void> SyncRuleService::create(service::middleware::RequestContext& c, const SyncRuleInput& input) {
    const auto rule = co_await validated(c, input);
    const auto id = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    co_await db(c).in_transaction([&c, &rule, &id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ensureConsistent(transaction, rule, std::nullopt);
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
    });
    co_await service::common::requirePort<service::common::SyncControlPort>(c, "Sync control port is not registered")
        .refresh(service::common::connectionContext(c));
}

ruvia::task<void> SyncRuleService::update(service::middleware::RequestContext& c, std::string_view id, const SyncRuleInput& input) {
    const auto existing = co_await requireRule(c, id);
    const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!aclActor.superadmin && !co_await service::auth::ResourceAcl::hasAccess(c, aclActor, "sync_task", id, "write")) {
        co_await requireAccess(c, existing.first, existing.second, false);
    }
    const auto rule = co_await validated(c, input);
    co_await db(c).in_transaction([&rule, id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ensureConsistent(transaction, rule, id);
        auto updateBuilder = transaction.repository<Rule>().update_builder();
        updateBuilder.set(Rule::column<"name">().set(rule.name))
            .set(Rule::column<"source_device_id">().set(ruvia::db_expr::value(rule.sourceDeviceId).cast(Type::uuid)))
            .set(Rule::column<"source_point_id">().set(rule.sourcePointId))
            .set(Rule::column<"target_device_id">().set(ruvia::db_expr::value(rule.targetDeviceId).cast(Type::uuid)))
            .set(Rule::column<"target_point_id">().set(rule.targetPointId))
            .set(Rule::column<"expression">().set(rule.expression))
            .set(Rule::column<"deadband">().set(ruvia::db_expr::value(rule.deadband).cast(Type::double_)))
            .set(Rule::column<"lower_limit">().set(limitValue(rule.lowerLimit)))
            .set(Rule::column<"upper_limit">().set(limitValue(rule.upperLimit)))
            .set(Rule::column<"status">().set(ruvia::db_expr::value(rule.status).cast({ .custom_name_ = "status_enum" })))
            .set(Rule::column<"updated_at">().set_now())
            .and_where(Rule::column<"id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid))
            .and_where(Rule::column<"deleted_at">().is_null());
        if ((co_await updateBuilder.execute()).affected_rows() == 0) {
            service::common::fail(kSyncRuleMissing, "同步规则不存在", 404);
        }
        co_await clearState(transaction, id);
    });
    co_await service::common::requirePort<service::common::SyncControlPort>(c, "Sync control port is not registered")
        .refresh(service::common::connectionContext(c));
}

ruvia::task<void> SyncRuleService::remove(service::middleware::RequestContext& c, std::string_view id) {
    const auto existing = co_await requireRule(c, id);
    const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!aclActor.superadmin && !co_await service::auth::ResourceAcl::hasAccess(c, aclActor, "sync_task", id, "manage")) {
        co_await requireAccess(c, existing.first, existing.second, false);
    }
    co_await db(c).in_transaction([id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto removal = transaction.repository<Rule>().update_builder();
        removal.set(Rule::column<"deleted_at">().set_now())
            .set(Rule::column<"updated_at">().set_now())
            .and_where(Rule::column<"id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid))
            .and_where(Rule::column<"deleted_at">().is_null());
        if ((co_await removal.execute()).affected_rows() == 0) {
            service::common::fail(kSyncRuleMissing, "同步规则不存在", 404);
        }
        co_await clearState(transaction, id);
    });
    co_await service::common::requirePort<service::common::SyncControlPort>(c, "Sync control port is not registered")
        .refresh(service::common::connectionContext(c));
}

} // namespace service::sync
