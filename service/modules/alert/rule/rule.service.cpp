#include "service/modules/alert/rule/rule.service.h"

#include <array>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/alert/listing/listing.internal.h"
#include "service/modules/alert/rule/rule.internal.h"
#include "service/modules/alert/validation/validation.internal.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_scope_query.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/text.h"

namespace service::alert {

namespace {

using Type = ruvia::db_data_type;
using Rule = entities::AlertRuleEntity;
using Record = entities::AlertRecordEntity;
using Device = service::device::entities::DeviceEntity;

ruvia::task<void> ensureDevice(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<Device>().query_builder();
    queryBuilder.where(ruvia::db_expr::column(Device::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Device::column_name<"deleted_at">()).is_null());
    if (!co_await queryBuilder.get_exists()) {
        service::common::fail(kNotFoundErrorCode, "关联设备不存在", 404);
    }
    co_await service::device::DeviceAccessService::require(c, id, service::device::DeviceAccessLevel::operate);
}

ruvia::task<void> requireRule(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction = "write") {
    auto queryBuilder = db(c).repository<Rule>().query_builder();
    queryBuilder.select({ { "device_id", ruvia::db_expr::column(Rule::column_name<"device_id">()).cast(Type::text) } })
        .and_where(ruvia::db_expr::column(Rule::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Rule::column_name<"deleted_at">()).is_null());
    const auto deviceId = co_await queryBuilder.get_scalar<std::string>();
    if (!deviceId) {
        service::common::fail(kNotFoundErrorCode, "告警规则不存在", 404);
    }
    const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (aclActor.superadmin || co_await service::auth::ResourceAcl::hasAccess(c, aclActor, "alert_rule", id, requiredAction)) {
        co_return;
    }
    co_await service::device::DeviceAccessService::require(c, *deviceId, service::device::DeviceAccessLevel::operate);
}

ruvia::task<void> ensureRuleName(service::middleware::RequestContext& c, std::string_view name, std::string_view deviceId, std::string_view excluded = {}) {
    auto queryBuilder = db(c).repository<Rule>().query_builder();
    queryBuilder.where(ruvia::db_expr::column(Rule::column_name<"name">()) == name)
        .and_where(ruvia::db_expr::column(Rule::column_name<"deleted_at">()).is_null());
    queryBuilder.and_where(ruvia::db_expr::column(Rule::column_name<"device_id">()) == ruvia::db_expr::value(deviceId).cast(Type::uuid));
    if (!excluded.empty()) {
        queryBuilder.and_where(ruvia::db_expr::column(Rule::column_name<"id">()) != ruvia::db_expr::value(excluded).cast(Type::uuid));
    }
    if (co_await queryBuilder.get_exists()) {
        service::common::fail(kConflictErrorCode, "该设备已存在同名告警规则", 409);
    }
}

ruvia::task<void> resolveAndRemove(service::middleware::RequestContext& c, ruvia::db_predicate records, ruvia::db_predicate rules) {
    struct Removed final {
        std::vector<std::string> rules;
        std::vector<std::string> records;
    };

    const auto removed = co_await db(c).in_transaction([&records, &rules](ruvia::db_transaction& transaction) -> ruvia::task<Removed> {
        // Fence evaluators first: one already holding the rule may still
        // commit a record. Resolve from the snapshot after that writer exits.
        auto rulesBuilder = transaction.repository<Rule>().update_builder();
        rulesBuilder.set(Rule::column<"deleted_at">().set_now())
            .set(Rule::column<"updated_at">().set_now())
            .and_where(rules)
            .and_where(Rule::column<"deleted_at">().is_null())
            .returning({ { "id", Rule::column<"id">().to_expr().cast(Type::text) } });
        Removed result;
        result.rules = co_await rulesBuilder.get_scalars<std::string>();
        auto recordsBuilder = transaction.repository<Record>().update_builder();
        recordsBuilder.set(Record::column<"status">().set("resolved"))
            .set(Record::column<"resolved_at">().set_now())
            .set(Record::column<"updated_at">().set_now())
            .and_where(records)
            .and_where(Record::column<"status">().in({ "active", "acknowledged" }))
            .returning({ { "id", Record::column<"id">().to_expr().cast(Type::text) } });
        result.records = co_await recordsBuilder.get_scalars<std::string>();
        co_return result;
    });
    if (!removed.rules.empty()) {
        common::changed(c, message::live::topic::kAlertRule, message::live::joinIds(removed.rules));
    }
    if (!removed.records.empty()) {
        common::changed(c, message::live::topic::kAlert, message::live::joinIds(removed.records));
    }
}

} // namespace

ruvia::task<std::string> AlertRuleService::list(service::middleware::RequestContext& c, const AlertListQuery& parameters) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c);
    ruvia::db_query filtered;
    filtered.select({ ruvia::db_selection::star("rule"), Device::column<"name">("device").as("device_name") })
        .from(Rule::table_name(), "rule")
        .join(ruvia::db_join_type::inner, Device::table_name(), Device::column<"id">("device") == Rule::column<"device_id">("rule"))
        .and_where(Rule::column<"deleted_at">("rule").is_null());
    if (!actor.superadmin) {
        const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        const auto devicePredicate = Rule::column<"device_id">("rule").in(service::device::DeviceScopeQuery::visibleIds(actor));
        const auto ruleGrant = ruvia::db_expr::binary(Rule::column<"id">("rule").to_expr().cast(Type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "alert_rule", "read")))
                                   .is_true();
        filtered.and_where(devicePredicate || ruleGrant);
    }
    listing::appendTextFilter(parameters.get<"keyword">(), filtered, Rule::column<"name">("rule").to_expr(), true);
    listing::appendUuidFilter(parameters.get<"deviceId">(), "deviceId", filtered, Rule::column<"device_id">("rule").to_expr());
    listing::appendTextFilter(parameters.get<"severity">(), filtered, Rule::column<"severity">("rule").to_expr());
    listing::appendTextFilter(parameters.get<"status">(), filtered, Rule::column<"status">("rule").to_expr().cast(Type::text));
    ruvia::db_query listed;
    listed.select(ruvia::db_selection::star()).from("page_rows");
    constexpr std::array<std::string_view, 14> fields{
        Rule::column_name<"id">(),
        Rule::column_name<"name">(),
        Rule::column_name<"device_id">(),
        "device_name",
        Rule::column_name<"severity">(),
        Rule::column_name<"conditions">(),
        Rule::column_name<"logic">(),
        Rule::column_name<"silence_duration">(),
        Rule::column_name<"recovery_condition">(),
        Rule::column_name<"recovery_wait_seconds">(),
        Rule::column_name<"status">(),
        Rule::column_name<"remark">(),
        Rule::column_name<"created_at">(),
        Rule::column_name<"updated_at">(),
    };
    co_return co_await listing::pageResult(c, parameters, filtered, listed, fields, Rule::column_name<"created_at">());
}

ruvia::task<void> AlertRuleService::create(service::middleware::RequestContext& c, const RuleInput& input) {
    co_await ensureDevice(c, input.get<"deviceId">().view());
    const auto name = service::utils::trim(input.get<"name">().view());
    co_await ensureRuleName(c, name, input.get<"deviceId">().view());
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    co_await db(c).in_transaction([&c, &input, &id, &name](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto queryBuilder = transaction.repository<Rule>().insert_builder();
        ruvia::db_values_builder queryValues(rule::kInsertColumns);
        queryValues.row({
            ruvia::db_expr::value(id).cast(Type::uuid),
            ruvia::db_expr::value(name),
            ruvia::db_expr::value(input.get<"deviceId">().view()).cast(Type::uuid),
            ruvia::db_expr::value(input.get<"severity">().view()),
            ruvia::db_expr::value(ruvia::to_json(input.get<"conditions">())).cast(Type::jsonb),
            ruvia::db_expr::value(input.get<"logic">().view()),
            ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer),
            ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">().view())),
            ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer),
            ruvia::db_expr::value(input.get<"status">().view()).cast({ .custom_name_ = "status_enum" }),
            ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"remark">().view())), ruvia::db_expr::value("")),
            ruvia::db_expr::value(c.userId).cast(Type::uuid),
        });
        queryBuilder.insert_from(rule::kInsertColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "alert_rule",
            id
        );
    });
    common::changed(c, message::live::topic::kAuth);
    common::changed(c, message::live::topic::kAlertRule, id);
}

ruvia::task<void> AlertRuleService::update(service::middleware::RequestContext& c, std::string_view id, const RuleInput& input) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "告警规则 ID 无效");
    co_await requireRule(c, id);
    co_await ensureDevice(c, input.get<"deviceId">().view());
    const auto name = service::utils::trim(input.get<"name">().view());
    co_await ensureRuleName(c, name, input.get<"deviceId">().view(), id);
    auto queryBuilder = db(c).repository<Rule>().update_builder();
    queryBuilder.set(Rule::column<"name">().set(name))
        .set(Rule::column<"device_id">().set(ruvia::db_expr::value(input.get<"deviceId">().view()).cast(Type::uuid)))
        .set(Rule::column<"severity">().set(input.get<"severity">().view()))
        .set(Rule::column<"conditions">().set(ruvia::db_expr::value(ruvia::to_json(input.get<"conditions">())).cast(Type::jsonb)))
        .set(Rule::column<"logic">().set(input.get<"logic">().view()))
        .set(Rule::column<"silence_duration">().set(ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer)))
        .set(Rule::column<"recovery_condition">().set(service::utils::trim(input.get<"recoveryCondition">().view())))
        .set(Rule::column<"recovery_wait_seconds">().set(ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer)))
        .set(Rule::column<"status">().set(ruvia::db_expr::value(input.get<"status">().view()).cast({ .custom_name_ = "status_enum" })))
        .set(Rule::column<"remark">().set_null_if_empty(service::utils::trim(input.get<"remark">().view())))
        .set(Rule::column<"updated_at">().set_now())
        .and_where(ruvia::db_expr::column(Rule::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Rule::column_name<"deleted_at">()).is_null());
    if ((co_await queryBuilder.execute()).affected_rows()) {
        common::changed(c, message::live::topic::kAlertRule, id);
    }
}

ruvia::task<void> AlertRuleService::remove(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "告警规则 ID 无效");
    co_await requireRule(c, id, "manage");
    const auto ruleId = ruvia::db_expr::value(id).cast(Type::uuid);
    co_await resolveAndRemove(c, Record::column<"rule_id">().to_expr() == ruleId, Rule::column<"id">().to_expr() == ruleId);
}

ruvia::task<void> AlertRuleService::batchRemove(service::middleware::RequestContext& c, const AlertBatchBody& body) {
    const auto ids = uniqueAlertIds(body.get<"ids">());
    if (ids.empty()) {
        co_return;
    }
    auto lookupBuilder = db(c).repository<Rule>().query_builder();
    lookupBuilder.select({ { "id", ruvia::db_expr::column(Rule::column_name<"id">()).cast(Type::text) }, { "device_id", ruvia::db_expr::column(Rule::column_name<"device_id">()).cast(Type::text) } })
        .and_where(Rule::column<"id">().in(std::span<const std::string>(ids)))
        .and_where(ruvia::db_expr::column(Rule::column_name<"deleted_at">()).is_null());
    const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    std::vector<std::string> deviceIds;
    for (const auto& row : co_await lookupBuilder.get_many()) {
        const auto& ruleId = row.get<"id">();
        const auto& deviceId = row.get<"device_id">();
        if (aclActor.superadmin || ruleId.empty() || deviceId.empty()) {
            continue;
        }
        if (!co_await service::auth::ResourceAcl::hasAccess(c, aclActor, "alert_rule", ruleId, "manage")) {
            deviceIds.emplace_back(deviceId);
        }
    }
    if (!deviceIds.empty()) {
        co_await service::device::DeviceAccessService::requireAll(c, deviceIds, service::device::DeviceAccessLevel::operate);
    }
    const std::span<const std::string> ruleIds(ids);
    co_await resolveAndRemove(c, Record::column<"rule_id">().in(ruleIds), Rule::column<"id">().in(ruleIds));
}

} // namespace service::alert
