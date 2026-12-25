#include "service/modules/alert/rule/rule.service.h"

#include <algorithm>
#include <array>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/alert/alert.entity.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/alert/listing/listing.internal.h"
#include "service/modules/alert/rule/rule.internal.h"
#include "service/modules/alert/validation/validation.internal.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_scope_query.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"
#include "service/utils/text.h"

namespace service::alert {

void rule::Changes::notify(middleware::RequestContext& c, bool granted) {
    if (!devices.empty()) {
        std::ranges::sort(devices);
        devices.erase(std::unique(devices.begin(), devices.end()), devices.end());
        common::policiesChanged(c, message::live::topic::kAlertRule, message::live::joinIds(devices));
    }
    if (!resolved.empty()) {
        common::reportsReady(c);
        common::changed(c, message::live::topic::kAlert, message::live::joinIds(resolved));
    }
    if (!rules.empty()) {
        if (granted) {
            common::changed(c, message::live::topic::kAuth);
        }
        common::changed(c, message::live::topic::kAlertRule, message::live::joinIds(rules));
    }
}

namespace {

namespace sql = common::database;
using Expr = ruvia::db_expr;
using Outbox = system::entities::OutboxEventEntity;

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

ruvia::task<std::string> requireRule(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction = "write") {
    auto queryBuilder = db(c).repository<Rule>().query_builder();
    queryBuilder.select({ { "device_id", ruvia::db_expr::column(Rule::column_name<"device_id">()).cast(Type::text) } })
        .and_where(ruvia::db_expr::column(Rule::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Rule::column_name<"deleted_at">()).is_null());
    auto deviceId = co_await queryBuilder.get_scalar<std::string>();
    if (!deviceId) {
        service::common::fail(kNotFoundErrorCode, "告警规则不存在", 404);
    }
    const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!aclActor.superadmin && !co_await service::auth::ResourceAcl::hasAccess(c, aclActor, "alert_rule", id, requiredAction)) {
        co_await service::device::DeviceAccessService::require(c, *deviceId, service::device::DeviceAccessLevel::operate);
    }
    co_return std::move(*deviceId);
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

// 调用方先锁住规则行。等待在途求值提交后，再用原绑定的设备、规则名和告警详情结清。
ruvia::task<void> resolve(ruvia::db_transaction& transaction, rule::Changes& changes) {
    auto records = transaction.repository<Record>().update_builder("a");
    ruvia::pg_write_query_builder(records).update_from<Rule>("r");
    records.set(Record::column<"status">().set("resolved"))
        .set(Record::column<"resolved_at">().set(ruvia::pg_expr::clock_timestamp()))
        .set(Record::column<"updated_at">().set(ruvia::pg_expr::clock_timestamp()))
        .where(Record::column<"rule_id">("a").in(changes.rules))
        .and_where(Record::column<"status">("a").in({ "active", "acknowledged" }))
        .and_where(Record::column<"rule_id">("a") == Rule::column<"id">("r"))
        .and_where(Record::column<"device_id">("a") == Rule::column<"device_id">("r"))
        .returning({ Record::column<"id">("a").select(), Record::column<"rule_id">("a").select(), Record::column<"device_id">("a").select(), Record::column<"severity">("a").select(), Record::column<"detail">("a").select(), Record::column<"resolved_at">("a").select(), Rule::column<"name">("r").select() });

    const auto alert = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), Record::column<"id">("a").to_expr(), sql::text("ruleId"), Record::column<"rule_id">("a").to_expr(), sql::text("ruleName"), Rule::column<"name">("a").to_expr(), sql::text("severity"), Record::column<"severity">("a").to_expr(), sql::text("status"), sql::text("resolved") });
    const auto code = ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code");
    const auto data = ruvia::pg_expr::jsonb_build_object({ sql::text("alert"), alert, sql::text("values"), Record::column<"detail">("a").to_expr() });
    const auto payload = ruvia::pg_expr::jsonb_build_object({ sql::text("device_code"), Expr::coalesce({ code, sql::text("") }), sql::text("data"), data });
    ruvia::db_query source;
    source.select({ Expr::call("gen_random_uuid"), sql::text("device.alert.resolved"), sql::text("alert"), Record::column<"device_id">("a").to_expr().cast(Type::text), sql::text("resolved"), sql::integer(1), payload, Record::column<"resolved_at">("a").to_expr() })
        .from("resolved", "a")
        .join(ruvia::db_join_type::inner, Device::table_name(), "d", Device::column<"id">("d") == Record::column<"device_id">("a"));
    auto events = transaction.repository<Outbox>().insert_builder();
    events.with("resolved", records)
        .insert_from({ "id", "event_type", "aggregate_type", "aggregate_id", "action", "schema_version", "payload", "occurred_at" }, source)
        .returning({ { "record_id", ruvia::pg_expr::json_path_text(Outbox::column<"payload">().to_expr(), { "data", "alert", "id" }) } });
    changes.resolved = co_await events.get_scalars<std::string>();
}

using Bindings = std::unordered_map<std::string, std::string>;

ruvia::task<void> resolveAndRemove(middleware::RequestContext& c, ruvia::db_predicate rules, const Bindings& authorized) {
    rule::Changes changes;
    infra::database::CommitId xid;
    co_await infra::database::commitAndNotify(infra::database::onCommit(c, xid), [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto remove = transaction.repository<Rule>().update_builder();
        remove.set(Rule::column<"deleted_at">().set_now())
            .set(Rule::column<"updated_at">().set_now())
            .where(rules)
            .and_where(Rule::column<"deleted_at">().is_null())
            .returning({ Rule::column<"id">().select(), { "device_id", sql::text(Rule::column<"device_id">().to_expr()) }, { "enabled", Rule::column<"status">() == "enabled" }, infra::database::CommitId::selection() });
        for (const auto row : co_await remove.get_raw_many()) {
            auto id = row.at("id").as<std::string>().value();
            const auto device = row.at("device_id").as<std::string_view>().value();
            const auto it = authorized.find(id);
            if (it == authorized.end() || it->second != device) {
                common::fail(kConflictErrorCode, "告警规则绑定已变更", 409);
            }
            if (changes.rules.empty()) {
                xid.observe(row.at("xid").as<std::string>().value());
            }
            changes.rules.push_back(std::move(id));
            if (row.at("enabled").as<bool>().value()) {
                changes.devices.emplace_back(device);
            }
        }
        if (!changes.rules.empty()) {
            co_await resolve(transaction, changes);
        }
    },
                                              [&] {
                                                  changes.notify(c);
                                              });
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
    rule::Changes changes;
    changes.rules.push_back(id);
    if (input.get<"status">().view() == "enabled") {
        changes.devices.push_back(ruvia::uuid{ input.get<"deviceId">().view() }.to_string());
    }
    co_await infra::database::commitAndNotify(infra::database::onRow<Device>(c, input.get<"deviceId">().view()), [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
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
    },
                                              [&] {
                                                  changes.notify(c, true);
                                              });
}

ruvia::task<void> AlertRuleService::update(service::middleware::RequestContext& c, std::string_view id, const RuleInput& input) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "告警规则 ID 无效");
    const auto previous = co_await requireRule(c, id);
    const auto device = ruvia::uuid{ input.get<"deviceId">().view() }.to_string();
    co_await ensureDevice(c, device);
    const auto name = service::utils::trim(input.get<"name">().view());
    co_await ensureRuleName(c, name, device, id);
    const auto status = input.get<"status">().view();
    const std::array fields{
        Rule::column<"name">().set(name),
        Rule::column<"device_id">().set(sql::uuid(device)),
        Rule::column<"severity">().set(input.get<"severity">().view()),
        Rule::column<"conditions">().set(Expr::value(ruvia::to_json(input.get<"conditions">())).cast(Type::jsonb)),
        Rule::column<"logic">().set(input.get<"logic">().view()),
        Rule::column<"silence_duration">().set(sql::integer(input.get<"silenceDuration">())),
        Rule::column<"recovery_condition">().set(service::utils::trim(input.get<"recoveryCondition">().view())),
        Rule::column<"recovery_wait_seconds">().set(sql::integer(input.get<"recoveryWaitSeconds">())),
        Rule::column<"status">().set(Expr::value(status).cast({ .custom_name_ = "status_enum" }))
    };
    ruvia::db_predicate changed;
    for (const auto& field : fields) {
        changed.or_where(Expr::column(field.column_).is_distinct_from(field.value_));
    }
    rule::Changes changes;
    changes.rules.emplace_back(id);
    co_await infra::database::commitAndNotify(infra::database::onRow<Rule>(c, id), [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const auto binding = sql::activeId<Rule>(id) && (Rule::column<"device_id">() == previous);
        auto lock = transaction.repository<Rule>().query_builder();
        lock.select({ { "enabled", Rule::column<"status">() == "enabled" }, { "changed", changed } })
            .where(binding)
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto old = co_await lock.get_first<entities::AlertRuleChange>();
        if (!old) {
            common::fail(kConflictErrorCode, "告警规则绑定已变更", 409);
        }
        if (previous != device) {
            co_await resolve(transaction, changes);
        }

        // 备注不属于求值版本。按 JSONB 语义比较条件，不因对象字段顺序重置静默和恢复进度。
        auto update = transaction.repository<Rule>().update_builder();
        if (old->get<"changed">()) {
            update.set(fields).set(Rule::column<"updated_at">().set(ruvia::pg_expr::clock_timestamp()));
            if (old->get<"enabled">()) {
                changes.devices.push_back(previous);
            }
            if (status == "enabled") {
                changes.devices.push_back(device);
            }
        }
        update.set(Rule::column<"remark">().set_null_if_empty(service::utils::trim(input.get<"remark">().view()))).where(binding);
        (void)co_await update.execute();
    },
                                              [&] {
                                                  changes.notify(c);
                                              });
}

ruvia::task<void> AlertRuleService::remove(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "告警规则 ID 无效");
    const auto device = co_await requireRule(c, id, "manage");
    const Bindings authorized{ { ruvia::uuid{ id }.to_string(), device } };
    co_await resolveAndRemove(c, Rule::column<"id">() == id, authorized);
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
    Bindings authorized;
    std::vector<std::string> deviceIds;
    for (const auto& row : co_await lookupBuilder.get_many()) {
        const auto& ruleId = row.get<"id">();
        const auto& deviceId = row.get<"device_id">();
        authorized.emplace(ruleId, deviceId);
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
    co_await resolveAndRemove(c, Rule::column<"id">().in(ruleIds), authorized);
}

} // namespace service::alert
