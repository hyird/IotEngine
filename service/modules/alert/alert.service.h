#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/uuid.h"
#include "service/modules/alert/alert.entity.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/alert.types.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.service.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/text.h"
#include "service/utils/uuid.h"

namespace service::alert {

namespace detail {

RUVIA_MODEL(ApplyTemplateResult, RUVIA_OPTIONAL_FIELD(createdIds, ruvia::array<ruvia::string>));

} // namespace detail

class AlertService final {
    using Query = ruvia::db_query;
    using Op = ruvia::db_binary_operator;
    using Type = ruvia::db_data_type;

  public:
    static AlertService& instance() {
        static thread_local AlertService service;
        return service;
    }

    template <typename Context>
    ruvia::task<std::string> listRules(Context& c, const AlertListQuery& parameters) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query filtered;
        filtered.select({ ruvia::db_selection::star("rule"), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(filtered)).as("device_name") })
            .from(service::alert::entities::AlertRuleEntity::table_name(), "rule")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(filtered), Op::equal, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">(), "rule").expression(filtered)).expression(filtered))
            .and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">(), "rule").is_null());
        if (!actor.superadmin) {
            const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
            const auto devicePredicate = visibleDevicePredicate(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">(), "rule").expression(filtered));
            const auto ruleGrant = ruvia::db_expr::binary(
                                       ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">(), "rule").expression(filtered)).cast(Type::text).expression(filtered),
                                       Op::in,
                                       ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "alert_rule", "read"))
            )
                                       .is_true();
            filtered.and_where(devicePredicate || ruleGrant);
        }
        appendTextFilter(parameters.get<"keyword">(), "keyword", filtered, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"name">(), "rule").expression(filtered), true);
        appendUuidFilter(parameters.get<"deviceId">(), "deviceId", filtered, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">(), "rule").expression(filtered));
        appendTextFilter(parameters.get<"severity">(), "severity", filtered, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"severity">(), "rule").expression(filtered));
        appendTextFilter(parameters.get<"status">(), "status", filtered, ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"status">(), "rule").expression(filtered)).cast(Type::text).expression(filtered));
        ruvia::db_query listed;
        listed.select(ruvia::db_selection::star()).from("page_rows");
        const std::vector<std::string_view> fields{ service::alert::entities::AlertRuleEntity::column_name<"id">(), service::alert::entities::AlertRuleEntity::column_name<"name">(), service::alert::entities::AlertRuleEntity::column_name<"device_id">(), "device_name", service::alert::entities::AlertRuleEntity::column_name<"severity">(), service::alert::entities::AlertRuleEntity::column_name<"conditions">(), service::alert::entities::AlertRuleEntity::column_name<"logic">(), service::alert::entities::AlertRuleEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleEntity::column_name<"status">(), service::alert::entities::AlertRuleEntity::column_name<"remark">(), service::alert::entities::AlertRuleEntity::column_name<"created_at">(), service::alert::entities::AlertRuleEntity::column_name<"updated_at">() };
        co_return co_await pageResult(c, parameters, filtered, listed, fields, service::alert::entities::AlertRuleEntity::column_name<"created_at">(), actor.superadmin ? nullptr : &actor);
    }

    template <typename Context>
    ruvia::task<void> createRule(Context& c, const RuleInput& input) {
        alertRequest::validateConditions(input.get<"conditions">().view());
        co_await ensureDevice(c, input.get<"deviceId">().view());
        co_await ensureRuleName(c, service::utils::trim(input.get<"name">().view()), input.get<"deviceId">().view(), std::nullopt);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const std::array<std::string_view, 12> queryColumns{ service::alert::entities::AlertRuleEntity::column_name<"id">(), service::alert::entities::AlertRuleEntity::column_name<"name">(), service::alert::entities::AlertRuleEntity::column_name<"device_id">(), service::alert::entities::AlertRuleEntity::column_name<"severity">(), service::alert::entities::AlertRuleEntity::column_name<"conditions">(), service::alert::entities::AlertRuleEntity::column_name<"logic">(), service::alert::entities::AlertRuleEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleEntity::column_name<"status">(), service::alert::entities::AlertRuleEntity::column_name<"remark">(), service::alert::entities::AlertRuleEntity::column_name<"created_by">() };
        auto transaction = co_await db(c).begin_transaction();
        auto queryBuilder = transaction.template repository<service::alert::entities::AlertRuleEntity>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ ruvia::db_expr::value(id).cast(Type::uuid), ruvia::db_expr::value(service::utils::trim(input.get<"name">().view())), ruvia::db_expr::value(input.get<"deviceId">().view()).cast(Type::uuid), ruvia::db_expr::value(input.get<"severity">().view()), ruvia::db_expr::value(input.get<"conditions">().view()).cast(Type::jsonb), ruvia::db_expr::value(input.get<"logic">().view()), ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer), ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">().view())), ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer), ruvia::db_expr::value(input.get<"status">().view()).cast({ .custom_name_ = "status_enum" }), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"remark">().view())), ruvia::db_expr::value("")), ruvia::db_expr::value(c.userId).cast(Type::uuid) });
        queryBuilder.insert_from(queryColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.template worker_state<service::common::UuidV7State>(),
            c.userId,
            "alert_rule",
            id
        );
        co_await transaction.commit();
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await service::common::requirePort<service::common::AlertControlPort>(c, "Alert control port is not registered")
            .refresh(service::common::connectionContext(c));
    }

    template <typename Context>
    ruvia::task<void> updateRule(Context& c, std::string_view id, const RuleInput& input) {
        alertRequest::validateConditions(input.get<"conditions">().view());
        service::common::requireUuid(20001, id, "告警规则 ID 无效");
        co_await requireRule(c, id);
        co_await ensureDevice(c, input.get<"deviceId">().view());
        co_await ensureRuleName(c, service::utils::trim(input.get<"name">().view()), input.get<"deviceId">().view(), std::string(id));
        auto queryBuilder = db(c).template repository<service::alert::entities::AlertRuleEntity>().update_builder();
        queryBuilder.set({ service::alert::entities::AlertRuleEntity::column_name<"name">(), ruvia::db_expr::value(service::utils::trim(input.get<"name">().view())) }).set({ service::alert::entities::AlertRuleEntity::column_name<"device_id">(), ruvia::db_expr::value(input.get<"deviceId">().view()).cast(Type::uuid) }).set({ service::alert::entities::AlertRuleEntity::column_name<"severity">(), ruvia::db_expr::value(input.get<"severity">().view()) }).set({ service::alert::entities::AlertRuleEntity::column_name<"conditions">(), ruvia::db_expr::value(input.get<"conditions">().view()).cast(Type::jsonb) }).set({ service::alert::entities::AlertRuleEntity::column_name<"logic">(), ruvia::db_expr::value(input.get<"logic">().view()) }).set({ service::alert::entities::AlertRuleEntity::column_name<"silence_duration">(), ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer) }).set({ service::alert::entities::AlertRuleEntity::column_name<"recovery_condition">(), ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">().view())) }).set({ service::alert::entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(), ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer) }).set({ service::alert::entities::AlertRuleEntity::column_name<"status">(), ruvia::db_expr::value(input.get<"status">().view()).cast({ .custom_name_ = "status_enum" }) }).set({ service::alert::entities::AlertRuleEntity::column_name<"remark">(), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"remark">().view())), ruvia::db_expr::value("")) }).set({ service::alert::entities::AlertRuleEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).is_null());
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await service::common::requirePort<service::common::AlertControlPort>(c, "Alert control port is not registered")
            .refresh(service::common::connectionContext(c));
    }

    template <typename Context>
    ruvia::task<void> removeRule(Context& c, std::string_view id) {
        service::common::requireUuid(20001, id, "告警规则 ID 无效");
        co_await requireRule(c, id, "manage");
        auto transaction = co_await db(c).begin_transaction();
        auto recordsBuilder = transaction.template repository<service::alert::entities::OpenAlertRecordEntity>().update_builder();
        recordsBuilder.set({ service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), ruvia::db_expr::value("resolved") }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"resolved_at">(), ruvia::db_expr::call("now") }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).and_where(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"rule_id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(service::alert::entities::OpenAlertRecordEntity::column<"status">().in({ "active", "acknowledged" }));
        (void)co_await recordsBuilder.execute();
        auto rulesBuilder = transaction.template repository<service::alert::entities::AlertRuleEntity>().update_builder();
        rulesBuilder.set({ service::alert::entities::AlertRuleEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::alert::entities::AlertRuleEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).is_null());
        (void)co_await rulesBuilder.execute();
        co_await transaction.commit();
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await service::common::requirePort<service::common::AlertControlPort>(c, "Alert control port is not registered")
            .refresh(service::common::connectionContext(c));
    }

    template <typename Context>
    ruvia::task<void> batchRemoveRules(Context& c, const std::vector<std::string>& ids) {
        if (ids.empty()) {
            co_return;
        }
        auto lookupBuilder = db(c).template repository<service::alert::entities::AlertRuleEntity>().query_builder();
        lookupBuilder.select({ { "id", ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()).cast(Type::text) }, { "device_id", ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">()).cast(Type::text) } }).and_where(service::alert::entities::AlertRuleEntity::column<"id">().in(std::span<const std::string>(ids))).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).is_null());
        const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        std::vector<std::string> deviceIds;
        for (const auto& row : co_await lookupBuilder.get_raw_many()) {
            const auto ruleId = row[0].value().value_or(std::string_view{});
            const auto deviceId = row[1].value().value_or(std::string_view{});
            if (aclActor.superadmin || ruleId.empty() || deviceId.empty()) {
                continue;
            }
            if (!co_await service::auth::ResourceAcl::hasAccess(c, aclActor, "alert_rule", ruleId, "manage")) {
                deviceIds.emplace_back(deviceId);
            }
        }
        if (!deviceIds.empty()) {
            (void)co_await service::device::DeviceAccessService::instance().requireAll(c, deviceIds, service::device::DeviceAccessLevel::operate, c.userId);
        }
        auto transaction = co_await db(c).begin_transaction();
        auto recordsBuilder = transaction.template repository<service::alert::entities::OpenAlertRecordEntity>().update_builder();
        recordsBuilder.set({ service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), ruvia::db_expr::value("resolved") }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"resolved_at">(), ruvia::db_expr::call("now") }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).and_where(service::alert::entities::OpenAlertRecordEntity::column<"rule_id">().in(std::span<const std::string>(ids))).and_where(service::alert::entities::OpenAlertRecordEntity::column<"status">().in({ "active", "acknowledged" }));
        (void)co_await recordsBuilder.execute();
        auto rulesBuilder = transaction.template repository<service::alert::entities::AlertRuleEntity>().update_builder();
        rulesBuilder.set({ service::alert::entities::AlertRuleEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::alert::entities::AlertRuleEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).and_where(service::alert::entities::AlertRuleEntity::column<"id">().in(std::span<const std::string>(ids))).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).is_null());
        (void)co_await rulesBuilder.execute();
        co_await transaction.commit();
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await service::common::requirePort<service::common::AlertControlPort>(c, "Alert control port is not registered")
            .refresh(service::common::connectionContext(c));
    }

    template <typename Context>
    ruvia::task<std::string> listTemplates(Context& c, const AlertListQuery& parameters) {
        ruvia::db_query filtered;
        filtered.select({ ruvia::db_selection::star("template"), ruvia::db_expr(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"name">(), "config").expression(filtered)).as("config_name"), ruvia::db_expr(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">(), "config").expression(filtered)).as("protocol_type") })
            .from(service::alert::entities::AlertRuleTemplateEntity::table_name(), "template")
            .join(ruvia::db_join_type::left, service::protocol::entities::ProtocolConfigEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"id">(), "config").expression(filtered), Op::equal, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), "template").expression(filtered)).expression(filtered), "config")
            .and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">(), "template").is_null());
        appendTextFilter(parameters.get<"category">(), "category", filtered, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), "template").expression(filtered));
        ruvia::db_query listed;
        listed.select(ruvia::db_selection::star()).from("page_rows");
        const std::vector<std::string_view> fields{ service::alert::entities::AlertRuleTemplateEntity::column_name<"id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), "config_name", "protocol_type", service::alert::entities::AlertRuleTemplateEntity::column_name<"created_at">() };
        co_return co_await pageResult(c, parameters, filtered, listed, fields, service::alert::entities::AlertRuleTemplateEntity::column_name<"created_at">());
    }

    template <typename Context>
    ruvia::task<std::string> templateDetail(Context& c, std::string_view id) {
        service::common::requireUuid(20001, id, "告警模板 ID 无效");
        auto queryBuilder = db(c).template repository<service::alert::entities::AlertRuleTemplateEntity>().query_builder();
        queryBuilder.select({ { "id", ruvia::db_expr(fieldJson({ service::alert::entities::AlertRuleTemplateEntity::column_name<"id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"conditions">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"applicable_protocols">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"created_by">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"created_at">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"updated_at">() })).cast(Type::text) } }).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).is_null());
        co_return firstObject(co_await queryBuilder.get_raw_many(), "告警模板不存在");
    }

    template <typename Context>
    ruvia::task<void> createTemplate(Context& c, const TemplateInput& input) {
        alertRequest::validateConditions(input.get<"conditions">().view());
        if (const auto& protocols = input.get<"applicableProtocols">(); protocols && !protocols->is_array()) {
            service::common::fail(20001, "applicable_protocols 必须是数组", 400);
        }
        co_await ensureTemplateName(c, service::utils::trim(input.get<"name">().view()), std::nullopt);
        if (!input.get<"protocolConfigId">().view().empty()) {
            co_await ensureProtocolConfig(c, input.get<"protocolConfigId">().view());
        }
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const std::array<std::string_view, 13> queryColumns{ service::alert::entities::AlertRuleTemplateEntity::column_name<"id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"conditions">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"applicable_protocols">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"created_by">() };
        auto queryBuilder = db(c).template repository<service::alert::entities::AlertRuleTemplateEntity>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ ruvia::db_expr::value(id).cast(Type::uuid), ruvia::db_expr::value(service::utils::trim(input.get<"name">().view())), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"category">().view())), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"description">().view())), ruvia::db_expr::value("")), ruvia::db_expr::value(input.get<"severity">().view()), ruvia::db_expr::value(input.get<"conditions">().view()).cast(Type::jsonb), ruvia::db_expr::value(input.get<"logic">().view()), ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer), ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">().view())), ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer), ruvia::db_expr::value(input.get<"applicableProtocols">() ? input.get<"applicableProtocols">()->view() : "[]").cast(Type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(input.get<"protocolConfigId">().view()), ruvia::db_expr::value("")).cast(Type::uuid), ruvia::db_expr::value(c.userId).cast(Type::uuid) });
        queryBuilder.insert_from(queryColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> updateTemplate(Context& c, std::string_view id, const TemplateInput& input) {
        alertRequest::validateConditions(input.get<"conditions">().view());
        if (const auto& protocols = input.get<"applicableProtocols">(); protocols && !protocols->is_array()) {
            service::common::fail(20001, "applicable_protocols 必须是数组", 400);
        }
        service::common::requireUuid(20001, id, "告警模板 ID 无效");
        co_await requireTemplate(c, id);
        co_await ensureTemplateName(c, service::utils::trim(input.get<"name">().view()), std::string(id));
        if (!input.get<"protocolConfigId">().view().empty()) {
            co_await ensureProtocolConfig(c, input.get<"protocolConfigId">().view());
        }
        auto queryBuilder = db(c).template repository<service::alert::entities::AlertRuleTemplateEntity>().update_builder();
        queryBuilder.set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), ruvia::db_expr::value(service::utils::trim(input.get<"name">().view())) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"category">().view())), ruvia::db_expr::value("")) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"description">().view())), ruvia::db_expr::value("")) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), ruvia::db_expr::value(input.get<"severity">().view()) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"conditions">(), ruvia::db_expr::value(input.get<"conditions">().view()).cast(Type::jsonb) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), ruvia::db_expr::value(input.get<"logic">().view()) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_condition">(), ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">().view())) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_wait_seconds">(), ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"applicable_protocols">(), ruvia::db_expr::value(input.get<"applicableProtocols">() ? input.get<"applicableProtocols">()->view() : "[]").cast(Type::jsonb) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), ruvia::db_expr::null_if(ruvia::db_expr::value(input.get<"protocolConfigId">().view()), ruvia::db_expr::value("")).cast(Type::uuid) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).is_null());
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> removeTemplate(Context& c, std::string_view id) {
        service::common::requireUuid(20001, id, "告警模板 ID 无效");
        co_await requireTemplate(c, id);
        auto removalBuilder = db(c).template repository<service::alert::entities::AlertRuleTemplateEntity>().update_builder();
        removalBuilder.set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).is_null());
        (void)co_await removalBuilder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<std::string> applyTemplate(Context& c, const ApplyTemplateInput& input) {
        const auto templateId = input.get<"templateId">().view();
        const auto deviceIds = uniqueAlertIds(input.get<"deviceIds">());
        co_await requireTemplate(c, templateId);
        (void)co_await service::device::DeviceAccessService::instance().requireAll(c, deviceIds, service::device::DeviceAccessLevel::operate, c.userId);
        ruvia::db_query selected;
        selected.select(ruvia::db_selection::star()).from(service::alert::entities::AlertRuleTemplateEntity::table_name()).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()) == ruvia::db_expr::value(templateId).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).is_null());
        ruvia::db_query requested;
        for (const auto& id : deviceIds) {
            requested.values({ ruvia::db_expr(ruvia::db_expr::value(id).expression(requested)).cast(Type::uuid).expression(requested) });
        }
        ruvia::db_query existing;
        const auto existingName = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), "selected"), Op::concat, ruvia::db_expr::value(" - ")), Op::concat, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device"));
        existing.select(ruvia::db_expr::value(1).cast(Type::integer)).from(service::alert::entities::AlertRuleEntity::table_name(), "existing").and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">(), "existing") == ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device")).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"name">(), "existing") == existingName).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">(), "existing").is_null());
        ruvia::db_query source;
        const auto name = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), "selected").expression(source), Op::concat, ruvia::db_expr::value(" - ").expression(source)).expression(source), Op::concat, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(source)).expression(source);
        source.select({ ruvia::db_expr(ruvia::db_expr::call("gen_random_uuid").expression(source)), ruvia::db_expr(name), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"conditions">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_condition">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_wait_seconds">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value("enabled").expression(source)).cast({ .custom_name_ = "status_enum" }).expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(source)).cast(Type::uuid).expression(source)) })
            .from("selected")
            .join(ruvia::db_join_type::cross, "requested")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(source), Op::equal, ruvia::db_expr::column("device_id", "requested").expression(source)).expression(source))
            .and_where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "device").is_null())
            .and_where(!ruvia::db_predicate::exists(existing));
        auto transaction = co_await db(c).begin_transaction();
        auto createdBuilder = transaction.template repository<service::alert::entities::AlertRuleEntity>().insert_builder();
        const std::array<std::string_view, 12> createdColumns{ service::alert::entities::AlertRuleEntity::column_name<"id">(), service::alert::entities::AlertRuleEntity::column_name<"name">(), service::alert::entities::AlertRuleEntity::column_name<"device_id">(), service::alert::entities::AlertRuleEntity::column_name<"severity">(), service::alert::entities::AlertRuleEntity::column_name<"conditions">(), service::alert::entities::AlertRuleEntity::column_name<"logic">(), service::alert::entities::AlertRuleEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleEntity::column_name<"status">(), service::alert::entities::AlertRuleEntity::column_name<"remark">(), service::alert::entities::AlertRuleEntity::column_name<"created_by">() };
        createdBuilder.insert_from(createdColumns, source).returning({ { "id", ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()) } });
        ruvia::db_query count;
        count.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(count) }).expression(count))).from("created");
        ruvia::db_query ids;
        ids.select(ruvia::db_expr(ruvia::pg_expr::jsonb_agg(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()).expression(ids)).expression(ids))).from("created");
        auto responseBuilder = transaction.template repository<service::alert::entities::AlertRuleEntity>().query_builder();
        responseBuilder.from_nothing();

        const std::array<ruvia::borrowed_text, 1> sourceColumns1{ { "device_id" } };
        responseBuilder.with("selected", selected).with("requested", requested, { .columns_ = sourceColumns1 }).with("created", createdBuilder.query()).select({ { "value0", ruvia::pg_expr::jsonb_build_object({ ruvia::db_expr::value("success").cast(Type::text), ruvia::db_expr::subquery(count), ruvia::db_expr::value("total").cast(Type::text), ruvia::db_expr::value(static_cast<std::int64_t>(deviceIds.size())).cast(Type::integer), ruvia::db_expr::value("createdIds").cast(Type::text), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(ids), ruvia::db_expr::value("[]").cast(Type::jsonb) }) }).cast(Type::text) } });

        const auto result = co_await responseBuilder.get_raw_many();
        const auto json = firstJson(result);
        auto parsedResult = ruvia::parse_json<detail::ApplyTemplateResult>(json);
        if (parsedResult.has_value() && parsedResult.value().template get<"createdIds">()) {
            for (const auto& createdId : *parsedResult.value().template get<"createdIds">()) {
                if (!createdId.view().empty()) {
                    co_await service::auth::ResourceAcl::grantCreatorManage(
                        transaction,
                        c.template worker_state<service::common::UuidV7State>(),
                        c.userId,
                        "alert_rule",
                        createdId.view()
                    );
                }
            }
        }
        co_await transaction.commit();
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await service::common::requirePort<service::common::AlertControlPort>(c, "Alert control port is not registered")
            .refresh(service::common::connectionContext(c));
        co_return json;
    }

    // Records page plus its rows (membership and content of the live records
    // channel); each row is the record's text exactly as it appears in the page.
    template <typename Context>
    ruvia::task<AlertRecordPage> recordPage(Context& c, const AlertListQuery& parameters) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        AlertRecordPage page{ co_await pageResult(c, parameters, recordFilter(parameters, !actor.superadmin), recordListing(), recordFields(), "triggered_at", actor.superadmin ? nullptr : &actor), {} };
        const auto parsedPage = ruvia::json_value::parse(page.json);
        if (!parsedPage.has_value()) {
            throw std::runtime_error("invalid alert record page");
        }
        const auto& parsed = parsedPage.value();
        const auto list = parsed.template get<ruvia::json_value>("list").take_value();
        if (!list) {
            throw std::runtime_error("alert record page has no list");
        }
        (void)list->for_each_element([&page](const ruvia::json_value& record) {
            const auto id = record.template get<ruvia::string>("id").take_value();
            if (!id) {
                throw std::runtime_error("alert record without id");
            }
            page.rows.push_back({ std::string(id->view()), std::string(record.view()) });
            return true;
        });
        co_return page;
    }

    // Records matching `parameters` filters among `recordIds`, plus records of
    // `visibleIds` that show a changed rule or device; rows have the page row shape.
    template <typename Context>
    ruvia::task<std::vector<AlertRecordRow>> recordRows(Context& c, const AlertListQuery& parameters, const std::vector<std::string>& recordIds, const std::vector<std::string>& ruleIds, const std::vector<std::string>& deviceIds, const std::vector<std::string>& visibleIds) {
        using Record = service::alert::entities::OpenAlertRecordEntity;
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        const auto records = validIds(recordIds);
        const auto rules = validIds(ruleIds);
        const auto devices = validIds(deviceIds);
        const auto visible = validIds(visibleIds);
        std::vector<AlertRecordRow> result;
        auto filtered = recordFilter(parameters, !actor.superadmin);
        const auto id = ruvia::db_expr::column(Record::column_name<"id">(), "record").expression(filtered);
        std::optional<ruvia::db_expression> matches;
        if (!records.empty()) {
            matches = ruvia::db_expr::binary(id, Op::in, uuidList(records)).expression(filtered);
        }
        std::optional<ruvia::db_expression> related;
        if (!rules.empty()) {
            related = ruvia::db_expr::binary(ruvia::db_expr::column(Record::column_name<"rule_id">(), "record").expression(filtered), Op::in, uuidList(rules)).expression(filtered);
        }
        if (!devices.empty()) {
            const auto device = ruvia::db_expr::binary(ruvia::db_expr::column(Record::column_name<"device_id">(), "record").expression(filtered), Op::in, uuidList(devices)).expression(filtered);
            related = related ? ruvia::db_expr::binary(*related, Op::or_, device).expression(filtered) : device;
        }
        if (related && !visible.empty()) {
            const auto shown = ruvia::db_expr::binary(*related, Op::and_, ruvia::db_expr::binary(id, Op::in, uuidList(visible)).expression(filtered)).expression(filtered);
            matches = matches ? ruvia::db_expr::binary(*matches, Op::or_, shown).expression(filtered) : shown;
        }
        if (!matches) {
            co_return result;
        }
        filtered.and_where(*matches);
        auto rowsBuilder = db(c).template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("listed");
        if (!actor.superadmin) {
            service::device::DeviceAccessService::addScopedDevicesCtes(rowsBuilder, actor);
        }
        rowsBuilder.with("page_rows", filtered).with("listed", recordListing()).select({ { "value0", ruvia::db_expr::column("id").cast(Type::text) }, { "value1", ruvia::db_expr(fieldJson(recordFields())).cast(Type::text) } }).from_cte("listed");

        for (const auto& row : co_await rowsBuilder.get_raw_many()) {
            result.push_back({ std::string(row[0].value().value_or(std::string_view{})), std::string(row[1].value().value_or(std::string_view{})) });
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> acknowledge(Context& c, std::string_view id) {
        service::common::requireUuid(20001, id, "告警记录 ID 无效");
        auto lookupBuilder = db(c).template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder();
        lookupBuilder.select({ { "device_id", ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">()).cast(Type::text) } }).and_where(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()) == "active").limit(1);
        const auto rows = co_await lookupBuilder.get_raw_many();
        if (rows.empty() || !rows.front()[0].value().has_value()) {
            service::common::fail(20002, "告警记录不存在或已处理", 404);
        }
        (void)co_await service::device::DeviceAccessService::instance().require(c, *rows.front()[0].value(), service::device::DeviceAccessLevel::operate, c.userId);
        auto acknowledgementBuilder = db(c).template repository<service::alert::entities::OpenAlertRecordEntity>().update_builder();
        acknowledgementBuilder.set({ service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), ruvia::db_expr::value("acknowledged") }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"acknowledged_at">(), ruvia::db_expr::call("now") }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"acknowledged_by">(), ruvia::db_expr::value(c.userId).cast(Type::uuid) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).and_where(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()) == "active");
        const auto result = co_await acknowledgementBuilder.execute();
        if (result.affected_rows() == 0) {
            service::common::fail(20002, "告警记录不存在或已处理", 404);
        }
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> batchAcknowledge(Context& c, const std::vector<std::string>& ids) {
        if (ids.empty()) {
            co_return;
        }
        auto lookupBuilder = db(c).template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder();
        lookupBuilder.select({ { "device_id", ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">()).cast(Type::text) } }).and_where(service::alert::entities::OpenAlertRecordEntity::column<"id">().in(std::span<const std::string>(ids))).and_where(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()) == "active");
        std::vector<std::string> deviceIds;
        for (const auto& row : co_await lookupBuilder.get_raw_many()) {
            if (const auto deviceId = row[0].value(); deviceId && !deviceId->empty()) {
                deviceIds.emplace_back(*deviceId);
            }
        }
        (void)co_await service::device::DeviceAccessService::instance().requireAll(c, deviceIds, service::device::DeviceAccessLevel::operate, c.userId);
        auto acknowledgementBuilder = db(c).template repository<service::alert::entities::OpenAlertRecordEntity>().update_builder();
        acknowledgementBuilder.set({ service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), ruvia::db_expr::value("acknowledged") }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"acknowledged_at">(), ruvia::db_expr::call("now") }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"acknowledged_by">(), ruvia::db_expr::value(c.userId).cast(Type::uuid) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).and_where(service::alert::entities::OpenAlertRecordEntity::column<"id">().in(std::span<const std::string>(ids))).and_where(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()) == "active");
        if ((co_await acknowledgementBuilder.execute()).affected_rows() > 0) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
    }

    template <typename Context>
    ruvia::task<std::string> stats(Context& c) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query unresolved;
        const auto count = ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(unresolved) }).expression(unresolved);
        unresolved.select(ruvia::db_expr(count).as("total"));
        for (const auto severity : { "critical", "warning", "info" }) {
            unresolved.add_select(ruvia::db_expr(ruvia::pg_expr::filter(ruvia::db_expr(count), ruvia::db_predicate(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"severity">()).expression(unresolved), Op::equal, ruvia::db_expr::value(severity).expression(unresolved)).expression(unresolved))).expression(unresolved)).as(severity));
        }
        unresolved.add_select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">()).expression(unresolved) }, true).expression(unresolved)).as("affected_devices"))
            .from(service::alert::entities::OpenAlertRecordEntity::table_name())
            .and_where((ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("active"), ruvia::db_expr::value("acknowledged") }))).is_true());
        ruvia::db_query todayNew;
        todayNew.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(todayNew) }).expression(todayNew)).as("total")).from(service::alert::entities::OpenAlertRecordEntity::table_name()).and_where((ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">()).expression(todayNew) >= ruvia::db_expr(ruvia::db_expr::call("now").expression(todayNew)).cast(Type::date).expression(todayNew)).expression(todayNew));
        ruvia::db_query acknowledged;
        acknowledged.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(acknowledged) }).expression(acknowledged)).as("total")).from(service::alert::entities::OpenAlertRecordEntity::table_name()).and_where(ruvia::db_predicate(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()).expression(acknowledged), Op::equal, ruvia::db_expr::value("acknowledged").expression(acknowledged)).expression(acknowledged)));
        ruvia::db_query todayResolved;
        todayResolved.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(todayResolved) }).expression(todayResolved)).as("total")).from(service::alert::entities::OpenAlertRecordEntity::table_name()).and_where((ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()).expression(todayResolved) == ruvia::db_expr::value("resolved").expression(todayResolved)).expression(todayResolved)).and_where((ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"resolved_at">()).expression(todayResolved) >= ruvia::db_expr(ruvia::db_expr::call("now").expression(todayResolved)).cast(Type::date).expression(todayResolved)).expression(todayResolved));
        if (!actor.superadmin) {
            const auto recordDevice = service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">();
            unresolved.and_where(visibleDevicePredicate(ruvia::db_expr::column(recordDevice).expression(unresolved)));
            todayNew.and_where(visibleDevicePredicate(ruvia::db_expr::column(recordDevice).expression(todayNew)));
            acknowledged.and_where(visibleDevicePredicate(ruvia::db_expr::column(recordDevice).expression(acknowledged)));
            todayResolved.and_where(visibleDevicePredicate(ruvia::db_expr::column(recordDevice).expression(todayResolved)));
        }
        auto resultBuilder = db(c).template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("unresolved");
        if (!actor.superadmin) {
            service::device::DeviceAccessService::addScopedDevicesCtes(resultBuilder, actor);
        }
        std::vector<ruvia::db_expr> values;
        for (const auto field : { "total", "critical", "warning", "info", "affected_devices" }) {
            values.push_back(ruvia::db_expr::value(field).cast(Type::text));
            values.push_back(ruvia::db_expr::column(field, "unresolved"));
        }
        for (const auto& [key, table] : { std::pair{ "today_new", "today_new" }, std::pair{ "acknowledged", "acknowledged_summary" }, std::pair{ "today_resolved", "today_resolved" } }) {
            values.push_back(ruvia::db_expr::value(key).cast(Type::text));
            values.push_back(ruvia::db_expr::column("total", table));
        }
        resultBuilder.with("unresolved", unresolved).with("today_new", todayNew).with("acknowledged_summary", acknowledged).with("today_resolved", todayResolved).select({ { "value0", ruvia::pg_expr::jsonb_build_object(values).cast(Type::text) } }).from_cte("unresolved").join_cte(ruvia::db_join_type::cross, "today_new", "", {}).join_cte(ruvia::db_join_type::cross, "acknowledged_summary", "", {}).join_cte(ruvia::db_join_type::cross, "today_resolved", "", {});

        co_return firstJson(co_await resultBuilder.get_raw_many());
    }

  private:
    static ruvia::db_predicate visibleDevicePredicate(const ruvia::db_expr& deviceColumn) {
        Query visibleDevices;
        visibleDevices.select(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()))
            .from("scoped_device")
            .where(ruvia::db_expr::column(service::device::kAccessRankColumn) > ruvia::db_expr::value(0));
        return ruvia::db_expr::binary(deviceColumn, Op::in, ruvia::db_expr::subquery(visibleDevices)).is_true();
    }

    static Query recordFilter(const AlertListQuery& parameters, bool scoped = false) {
        using Record = service::alert::entities::OpenAlertRecordEntity;
        Query filtered;
        filtered.select(ruvia::db_selection::star("record")).from(Record::table_name(), "record");
        if (scoped) {
            filtered.and_where(visibleDevicePredicate(ruvia::db_expr::column(Record::column_name<"device_id">(), "record").expression(filtered)));
        }
        appendUuidFilter(parameters.get<"deviceId">(), "deviceId", filtered, ruvia::db_expr::column(Record::column_name<"device_id">(), "record").expression(filtered));
        appendUuidFilter(parameters.get<"ruleId">(), "ruleId", filtered, ruvia::db_expr::column(Record::column_name<"rule_id">(), "record").expression(filtered));
        appendTextFilter(parameters.get<"status">(), "status", filtered, ruvia::db_expr::column(Record::column_name<"status">(), "record").expression(filtered));
        appendTextFilter(parameters.get<"severity">(), "severity", filtered, ruvia::db_expr::column(Record::column_name<"severity">(), "record").expression(filtered));
        return filtered;
    }

    // Rows of the `page_rows` CTE with the rule and device names they display.
    static Query recordListing() {
        using Record = service::alert::entities::OpenAlertRecordEntity;
        using Rule = service::alert::entities::AlertRuleEntity;
        Query listed;
        listed.select({ ruvia::db_selection::star("page_rows"), ruvia::db_expr(ruvia::db_expr::column(Rule::column_name<"name">(), "rule").expression(listed)).as("rule_name"), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(listed)).as("device_name") })
            .from("page_rows")
            .join(ruvia::db_join_type::left, Rule::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(Rule::column_name<"id">(), "rule").expression(listed), Op::equal, ruvia::db_expr::column(Record::column_name<"rule_id">(), "page_rows").expression(listed)).expression(listed), "rule")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(listed), Op::equal, ruvia::db_expr::column(Record::column_name<"device_id">(), "page_rows").expression(listed)).expression(listed));
        return listed;
    }

    static std::vector<std::string_view> recordFields() {
        using Record = service::alert::entities::OpenAlertRecordEntity;
        return { Record::column_name<"id">(), Record::column_name<"rule_id">(), "rule_name", Record::column_name<"device_id">(), "device_name", Record::column_name<"severity">(), Record::column_name<"status">(), Record::column_name<"message">(), Record::column_name<"detail">(), Record::column_name<"triggered_at">(), Record::column_name<"acknowledged_at">(), Record::column_name<"acknowledged_by">(), Record::column_name<"resolved_at">() };
    }

    // Change-feed ids come from producers outside this request; only UUIDs reach SQL casts.
    static std::vector<std::string> validIds(const std::vector<std::string>& ids) {
        std::vector<std::string> result;
        result.reserve(ids.size());
        for (const auto& id : ids) {
            if (ruvia::uuid::try_parse(id)) {
                result.push_back(id);
            }
        }
        return result;
    }

    static ruvia::db_expr uuidList(const std::vector<std::string>& ids) {
        std::vector<ruvia::db_expr> values;
        values.reserve(ids.size());
        for (const auto& id : ids) {
            values.push_back(ruvia::db_expr::value(id).cast(Type::uuid));
        }
        return ruvia::db_expr::list(values);
    }

    template <typename Rows>
    static std::string firstJson(const Rows& rows) {
        if (rows.empty() || rows.front().empty() || !rows.front()[0].value().has_value()) {
            return "{}";
        }
        return std::string(rows.front()[0].value().value_or(std::string_view{}));
    }

    template <typename Rows>
    static std::string firstObject(const Rows& rows, std::string_view notFound) {
        if (rows.empty()) {
            service::common::fail(20002, notFound, 404);
        }
        return std::string(rows.front()[0].value().value_or(std::string_view{}));
    }

    static ruvia::db_expr fieldJson(const std::vector<std::string_view>& fields) {
        std::vector<ruvia::db_expr> values;
        values.reserve(fields.size() * 2);
        for (const auto field : fields) {
            values.push_back(ruvia::db_expr::value(field).cast(Type::text));
            auto value = ruvia::db_expr::column(field);
            if (field.ends_with("_at") || field == "latest_trigger_time") {
                value = ruvia::db_expr::call("iot_utc_timestamp", { value });
            }
            values.push_back(std::move(value));
        }
        return ruvia::pg_expr::jsonb_build_object(values);
    }

    template <typename Context>
    static ruvia::task<std::string> pageResult(Context& c, const AlertListQuery& parameters, const Query& filtered, const Query& listed, std::vector<std::string_view> fields, std::string_view timeColumn, const service::device::DeviceActor* scopeActor = nullptr) {
        service::common::Page pagination;
        pagination.page = parameters.get<"page">();
        pagination.pageSize = parameters.get<"pageSize">();
        if (pagination.page > INT64_MAX / pagination.pageSize) {
            service::common::fail(20001, "分页超出范围", 400);
        }
        pagination.offset = (pagination.page - 1) * pagination.pageSize;
        ruvia::db_query counted;
        counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(counted) }).expression(counted)).as("total")).from("filtered");
        ruvia::db_query page;
        page.select(ruvia::db_selection::star()).from("filtered").add_order_by(ruvia::db_expr::column(timeColumn).expression(page), ruvia::order_direction::desc).add_order_by(ruvia::db_expr::column("id").expression(page), ruvia::order_direction::desc).limit(static_cast<std::uint64_t>(pagination.pageSize)).offset(static_cast<std::uint64_t>(pagination.offset));
        ruvia::db_query rows;
        const std::vector<ruvia::db_order_term> order{ { ruvia::db_expr::column(timeColumn).expression(rows), ruvia::order_direction::desc }, { ruvia::db_expr::column("id").expression(rows), ruvia::order_direction::desc } };
        rows.select(ruvia::db_expr(ruvia::pg_expr::jsonb_agg(fieldJson(fields), order).expression(rows))).from("listed");
        ruvia::db_query count;
        count.select(ruvia::db_expr(ruvia::db_expr::column("total").expression(count))).from("counted");
        auto resultBuilder = db(c).template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder();
        resultBuilder.from_nothing();
        if (scopeActor != nullptr) {
            service::device::DeviceAccessService::addScopedDevicesCtes(resultBuilder, *scopeActor);
        }
        const auto total = ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(count), ruvia::db_expr::value(0) });
        const auto pageSize = ruvia::db_expr::value(pagination.pageSize).cast(Type::big_int);
        const auto pages = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(pageSize, Op::equal, ruvia::db_expr::value(0)), ruvia::db_expr::value(0) } }, ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(Type::numeric), Op::divide, pageSize) }).cast(Type::big_int));
        resultBuilder.with("filtered", filtered).with("counted", counted).with("page_rows", page).with("listed", listed).select({ { "value0", ruvia::pg_expr::jsonb_build_object({ ruvia::db_expr::value("list").cast(Type::text), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(rows), ruvia::db_expr::value("[]").cast(Type::jsonb) }), ruvia::db_expr::value("total").cast(Type::text), total, ruvia::db_expr::value("page").cast(Type::text), ruvia::db_expr::value(pagination.page).cast(Type::big_int), ruvia::db_expr::value("pageSize").cast(Type::text), pageSize, ruvia::db_expr::value("totalPages").cast(Type::text), pages }).cast(Type::text) } });

        co_return firstJson(co_await resultBuilder.get_raw_many());
    }

    static void appendTextFilter(const std::optional<ruvia::string>& value, std::string_view, Query& query, const ruvia::db_expr& column, bool contains = false) {
        if (!value || value->view().empty()) {
            return;
        }
        query.and_where(contains ? ruvia::pg_expr::ilike(column, "%" + std::string(value->view()) + "%") : column == value->view());
    }

    static void appendUuidFilter(const std::optional<ruvia::string>& value, std::string_view parameter, Query& query, const ruvia::db_expr& column) {
        if (!value || value->view().empty()) {
            return;
        }
        service::common::requireUuid(20001, value->view(), std::string(parameter) + " 无效");
        query.and_where(ruvia::db_predicate(ruvia::db_expr::binary(column, Op::equal, ruvia::db_expr(ruvia::db_expr::value(value->view()).expression(query)).cast(Type::uuid).expression(query)).expression(query)));
    }

    template <typename Context>
    static ruvia::task<void> ensureDevice(Context& c, std::string_view id) {
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(Type::integer) } }).and_where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(20002, "关联设备不存在", 404);
        }
        (void)co_await service::device::DeviceAccessService::instance().require(c, id, service::device::DeviceAccessLevel::operate, c.userId);
    }

    template <typename Context>
    static ruvia::task<void> ensureProtocolConfig(Context& c, std::string_view id) {
        auto queryBuilder = db(c).template repository<service::protocol::entities::ProtocolConfigEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(Type::integer) } }).and_where(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(20002, "协议配置不存在", 404);
        }
    }

    template <typename Context>
    static ruvia::task<void> requireRule(Context& c, std::string_view id, std::string_view requiredAction = "write") {
        auto queryBuilder = db(c).template repository<service::alert::entities::AlertRuleEntity>().query_builder();
        queryBuilder.select({ { "device_id", ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">()).cast(Type::text) } }).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty() || !rows.front()[0].value().has_value()) {
            service::common::fail(20002, "告警规则不存在", 404);
        }
        const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (aclActor.superadmin || co_await service::auth::ResourceAcl::hasAccess(c, aclActor, "alert_rule", id, requiredAction)) {
            co_return;
        }
        (void)co_await service::device::DeviceAccessService::instance().require(c, *rows.front()[0].value(), service::device::DeviceAccessLevel::operate, c.userId);
    }

    template <typename Context>
    static ruvia::task<void> requireTemplate(Context& c, std::string_view id) {
        auto queryBuilder = db(c).template repository<service::alert::entities::AlertRuleTemplateEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(Type::integer) } }).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid)).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(20002, "告警模板不存在", 404);
        }
    }

    template <typename Context>
    static ruvia::task<void> ensureRuleName(Context& c, std::string_view name, std::string_view deviceId, const std::optional<std::string>& excluded) {
        auto queryBuilder = db(c).template repository<service::alert::entities::AlertRuleEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(Type::integer) } }).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"name">()) == name).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).is_null());
        queryBuilder.and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">()) == ruvia::db_expr::value(deviceId).cast(Type::uuid));
        if (excluded && !excluded->empty()) {
            queryBuilder.and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()) != ruvia::db_expr::value(*excluded).cast(Type::uuid));
        }
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(20003, "该设备已存在同名告警规则", 409);
        }
    }

    template <typename Context>
    static ruvia::task<void> ensureTemplateName(Context& c, std::string_view name, const std::optional<std::string>& excluded) {
        auto queryBuilder = db(c).template repository<service::alert::entities::AlertRuleTemplateEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr::value(1).cast(Type::integer) } }).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"name">()) == name).and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).is_null());
        if (excluded && !excluded->empty()) {
            queryBuilder.and_where(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()) != ruvia::db_expr::value(*excluded).cast(Type::uuid));
        }
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(20003, "告警模板名称已存在", 409);
        }
    }
};

} // namespace service::alert
