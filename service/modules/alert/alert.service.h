#pragma once
#include <algorithm>
#include <array>
#include <context.h>
#include <cstdint>
#include <db_executor.h>
#include <db_query.h>
#include <db_repository.h>
#include <memory>
#include <memory_resource>
#include <model.h>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "service/common/http.h"
#include "service/common/uuid.h"
#include "service/modules/alert/alert.entity.h"
#include "service/modules/alert/alert.types.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/rpc_client.h"
#include "service/utils/text.h"
#include "service/utils/uuid.h"

namespace service::alert {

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
        ruvia::db_query filtered;
        filtered.select({ ruvia::db_selection::star("rule"), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(filtered)).as("device_name") })
            .from(service::alert::entities::AlertRuleEntity::table_name(), "rule")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(filtered), Op::equal, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">(), "rule").expression(filtered)).expression(filtered))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">(), "rule").expression(filtered)).expression(filtered)).owned()));
        appendTextFilter(parameters.get<"keyword">(), "keyword", filtered, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"name">(), "rule").expression(filtered), true);
        appendUuidFilter(parameters.get<"deviceId">(), "deviceId", filtered, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">(), "rule").expression(filtered));
        appendTextFilter(parameters.get<"severity">(), "severity", filtered, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"severity">(), "rule").expression(filtered));
        appendTextFilter(parameters.get<"status">(), "status", filtered, ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"status">(), "rule").expression(filtered)).cast(Type::text).expression(filtered));
        ruvia::db_query listed;
        listed.select(ruvia::db_selection::star()).from("page_rows");
        const std::vector<std::string_view> fields{ service::alert::entities::AlertRuleEntity::column_name<"id">(), service::alert::entities::AlertRuleEntity::column_name<"name">(), service::alert::entities::AlertRuleEntity::column_name<"device_id">(), "device_name", service::alert::entities::AlertRuleEntity::column_name<"severity">(), service::alert::entities::AlertRuleEntity::column_name<"conditions">(), service::alert::entities::AlertRuleEntity::column_name<"logic">(), service::alert::entities::AlertRuleEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleEntity::column_name<"status">(), service::alert::entities::AlertRuleEntity::column_name<"remark">(), service::alert::entities::AlertRuleEntity::column_name<"created_at">(), service::alert::entities::AlertRuleEntity::column_name<"updated_at">() };
        co_return co_await pageResult(c, parameters, filtered, listed, fields, service::alert::entities::AlertRuleEntity::column_name<"created_at">());
    }

    template <typename Context>
    ruvia::task<void> createRule(Context& c, const RuleInput& input) {
        alertRequest::validateConditions(input.get<"conditions">().view());
        co_await ensureDevice(c, input.get<"deviceId">().view());
        co_await ensureRuleName(c, service::utils::trim(input.get<"name">().view()), input.get<"deviceId">().view(), std::nullopt);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        ruvia::db_query query;
        const std::array<std::string_view, 12> queryColumns{ service::alert::entities::AlertRuleEntity::column_name<"id">(), service::alert::entities::AlertRuleEntity::column_name<"name">(), service::alert::entities::AlertRuleEntity::column_name<"device_id">(), service::alert::entities::AlertRuleEntity::column_name<"severity">(), service::alert::entities::AlertRuleEntity::column_name<"conditions">(), service::alert::entities::AlertRuleEntity::column_name<"logic">(), service::alert::entities::AlertRuleEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleEntity::column_name<"status">(), service::alert::entities::AlertRuleEntity::column_name<"remark">(), service::alert::entities::AlertRuleEntity::column_name<"created_by">() };
        auto queryBuilder = c.db().template repository<service::alert::entities::AlertRuleEntity>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query), ruvia::db_expr::value(service::utils::trim(input.get<"name">().view())).expression(query), ruvia::db_expr(ruvia::db_expr::value(input.get<"deviceId">().view()).expression(query)).cast(Type::uuid).expression(query), ruvia::db_expr::value(input.get<"severity">()->view()).expression(query), ruvia::db_expr(ruvia::db_expr::value(input.get<"conditions">().view()).expression(query)).cast(Type::jsonb).expression(query), ruvia::db_expr::value(input.get<"logic">()->view()).expression(query), ruvia::db_expr(ruvia::db_expr::value(input.get<"silenceDuration">()->value_).expression(query)).cast(Type::integer).expression(query), ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">()->view())).expression(query), ruvia::db_expr(ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()->value_).expression(query)).cast(Type::integer).expression(query), ruvia::db_expr(ruvia::db_expr::value(input.get<"status">()->view()).expression(query)).cast({ .custom_name_ = "status_enum" }).expression(query), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"remark">()->view())).expression(query), ruvia::db_expr::value("").expression(query)).expression(query), ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(query)).cast(Type::uuid).expression(query) });
        queryBuilder.insert_from(queryColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
        (void)co_await service::utils::callRpc(c, "alert", "refresh", "{}");
    }

    template <typename Context>
    ruvia::task<void> updateRule(Context& c, std::string_view id, const RuleInput& input) {
        alertRequest::validateConditions(input.get<"conditions">().view());
        service::common::requireUuid(19002, id, "告警规则 ID 无效");
        co_await requireRule(c, id);
        co_await ensureDevice(c, input.get<"deviceId">().view());
        co_await ensureRuleName(c, service::utils::trim(input.get<"name">().view()), input.get<"deviceId">().view(), std::string(id));
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::alert::entities::AlertRuleEntity>().update_builder();
        queryBuilder.set({ service::alert::entities::AlertRuleEntity::column_name<"name">(), ruvia::db_expr::value(service::utils::trim(input.get<"name">().view())).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"device_id">(), ruvia::db_expr(ruvia::db_expr::value(input.get<"deviceId">().view()).expression(query)).cast(Type::uuid).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"severity">(), ruvia::db_expr::value(input.get<"severity">()->view()).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"conditions">(), ruvia::db_expr(ruvia::db_expr::value(input.get<"conditions">().view()).expression(query)).cast(Type::jsonb).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"logic">(), ruvia::db_expr::value(input.get<"logic">()->view()).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"silence_duration">(), ruvia::db_expr(ruvia::db_expr::value(input.get<"silenceDuration">()->value_).expression(query)).cast(Type::integer).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"recovery_condition">(), ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">()->view())).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(), ruvia::db_expr(ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()->value_).expression(query)).cast(Type::integer).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"status">(), ruvia::db_expr(ruvia::db_expr::value(input.get<"status">()->view()).expression(query)).cast({ .custom_name_ = "status_enum" }).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"remark">(), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"remark">()->view())).expression(query), ruvia::db_expr::value("").expression(query)).expression(query) }).set({ service::alert::entities::AlertRuleEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(query) }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()));
        (void)co_await queryBuilder.execute();
        (void)co_await service::utils::callRpc(c, "alert", "refresh", "{}");
    }

    template <typename Context>
    ruvia::task<void> removeRule(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "告警规则 ID 无效");
        co_await requireRule(c, id);
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query records;
        auto recordsBuilder = transaction.template repository<service::alert::entities::OpenAlertRecordEntity>().update_builder();
        recordsBuilder.set({ service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), ruvia::db_expr::value("resolved").expression(records) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"resolved_at">(), ruvia::db_expr::call("now").expression(records) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(records) }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"rule_id">()).expression(records), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(records)).cast(Type::uuid).expression(records)).expression(records)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()).expression(records), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("active").expression(records), ruvia::db_expr::value("acknowledged").expression(records) }).expression(records)).expression(records)).owned()));
        (void)co_await recordsBuilder.execute();
        ruvia::db_query rules;
        auto rulesBuilder = transaction.template repository<service::alert::entities::AlertRuleEntity>().update_builder();
        rulesBuilder.set({ service::alert::entities::AlertRuleEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(rules) }).set({ service::alert::entities::AlertRuleEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(rules) }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()).expression(rules), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(rules)).cast(Type::uuid).expression(rules)).expression(rules)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).expression(rules)).expression(rules)).owned()));
        (void)co_await rulesBuilder.execute();
        co_await transaction.commit();
        (void)co_await service::utils::callRpc(c, "alert", "refresh", "{}");
    }

    template <typename Context>
    ruvia::task<void> batchRemoveRules(Context& c, const std::vector<std::string>& ids) {
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query records;
        auto recordsBuilder = transaction.template repository<service::alert::entities::OpenAlertRecordEntity>().update_builder();
        recordsBuilder.set({ service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), ruvia::db_expr::value("resolved").expression(records) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"resolved_at">(), ruvia::db_expr::call("now").expression(records) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(records) }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"rule_id">()).expression(records), Op::in, uuidList(records, ids)).expression(records)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()).expression(records), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("active").expression(records), ruvia::db_expr::value("acknowledged").expression(records) }).expression(records)).expression(records)).owned()));
        (void)co_await recordsBuilder.execute();
        ruvia::db_query rules;
        auto rulesBuilder = transaction.template repository<service::alert::entities::AlertRuleEntity>().update_builder();
        rulesBuilder.set({ service::alert::entities::AlertRuleEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(rules) }).set({ service::alert::entities::AlertRuleEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(rules) }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()).expression(rules), Op::in, uuidList(rules, ids)).expression(rules)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).expression(rules)).expression(rules)).owned()));
        (void)co_await rulesBuilder.execute();
        co_await transaction.commit();
        (void)co_await service::utils::callRpc(c, "alert", "refresh", "{}");
    }

    template <typename Context>
    ruvia::task<std::string> listTemplates(Context& c, const AlertListQuery& parameters) {
        ruvia::db_query filtered;
        filtered.select({ ruvia::db_selection::star("template"), ruvia::db_expr(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"name">(), "config").expression(filtered)).as("config_name"), ruvia::db_expr(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">(), "config").expression(filtered)).as("protocol_type") })
            .from(service::alert::entities::AlertRuleTemplateEntity::table_name(), "template")
            .join(ruvia::db_join_type::left, service::protocol::entities::ProtocolConfigEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"id">(), "config").expression(filtered), Op::equal, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), "template").expression(filtered)).expression(filtered), "config")
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">(), "template").expression(filtered)).expression(filtered)).owned()));
        appendTextFilter(parameters.get<"category">(), "category", filtered, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), "template").expression(filtered));
        ruvia::db_query listed;
        listed.select(ruvia::db_selection::star()).from("page_rows");
        const std::vector<std::string_view> fields{ service::alert::entities::AlertRuleTemplateEntity::column_name<"id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), "config_name", "protocol_type", service::alert::entities::AlertRuleTemplateEntity::column_name<"created_at">() };
        co_return co_await pageResult(c, parameters, filtered, listed, fields, service::alert::entities::AlertRuleTemplateEntity::column_name<"created_at">());
    }

    template <typename Context>
    ruvia::task<std::string> templateDetail(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "告警模板 ID 无效");
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::alert::entities::AlertRuleTemplateEntity>().query_builder();
        queryBuilder.select({ { "id", ruvia::db_expr(fieldJson(query, { service::alert::entities::AlertRuleTemplateEntity::column_name<"id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"conditions">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"applicable_protocols">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"created_by">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"created_at">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"updated_at">() })).cast(Type::text).expression(query) } }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()));
        co_return firstObject(co_await queryBuilder.get_raw_many(), "告警模板不存在");
    }

    template <typename Context>
    ruvia::task<void> createTemplate(Context& c, const TemplateInput& input) {
        alertRequest::validateConditions(input.get<"conditions">().view());
        if (const auto& protocols = input.get<"applicableProtocols">(); protocols && !protocols->is_array()) {
            service::common::fail(17002, "applicable_protocols 必须是数组", 400);
        }
        co_await ensureTemplateName(c, service::utils::trim(input.get<"name">().view()), std::nullopt);
        if (!input.get<"protocolConfigId">()->view().empty()) {
            co_await ensureProtocolConfig(c, input.get<"protocolConfigId">()->view());
        }
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        ruvia::db_query query;
        const std::array<std::string_view, 13> queryColumns{ service::alert::entities::AlertRuleTemplateEntity::column_name<"id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"conditions">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"applicable_protocols">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), service::alert::entities::AlertRuleTemplateEntity::column_name<"created_by">() };
        auto queryBuilder = c.db().template repository<service::alert::entities::AlertRuleTemplateEntity>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query), ruvia::db_expr::value(service::utils::trim(input.get<"name">().view())).expression(query), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"category">()->view())).expression(query), ruvia::db_expr::value("").expression(query)).expression(query), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"description">()->view())).expression(query), ruvia::db_expr::value("").expression(query)).expression(query), ruvia::db_expr::value(input.get<"severity">()->view()).expression(query), ruvia::db_expr(ruvia::db_expr::value(input.get<"conditions">().view()).expression(query)).cast(Type::jsonb).expression(query), ruvia::db_expr::value(input.get<"logic">()->view()).expression(query), ruvia::db_expr(ruvia::db_expr::value(input.get<"silenceDuration">()->value_).expression(query)).cast(Type::integer).expression(query), ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">()->view())).expression(query), ruvia::db_expr(ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()->value_).expression(query)).cast(Type::integer).expression(query), ruvia::db_expr(ruvia::db_expr::value(input.get<"applicableProtocols">() ? input.get<"applicableProtocols">()->view() : "[]").expression(query)).cast(Type::jsonb).expression(query), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr::value(input.get<"protocolConfigId">()->view()).expression(query), ruvia::db_expr::value("").expression(query)).expression(query)).cast(Type::uuid).expression(query), ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(query)).cast(Type::uuid).expression(query) });
        queryBuilder.insert_from(queryColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
    }

    template <typename Context>
    ruvia::task<void> updateTemplate(Context& c, std::string_view id, const TemplateInput& input) {
        alertRequest::validateConditions(input.get<"conditions">().view());
        if (const auto& protocols = input.get<"applicableProtocols">(); protocols && !protocols->is_array()) {
            service::common::fail(17002, "applicable_protocols 必须是数组", 400);
        }
        service::common::requireUuid(19002, id, "告警模板 ID 无效");
        co_await requireTemplate(c, id);
        co_await ensureTemplateName(c, service::utils::trim(input.get<"name">().view()), std::string(id));
        if (!input.get<"protocolConfigId">()->view().empty()) {
            co_await ensureProtocolConfig(c, input.get<"protocolConfigId">()->view());
        }
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::alert::entities::AlertRuleTemplateEntity>().update_builder();
        queryBuilder.set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), ruvia::db_expr::value(service::utils::trim(input.get<"name">().view())).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"category">(), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"category">()->view())).expression(query), ruvia::db_expr::value("").expression(query)).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"description">()->view())).expression(query), ruvia::db_expr::value("").expression(query)).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), ruvia::db_expr::value(input.get<"severity">()->view()).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"conditions">(), ruvia::db_expr(ruvia::db_expr::value(input.get<"conditions">().view()).expression(query)).cast(Type::jsonb).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), ruvia::db_expr::value(input.get<"logic">()->view()).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), ruvia::db_expr(ruvia::db_expr::value(input.get<"silenceDuration">()->value_).expression(query)).cast(Type::integer).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_condition">(), ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">()->view())).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_wait_seconds">(), ruvia::db_expr(ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()->value_).expression(query)).cast(Type::integer).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"applicable_protocols">(), ruvia::db_expr(ruvia::db_expr::value(input.get<"applicableProtocols">() ? input.get<"applicableProtocols">()->view() : "[]").expression(query)).cast(Type::jsonb).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"protocol_config_id">(), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr::value(input.get<"protocolConfigId">()->view()).expression(query), ruvia::db_expr::value("").expression(query)).expression(query)).cast(Type::uuid).expression(query) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(query) }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()));
        (void)co_await queryBuilder.execute();
    }

    template <typename Context>
    ruvia::task<void> removeTemplate(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "告警模板 ID 无效");
        co_await requireTemplate(c, id);
        ruvia::db_query removal;
        auto removalBuilder = c.db().template repository<service::alert::entities::AlertRuleTemplateEntity>().update_builder();
        removalBuilder.set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(removal) }).set({ service::alert::entities::AlertRuleTemplateEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(removal) }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()).expression(removal), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(removal)).cast(Type::uuid).expression(removal)).expression(removal)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).expression(removal)).expression(removal)).owned()));
        (void)co_await removalBuilder.execute();
    }

    template <typename Context>
    ruvia::task<std::string> applyTemplate(Context& c, const ApplyTemplateInput& input) {
        const auto templateId = input.get<"templateId">().view();
        const auto deviceIds = uniqueAlertIds(input.get<"deviceIds">());
        co_await requireTemplate(c, templateId);
        ruvia::db_query selected;
        selected.select(ruvia::db_selection::star()).from(service::alert::entities::AlertRuleTemplateEntity::table_name()).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()).expression(selected), Op::equal, ruvia::db_expr(ruvia::db_expr::value(templateId).expression(selected)).cast(Type::uuid).expression(selected)).expression(selected)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).expression(selected)).expression(selected)).owned()));
        ruvia::db_query requested;
        for (const auto& id : deviceIds) {
            requested.values({ ruvia::db_expr(ruvia::db_expr::value(id).expression(requested)).cast(Type::uuid).expression(requested) });
        }
        ruvia::db_query existing;
        const auto existingName = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), "selected").expression(existing), Op::concat, ruvia::db_expr::value(" - ").expression(existing)).expression(existing), Op::concat, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(existing)).expression(existing);
        existing.select(ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value(1).expression(existing)).cast(Type::integer).expression(existing))).from(service::alert::entities::AlertRuleEntity::table_name(), "existing").and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">(), "existing").expression(existing), Op::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(existing)).expression(existing)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"name">(), "existing").expression(existing), Op::equal, existingName).expression(existing)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">(), "existing").expression(existing)).expression(existing)).owned()));
        ruvia::db_query source;
        const auto name = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"name">(), "selected").expression(source), Op::concat, ruvia::db_expr::value(" - ").expression(source)).expression(source), Op::concat, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(source)).expression(source);
        source.select({ ruvia::db_expr(ruvia::db_expr::call("gen_random_uuid").expression(source)), ruvia::db_expr(name), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"severity">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"conditions">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"logic">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"silence_duration">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_condition">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"recovery_wait_seconds">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value("enabled").expression(source)).cast({ .custom_name_ = "status_enum" }).expression(source)), ruvia::db_expr(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"description">(), "selected").expression(source)), ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(source)).cast(Type::uuid).expression(source)) })
            .from("selected")
            .join(ruvia::db_join_type::cross, "requested")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(source), Op::equal, ruvia::db_expr::column("device_id", "requested").expression(source)).expression(source))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "device").expression(source)).expression(source)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_predicate::exists(existing).expression(source)).expression(source)).owned()));
        ruvia::db_query created;
        auto createdBuilder = c.db().template repository<service::alert::entities::AlertRuleEntity>().insert_builder();
        const std::array<std::string_view, 12> createdColumns{ service::alert::entities::AlertRuleEntity::column_name<"id">(), service::alert::entities::AlertRuleEntity::column_name<"name">(), service::alert::entities::AlertRuleEntity::column_name<"device_id">(), service::alert::entities::AlertRuleEntity::column_name<"severity">(), service::alert::entities::AlertRuleEntity::column_name<"conditions">(), service::alert::entities::AlertRuleEntity::column_name<"logic">(), service::alert::entities::AlertRuleEntity::column_name<"silence_duration">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_condition">(), service::alert::entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(), service::alert::entities::AlertRuleEntity::column_name<"status">(), service::alert::entities::AlertRuleEntity::column_name<"remark">(), service::alert::entities::AlertRuleEntity::column_name<"created_by">() };
        createdBuilder.insert_from(createdColumns, source).returning({ { "id", ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()).expression(created) } });
        ruvia::db_query count;
        count.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(count) }).expression(count))).from("created");
        ruvia::db_query ids;
        ids.select(ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()).expression(ids) }).expression(ids))).from("created");
        ruvia::db_query response;
        auto responseBuilder = c.db().template repository<service::alert::entities::AlertRuleEntity>().query_builder();
        responseBuilder.from_nothing();

        const std::array<ruvia::borrowed_text, 1> sourceColumns1{ { "device_id" } };
        responseBuilder.with("selected", selected).with("requested", requested, { .columns_ = sourceColumns1 }).with("created", createdBuilder.query()).select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { ruvia::db_expr(ruvia::db_expr::value("success").expression(response)).cast(Type::text).expression(response), ruvia::db_expr::subquery(count).expression(response), ruvia::db_expr(ruvia::db_expr::value("total").expression(response)).cast(Type::text).expression(response), ruvia::db_expr(ruvia::db_expr::value(static_cast<std::int64_t>(deviceIds.size())).expression(response)).cast(Type::integer).expression(response), ruvia::db_expr(ruvia::db_expr::value("createdIds").expression(response)).cast(Type::text).expression(response), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(ids).expression(response), ruvia::db_expr(ruvia::db_expr::value("[]").expression(response)).cast(Type::jsonb).expression(response) }).expression(response) }).expression(response)).cast(Type::text).expression(response) } });

        const auto result = co_await responseBuilder.get_raw_many();
        (void)co_await service::utils::callRpc(c, "alert", "refresh", "{}");
        co_return firstJson(result);
    }

    template <typename Context>
    ruvia::task<std::string> listRecords(Context& c, const AlertListQuery& parameters) {
        co_return co_await pageResult(c, parameters, recordFilter(c, parameters), recordListing(c), recordFields(), "triggered_at");
    }

    // Records page plus its rows (membership and content of the live records
    // channel); each row is the record's text exactly as it appears in the page.
    template <typename Context>
    ruvia::task<AlertRecordPage> recordPage(Context& c, const AlertListQuery& parameters) {
        AlertRecordPage page{ co_await listRecords(c, parameters), {} };
        const auto parsedPage = ruvia::json_value::parse(page.json);
        if (!parsedPage.has_value()) {
            throw std::runtime_error("invalid alert record page");
        }
        const auto& parsed = parsedPage.value();
        const auto list = parsed.template get<ruvia::json_value>("list").value();
        if (!list) {
            throw std::runtime_error("alert record page has no list");
        }
        (void)list->for_each_element([&page](const ruvia::json_value& record) {
            const auto id = record.template get<ruvia::string>("id").value();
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
        const auto records = validIds(recordIds);
        const auto rules = validIds(ruleIds);
        const auto devices = validIds(deviceIds);
        const auto visible = validIds(visibleIds);
        std::vector<AlertRecordRow> result;
        auto filtered = recordFilter(c, parameters);
        const auto id = ruvia::db_expr::column(Record::column_name<"id">(), "record").expression(filtered);
        std::optional<ruvia::db_expr> matches;
        if (!records.empty()) {
            matches = ruvia::db_expr::binary(id, Op::in, uuidList(filtered, records)).expression(filtered);
        }
        std::optional<ruvia::db_expr> related;
        if (!rules.empty()) {
            related = ruvia::db_expr::binary(ruvia::db_expr::column(Record::column_name<"rule_id">(), "record").expression(filtered), Op::in, uuidList(filtered, rules)).expression(filtered);
        }
        if (!devices.empty()) {
            const auto device = ruvia::db_expr::binary(ruvia::db_expr::column(Record::column_name<"device_id">(), "record").expression(filtered), Op::in, uuidList(filtered, devices)).expression(filtered);
            related = related ? ruvia::db_expr::binary(*related, Op::or_, device).expression(filtered) : device;
        }
        if (related && !visible.empty()) {
            const auto shown = ruvia::db_expr::binary(*related, Op::and_, ruvia::db_expr::binary(id, Op::in, uuidList(filtered, visible)).expression(filtered)).expression(filtered);
            matches = matches ? ruvia::db_expr::binary(*matches, Op::or_, shown).expression(filtered) : shown;
        }
        if (!matches) {
            co_return result;
        }
        filtered.and_where(ruvia::db_predicate(ruvia::db_expr(*matches).owned()));
        ruvia::db_query rows;
        auto rowsBuilder = c.db().template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("listed");
        rowsBuilder.with("page_rows", filtered).with("listed", recordListing(c)).select({ { "value0", ruvia::db_expr(ruvia::db_expr::column("id").expression(rows)).cast(Type::text).expression(rows) }, { "value1", ruvia::db_expr(fieldJson(rows, recordFields())).cast(Type::text).expression(rows) } }).from_cte("listed");

        for (const auto& row : co_await rowsBuilder.get_raw_many()) {
            result.push_back({ std::string(row[0].value().value_or(std::string_view{})), std::string(row[1].value().value_or(std::string_view{})) });
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> acknowledge(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "告警记录 ID 无效");
        ruvia::db_query acknowledgement;
        auto acknowledgementBuilder = c.db().template repository<service::alert::entities::OpenAlertRecordEntity>().update_builder();
        acknowledgementBuilder.set({ service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), ruvia::db_expr::value("acknowledged").expression(acknowledgement) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"acknowledged_at">(), ruvia::db_expr::call("now").expression(acknowledgement) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"acknowledged_by">(), ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(acknowledgement)).cast(Type::uuid).expression(acknowledgement) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(acknowledgement) }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">()).expression(acknowledgement), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(acknowledgement)).cast(Type::uuid).expression(acknowledgement)).expression(acknowledgement)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()).expression(acknowledgement), Op::equal, ruvia::db_expr::value("active").expression(acknowledgement)).expression(acknowledgement)).owned()));
        const auto result = co_await acknowledgementBuilder.execute();
        if (result.affected_rows() == 0) {
            service::common::fail(17003, "告警记录不存在或已处理", 404);
        }
    }

    template <typename Context>
    ruvia::task<void> batchAcknowledge(Context& c, const std::vector<std::string>& ids) {
        ruvia::db_query acknowledgement;
        auto acknowledgementBuilder = c.db().template repository<service::alert::entities::OpenAlertRecordEntity>().update_builder();
        acknowledgementBuilder.set({ service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), ruvia::db_expr::value("acknowledged").expression(acknowledgement) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"acknowledged_at">(), ruvia::db_expr::call("now").expression(acknowledgement) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"acknowledged_by">(), ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(acknowledgement)).cast(Type::uuid).expression(acknowledgement) }).set({ service::alert::entities::OpenAlertRecordEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(acknowledgement) }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">()).expression(acknowledgement), Op::in, uuidList(acknowledgement, ids)).expression(acknowledgement)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()).expression(acknowledgement), Op::equal, ruvia::db_expr::value("active").expression(acknowledgement)).expression(acknowledgement)).owned()));
        (void)co_await acknowledgementBuilder.execute();
    }

    template <typename Context>
    ruvia::task<std::string> stats(Context& c) {
        ruvia::db_query unresolved;
        const auto count = ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(unresolved) }).expression(unresolved);
        unresolved.select(ruvia::db_expr(count).as("total"));
        for (const auto severity : { "critical", "warning", "info" }) {
            unresolved.add_select(ruvia::db_expr(ruvia::db_expr(count).filter(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"severity">()).expression(unresolved), Op::equal, ruvia::db_expr::value(severity).expression(unresolved)).expression(unresolved)).owned())).expression(unresolved)).as(severity));
        }
        unresolved.add_select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">()).expression(unresolved) }, true).expression(unresolved)).as("affected_devices"))
            .from(service::alert::entities::OpenAlertRecordEntity::table_name())
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()).expression(unresolved), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("active").expression(unresolved), ruvia::db_expr::value("acknowledged").expression(unresolved) }).expression(unresolved)).expression(unresolved)).owned()));
        ruvia::db_query todayNew;
        todayNew.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(todayNew) }).expression(todayNew)).as("total")).from(service::alert::entities::OpenAlertRecordEntity::table_name()).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">()).expression(todayNew), Op::greater_equal, ruvia::db_expr(ruvia::db_expr::call("now").expression(todayNew)).cast(Type::date).expression(todayNew)).expression(todayNew)).owned()));
        ruvia::db_query acknowledged;
        acknowledged.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(acknowledged) }).expression(acknowledged)).as("total")).from(service::alert::entities::OpenAlertRecordEntity::table_name()).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()).expression(acknowledged), Op::equal, ruvia::db_expr::value("acknowledged").expression(acknowledged)).expression(acknowledged)).owned()));
        ruvia::db_query todayResolved;
        todayResolved.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(todayResolved) }).expression(todayResolved)).as("total")).from(service::alert::entities::OpenAlertRecordEntity::table_name()).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">()).expression(todayResolved), Op::equal, ruvia::db_expr::value("resolved").expression(todayResolved)).expression(todayResolved)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"resolved_at">()).expression(todayResolved), Op::greater_equal, ruvia::db_expr(ruvia::db_expr::call("now").expression(todayResolved)).cast(Type::date).expression(todayResolved)).expression(todayResolved)).owned()));
        ruvia::db_query result;
        auto resultBuilder = c.db().template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("unresolved");
        std::vector<ruvia::db_expr> values;
        for (const auto field : { "total", "critical", "warning", "info", "affected_devices" }) {
            values.push_back(ruvia::db_expr(ruvia::db_expr::value(field).expression(result)).cast(Type::text).expression(result));
            values.push_back(ruvia::db_expr::column(field, "unresolved").expression(result));
        }
        for (const auto& [key, table] : { std::pair{ "today_new", "today_new" }, std::pair{ "acknowledged", "acknowledged_summary" }, std::pair{ "today_resolved", "today_resolved" } }) {
            values.push_back(ruvia::db_expr(ruvia::db_expr::value(key).expression(result)).cast(Type::text).expression(result));
            values.push_back(ruvia::db_expr::column("total", table).expression(result));
        }
        resultBuilder.with("unresolved", unresolved).with("today_new", todayNew).with("acknowledged_summary", acknowledged).with("today_resolved", todayResolved).select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", values).expression(result)).cast(Type::text).expression(result) } }).from_cte("unresolved").join_cte(ruvia::db_join_type::cross, "today_new", "", {}).join_cte(ruvia::db_join_type::cross, "acknowledged_summary", "", {}).join_cte(ruvia::db_join_type::cross, "today_resolved", "", {});

        co_return firstJson(co_await resultBuilder.get_raw_many());
    }

  private:
    template <typename Context>
    static Query recordFilter(Context& c, const AlertListQuery& parameters) {
        using Record = service::alert::entities::OpenAlertRecordEntity;
        Query filtered;
        filtered.select(ruvia::db_selection::star("record")).from(Record::table_name(), "record");
        appendUuidFilter(parameters.get<"deviceId">(), "deviceId", filtered, ruvia::db_expr::column(Record::column_name<"device_id">(), "record").expression(filtered));
        appendUuidFilter(parameters.get<"ruleId">(), "ruleId", filtered, ruvia::db_expr::column(Record::column_name<"rule_id">(), "record").expression(filtered));
        appendTextFilter(parameters.get<"status">(), "status", filtered, ruvia::db_expr::column(Record::column_name<"status">(), "record").expression(filtered));
        appendTextFilter(parameters.get<"severity">(), "severity", filtered, ruvia::db_expr::column(Record::column_name<"severity">(), "record").expression(filtered));
        return filtered;
    }

    // Rows of the `page_rows` CTE with the rule and device names they display.
    template <typename Context>
    static Query recordListing(Context& c) {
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
            if (service::common::isUuid(id)) {
                result.push_back(id);
            }
        }
        return result;
    }

    static ruvia::db_expr uuidList(Query& query, const std::vector<std::string>& ids) {
        std::vector<ruvia::db_expr> values;
        values.reserve(ids.size());
        for (const auto& id : ids) {
            values.push_back(ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query));
        }
        return ruvia::db_expr::list(values).expression(query);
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
            service::common::fail(17003, std::string(notFound), 404);
        }
        return std::string(rows.front()[0].value().value_or(std::string_view{}));
    }

    static ruvia::db_expr fieldJson(Query& query, const std::vector<std::string_view>& fields) {
        std::vector<ruvia::db_expr> values;
        values.reserve(fields.size() * 2);
        for (const auto field : fields) {
            values.push_back(ruvia::db_expr(ruvia::db_expr::value(field).expression(query)).cast(Type::text).expression(query));
            auto value = ruvia::db_expr::column(field).expression(query);
            if (field.ends_with("_at") || field == "latest_trigger_time") {
                value = ruvia::db_expr::call("iot_utc_timestamp", { value }).expression(query);
            }
            values.push_back(value);
        }
        return ruvia::db_expr::call("jsonb_build_object", values).expression(query);
    }

    template <typename Context>
    static ruvia::task<std::string> pageResult(Context& c, const AlertListQuery& parameters, const Query& filtered, const Query& listed, std::vector<std::string_view> fields, std::string_view timeColumn) {
        service::common::Page pagination;
        pagination.page = static_cast<std::int64_t>(*parameters.get<"page">());
        pagination.pageSize = static_cast<std::int64_t>(*parameters.get<"pageSize">());
        if (pagination.page > INT64_MAX / pagination.pageSize) {
            service::common::fail(17002, "分页超出范围", 400);
        }
        pagination.offset = (pagination.page - 1) * pagination.pageSize;
        ruvia::db_query counted;
        counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(counted) }).expression(counted)).as("total")).from("filtered");
        ruvia::db_query page;
        page.select(ruvia::db_selection::star()).from("filtered").add_order_by(ruvia::db_expr::column(timeColumn).expression(page), ruvia::order_direction::desc).add_order_by(ruvia::db_expr::column("id").expression(page), ruvia::order_direction::desc).limit(static_cast<std::uint64_t>(pagination.pageSize)).offset(static_cast<std::uint64_t>(pagination.offset));
        ruvia::db_query rows;
        const std::vector<ruvia::db_order_term> order{ { ruvia::db_expr::column(timeColumn).expression(rows), ruvia::order_direction::desc }, { ruvia::db_expr::column("id").expression(rows), ruvia::order_direction::desc } };
        rows.select(ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { fieldJson(rows, fields) }, false, order).expression(rows))).from("listed");
        ruvia::db_query count;
        count.select(ruvia::db_expr(ruvia::db_expr::column("total").expression(count))).from("counted");
        ruvia::db_query result;
        auto resultBuilder = c.db().template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder();
        resultBuilder.from_nothing();
        const auto total = ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(count).expression(result), ruvia::db_expr::value(0).expression(result) }).expression(result);
        const auto pageSize = ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize).expression(result)).cast(Type::big_int).expression(result);
        const auto pages = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(pageSize, Op::equal, ruvia::db_expr::value(0).expression(result)).expression(result), ruvia::db_expr::value(0).expression(result) } }, ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(Type::numeric).expression(result), Op::divide, pageSize).expression(result) }).expression(result)).cast(Type::big_int).expression(result)).expression(result);
        resultBuilder.with("filtered", filtered).with("counted", counted).with("page_rows", page).with("listed", listed).select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { ruvia::db_expr(ruvia::db_expr::value("list").expression(result)).cast(Type::text).expression(result), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(rows).expression(result), ruvia::db_expr(ruvia::db_expr::value("[]").expression(result)).cast(Type::jsonb).expression(result) }).expression(result), ruvia::db_expr(ruvia::db_expr::value("total").expression(result)).cast(Type::text).expression(result), total, ruvia::db_expr(ruvia::db_expr::value("page").expression(result)).cast(Type::text).expression(result), ruvia::db_expr(ruvia::db_expr::value(pagination.page).expression(result)).cast(Type::big_int).expression(result), ruvia::db_expr(ruvia::db_expr::value("pageSize").expression(result)).cast(Type::text).expression(result), pageSize, ruvia::db_expr(ruvia::db_expr::value("totalPages").expression(result)).cast(Type::text).expression(result), pages }).expression(result)).cast(Type::text).expression(result) } });

        co_return firstJson(co_await resultBuilder.get_raw_many());
    }

    static void appendTextFilter(const std::optional<ruvia::string>& value, std::string_view, Query& query, const ruvia::db_expr& column, bool contains = false) {
        if (!value || value->view().empty()) {
            return;
        }
        query.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(column, contains ? Op::i_like : Op::equal, ruvia::db_expr::value(contains ? "%" + std::string(value->view()) + "%" : std::string(value->view())).expression(query)).expression(query)).owned()));
    }

    static void appendUuidFilter(const std::optional<ruvia::string>& value, std::string_view parameter, Query& query, const ruvia::db_expr& column) {
        if (!value || value->view().empty()) {
            return;
        }
        service::common::requireUuid(19002, value->view(), std::string(parameter) + " 无效");
        query.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(column, Op::equal, ruvia::db_expr(ruvia::db_expr::value(value->view()).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned()));
    }

    template <typename Context>
    static ruvia::task<void> ensureDevice(Context& c, std::string_view id) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1).expression(query)).cast(Type::integer).expression(query) } }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17003, "关联设备不存在", 404);
        }
    }

    template <typename Context>
    static ruvia::task<void> ensureProtocolConfig(Context& c, std::string_view id) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::protocol::entities::ProtocolConfigEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1).expression(query)).cast(Type::integer).expression(query) } }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17003, "协议配置不存在", 404);
        }
    }

    template <typename Context>
    static ruvia::task<void> requireRule(Context& c, std::string_view id) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::alert::entities::AlertRuleEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1).expression(query)).cast(Type::integer).expression(query) } }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17003, "告警规则不存在", 404);
        }
    }

    template <typename Context>
    static ruvia::task<void> requireTemplate(Context& c, std::string_view id) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::alert::entities::AlertRuleTemplateEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1).expression(query)).cast(Type::integer).expression(query) } }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17003, "告警模板不存在", 404);
        }
    }

    template <typename Context>
    static ruvia::task<void> ensureRuleName(Context& c, std::string_view name, std::string_view deviceId, const std::optional<std::string>& excluded) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::alert::entities::AlertRuleEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1).expression(query)).cast(Type::integer).expression(query) } }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"name">()).expression(query), Op::equal, ruvia::db_expr::value(name).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()));
        queryBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"device_id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(deviceId).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned()));
        if (excluded && !excluded->empty()) {
            queryBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleEntity::column_name<"id">()).expression(query), Op::not_equal, ruvia::db_expr(ruvia::db_expr::value(*excluded).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned()));
        }
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(17009, "该设备已存在同名告警规则", 409);
        }
    }

    template <typename Context>
    static ruvia::task<void> ensureTemplateName(Context& c, std::string_view name, const std::optional<std::string>& excluded) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::alert::entities::AlertRuleTemplateEntity>().query_builder();
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::value(1).expression(query)).cast(Type::integer).expression(query) } }).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"name">()).expression(query), Op::equal, ruvia::db_expr::value(name).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"deleted_at">()).expression(query)).expression(query)).owned()));
        if (excluded && !excluded->empty()) {
            queryBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::AlertRuleTemplateEntity::column_name<"id">()).expression(query), Op::not_equal, ruvia::db_expr(ruvia::db_expr::value(*excluded).expression(query)).cast(Type::uuid).expression(query)).expression(query)).owned()));
        }
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(17009, "告警模板名称已存在", 409);
        }
    }
};

} // namespace service::alert
