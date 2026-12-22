#include "service/modules/alert/template/template.service.h"

#include <array>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/alert/alert.entity.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/alert/listing/listing.internal.h"
#include "service/modules/alert/rule/rule.internal.h"
#include "service/modules/alert/validation/validation.internal.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/text.h"

namespace service::alert {

namespace {

using Type = ruvia::db_data_type;
using Template = entities::AlertRuleTemplateEntity;
using Rule = entities::AlertRuleEntity;
using Device = service::device::entities::DeviceEntity;
using ProtocolConfig = service::protocol::entities::ProtocolConfigEntity;

ruvia::task<void> ensureProtocolConfig(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<ProtocolConfig>().query_builder();
    queryBuilder.where(ruvia::db_expr::column(ProtocolConfig::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(ProtocolConfig::column_name<"deleted_at">()).is_null());
    if (!co_await queryBuilder.get_exists()) {
        service::common::fail(kNotFoundErrorCode, "协议配置不存在", 404);
    }
}

ruvia::task<void> requireTemplate(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<Template>().query_builder();
    queryBuilder.where(ruvia::db_expr::column(Template::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Template::column_name<"deleted_at">()).is_null());
    if (!co_await queryBuilder.get_exists()) {
        service::common::fail(kNotFoundErrorCode, "告警模板不存在", 404);
    }
}

ruvia::task<void> ensureTemplateName(service::middleware::RequestContext& c, std::string_view name, std::string_view excluded = {}) {
    auto queryBuilder = db(c).repository<Template>().query_builder();
    queryBuilder.where(ruvia::db_expr::column(Template::column_name<"name">()) == name)
        .and_where(ruvia::db_expr::column(Template::column_name<"deleted_at">()).is_null());
    if (!excluded.empty()) {
        queryBuilder.and_where(ruvia::db_expr::column(Template::column_name<"id">()) != ruvia::db_expr::value(excluded).cast(Type::uuid));
    }
    if (co_await queryBuilder.get_exists()) {
        service::common::fail(kConflictErrorCode, "告警模板名称已存在", 409);
    }
}

void validateTemplate(const TemplateInput& input) {
    alertRequest::validateConditions(input.get<"conditions">());
    if (const auto& protocols = input.get<"applicableProtocols">(); protocols && !protocols->is_array()) {
        service::common::fail(kInvalidRequestErrorCode, "applicable_protocols 必须是数组", 400);
    }
}

} // namespace

ruvia::task<std::string> AlertTemplateService::list(service::middleware::RequestContext& c, const AlertListQuery& parameters) {
    ruvia::db_query filtered;
    filtered.select({ ruvia::db_selection::star("template"), ProtocolConfig::column<"name">("config").as("config_name"), ProtocolConfig::column<"protocol">("config").as("protocol_type") })
        .from(Template::table_name(), "template")
        .join(ruvia::db_join_type::left, ProtocolConfig::table_name(), "config", ProtocolConfig::column<"id">("config") == Template::column<"protocol_config_id">("template"))
        .and_where(Template::column<"deleted_at">("template").is_null());
    listing::appendTextFilter(parameters.get<"category">(), filtered, Template::column<"category">("template").to_expr());
    ruvia::db_query listed;
    listed.select(ruvia::db_selection::star()).from("page_rows");
    constexpr std::array<std::string_view, 11> fields{
        Template::column_name<"id">(),
        Template::column_name<"name">(),
        Template::column_name<"category">(),
        Template::column_name<"description">(),
        Template::column_name<"severity">(),
        Template::column_name<"logic">(),
        Template::column_name<"silence_duration">(),
        Template::column_name<"protocol_config_id">(),
        "config_name",
        "protocol_type",
        Template::column_name<"created_at">(),
    };
    co_return co_await listing::pageResult(c, parameters, filtered, listed, fields, Template::column_name<"created_at">());
}

ruvia::task<std::string> AlertTemplateService::detail(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "告警模板 ID 无效");
    auto queryBuilder = db(c).repository<Template>().query_builder();
    constexpr std::array<std::string_view, 15> fields{
        Template::column_name<"id">(),
        Template::column_name<"name">(),
        Template::column_name<"category">(),
        Template::column_name<"description">(),
        Template::column_name<"severity">(),
        Template::column_name<"conditions">(),
        Template::column_name<"logic">(),
        Template::column_name<"silence_duration">(),
        Template::column_name<"recovery_condition">(),
        Template::column_name<"recovery_wait_seconds">(),
        Template::column_name<"applicable_protocols">(),
        Template::column_name<"protocol_config_id">(),
        Template::column_name<"created_by">(),
        Template::column_name<"created_at">(),
        Template::column_name<"updated_at">(),
    };
    queryBuilder.select({ { "id", listing::fieldJson(fields).cast(Type::text) } })
        .and_where(Template::column<"id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(Template::column<"deleted_at">().is_null());
    auto item = co_await queryBuilder.get_scalar<std::string>();
    if (!item) {
        service::common::fail(kNotFoundErrorCode, "告警模板不存在", 404);
    }
    co_return std::move(*item);
}

ruvia::task<void> AlertTemplateService::create(service::middleware::RequestContext& c, const TemplateInput& input) {
    validateTemplate(input);
    const auto name = service::utils::trim(input.get<"name">().view());
    co_await ensureTemplateName(c, name);
    if (!input.get<"protocolConfigId">().view().empty()) {
        co_await ensureProtocolConfig(c, input.get<"protocolConfigId">().view());
    }
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    constexpr std::array<std::string_view, 13> queryColumns{
        Template::column_name<"id">(),
        Template::column_name<"name">(),
        Template::column_name<"category">(),
        Template::column_name<"description">(),
        Template::column_name<"severity">(),
        Template::column_name<"conditions">(),
        Template::column_name<"logic">(),
        Template::column_name<"silence_duration">(),
        Template::column_name<"recovery_condition">(),
        Template::column_name<"recovery_wait_seconds">(),
        Template::column_name<"applicable_protocols">(),
        Template::column_name<"protocol_config_id">(),
        Template::column_name<"created_by">(),
    };
    auto queryBuilder = db(c).repository<Template>().insert_builder();
    ruvia::db_values_builder queryValues(queryColumns);
    queryValues.row({
        ruvia::db_expr::value(id).cast(Type::uuid),
        ruvia::db_expr::value(name),
        ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"category">().view())), ruvia::db_expr::value("")),
        ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"description">().view())), ruvia::db_expr::value("")),
        ruvia::db_expr::value(input.get<"severity">().view()),
        ruvia::db_expr::value(input.get<"conditions">().view()).cast(Type::jsonb),
        ruvia::db_expr::value(input.get<"logic">().view()),
        ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer),
        ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">().view())),
        ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer),
        ruvia::db_expr::value(input.get<"applicableProtocols">() ? input.get<"applicableProtocols">()->view() : "[]").cast(Type::jsonb),
        ruvia::db_expr::null_if(ruvia::db_expr::value(input.get<"protocolConfigId">().view()), ruvia::db_expr::value("")).cast(Type::uuid),
        ruvia::db_expr::value(c.userId).cast(Type::uuid),
    });
    queryBuilder.insert_from(queryColumns, queryValues.query());
    (void)co_await queryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> AlertTemplateService::update(service::middleware::RequestContext& c, std::string_view id, const TemplateInput& input) {
    validateTemplate(input);
    service::common::requireUuid(kInvalidRequestErrorCode, id, "告警模板 ID 无效");
    co_await requireTemplate(c, id);
    const auto name = service::utils::trim(input.get<"name">().view());
    co_await ensureTemplateName(c, name, id);
    if (!input.get<"protocolConfigId">().view().empty()) {
        co_await ensureProtocolConfig(c, input.get<"protocolConfigId">().view());
    }
    auto queryBuilder = db(c).repository<Template>().update_builder();
    queryBuilder.set(Template::column<"name">().set(name))
        .set(Template::column<"category">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"category">().view())), ruvia::db_expr::value(""))))
        .set(Template::column<"description">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(service::utils::trim(input.get<"description">().view())), ruvia::db_expr::value(""))))
        .set(Template::column<"severity">().set(input.get<"severity">().view()))
        .set(Template::column<"conditions">().set(ruvia::db_expr::value(input.get<"conditions">().view()).cast(Type::jsonb)))
        .set(Template::column<"logic">().set(input.get<"logic">().view()))
        .set(Template::column<"silence_duration">().set(ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer)))
        .set(Template::column<"recovery_condition">().set(service::utils::trim(input.get<"recoveryCondition">().view())))
        .set(Template::column<"recovery_wait_seconds">().set(ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer)))
        .set(Template::column<"applicable_protocols">().set(ruvia::db_expr::value(input.get<"applicableProtocols">() ? input.get<"applicableProtocols">()->view() : "[]").cast(Type::jsonb)))
        .set(Template::column<"protocol_config_id">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(input.get<"protocolConfigId">().view()), ruvia::db_expr::value("")).cast(Type::uuid)))
        .set(Template::column<"updated_at">().set_now())
        .and_where(ruvia::db_expr::column(Template::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Template::column_name<"deleted_at">()).is_null());
    (void)co_await queryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> AlertTemplateService::remove(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "告警模板 ID 无效");
    co_await requireTemplate(c, id);
    auto removalBuilder = db(c).repository<Template>().update_builder();
    removalBuilder.set(Template::column<"deleted_at">().set_now())
        .set(Template::column<"updated_at">().set_now())
        .and_where(ruvia::db_expr::column(Template::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Template::column_name<"deleted_at">()).is_null());
    (void)co_await removalBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<std::string> AlertTemplateService::apply(service::middleware::RequestContext& c, const ApplyTemplateInput& input) {
    const auto templateId = input.get<"templateId">().view();
    const auto deviceIds = uniqueAlertIds(input.get<"deviceIds">());
    co_await requireTemplate(c, templateId);
    (void)co_await service::device::DeviceAccessService::requireAll(c, deviceIds, service::device::DeviceAccessLevel::operate, c.userId);
    ruvia::db_query selected;
    selected.select(ruvia::db_selection::star()).from(Template::table_name()).and_where(ruvia::db_expr::column(Template::column_name<"id">()) == ruvia::db_expr::value(templateId).cast(Type::uuid)).and_where(ruvia::db_expr::column(Template::column_name<"deleted_at">()).is_null());
    const std::array<std::string_view, 1> requestedColumns{ Rule::column_name<"device_id">() };
    ruvia::db_values_builder requested(requestedColumns);
    for (const auto& id : deviceIds) {
        requested.row({ ruvia::db_expr::value(id).cast(Type::uuid) });
    }
    ruvia::db_query existing;
    const auto existingName = Template::column<"name">("selected").to_expr().concat(ruvia::db_expr::value(" - ")).concat(Device::column<"name">("device").to_expr());
    existing.select(ruvia::db_expr::value(1).cast(Type::integer)).from(Rule::table_name(), "existing").and_where(Rule::column<"device_id">("existing") == Device::column<"id">("device")).and_where(Rule::column<"name">("existing").to_expr() == existingName).and_where(Rule::column<"deleted_at">("existing").is_null());
    ruvia::db_query source;
    source.select({
                      ruvia::db_expr::call("gen_random_uuid"),
                      existingName,
                      Device::column<"id">("device").to_expr(),
                      Template::column<"severity">("selected").to_expr(),
                      Template::column<"conditions">("selected").to_expr(),
                      Template::column<"logic">("selected").to_expr(),
                      Template::column<"silence_duration">("selected").to_expr(),
                      Template::column<"recovery_condition">("selected").to_expr(),
                      Template::column<"recovery_wait_seconds">("selected").to_expr(),
                      ruvia::db_expr::value("enabled").cast({ .custom_name_ = "status_enum" }),
                      Template::column<"description">("selected").to_expr(),
                      ruvia::db_expr::value(c.userId).cast(Type::uuid),
                  })
        .from("selected")
        .join(ruvia::db_join_type::cross, "requested")
        .join(ruvia::db_join_type::inner, Device::table_name(), Device::column<"id">("device").to_expr() == ruvia::db_expr::table_column("requested", "device_id"))
        .and_where(Device::column<"deleted_at">("device").is_null())
        .and_where(!ruvia::db_predicate::exists(existing));
    auto json = co_await db(c).in_transaction([&c, &source, &selected, &requested, &deviceIds](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
        auto createdBuilder = transaction.repository<Rule>().insert_builder();
        createdBuilder.insert_from(rule::kInsertColumns, source)
            .with("selected", selected)
            .with("requested", requested)
            .returning({ { "id", Rule::column<"id">().to_expr().cast(Type::text) } });
        auto ids = co_await createdBuilder.get_scalars<std::string>();
        ruvia::model_array<ruvia::model_string> createdIds;
        createdIds.reserve(ids.size());
        for (auto& id : ids) {
            if (!id.empty()) {
                co_await service::auth::ResourceAcl::grantCreatorManage(
                    transaction,
                    c.worker_state<service::common::UuidV7State>(),
                    c.userId,
                    "alert_rule",
                    id
                );
            }
            createdIds.push_back(ruvia::model_string(std::move(id)));
        }
        ApplyTemplateResult response;
        response.set<"success">(static_cast<std::int64_t>(ids.size()))
            .set<"total">(static_cast<std::int64_t>(deviceIds.size()))
            .set<"createdIds">(std::move(createdIds));
        co_return ruvia::to_json(response);
    });
    co_await rule::notifyCommitted(c);
    co_return json;
}

} // namespace service::alert
