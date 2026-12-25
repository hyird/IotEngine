#include "service/modules/alert/template/template.service.h"

#include <array>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/entities/alert.entity.h"
#include "service/entities/device.entity.h"
#include "service/entities/protocol.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/alert/alert.entity.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/listing/listing.internal.h"
#include "service/modules/alert/rule/rule.internal.h"
#include "service/modules/alert/validation/validation.internal.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/text.h"

namespace service::alert {

namespace {

using Type = ruvia::db_data_type;
using Template = service::entities::AlertTemplateEntity;
using Rule = service::entities::AlertRuleEntity;
using Device = service::entities::DeviceEntity;
using ProtocolConfig = service::entities::ProtocolConfigEntity;

ruvia::task<service::common::Result<void>> ensureProtocolConfig(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<ProtocolConfig>().query_builder();
    queryBuilder.where(ruvia::db_expr::column(ProtocolConfig::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(ProtocolConfig::column_name<"deleted_at">()).is_null());
    if (!co_await queryBuilder.get_exists()) {
        co_return service::common::err(kNotFoundErrorCode, "协议配置不存在", 404);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> requireTemplate(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<Template>().query_builder();
    queryBuilder.where(ruvia::db_expr::column(Template::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Template::column_name<"deleted_at">()).is_null());
    if (!co_await queryBuilder.get_exists()) {
        co_return service::common::err(kNotFoundErrorCode, "告警模板不存在", 404);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> ensureTemplateName(service::middleware::RequestContext& c, std::string_view name, std::string_view excluded = {}) {
    auto queryBuilder = db(c).repository<Template>().query_builder();
    queryBuilder.where(ruvia::db_expr::column(Template::column_name<"name">()) == name)
        .and_where(ruvia::db_expr::column(Template::column_name<"deleted_at">()).is_null());
    if (!excluded.empty()) {
        queryBuilder.and_where(ruvia::db_expr::column(Template::column_name<"id">()) != ruvia::db_expr::value(excluded).cast(Type::uuid));
    }
    if (co_await queryBuilder.get_exists()) {
        co_return service::common::err(kConflictErrorCode, "告警模板名称已存在", 409);
    }
    co_return service::common::Result<void>{};
}

} // namespace

ruvia::task<service::common::Result<std::string>> AlertTemplateService::list(service::middleware::RequestContext& c, const AlertListQuery& parameters) {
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

ruvia::task<service::common::Result<std::string>> AlertTemplateService::detail(service::middleware::RequestContext& c, std::string_view id) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "告警模板 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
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
        co_return service::common::err(kNotFoundErrorCode, "告警模板不存在", 404);
    }
    co_return std::move(*item);
}

ruvia::task<service::common::Result<void>> AlertTemplateService::create(service::middleware::RequestContext& c, const TemplateInput& input) {
    const auto name = service::utils::trim(input.get<"name">().view());
    if (auto unique = co_await ensureTemplateName(c, name); !unique) {
        co_return service::common::err(std::move(unique.error()));
    }
    if (!input.get<"protocolConfigId">().view().empty()) {
        if (auto config = co_await ensureProtocolConfig(c, input.get<"protocolConfigId">().view()); !config) {
            co_return service::common::err(std::move(config.error()));
        }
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
        ruvia::db_expr::value(ruvia::to_json(input.get<"conditions">())).cast(Type::jsonb),
        ruvia::db_expr::value(input.get<"logic">().view()),
        ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer),
        ruvia::db_expr::value(service::utils::trim(input.get<"recoveryCondition">().view())),
        ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer),
        ruvia::db_expr::value(ruvia::to_json(input.get<"applicableProtocols">())).cast(Type::jsonb),
        ruvia::db_expr::null_if(ruvia::db_expr::value(input.get<"protocolConfigId">().view()), ruvia::db_expr::value("")).cast(Type::uuid),
        ruvia::db_expr::value(c.userId).cast(Type::uuid),
    });
    queryBuilder.insert_from(queryColumns, queryValues.query());
    (void)co_await queryBuilder.execute();
    common::changed(c, message::live::topic::kAlertRule);
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> AlertTemplateService::update(service::middleware::RequestContext& c, std::string_view id, const TemplateInput& input) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "告警模板 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (auto exists = co_await requireTemplate(c, id); !exists) {
        co_return service::common::err(std::move(exists.error()));
    }
    const auto name = service::utils::trim(input.get<"name">().view());
    if (auto unique = co_await ensureTemplateName(c, name, id); !unique) {
        co_return service::common::err(std::move(unique.error()));
    }
    if (!input.get<"protocolConfigId">().view().empty()) {
        if (auto config = co_await ensureProtocolConfig(c, input.get<"protocolConfigId">().view()); !config) {
            co_return service::common::err(std::move(config.error()));
        }
    }
    auto queryBuilder = db(c).repository<Template>().update_builder();
    queryBuilder.set(Template::column<"name">().set(name))
        .set(Template::column<"category">().set_null_if_empty(service::utils::trim(input.get<"category">().view())))
        .set(Template::column<"description">().set_null_if_empty(service::utils::trim(input.get<"description">().view())))
        .set(Template::column<"severity">().set(input.get<"severity">().view()))
        .set(Template::column<"conditions">().set(ruvia::db_expr::value(ruvia::to_json(input.get<"conditions">())).cast(Type::jsonb)))
        .set(Template::column<"logic">().set(input.get<"logic">().view()))
        .set(Template::column<"silence_duration">().set(ruvia::db_expr::value(input.get<"silenceDuration">()).cast(Type::integer)))
        .set(Template::column<"recovery_condition">().set(service::utils::trim(input.get<"recoveryCondition">().view())))
        .set(Template::column<"recovery_wait_seconds">().set(ruvia::db_expr::value(input.get<"recoveryWaitSeconds">()).cast(Type::integer)))
        .set(Template::column<"applicable_protocols">().set(ruvia::db_expr::value(ruvia::to_json(input.get<"applicableProtocols">())).cast(Type::jsonb)))
        .set(Template::column<"protocol_config_id">().set_null_if_empty(input.get<"protocolConfigId">().view()))
        .set(Template::column<"updated_at">().set_now())
        .and_where(ruvia::db_expr::column(Template::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Template::column_name<"deleted_at">()).is_null());
    if ((co_await queryBuilder.execute()).affected_rows()) {
        common::changed(c, message::live::topic::kAlertRule);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> AlertTemplateService::remove(service::middleware::RequestContext& c, std::string_view id) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "告警模板 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (auto exists = co_await requireTemplate(c, id); !exists) {
        co_return service::common::err(std::move(exists.error()));
    }
    auto removalBuilder = db(c).repository<Template>().update_builder();
    removalBuilder.set(Template::column<"deleted_at">().set_now())
        .set(Template::column<"updated_at">().set_now())
        .and_where(ruvia::db_expr::column(Template::column_name<"id">()) == ruvia::db_expr::value(id).cast(Type::uuid))
        .and_where(ruvia::db_expr::column(Template::column_name<"deleted_at">()).is_null());
    if ((co_await removalBuilder.execute()).affected_rows()) {
        common::changed(c, message::live::topic::kAlertRule);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<ApplyTemplateResult>> AlertTemplateService::apply(service::middleware::RequestContext& c, const ApplyTemplateInput& input) {
    const auto templateId = input.get<"templateId">().view();
    const auto deviceIds = uniqueAlertIds(input.get<"deviceIds">());
    if (auto exists = co_await requireTemplate(c, templateId); !exists) {
        co_return service::common::err(std::move(exists.error()));
    }
    if (auto allowed = co_await service::device::DeviceAccessService::requireAll(c, deviceIds, service::device::DeviceAccessLevel::operate); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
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
    rule::Changes changes;
    infra::database::CommitId xid;
    co_await infra::database::commitAndNotify(infra::database::onCommit(c, xid), [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto createdBuilder = transaction.repository<Rule>().insert_builder();
        createdBuilder.insert_from(rule::kInsertColumns, source)
            .with("selected", selected)
            .with("requested", requested)
            .on_conflict(ruvia::db_do_nothing{})
            .returning({ Rule::column<"id">().select(), Rule::column<"device_id">().select(), infra::database::CommitId::selection() });
        for (const auto created : co_await createdBuilder.get_raw_many()) {
            if (changes.rules.empty()) {
                xid.observe(created.at("xid").as<std::string>().value());
            }
            changes.rules.push_back(created.at("id").as<std::string>().value());
            changes.devices.push_back(created.at("device_id").as<std::string>().value());
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.worker_state<service::common::UuidV7State>(),
                c.userId,
                "alert_rule",
                changes.rules.back()
            );
        }
    },
                                              [&] {
                                                  changes.notify(c, true);
                                              });
    auto& created = changes.rules;
    ruvia::model_array<ruvia::model_string> createdIds;
    createdIds.reserve(created.size());
    for (auto& id : created) {
        createdIds.push_back(ruvia::model_string(std::move(id)));
    }
    ApplyTemplateResult response;
    response.set<"success">(static_cast<std::int64_t>(created.size()))
        .set<"total">(static_cast<std::int64_t>(deviceIds.size()))
        .set<"createdIds">(std::move(createdIds));
    co_return response;
}

} // namespace service::alert
