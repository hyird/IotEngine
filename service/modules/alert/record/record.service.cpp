#include "service/modules/alert/record/record.service.h"

#include <array>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/timestamp.h"
#include "service/entities/alert.entity.h"
#include "service/entities/device.entity.h"
#include "service/modules/alert/alert.entity.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/listing/listing.internal.h"
#include "service/modules/alert/validation/validation.internal.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_scope_query.service.h"

namespace service::alert {

namespace {

using service::middleware::LiveCollection;
using Type = ruvia::db_data_type;
using Record = service::entities::AlertRecordEntity;
using Rule = service::entities::AlertRuleEntity;
using Device = service::entities::DeviceEntity;

constexpr std::array<std::string_view, 13> kRecordFields{
    Record::column_name<"id">(),
    Record::column_name<"rule_id">(),
    "rule_name",
    Record::column_name<"device_id">(),
    "device_name",
    Record::column_name<"severity">(),
    Record::column_name<"status">(),
    Record::column_name<"message">(),
    Record::column_name<"detail">(),
    Record::column_name<"triggered_at">(),
    Record::column_name<"acknowledged_at">(),
    Record::column_name<"acknowledged_by">(),
    Record::column_name<"resolved_at">(),
};

service::common::Result<ruvia::db_query> recordFilter(const AlertListQuery& parameters, const service::device::DeviceActor& actor) {
    ruvia::db_query filtered;
    filtered.select(ruvia::db_selection::star("record")).from(Record::table_name(), "record");
    if (!actor.superadmin) {
        filtered.and_where(Record::column<"device_id">("record").in(service::device::DeviceScopeQuery::visibleIds(actor)));
    }
    if (auto valid = listing::appendUuidFilter(parameters.get<"deviceId">(), "deviceId", filtered, Record::column<"device_id">("record").to_expr()); !valid) {
        return service::common::err(std::move(valid.error()));
    }
    if (auto valid = listing::appendUuidFilter(parameters.get<"ruleId">(), "ruleId", filtered, Record::column<"rule_id">("record").to_expr()); !valid) {
        return service::common::err(std::move(valid.error()));
    }
    listing::appendTextFilter(parameters.get<"status">(), filtered, Record::column<"status">("record").to_expr());
    listing::appendTextFilter(parameters.get<"severity">(), filtered, Record::column<"severity">("record").to_expr());
    return filtered;
}

ruvia::db_query recordListing() {
    ruvia::db_query listed;
    listed.select({ ruvia::db_selection::star("page_rows"), Rule::column<"name">("rule").as("rule_name"), Device::column<"name">("device").as("device_name") })
        .from("page_rows")
        .join(ruvia::db_join_type::left, Rule::table_name(), "rule", Rule::column<"id">("rule") == Record::column<"rule_id">("page_rows"))
        .join(ruvia::db_join_type::inner, Device::table_name(), Device::column<"id">("device") == Record::column<"device_id">("page_rows"));
    return listed;
}

ruvia::db_query recordSnapshots() {
    ruvia::db_query snapshots;
    snapshots.select({ Record::column<"id">("listed").to_expr(), Record::column<"triggered_at">("listed").to_expr(), listing::fieldJson(kRecordFields).cast(Type::text).as("json") })
        .from("listed");
    return snapshots;
}

auto activeDevices(service::middleware::RequestContext& c, const ruvia::db_predicate& matches, bool oneShot = false) {
    const auto database = oneShot ? db(c).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot) : db(c);
    auto lookup = database.repository<Record>().query_builder();
    lookup.select({ { "device_id", Record::column<"device_id">().to_expr().cast(Type::text) } })
        .and_where(matches)
        .and_where(Record::column<"status">().to_expr() == alertRecordStatusText(AlertRecordStatus::Active));
    return lookup;
}

ruvia::task<bool> acknowledgeActive(service::middleware::RequestContext& c, const ruvia::db_predicate& matches, bool oneShot = false) {
    // 批量确认前一次性按主键升序加行锁，避免并发批量确认或告警处理器写行交叉导致死锁。
    ruvia::db_query locked;
    locked.select({ Record::column<"id">().to_expr() })
        .from(Record::table_name())
        .where(matches)
        .and_where(Record::column<"status">().to_expr() == alertRecordStatusText(AlertRecordStatus::Active))
        .order_by(Record::column<"id">().to_expr())
        .lock({ .mode_ = ruvia::db_row_lock::update });

    const auto database = oneShot ? db(c).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot) : db(c);
    auto update = database.repository<Record>().update_builder("target");
    update.with("locked", locked)
        .set(Record::column<"status">().set(alertRecordStatusText(AlertRecordStatus::Acknowledged)))
        .set(Record::column<"acknowledged_at">().set_now())
        .set(Record::column<"acknowledged_by">().set(ruvia::db_expr::value(c.userId).cast(Type::uuid)))
        .set(Record::column<"updated_at">().set_now());
    ruvia::pg_write_query_builder(update).update_from_cte("locked");
    update.where(Record::column<"id">("target").to_expr() == ruvia::db_expr::table_column("locked", "id"))
        .returning({ { "id", Record::column<"id">("target").to_expr().cast(Type::text) } });
    const auto ids = co_await update.get_scalars<std::string>();
    if (ids.empty()) {
        co_return false;
    }
    common::changed(c, message::live::topic::kAlert, message::live::joinIds(ids));
    co_return true;
}

} // namespace

ruvia::task<service::common::Result<AlertRecordPage>> AlertRecordService::page(service::middleware::RequestContext& c, const AlertListQuery& parameters) {
    const auto actorResult = co_await service::device::DeviceAccessService::actor(c);
    if (!actorResult) {
        co_return service::common::err(actorResult.error());
    }
    const auto& actor = *actorResult;
    auto filtered = recordFilter(parameters, actor);
    if (!filtered) {
        co_return service::common::err(std::move(filtered.error()));
    }
    auto paged = listing::pageRows(parameters, Record::column_name<"triggered_at">());
    if (!paged) {
        co_return service::common::err(std::move(paged.error()));
    }
    auto query = db(c).repository<Record>().query_builder("counted");
    // The count survives even when OFFSET skips every row. Only real records seed the cache.
    query.with("filtered", *filtered)
        .with("counted", listing::countRows())
        .with("page_rows", *paged)
        .with("listed", recordListing())
        .with("snapshots", recordSnapshots())
        .from_cte("counted")
        .join_cte(ruvia::db_join_type::left, "snapshots", "snapshot", Record::column<"id">("snapshot").is_not_null())
        .select({ { "total", ruvia::db_expr::table_column("counted", "total") }, { "id", Record::column<"id">("snapshot").to_expr() }, { "json", ruvia::db_expr::table_column("snapshot", "json") } })
        .order_by(Record::column<"triggered_at">("snapshot").desc())
        .add_order_by(Record::column<"id">("snapshot").desc());

    auto rows = co_await query.get_many<entities::AlertPageRow>();
    AlertRecordPage page;
    page.total = rows.front().get<"total">();
    if (rows.front().has_value<"id">()) {
        page.rows.reserve(rows.size());
        page.visibleIds.reserve(rows.size());
        for (auto& row : rows) {
            const auto& id = row.get<"id">();
            page.visibleIds.push_back(id);
            page.rows.push_back({ id.to_string(), ruvia::json_value::parse(std::move(row).take<"json">()).value() });
        }
    }
    co_return page;
}

ruvia::task<service::common::Result<std::vector<LiveCollection::Row>>> AlertRecordService::rows(
    service::middleware::RequestContext& c,
    const AlertListQuery& parameters,
    const AlertRecordChanges& changes,
    const std::vector<ruvia::uuid>& visibleIds
) {
    const auto actorResult = co_await service::device::DeviceAccessService::actor(c);
    if (!actorResult) {
        co_return service::common::err(actorResult.error());
    }
    const auto& actor = *actorResult;
    const auto& [records, rules, devices] = changes;
    std::vector<LiveCollection::Row> result;
    const auto id = Record::column<"id">("record");
    ruvia::db_predicate matches;
    if (!records.empty()) {
        matches = id.in(records);
    }
    if (!visibleIds.empty() && (!rules.empty() || !devices.empty())) {
        ruvia::db_predicate related;
        if (!rules.empty()) {
            related = Record::column<"rule_id">("record").in(rules);
        }
        if (!devices.empty()) {
            related.or_where(Record::column<"device_id">("record").in(devices));
        }
        matches.or_where(std::move(related) && id.in(visibleIds));
    }
    if (matches.empty()) {
        co_return result;
    }
    auto filtered = recordFilter(parameters, actor);
    if (!filtered) {
        co_return service::common::err(std::move(filtered.error()));
    }
    filtered->and_where(matches);
    auto rowsBuilder = db(c).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Record>().query_builder("snapshots");
    rowsBuilder.with("page_rows", *filtered)
        .with("listed", recordListing())
        .with("snapshots", recordSnapshots())
        .select({ { "id", ruvia::db_expr::column("id").cast(Type::text) }, { "json", ruvia::db_expr::column("json") } })
        .from_cte("snapshots");

    auto rows = co_await rowsBuilder.get_many<entities::AlertRecordSnapshot>();
    result.reserve(rows.size());
    for (auto& row : rows) {
        result.push_back({ std::move(row).take<"id">(), ruvia::json_value::parse(std::move(row).take<"json">()).value() });
    }
    co_return result;
}

ruvia::task<service::common::Result<void>> AlertRecordService::acknowledge(service::middleware::RequestContext& c, std::string_view id) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "告警记录 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    const auto matches = Record::column<"id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid);
    auto lookup = activeDevices(c, matches);
    const auto deviceId = co_await lookup.get_scalar<std::string>();
    if (!deviceId) {
        co_return service::common::err(kNotFoundErrorCode, "告警记录不存在或已处理", 404);
    }
    if (auto allowed = co_await service::device::DeviceAccessService::require(c, *deviceId, service::device::DeviceAccessLevel::operate); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    if (!co_await acknowledgeActive(c, matches)) {
        co_return service::common::err(kNotFoundErrorCode, "告警记录不存在或已处理", 404);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> AlertRecordService::batchAcknowledge(service::middleware::RequestContext& c, const AlertBatchBody& body) {
    const auto ids = uniqueAlertIds(body.get<"ids">());
    if (ids.empty()) {
        co_return service::common::Result<void>{};
    }
    const auto matches = Record::column<"id">().in(std::span<const std::string>(ids));
    auto lookup = activeDevices(c, matches, true);
    const auto deviceIds = co_await lookup.get_scalars<std::string>();
    if (auto allowed = co_await service::device::DeviceAccessService::requireAll(c, deviceIds, service::device::DeviceAccessLevel::operate); !allowed) {
        co_return service::common::err(std::move(allowed.error()));
    }
    (void)co_await acknowledgeActive(c, matches, true);
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<std::string>> AlertRecordService::stats(service::middleware::RequestContext& c, std::chrono::sys_days day) {
    const auto actorResult = co_await service::device::DeviceAccessService::actor(c);
    if (!actorResult) {
        co_return service::common::err(actorResult.error());
    }
    const auto& actor = *actorResult;
    ruvia::db_query unresolved;
    const auto count = ruvia::db_expr::count();
    unresolved.select(count.as("total"));
    for (const auto severity : { "critical", "warning", "info" }) {
        unresolved.add_select(ruvia::pg_expr::filter(count, Record::column<"severity">().to_expr() == severity).as(severity));
    }
    unresolved.add_select(ruvia::db_expr::count(ruvia::db_expr::column(Record::column_name<"device_id">()), ruvia::db_set_quantifier::distinct).as("affected_devices"))
        .from(Record::table_name())
        .and_where(Record::column<"status">().in({ alertRecordStatusText(AlertRecordStatus::Active), alertRecordStatusText(AlertRecordStatus::Acknowledged) }));
    const auto start = common::utcTimestamp(day);
    const auto today = ruvia::db_expr::value(start).cast(Type::timestamp_tz);
    ruvia::db_query todayNew;
    todayNew.select(count.as("total")).from(Record::table_name()).and_where(Record::column<"triggered_at">().to_expr() >= today);
    ruvia::db_query acknowledged;
    acknowledged.select(count.as("total")).from(Record::table_name()).and_where(Record::column<"status">().to_expr() == alertRecordStatusText(AlertRecordStatus::Acknowledged));
    ruvia::db_query todayResolved;
    todayResolved.select(count.as("total")).from(Record::table_name()).and_where(Record::column<"status">().to_expr() == alertRecordStatusText(AlertRecordStatus::Resolved)).and_where(Record::column<"resolved_at">().to_expr() >= today);
    auto resultBuilder = db(c).repository<Record>().query_builder("unresolved");
    if (!actor.superadmin) {
        resultBuilder.with("alert_devices", service::device::DeviceScopeQuery::visibleIds(actor));
        ruvia::db_query ids;
        ids.select(ruvia::db_expr::column("id")).from("alert_devices");
        const auto visible = Record::column<"device_id">().in(ids);
        unresolved.and_where(visible);
        todayNew.and_where(visible);
        acknowledged.and_where(visible);
        todayResolved.and_where(visible);
    }
    std::vector<ruvia::db_expr> values;
    values.reserve(16);
    for (const auto field : { "total", "critical", "warning", "info", "affected_devices" }) {
        values.push_back(ruvia::db_expr::value(field).cast(Type::text));
        values.push_back(ruvia::db_expr::table_column("unresolved", field));
    }
    for (const auto& [key, table] : { std::pair{ "today_new", "today_new" }, std::pair{ "acknowledged", "acknowledged_summary" }, std::pair{ "today_resolved", "today_resolved" } }) {
        values.push_back(ruvia::db_expr::value(key).cast(Type::text));
        values.push_back(ruvia::db_expr::table_column(table, "total"));
    }
    resultBuilder.with("unresolved", unresolved)
        .with("today_new", todayNew)
        .with("acknowledged_summary", acknowledged)
        .with("today_resolved", todayResolved)
        .select({ { "value0", ruvia::pg_expr::jsonb_build_object(values).cast(Type::text) } })
        .from_cte("unresolved")
        .join_cte(ruvia::db_join_type::cross, "today_new", "", {})
        .join_cte(ruvia::db_join_type::cross, "acknowledged_summary", "", {})
        .join_cte(ruvia::db_join_type::cross, "today_resolved", "", {});

    co_return (co_await resultBuilder.get_scalar<std::string>()).value_or("{}");
}

} // namespace service::alert
