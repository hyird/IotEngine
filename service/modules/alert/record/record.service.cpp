#include "service/modules/alert/record/record.service.h"

#include <array>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/timestamp.h"
#include "service/modules/alert/alert.entity.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/alert/listing/listing.internal.h"
#include "service/modules/alert/validation/validation.internal.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_scope_query.service.h"

namespace service::alert {

namespace {

using service::middleware::LiveCollection;
using Type = ruvia::db_data_type;
using Record = entities::AlertRecordEntity;
using Rule = entities::AlertRuleEntity;
using Device = service::device::entities::DeviceEntity;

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

ruvia::db_query recordFilter(const AlertListQuery& parameters, const service::device::DeviceActor& actor) {
    ruvia::db_query filtered;
    filtered.select(ruvia::db_selection::star("record")).from(Record::table_name(), "record");
    if (!actor.superadmin) {
        filtered.and_where(Record::column<"device_id">("record").in(service::device::DeviceScopeQuery::visibleIds(actor)));
    }
    listing::appendUuidFilter(parameters.get<"deviceId">(), "deviceId", filtered, Record::column<"device_id">("record").to_expr());
    listing::appendUuidFilter(parameters.get<"ruleId">(), "ruleId", filtered, Record::column<"rule_id">("record").to_expr());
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

auto activeDevices(service::middleware::RequestContext& c, const ruvia::db_predicate& matches) {
    auto lookup = db(c).repository<Record>().query_builder();
    lookup.select({ { "device_id", Record::column<"device_id">().to_expr().cast(Type::text) } })
        .and_where(matches)
        .and_where(Record::column<"status">().to_expr() == "active");
    return lookup;
}

ruvia::task<bool> acknowledgeActive(service::middleware::RequestContext& c, const ruvia::db_predicate& matches) {
    auto update = db(c).repository<Record>().update_builder();
    update.set(Record::column<"status">().set("acknowledged"))
        .set(Record::column<"acknowledged_at">().set_now())
        .set(Record::column<"acknowledged_by">().set(ruvia::db_expr::value(c.userId).cast(Type::uuid)))
        .set(Record::column<"updated_at">().set_now())
        .and_where(matches)
        .and_where(Record::column<"status">().to_expr() == "active")
        .returning({ { "id", Record::column<"id">().to_expr().cast(Type::text) } });
    const auto ids = co_await update.get_scalars<std::string>();
    if (ids.empty()) {
        co_return false;
    }
    common::changed(c, message::live::topic::kAlert, message::live::joinIds(ids));
    co_return true;
}

} // namespace

ruvia::task<AlertRecordPage> AlertRecordService::page(service::middleware::RequestContext& c, const AlertListQuery& parameters) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c);
    auto query = db(c).repository<Record>().query_builder("counted");
    // The count survives even when OFFSET skips every row. Only real records seed the cache.
    query.with("filtered", recordFilter(parameters, actor))
        .with("counted", listing::countRows())
        .with("page_rows", listing::pageRows(parameters, Record::column_name<"triggered_at">()))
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

ruvia::task<std::vector<LiveCollection::Row>> AlertRecordService::rows(
    service::middleware::RequestContext& c,
    const AlertListQuery& parameters,
    const AlertRecordChanges& changes,
    const std::vector<ruvia::uuid>& visibleIds
) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c);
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
    filtered.and_where(matches);
    auto rowsBuilder = db(c).repository<Record>().query_builder("snapshots");
    rowsBuilder.with("page_rows", filtered)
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

ruvia::task<void> AlertRecordService::acknowledge(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "告警记录 ID 无效");
    const auto matches = Record::column<"id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid);
    auto lookup = activeDevices(c, matches);
    const auto deviceId = co_await lookup.get_scalar<std::string>();
    if (!deviceId) {
        service::common::fail(kNotFoundErrorCode, "告警记录不存在或已处理", 404);
    }
    co_await service::device::DeviceAccessService::require(c, *deviceId, service::device::DeviceAccessLevel::operate);
    if (!co_await acknowledgeActive(c, matches)) {
        service::common::fail(kNotFoundErrorCode, "告警记录不存在或已处理", 404);
    }
}

ruvia::task<void> AlertRecordService::batchAcknowledge(service::middleware::RequestContext& c, const AlertBatchBody& body) {
    const auto ids = uniqueAlertIds(body.get<"ids">());
    if (ids.empty()) {
        co_return;
    }
    const auto matches = Record::column<"id">().in(std::span<const std::string>(ids));
    auto lookup = activeDevices(c, matches);
    const auto deviceIds = co_await lookup.get_scalars<std::string>();
    co_await service::device::DeviceAccessService::requireAll(c, deviceIds, service::device::DeviceAccessLevel::operate);
    (void)co_await acknowledgeActive(c, matches);
}

ruvia::task<std::string> AlertRecordService::stats(service::middleware::RequestContext& c, std::chrono::sys_days day) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c);
    ruvia::db_query unresolved;
    const auto count = ruvia::db_expr::count();
    unresolved.select(count.as("total"));
    for (const auto severity : { "critical", "warning", "info" }) {
        unresolved.add_select(ruvia::pg_expr::filter(count, Record::column<"severity">().to_expr() == severity).as(severity));
    }
    unresolved.add_select(ruvia::db_expr::count(ruvia::db_expr::column(Record::column_name<"device_id">()), ruvia::db_set_quantifier::distinct).as("affected_devices"))
        .from(Record::table_name())
        .and_where(Record::column<"status">().in({ "active", "acknowledged" }));
    const auto start = common::utcTimestamp(day);
    const auto today = ruvia::db_expr::value(start).cast(Type::timestamp_tz);
    ruvia::db_query todayNew;
    todayNew.select(count.as("total")).from(Record::table_name()).and_where(Record::column<"triggered_at">().to_expr() >= today);
    ruvia::db_query acknowledged;
    acknowledged.select(count.as("total")).from(Record::table_name()).and_where(Record::column<"status">().to_expr() == "acknowledged");
    ruvia::db_query todayResolved;
    todayResolved.select(count.as("total")).from(Record::table_name()).and_where(Record::column<"status">().to_expr() == "resolved").and_where(Record::column<"resolved_at">().to_expr() >= today);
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
