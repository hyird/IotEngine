#include "service/features/open_access/delivery_catalog.h"

#include <cstdint>
#include <limits>
#include <string>

#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/modules/open_access/open_access.tables.entity.h"

namespace service::access::delivery {

namespace {

namespace sql = service::common::database;
using Key = service::open_access::entities::OpenAccessKeyEntity;
using Binding = service::open_access::entities::OpenAccessKeyDeviceEntity;
using Entity = service::open_access::entities::OpenDeliveryTargetEntity;

} // namespace

ruvia::task<BoundDevices> loadBoundDevices(ruvia::db_transaction& database) {
    using Expr = ruvia::db_expr;
    const auto events = ruvia::pg_column<Entity, "event_types">("t");
    const auto data = events.json_contains(R"(["device.data.reported"])");
    const auto image = events.json_contains(R"(["device.image.reported"])");
    const auto device = Binding::column<"device_id">("binding").to_expr();
    const auto expiry = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, Key::column<"expires_at">("key").to_expr()) * 1000;
    const auto until = Expr::coalesce({ Expr::call("floor", { expiry }).cast(ruvia::db_data_type::big_int), Expr::value((std::numeric_limits<std::int64_t>::max)()) });
    const auto latest = [&](const ruvia::db_predicate& accepts) {
        return ruvia::pg_expr::filter((Expr::max)(until), accepts);
    };
    auto query = database.repository<Entity>().query_builder("t");
    query.select({ { "device_id", sql::text(device) }, { "data_until", latest(data) }, { "image_until", latest(image) } })
        .join<Binding>(ruvia::db_join_type::inner, "binding", Binding::column<"access_key_id">("binding") == Entity::column<"access_key_id">("t"))
        .join<Key>(ruvia::db_join_type::inner, "key", Key::column<"id">("key") == Binding::column<"access_key_id">("binding"))
        .where(Key::column<"deleted_at">("key").is_null())
        .and_where(Key::column<"status">("key") == "enabled")
        .and_where(Key::column<"expires_at">("key").is_null() || Key::column<"expires_at">("key").to_expr() > ruvia::db_expr::now())
        .and_where(ruvia::pg_column<Key, "scopes">("key").json_contains(R"(["device:realtime"])"))
        .and_where(Entity::column<"deleted_at">("t").is_null())
        .and_where(Entity::column<"status">("t") == "enabled")
        .and_where(data || image)
        .group_by({ device });
    BoundDevices devices;
    for (const auto row : co_await query.get_raw_many()) {
        devices.emplace(row.at("device_id").as<std::string>().value(), ReportEligibility{ .dataUntil = row.at("data_until").as<std::int64_t>().value_or(0), .imageUntil = row.at("image_until").as<std::int64_t>().value_or(0) });
    }
    co_return devices;
}

} // namespace service::access::delivery
