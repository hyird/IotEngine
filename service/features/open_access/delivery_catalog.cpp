#include "service/features/open_access/delivery_catalog.h"

#include <iterator>
#include <string>

#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/modules/open_access/open_access.tables.entity.h"

namespace service::access::delivery {

namespace {

namespace sql = service::common::database;
using Binding = service::open_access::entities::OpenAccessKeyDeviceEntity;
using Entity = service::open_access::entities::OpenDeliveryTargetEntity;

} // namespace

ruvia::task<BoundDevices> loadBoundDevices(ruvia::db_transaction& database) {
    const auto events = ruvia::pg_column<Entity, "event_types">("t");
    auto query = database.repository<Entity>().query_builder("t");
    query.select({ { "device_id", sql::text(Binding::column<"device_id">("binding").to_expr()) } })
        .distinct()
        .join<Binding>(ruvia::db_join_type::inner, "binding", Binding::column<"access_key_id">("binding") == Entity::column<"access_key_id">("t"))
        .where(Entity::column<"deleted_at">("t").is_null())
        .and_where(Entity::column<"status">("t") == "enabled")
        .and_where(events.json_contains(R"(["device.data.reported"])") || events.json_contains(R"(["device.image.reported"])"));
    auto ids = co_await query.get_scalars<std::string>();
    co_return BoundDevices(std::make_move_iterator(ids.begin()), std::make_move_iterator(ids.end()));
}

} // namespace service::access::delivery
