#include "service/modules/link/query/query.service.h"

#include <optional>
#include <span>
#include <utility>

#include <ruvia/db_entity_codec.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/link.internal.h"
#include "service/modules/link/runtime/runtime.service.h"
#include "service/modules/link/target/target.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::link {

namespace {

namespace sql = service::common::database;

std::string text(const std::optional<ruvia::model_string>& value) {
    return value ? std::string(value->view()) : std::string{};
}

ruvia::db_expr displayName() {
    static constexpr std::string_view kNodeAlias = "edge_link_node";
    ruvia::db_query node;
    node.select(ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(service::edge_node::entities::EdgeNodeEntity::column<"name">(kNodeAlias).to_expr(), ruvia::db_expr::value("")), ruvia::db_expr::null_if(service::edge_node::entities::EdgeNodeEntity::column<"hostname">(kNodeAlias).to_expr(), ruvia::db_expr::value("")), service::edge_node::entities::EdgeNodeEntity::column<"imei">(kNodeAlias).to_expr() }))
        .from(service::edge_node::entities::EdgeNodeEntity::table_name(), kNodeAlias)
        .where(service::edge_node::entities::EdgeNodeEntity::column<"id">(kNodeAlias) == entities::LinkEntity::column<"edge_node_id">());
    return ruvia::db_expr::case_when({ { entities::LinkEntity::column<"execution">() == "edge", ruvia::db_expr::call("concat", { ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(node), ruvia::db_expr::value("边缘节点") }), sql::text(" · "), entities::LinkEntity::column<"protocol">().to_expr() }) } }, entities::LinkEntity::column<"name">().to_expr());
}

auto linkSelect(ruvia::db_executor database) {
    const auto endpoint = entities::LinkEntity::column<"endpoint">().to_expr();
    const auto endpointPort = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "port"), ruvia::db_expr::value("")), ruvia::db_expr::value("0") });
    auto queryBuilder = database.repository<entities::LinkEntity>().query_builder();
    queryBuilder.select({ { "id", sql::text(entities::LinkEntity::column<"id">().to_expr()) }, { "name", displayName() }, entities::LinkEntity::column<"protocol">().select(), { "mode", ruvia::pg_expr::json_get_text(endpoint, "mode") }, { "ip", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(endpoint, "ip"), ruvia::db_expr::value("") }) }, { "port", endpointPort }, entities::LinkEntity::column<"status">().select(), { "created_by", sql::text(entities::LinkEntity::column<"created_by">().to_expr()) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::LinkEntity::column<"created_at">().to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::LinkEntity::column<"updated_at">().to_expr() }) }, entities::LinkEntity::column<"execution">().select(), entities::LinkEntity::column<"edge_node_id">().coalesce_text(), entities::LinkEntity::column<"debug_enabled">().select(), { "endpoint", endpoint.cast(ruvia::db_data_type::text) } });
    return queryBuilder;
}

void applyFilters(auto& target, const LinkFilter& filter, const std::optional<service::auth::AclActor>& scope) {
    target.where(entities::LinkEntity::column<"deleted_at">().is_null());
    static constexpr std::string_view kDeviceAlias = "linked_device";
    ruvia::db_query devices;
    devices.select(ruvia::db_expr::value(1)).from(service::device::entities::DeviceEntity::table_name(), kDeviceAlias).where(service::device::entities::DeviceEntity::column<"link_id">(kDeviceAlias) == entities::LinkEntity::column<"id">()).and_where(service::device::entities::DeviceEntity::column<"deleted_at">(kDeviceAlias).to_expr().is_null());
    target.and_where((entities::LinkEntity::column<"execution">() == "collector") || ruvia::db_predicate::exists(devices));

    if (!filter.keyword.empty()) {
        target.and_where(ruvia::pg_expr::ilike(displayName(), "%" + filter.keyword + "%"));
    }
    if (!filter.mode.empty()) {
        target.and_where(ruvia::pg_column<entities::LinkEntity, "endpoint">().json_text_equals("mode", filter.mode));
    }
    if (!filter.protocol.empty()) {
        target.and_where(entities::LinkEntity::column<"protocol">() == filter.protocol);
    }
    if (!filter.status.empty()) {
        target.and_where(entities::LinkEntity::column<"status">() == filter.status);
    }
    if (!scope || scope->superadmin) {
        return;
    }
    const auto& actor = *scope;
    const auto ownerMatch = entities::LinkEntity::column<"created_by">() == actor.userId;
    const auto directGrant = ruvia::db_expr::binary(
                                 entities::LinkEntity::column<"id">().to_expr().cast(ruvia::db_data_type::text),
                                 ruvia::db_binary_operator::in,
                                 ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "link", "read"))
    )
                                 .is_true();
    const auto edgeNodeGrant = ruvia::db_expr::binary(
                                   entities::LinkEntity::column<"edge_node_id">().to_expr().cast(ruvia::db_data_type::text),
                                   ruvia::db_binary_operator::in,
                                   ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))
    )
                                   .is_true();
    target.and_where((ownerMatch || directGrant) || edgeNodeGrant);
}

ruvia::task<std::optional<service::auth::AclActor>> readScope(service::middleware::RequestContext& c) {
    if (c.userId.empty()) {
        co_return std::nullopt;
    }
    co_return co_await service::auth::ResourceAcl::loadActor(c, c.userId);
}

ruvia::task<void> fillMany(service::middleware::RequestContext& c, ruvia::model_boxed_array<LinkItemDto>& out, std::span<const entities::LinkDetails> rows) {
    if (rows.empty()) {
        co_return;
    }
    const auto runtimes = co_await LinkRuntimeService::load(c, rows);
    for (std::size_t rowIndex = 0; rowIndex < rows.size(); ++rowIndex) {
        const auto& row = rows[rowIndex];
        const auto& runtime = runtimes[rowIndex];
        auto& item = out.emplace_back();

        item.set<"id">(row.get<"id">());
        item.set<"name">(row.get<"name">());
        item.set<"protocol">(row.get<"protocol">());
        item.set<"status">(row.get<"status">());
        item.set<"runtime">(LinkRuntimeService::describe(runtime));
        item.set<"createdBy">(row.get<"created_by">());
        item.set<"createdAt">(row.get<"created_at">());
        item.set<"updatedAt">(row.get<"updated_at">());
        item.set<"debugEnabled">(row.get<"debug_enabled">());
        item.set<"execution">(row.get<"execution">());
        item.set<"edgeNodeId">(row.get<"edge_node_id">());
        item.set<"endpoint">(LinkTargetService::readEndpoint(row, runtime));
    }
}

} // namespace

LinkFilter::LinkFilter(const LinkListQuery& query)
    : page(query.get<"page">()), pageSize(query.get<"pageSize">()),
      keyword(text(query.get<"keyword">())), mode(text(query.get<"mode">())),
      protocol(text(query.get<"protocol">())), status(text(query.get<"status">())) {}

ruvia::task<LinkPageDataDto> LinkQueryService::list(service::middleware::RequestContext& c, const LinkFilter& filter) {
    const auto [page, pageSize, offset] = service::common::normalizePage(filter.page, filter.pageSize);
    const auto scope = co_await readScope(c);
    using Link = entities::LinkEntity;
    auto visible = db(c).repository<Link>().query_builder();
    visible.select({ Link::column<"id">().select(), Link::column<"execution">().select() });
    applyFilters(visible, filter, scope);

    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count().as("total")).from("visible");
    ruvia::db_query ids;
    ids.select(Link::column<"id">("visible").to_expr())
        .from("visible")
        .order_by(Link::column<"execution">("visible") == "edge", ruvia::order_direction::desc)
        .add_order_by(Link::column<"id">("visible").to_expr(), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pageSize))
        .offset(static_cast<std::uint64_t>(offset));
    auto details = linkSelect(db(c));
    details.where(Link::column<"id">().in(ids));

    // Count and slice share one ACL-filtered snapshot; expand endpoints only for the page.
    ruvia::db_query query;
    query.with("visible", visible.query())
        .with("counted", std::move(counted))
        .with("details", details.query())
        .select({ ruvia::db_expr::table_column("counted", "total"), ruvia::db_selection::star("details") })
        .from("counted")
        .join(ruvia::db_join_type::left, "details", sql::boolean(true))
        .order_by(Link::column<"execution">("details") == "edge", ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("details", "id").cast(ruvia::db_data_type::uuid), ruvia::order_direction::desc);
    const auto resultRows = co_await db(c).query(query);
    const auto total = ruvia::decode_db_row<entities::LinkPageCount>(resultRows.front()).take<"total">();
    ruvia::model_boxed_array<LinkItemDto> links{};
    if (total > offset) {
        const auto rows = ruvia::decode_db_rows<entities::LinkDetails>(resultRows);
        links.reserve(rows.size());
        co_await fillMany(c, links, rows);
    }
    LinkPageDataDto result{};
    result.set<"list">(std::move(links))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total / pageSize + (total % pageSize != 0));
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<LinkItemDto>> LinkQueryService::listByIds(service::middleware::RequestContext& c, const service::message::live::ChangeSet::Ids& ids, const LinkFilter& filter) {
    ruvia::model_boxed_array<LinkItemDto> links{};
    const auto values = service::common::changeUuids(ids);
    if (values.empty()) {
        co_return links;
    }
    const auto scope = co_await readScope(c);
    auto query = linkSelect(db(c));
    applyFilters(query, filter, scope);
    query.and_where(entities::LinkEntity::column<"id">().in(values));
    const auto rows = co_await query.get_many<entities::LinkDetails>();
    co_await fillMany(c, links, rows);
    co_return links;
}

ruvia::task<std::vector<std::string>> LinkQueryService::linksOfDevices(
    service::middleware::RequestContext& c,
    const service::message::live::ChangeSet::Ids& deviceIds
) {
    const auto values = service::common::changeUuids(deviceIds);
    if (values.empty()) {
        co_return std::vector<std::string>{};
    }
    auto queryBuilder = db(c).repository<service::device::entities::DeviceEntity>().query_builder();
    queryBuilder.select({ { "link_id", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">()).cast(ruvia::db_data_type::text) } }).distinct().where(service::device::entities::DeviceEntity::column<"id">().in(values));
    co_return co_await queryBuilder.get_scalars<std::string>();
}

ruvia::task<LinkItemDto> LinkQueryService::detail(service::middleware::RequestContext& c, std::string_view id) {
    auto query = linkSelect(db(c));
    query.where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null());
    const auto row = co_await query.get_first<entities::LinkDetails>();
    if (!row) {
        service::common::fail(kNotFoundErrorCode, "链路不存在", 404);
    }
    ruvia::model_boxed_array<LinkItemDto> items{};
    co_await fillMany(c, items, std::span(&*row, 1));
    if (!c.userId.empty()) {
        const auto ownerId = items.front().get<"createdBy">() ? items.front().get<"createdBy">()->view() : std::string_view{};
        const auto edgeNodeId = items.front().get<"edgeNodeId">() ? items.front().get<"edgeNodeId">()->view() : std::string_view{};
        co_await requireLinkAccess(c, c.userId, id, ownerId, "read", edgeNodeId);
    }
    co_return std::move(items.front());
}

LinkEnumsDto LinkQueryService::enums() {
    LinkEnumsDto result{};
    ruvia::model_boxed_array<ruvia::model_string> modes{};
    modes.emplace_back("TCP Server");
    modes.emplace_back("TCP Client");
    ruvia::model_boxed_array<ruvia::model_string> protocols{};
    protocols.emplace_back("SL651");
    protocols.emplace_back("Modbus");
    protocols.emplace_back("S7");
    protocols.emplace_back("MC");
    protocols.emplace_back("FINS");
    protocols.emplace_back("DLT645");
    protocols.emplace_back("MQTT");
    ruvia::model_boxed_array<ruvia::model_string> statuses{};
    statuses.emplace_back("enabled");
    statuses.emplace_back("disabled");
    result.set<"modes">(std::move(modes))
        .set<"protocols">(std::move(protocols))
        .set<"statuses">(std::move(statuses));
    return result;
}

} // namespace service::link
