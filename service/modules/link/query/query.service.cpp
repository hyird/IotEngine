#include "service/modules/link/query/query.service.h"

#include <optional>
#include <utility>

#include <ruvia/db_entity_codec.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/collector/collector.port.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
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
    node.select(ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(service::entities::EdgeNodeEntity::column<"name">(kNodeAlias).to_expr(), ruvia::db_expr::value("")), ruvia::db_expr::null_if(service::entities::EdgeNodeEntity::column<"hostname">(kNodeAlias).to_expr(), ruvia::db_expr::value("")), service::entities::EdgeNodeEntity::column<"imei">(kNodeAlias).to_expr() }))
        .from(service::entities::EdgeNodeEntity::table_name(), kNodeAlias)
        .where(service::entities::EdgeNodeEntity::column<"id">(kNodeAlias) == service::entities::LinkEntity::column<"edge_node_id">());
    return ruvia::db_expr::case_when({ { service::entities::LinkEntity::column<"execution">() == "edge", ruvia::db_expr::call("concat", { ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(node), ruvia::db_expr::value("边缘节点") }), sql::text(" · "), service::entities::LinkEntity::column<"protocol">().to_expr() }) } }, service::entities::LinkEntity::column<"name">().to_expr());
}

auto linkSelect(ruvia::db_executor database) {
    const auto endpoint = service::entities::LinkEntity::column<"endpoint">().to_expr();
    auto queryBuilder = database.repository<service::entities::LinkEntity>().query_builder();
    queryBuilder.select({ { "id", sql::text(service::entities::LinkEntity::column<"id">().to_expr()) }, { "name", displayName() }, service::entities::LinkEntity::column<"protocol">().select(), service::entities::LinkEntity::column<"status">().select(), { "created_by", sql::text(service::entities::LinkEntity::column<"created_by">().to_expr()) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::LinkEntity::column<"created_at">().to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::LinkEntity::column<"updated_at">().to_expr() }) }, service::entities::LinkEntity::column<"execution">().select(), service::entities::LinkEntity::column<"edge_node_id">().coalesce_text(), service::entities::LinkEntity::column<"debug_enabled">().select(), { "endpoint", endpoint.cast(ruvia::db_data_type::text) } });
    return queryBuilder;
}

void applyFilters(auto& target, const LinkFilter& filter, const std::optional<service::auth::AclActor>& scope) {
    target.where(service::entities::LinkEntity::column<"deleted_at">().is_null());
    static constexpr std::string_view kDeviceAlias = "linked_device";
    ruvia::db_query devices;
    devices.select(ruvia::db_expr::value(1)).from(service::entities::DeviceEntity::table_name(), kDeviceAlias).where(service::entities::DeviceEntity::column<"link_id">(kDeviceAlias) == service::entities::LinkEntity::column<"id">()).and_where(service::entities::DeviceEntity::column<"deleted_at">(kDeviceAlias).to_expr().is_null());
    target.and_where((service::entities::LinkEntity::column<"execution">() == "collector") || ruvia::db_predicate::exists(devices));

    if (!filter.keyword.empty()) {
        target.and_where(ruvia::pg_expr::ilike(displayName(), "%" + filter.keyword + "%"));
    }
    if (!filter.mode.empty()) {
        target.and_where(ruvia::pg_column<service::entities::LinkEntity, "endpoint">().json_text_equals("mode", filter.mode));
    }
    if (!filter.protocol.empty()) {
        target.and_where(service::entities::LinkEntity::column<"protocol">() == filter.protocol);
    }
    if (!filter.status.empty()) {
        target.and_where(service::entities::LinkEntity::column<"status">() == filter.status);
    }
    if (!scope || scope->superadmin) {
        return;
    }
    const auto& actor = *scope;
    const auto ownerMatch = service::entities::LinkEntity::column<"created_by">() == actor.userId;
    const auto directGrant = ruvia::db_expr::binary(
                                 service::entities::LinkEntity::column<"id">().to_expr().cast(ruvia::db_data_type::text),
                                 ruvia::db_binary_operator::in,
                                 ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "link", "read"))
    )
                                 .is_true();
    const auto edgeNodeGrant = ruvia::db_expr::binary(
                                   service::entities::LinkEntity::column<"edge_node_id">().to_expr().cast(ruvia::db_data_type::text),
                                   ruvia::db_binary_operator::in,
                                   ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))
    )
                                   .is_true();
    target.and_where((ownerMatch || directGrant) || edgeNodeGrant);
}

ruvia::task<service::common::Result<std::optional<service::auth::AclActor>>> readScope(service::middleware::RequestContext& c) {
    if (c.userId.empty()) {
        co_return std::optional<service::auth::AclActor>{};
    }
    auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(std::move(actor.error()));
    }
    co_return std::optional<service::auth::AclActor>(std::move(*actor));
}

service::common::Result<void> fillMany(service::middleware::RequestContext& c, ruvia::model_boxed_array<LinkItemDto>& out, const ruvia::db_rows& rows) {
    const auto collector = common::tryPort<common::CollectorPort>(c, "Collector port is not registered");
    if (!collector) {
        return service::common::err(collector.error());
    }
    out.reserve(rows.size());
    // 原始 endpoint 包含密文，只在回调内读取，输出保留脱敏后的配置。
    rows.for_each_borrowed<entities::LinkDetails>([&](const ruvia::db_projection_view<entities::LinkDetails>& row) {
        const auto runtime = (*collector)->link(row.get<"id">());
        out.emplace_back()
            .set<"id">(row.get<"id">())
            .set<"name">(row.get<"name">())
            .set<"protocol">(row.get<"protocol">())
            .set<"status">(row.get<"status">())
            .set<"created_by">(row.get<"created_by">())
            .set<"created_at">(row.get<"created_at">())
            .set<"updated_at">(row.get<"updated_at">())
            .set<"execution">(row.get<"execution">())
            .set<"edge_node_id">(row.get<"edge_node_id">())
            .set<"debug_enabled">(row.get<"debug_enabled">())
            .set<"runtime">(LinkRuntimeService::describe(runtime))
            .set<"endpointConfig">(LinkTargetService::readEndpoint(row.get<"execution">(), row.get<"endpoint">(), runtime));
    });
    return {};
}

} // namespace

LinkFilter::LinkFilter(const LinkListQuery& query)
    : page(query.get<"page">()), pageSize(query.get<"pageSize">()),
      keyword(text(query.get<"keyword">())), mode(text(query.get<"mode">())),
      protocol(text(query.get<"protocol">())), status(text(query.get<"status">())) {}

ruvia::task<service::common::Result<LinkPageDataDto>> LinkQueryService::list(service::middleware::RequestContext& c, const LinkFilter& filter) {
    const auto paging = service::common::tryNormalizePage(filter.page, filter.pageSize);
    if (!paging) {
        co_return service::common::err(paging.error());
    }
    const auto [page, pageSize, offset] = *paging;
    const auto scope = co_await readScope(c);
    if (!scope) {
        co_return service::common::err(scope.error());
    }
    using Link = service::entities::LinkEntity;
    auto visible = db(c).repository<Link>().query_builder();
    visible.select({ Link::column<"id">().select(), Link::column<"execution">().select() });
    applyFilters(visible, filter, *scope);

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
        if (auto filled = fillMany(c, links, resultRows); !filled) {
            co_return service::common::err(std::move(filled.error()));
        }
    }
    LinkPageDataDto result{};
    result.set<"list">(std::move(links))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total / pageSize + (total % pageSize != 0));
    co_return result;
}

ruvia::task<service::common::Result<ruvia::model_boxed_array<LinkItemDto>>> LinkQueryService::listByIds(service::middleware::RequestContext& c, const service::message::live::ChangeSet::Ids& ids, const LinkFilter& filter) {
    ruvia::model_boxed_array<LinkItemDto> links{};
    const auto values = service::common::changeUuids(ids);
    if (values.empty()) {
        co_return links;
    }
    const auto scope = co_await readScope(c);
    if (!scope) {
        co_return service::common::err(scope.error());
    }
    auto query = linkSelect(db(c).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot));
    applyFilters(query, filter, *scope);
    query.and_where(service::entities::LinkEntity::column<"id">().in(values));
    const auto rows = co_await query.get_raw_many();
    if (auto filled = fillMany(c, links, rows); !filled) {
        co_return service::common::err(std::move(filled.error()));
    }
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
    auto queryBuilder = db(c).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<service::entities::DeviceEntity>().query_builder();
    queryBuilder.select({ { "link_id", ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"link_id">()).cast(ruvia::db_data_type::text) } }).distinct().where(service::entities::DeviceEntity::column<"id">().in(values));
    co_return co_await queryBuilder.get_scalars<std::string>();
}

ruvia::task<service::common::Result<LinkItemDto>> LinkQueryService::detail(service::middleware::RequestContext& c, std::string_view id) {
    auto query = linkSelect(db(c));
    query.where(service::entities::LinkEntity::column<"id">() == id && service::entities::LinkEntity::column<"deleted_at">().is_null());
    query.limit(1);
    ruvia::model_boxed_array<LinkItemDto> items{};
    {
        const auto rows = co_await query.get_raw_many();
        if (rows.empty()) {
            co_return service::common::err(kNotFoundErrorCode, "链路不存在", 404);
        }
        if (auto filled = fillMany(c, items, rows); !filled) {
            co_return service::common::err(std::move(filled.error()));
        }
    }
    if (!c.userId.empty()) {
        const auto& item = items.front();
        if (auto access = co_await requireLinkAccess(c, c.userId, id, item.get<"created_by">()->view(), "read", item.get<"edge_node_id">()->view()); !access) {
            co_return service::common::err(std::move(access.error()));
        }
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
