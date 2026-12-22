#include "service/modules/protocol/query/query.service.h"

#include <array>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/modules/protocol/external_io/external_io.service.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

namespace {

template <typename Database>
auto protocolSelect(Database&& database) {
    using Config = entities::ProtocolConfigEntity;
    auto queryBuilder = database.template repository<entities::ProtocolConfigEntity>().query_builder();
    queryBuilder.select({ { "id", ruvia::db_expr::column(Config::column_name<"id">()).cast(ruvia::db_data_type::text) }, Config::column<"protocol">().select(), Config::column<"name">().select(), Config::column<"enabled">().select(), Config::column<"config">().select(), Config::column<"remark">().coalesce_text(), { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(Config::column_name<"created_at">()) }).cast(ruvia::db_data_type::text) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(Config::column_name<"updated_at">()) }).cast(ruvia::db_data_type::text) } }).where(entities::ProtocolConfigEntity::column<"deleted_at">().is_null());
    return queryBuilder;
}

ProtocolItemDto protocolItem(const entities::ProtocolConfigEntity& row) {
    auto item = ruvia::from_entity<ProtocolItemDto>(row);
    if (row.get<"protocol">() == "ExternalIO") {
        item.set<"config">(ProtocolExternalIoService::externalIoConfigJson(std::move(item).take<"config">()));
    }
    return item;
}

} // namespace

ruvia::task<ProtocolPageDto> ProtocolQueryService::list(
    service::middleware::RequestContext& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> protocol
) {
    const auto paging = common::normalizePage(page, pageSize, 1000);
    auto query = protocolSelect(db(c));
    if (protocol && !protocol->empty()) {
        query.and_where(entities::ProtocolConfigEntity::column<"protocol">() == *protocol);
    }
    query.order_by(ruvia::db_expr::column(entities::ProtocolConfigEntity::column_name<"id">()), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(paging.pageSize))
        .offset(static_cast<std::uint64_t>(paging.offset));
    const auto [rows, total] = co_await query.get_many_and_count();
    ProtocolPageDto result;
    auto& list = result.ensure<"list">();
    list.reserve(rows.size());
    for (const auto& row : rows) {
        list.push_back(protocolItem(row));
    }
    result.set<"total">(total).set<"page">(paging.page).set<"pageSize">(paging.pageSize).set<"totalPages">(total == 0 ? 0 : 1 + (total - 1) / static_cast<std::uint64_t>(paging.pageSize));
    co_return result;
}

ruvia::task<ProtocolItemDto> ProtocolQueryService::detail(service::middleware::RequestContext& c, std::string_view id) {
    auto query = protocolSelect(db(c));
    query.and_where(entities::ProtocolConfigEntity::column<"id">() == id);
    const auto row = co_await query.get_first();
    if (!row) {
        service::common::fail(16001, "协议配置不存在", 404);
    }
    co_return protocolItem(*row);
}

ruvia::task<ProtocolOptionsDto> ProtocolQueryService::options(service::middleware::RequestContext& c, std::string_view protocol, std::int64_t page, std::int64_t pageSize) {
    const auto paging = common::normalizePage(page, pageSize, 1000);
    ruvia::db_find_options options;
    options.where_ = entities::ProtocolConfigEntity::column<"deleted_at">().is_null() &&
        entities::ProtocolConfigEntity::column<"protocol">() == protocol &&
        entities::ProtocolConfigEntity::column<"enabled">() == true;
    const std::array<ruvia::db_order_term, 1> findOrder1{ { { entities::ProtocolConfigEntity::column<"name">() } } };
    options.order_ = findOrder1;
    options.limit_ = paging.pageSize;
    options.offset_ = paging.offset;
    const auto [rows, total] = co_await db(c).repository<entities::ProtocolConfigEntity>().find_and_count(options);
    ProtocolOptionsDto result;
    auto& list = result.ensure<"list">();
    list.reserve(rows.size());
    for (const auto& row : rows) {
        auto option = ruvia::from_entity<ProtocolOptionDto>(row);
        auto config = ruvia::parse_json<DeviceParameterConfiguration>(row.get<"config">()).value();
        if (auto identity = std::move(config).take<"identityProperty">()) {
            option.set<"identityProperty">(std::move(*identity));
        }
        option.set<"parameters">(std::move(config).take<"parameters">().value_or(ruvia::model_array<DeviceParameterDefinition>{}));
        list.push_back(std::move(option));
    }
    result.set<"total">(total).set<"page">(paging.page).set<"pageSize">(paging.pageSize);
    co_return result;
}

} // namespace service::protocol
