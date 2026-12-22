#include "service/modules/protocol/query/query.service.h"

#include <algorithm>
#include <array>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/modules/protocol/external_io/external_io.service.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/utils/json.h"

namespace service::protocol {

namespace {

template <typename Database>
auto protocolSelect(Database&& database) {
    using Config = entities::ProtocolConfigEntity;
    auto queryBuilder = database.template repository<entities::ProtocolConfigEntity>().query_builder();
    queryBuilder.select({ { "id", ruvia::db_expr::column(Config::column_name<"id">()).cast(ruvia::db_data_type::text) }, Config::column<"protocol">().select(), Config::column<"name">().select(), Config::column<"enabled">().select(), Config::column<"config">().select(), Config::column<"remark">().coalesce_text(), { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(Config::column_name<"created_at">()) }).cast(ruvia::db_data_type::text) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(Config::column_name<"updated_at">()) }).cast(ruvia::db_data_type::text) } }).where(entities::ProtocolConfigEntity::column<"deleted_at">().is_null());
    return queryBuilder;
}

std::string itemJson(const entities::ProtocolConfigEntity& row) {
    const auto& protocol = row.get<"protocol">();
    const auto& config = row.get<"config">();
    std::string result = "{\"id\":" + service::utils::jsonQuoted(row.get<"id">()) +
        ",\"protocol\":" + service::utils::jsonQuoted(protocol) +
        ",\"name\":" + service::utils::jsonQuoted(row.get<"name">()) +
        ",\"enabled\":" + (row.get<"enabled">() ? "true" : "false") + ",\"config\":";
    if (protocol == "ExternalIO") {
        result += ProtocolExternalIoService::externalIoConfigJson(config);
    } else {
        result += config;
    }
    result += ",\"remark\":" + service::utils::jsonQuoted(row.get<"remark">()) +
        ",\"created_at\":" + service::utils::jsonQuoted(row.get<"created_at">()) +
        ",\"updated_at\":" + service::utils::jsonQuoted(row.get<"updated_at">()) + "}";
    return result;
}

} // namespace

ruvia::task<std::string> ProtocolQueryService::list(
    service::middleware::RequestContext& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> protocol
) {
    page = std::max<std::int64_t>(1, page);
    pageSize = std::clamp<std::int64_t>(pageSize, 1, 1000);
    auto query = protocolSelect(db(c));
    if (protocol && !protocol->empty()) {
        query.and_where(entities::ProtocolConfigEntity::column<"protocol">() == *protocol);
    }
    query.order_by(ruvia::db_expr::column(entities::ProtocolConfigEntity::column_name<"id">()), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pageSize))
        .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
    const auto [rows, total] = co_await query.get_many_and_count();

    std::string result = "{\"list\":[";
    bool first = true;
    for (const auto& row : rows) {
        if (!first) {
            result.push_back(',');
        }
        first = false;
        result += itemJson(row);
    }
    result += "],\"total\":" + std::to_string(total) + ",\"page\":" + std::to_string(page) +
        ",\"pageSize\":" + std::to_string(pageSize) + ",\"totalPages\":" +
        std::to_string(total == 0 ? 0 : (total + pageSize - 1) / pageSize) + "}";
    co_return result;
}

ruvia::task<std::string> ProtocolQueryService::detail(service::middleware::RequestContext& c, std::string_view id) {
    auto query = protocolSelect(db(c));
    query.and_where(entities::ProtocolConfigEntity::column<"id">() == id);
    const auto row = co_await query.get_first();
    if (!row) {
        service::common::fail(16001, "协议配置不存在", 404);
    }
    co_return itemJson(*row);
}

ruvia::task<std::string> ProtocolQueryService::options(service::middleware::RequestContext& c, std::string_view protocol, std::int64_t page, std::int64_t pageSize) {
    page = std::max<std::int64_t>(1, page);
    pageSize = std::clamp<std::int64_t>(pageSize, 1, 1000);
    ruvia::db_find_options options;
    options.where_ = entities::ProtocolConfigEntity::column<"deleted_at">().is_null() &&
        entities::ProtocolConfigEntity::column<"protocol">() == protocol &&
        entities::ProtocolConfigEntity::column<"enabled">() == true;
    const std::array<ruvia::db_order_term, 1> findOrder1{ { { entities::ProtocolConfigEntity::column<"name">() } } };
    options.order_ = findOrder1;
    options.limit_ = pageSize;
    options.offset_ = (page - 1) * pageSize;
    const auto [rows, total] = co_await db(c).repository<entities::ProtocolConfigEntity>().find_and_count(options);
    std::string result = "{\"list\":[";
    bool first = true;
    for (const auto& row : rows) {
        if (!first) {
            result.push_back(',');
        }
        first = false;
        result += "{\"id\":" + service::utils::jsonQuoted(row.get<"id">()) +
            ",\"name\":" + service::utils::jsonQuoted(row.get<"name">());
        const auto config = std::move(ruvia::parse_json<DeviceParameterConfiguration>(row.get<"config">())).value();
        if (const auto& identityProperty = config.get<"identityProperty">()) {
            result += ",\"identityProperty\":" + service::utils::jsonQuoted(identityProperty->view());
        }
        result += ",\"parameters\":";
        if (config.get<"parameters">()) {
            const auto json = ruvia::to_json(*config.get<"parameters">());
            result.append(json.data(), json.size());
        } else {
            result += "[]";
        }
        result += "}";
    }
    result += "],\"total\":" + std::to_string(total) + ",\"page\":" + std::to_string(page) +
        ",\"pageSize\":" + std::to_string(pageSize) + "}";
    co_return result;
}

} // namespace service::protocol
