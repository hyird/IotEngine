#include "service/modules/system/dept/dept.service.h"

#include <algorithm>
#include <array>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/dept/dept.error.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/modules/system/outbox/outbox.service.h"

namespace service::dept {

namespace {

namespace sql = service::common::database;

ruvia::db_query_builder<entities::DeptEntity> departmentSelect(ruvia::context& c) {
    using entities::DeptEntity;
    auto query = ruvia::db(c).repository<DeptEntity>().query_builder("d");
    query.select({ { "id", DeptEntity::column<"id">("d").to_expr().cast(ruvia::db_data_type::text) }, DeptEntity::column<"name">("d").select(), DeptEntity::column<"code">("d").coalesce_text(), DeptEntity::column<"parent_id">("d").coalesce_text(), DeptEntity::column<"name">("parent").coalesce_text("", "parent_name"), DeptEntity::column<"leader_id">("d").coalesce_text(), { "leader_name", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("u", "nickname"), ruvia::db_expr::table_column("u", "username"), ruvia::db_expr::value("") }) }, DeptEntity::column<"sort_order">("d").select(), DeptEntity::column<"status">("d").select(), { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { DeptEntity::column<"created_at">("d").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { DeptEntity::column<"updated_at">("d").to_expr() }) } });
    query.join<DeptEntity>(ruvia::db_join_type::left, "parent", DeptEntity::column<"id">("parent") == DeptEntity::column<"parent_id">("d"))
        .left_join(identity::userNamesQuery(false), "u", ruvia::db_expr::table_column("u", "id") == DeptEntity::column<"leader_id">("d").to_expr());
    return query;
}

void fill(DeptItemDto& item, const entities::DepartmentDetails& row) {
    item.set<"id">(row.get<"id">());
    item.set<"name">(row.get<"name">());
    item.set<"code">(row.get<"code">());
    item.set<"parentId">(row.get<"parent_id">());
    item.set<"parentName">(row.get<"parent_name">());
    item.set<"leaderId">(row.get<"leader_id">());
    item.set<"leaderName">(row.get<"leader_name">());
    item.set<"sortOrder">(row.get<"sort_order">());
    item.set<"status">(row.get<"status">());
    item.set<"createdAt">(row.get<"created_at">());
    item.set<"updatedAt">(row.get<"updated_at">());
}

ruvia::task<std::string> validateRelations(
    ruvia::db_transaction& tx,
    std::string_view parentId,
    std::string_view leaderId,
    std::optional<std::string_view> currentId
) {
    if (currentId && parentId == *currentId) {
        service::common::fail(14003, "上级部门不能是自身", 400);
    }
    std::string parentPath = "/";
    if (!parentId.empty()) {
        ruvia::db_find_options parentOptions;
        parentOptions.where_ = sql::activeId<entities::DeptEntity>(parentId);
        const auto parent = co_await tx.repository<entities::DeptEntity>().find_first(parentOptions);
        if (!parent) {
            service::common::fail(14003, "上级部门不存在", 400);
        }
        parentPath = parent->get<"materialized_path">();
        if (parentPath.size() <= 1 || parentPath.back() != '/') {
            parentPath = "/" + std::string(parentId) + "/";
        }
    }
    if (!leaderId.empty()) {
        if (!co_await identity::enabledUserExists(tx, leaderId)) {
            service::common::fail(14004, "负责人不存在或已禁用", 400);
        }
    }
    co_return parentPath;
}

ruvia::task<void> ensureCodeAvailable(
    ruvia::db_transaction& tx,
    std::string_view code,
    std::optional<std::string_view> excludedId
) {
    if (code.empty()) {
        co_return;
    }
    ruvia::db_find_options options;
    options.where_ = entities::DeptEntity::column<"code">() == code;
    if (excludedId) {
        options.where_ = std::move(options.where_) && entities::DeptEntity::column<"id">() != *excludedId;
    }
    if (co_await tx.repository<entities::DeptEntity>().exists(options)) {
        service::common::fail(14002, "部门编码已存在", 409);
    }
}

} // namespace

ruvia::db_query DeptService::directoryQuery(Directory scope) {
    using Dept = entities::DeptEntity;
    ruvia::db_query query;
    query.select({ Dept::column<"id">().to_expr(), Dept::column<"name">().to_expr(), Dept::column<"materialized_path">().to_expr() })
        .from(Dept::table_name());
    if (scope != Directory::All) {
        query.where(Dept::column<"deleted_at">().is_null());
    }
    if (scope == Directory::Enabled) {
        query.and_where(Dept::column<"status">() == "enabled");
    }
    return query;
}

ruvia::db_query DeptService::shareDepartmentsQuery() {
    using Dept = entities::DeptEntity;
    auto query = directoryQuery(Directory::Enabled);
    query.select({ sql::text("department"), sql::text(Dept::column<"id">().to_expr()), Dept::column<"name">().to_expr() });
    return query;
}

ruvia::task<bool> DeptService::exists(ruvia::db_executor database, std::string_view id) {
    co_return co_await database.repository<entities::DeptEntity>().exists({ .where_ = sql::activeId<entities::DeptEntity>(id) });
}

ruvia::task<bool> DeptService::enabled(ruvia::db_transaction& tx, std::string_view id) {
    using Dept = entities::DeptEntity;
    co_return co_await tx.repository<Dept>().exists({ .where_ = sql::activeId<Dept>(id) && Dept::column<"status">() == "enabled" });
}

ruvia::task<DeptPageDataDto> DeptService::list(
    ruvia::context& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> keyword,
    std::optional<std::string_view> status,
    std::optional<std::string_view> parentId
) {
    page = std::max<std::int64_t>(1, page);
    pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
    if (page - 1 > (std::numeric_limits<std::int64_t>::max)() / pageSize) {
        service::common::fail(service::common::kBadRequestErrorCode, "分页超出允许范围", 400);
    }
    auto where = entities::DeptEntity::column<"deleted_at">().is_null();
    if (keyword && !keyword->empty()) {
        const auto pattern = "%" + std::string(*keyword) + "%";
        where =
            std::move(where) && (ruvia::pg_column<entities::DeptEntity, "name">().ilike(pattern) || ruvia::pg_column<entities::DeptEntity, "code">().ilike(pattern));
    }
    if (status && (*status == "enabled" || *status == "disabled")) {
        where = std::move(where) && entities::DeptEntity::column<"status">() == *status;
    }
    if (parentId) {
        where = std::move(where) &&
            (parentId->empty() ? entities::DeptEntity::column<"parent_id">().is_null()
                               : entities::DeptEntity::column<"parent_id">() == *parentId);
    }
    auto query = departmentSelect(c);
    query.where(std::move(where))
        .order_by(ruvia::db_expr::column(entities::DeptEntity::column_name<"sort_order">()))
        .add_order_by(ruvia::db_expr::column(entities::DeptEntity::column_name<"id">()))
        .limit(pageSize)
        .offset((page - 1) * pageSize);
    const auto [rows, count] = co_await query.get_many_and_count<entities::DepartmentDetails>();
    const auto total = static_cast<std::int64_t>(count);
    ruvia::model_boxed_array<DeptItemDto> departments;
    for (const auto& row : rows) {
        auto& item = departments.emplace_back();
        fill(item, row);
    }
    DeptPageDataDto result;
    result.set<"list">(std::move(departments))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total == 0 ? 0 : 1 + (total - 1) / pageSize);
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<DeptOptionDto>> DeptService::options(ruvia::context& c) {
    ruvia::db_find_options options;
    options.where_ = entities::DeptEntity::column<"deleted_at">().is_null();

    const std::array<ruvia::db_order_term, 2> findOrder1{ { { entities::DeptEntity::column<"sort_order">() }, { entities::DeptEntity::column<"id">() } } };
    options.order_ = findOrder1;
    const auto rows = co_await ruvia::db(c).repository<entities::DeptEntity>().find(options);
    ruvia::model_boxed_array<DeptOptionDto> result;
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"id">(row.get<"id">())
            .set<"name">(row.get<"name">())
            .set<"parentId">(row.is_null<"parent_id">() ? std::string_view{} : std::string_view(row.get<"parent_id">()));
    }
    co_return result;
}

ruvia::task<void> DeptService::create(ruvia::context& c, const CreateDeptBody& body) {
    const auto name = body.get<"name">().view();
    const auto code = body.get<"code">() ? body.get<"code">()->view() : std::string_view{};
    const auto parentId =
        body.get<"parentId">() ? body.get<"parentId">()->view() : std::string_view{};
    const auto leaderId =
        body.get<"leaderId">() ? body.get<"leaderId">()->view() : std::string_view{};
    const auto sortOrder =
        body.get<"sortOrder">() ? static_cast<std::int32_t>(*body.get<"sortOrder">()) : 0;
    const auto status =
        body.get<"status">() ? body.get<"status">()->view() : std::string_view{ "enabled" };
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    co_await ruvia::db(c).in_transaction([&id, name, code, parentId, leaderId, sortOrder, status](ruvia::db_transaction& tx) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(tx).advisory_lock(service::message::lock::kDepartmentHierarchy);
        auto materializedPath = co_await validateRelations(tx, parentId, leaderId, std::nullopt);
        co_await ensureCodeAvailable(tx, code, std::nullopt);
        materializedPath.append(id).push_back('/');
        entities::DeptEntity department;
        department.set<"id">(id);
        department.set<"name">(name);
        department.set<"materialized_path">(materializedPath);
        if (code.empty()) {
            department.set_null<"code">();
        } else {
            department.set<"code">(code);
        }
        if (parentId.empty()) {
            department.set_null<"parent_id">();
        } else {
            department.set<"parent_id">(parentId);
        }
        if (leaderId.empty()) {
            department.set_null<"leader_id">();
        } else {
            department.set<"leader_id">(leaderId);
        }
        department.set<"sort_order">(sortOrder);
        department.set<"status">(status);
        (void)co_await tx.repository<entities::DeptEntity>().insert(department);
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> DeptService::update(ruvia::context& c, std::string_view id, const UpdateDeptBody& body) {
    const bool updated = co_await ruvia::db(c).in_transaction([id, &body](ruvia::db_transaction& tx) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(tx).advisory_lock(service::message::lock::kDepartmentHierarchy);
        ruvia::db_find_options existingOptions;
        existingOptions.where_ = sql::activeId<entities::DeptEntity>(id);
        const auto current = co_await tx.repository<entities::DeptEntity>().find_first(existingOptions);
        if (!current) {
            service::common::fail(14001, "部门不存在", 404);
        }
        const std::string oldPath = [&] {
            const auto raw = std::string(current->get<"materialized_path">());
            return raw.size() > 1 && raw.back() == '/' ? raw : "/" + std::string(id) + "/";
        }();

        const auto parentId =
            body.get<"parentId">() ? body.get<"parentId">()->view() : std::string_view{};
        const auto leaderId =
            body.get<"leaderId">() ? body.get<"leaderId">()->view() : std::string_view{};
        std::string parentPath = "/";
        if (body.get<"parentId">() || body.get<"leaderId">()) {
            parentPath = co_await validateRelations(tx, parentId, leaderId, id);
        }
        if (body.get<"code">()) {
            co_await ensureCodeAvailable(tx, body.get<"code">()->view(), id);
        }

        std::vector<ruvia::db_assignment> changes;
        auto append = [&changes](std::string_view column, const ruvia::db_expr& value) {
            changes.push_back({ column, value });
        };
        if (body.get<"name">()) {
            append(entities::DeptEntity::column_name<"name">(), ruvia::db_expr::value(body.get<"name">()->view()));
        }
        if (body.is_present<"code">()) {
            append(
                entities::DeptEntity::column_name<"code">(),
                body.is_null<"code">()
                    ? ruvia::db_expr::null()
                    : ruvia::db_expr::null_if(ruvia::db_expr::value(body.get<"code">()->view()), ruvia::db_expr::value(""))
            );
        }
        std::optional<std::string> nextPath;
        if (body.is_present<"parentId">()) {
            const bool cleared = body.is_null<"parentId">() || parentId.empty();
            append(
                entities::DeptEntity::column_name<"parent_id">(),
                cleared
                    ? ruvia::db_expr::null()
                    : ruvia::db_expr::null_if(ruvia::db_expr::value(parentId), ruvia::db_expr::value("")).cast(ruvia::db_data_type::uuid)
            );
            if (!cleared && parentPath.starts_with(oldPath)) {
                service::common::fail(14003, "不能将部门移动到其子部门下", 400);
            }
            parentPath.append(id).push_back('/');
            if (parentPath != oldPath) {
                nextPath = std::move(parentPath);
                append(entities::DeptEntity::column_name<"materialized_path">(), ruvia::db_expr::value(*nextPath));
            }
        }
        if (body.is_present<"leaderId">()) {
            append(
                entities::DeptEntity::column_name<"leader_id">(),
                body.is_null<"leaderId">()
                    ? ruvia::db_expr::null()
                    : ruvia::db_expr::null_if(ruvia::db_expr::value(leaderId), ruvia::db_expr::value("")).cast(ruvia::db_data_type::uuid)
            );
        }
        if (body.get<"sortOrder">()) {
            append(entities::DeptEntity::column_name<"sort_order">(), ruvia::db_expr::value(static_cast<std::int32_t>(*body.get<"sortOrder">())));
        }
        if (body.get<"status">()) {
            append(entities::DeptEntity::column_name<"status">(), ruvia::db_expr::value(body.get<"status">()->view()));
        }
        if (changes.empty()) {
            co_return false;
        }
        changes.push_back(entities::DeptEntity::column<"updated_at">().set_now());
        (void)co_await tx.repository<entities::DeptEntity>().update(entities::DeptEntity::column<"id">() == id, changes);
        if (nextPath) {
            const auto pathCol = ruvia::db_expr::column(entities::DeptEntity::column_name<"materialized_path">());
            const auto suffix = ruvia::db_expr::call(
                "substr",
                { pathCol, ruvia::db_expr::value(static_cast<std::int32_t>(oldPath.size() + 1)) }
            );
            auto subtreeUpdate = tx.repository<entities::DeptEntity>().update_builder();
            subtreeUpdate
                .set(entities::DeptEntity::column<"materialized_path">().set(ruvia::db_expr::value(*nextPath).concat(suffix)))
                .set(entities::DeptEntity::column<"updated_at">().set_now())
                .where(ruvia::db_expr::call("starts_with", { pathCol, ruvia::db_expr::value(oldPath) }).is_true())
                .and_where(ruvia::db_expr::column(entities::DeptEntity::column_name<"id">()) != ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
            (void)co_await subtreeUpdate.execute();
        }
        co_return true;
    });
    if (updated) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

ruvia::task<void> DeptService::remove(ruvia::context& c, std::string_view id) {
    co_await ruvia::db(c).in_transaction([id](ruvia::db_transaction& tx) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(tx).advisory_lock(service::message::lock::kDepartmentHierarchy);
        ruvia::db_find_options existing;
        existing.where_ = sql::activeId<entities::DeptEntity>(id);
        if (!co_await tx.repository<entities::DeptEntity>().exists(existing)) {
            service::common::fail(14001, "部门不存在", 404);
        }
        ruvia::db_find_options children;
        children.where_ =
            entities::DeptEntity::column<"parent_id">() == id && entities::DeptEntity::column<"deleted_at">().is_null();
        if (co_await tx.repository<entities::DeptEntity>().exists(children)) {
            service::common::fail(14005, "部门存在子部门，不能删除", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            entities::DeptEntity::column<"deleted_at">().set_now(),
            entities::DeptEntity::column<"updated_at">().set_now()
        };
        (void)co_await tx.repository<entities::DeptEntity>().update(
            entities::DeptEntity::column<"id">() == id,
            deletionChanges
        );
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

} // namespace service::dept
