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
#include <ruvia/entity_interop.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/dept/dept.error.h"
#include "service/modules/system/identity/identity.service.h"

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
        auto query = tx.repository<entities::DeptEntity>().query_builder();
        query.select({ { "id" }, { "materialized_path" } }).where(sql::activeId<entities::DeptEntity>(parentId));
        const auto parent = co_await query.get_first();
        if (!parent) {
            service::common::fail(14003, "上级部门不存在", 400);
        }
        parentPath = parent->get<"materialized_path">();
        if (parentPath.size() <= 1 || parentPath.back() != '/') {
            parentPath = "/" + parent->get<"id">() + "/";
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
    co_await ruvia::pg_transaction(tx).advisory_lock(code, message::lock::kDepartmentCodeSeed);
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
    departments.reserve(rows.size());
    for (const auto& row : rows) {
        departments.emplace_back(ruvia::from_entity<DeptItemDto>(row));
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
    using entities::DeptEntity;
    auto query = ruvia::db(c).repository<DeptEntity>().query_builder();
    query.select({ { "id" }, { "name" }, DeptEntity::column<"parent_id">().coalesce_text() })
        .where(DeptEntity::column<"deleted_at">().is_null())
        .order_by(DeptEntity::column<"sort_order">().asc())
        .add_order_by(DeptEntity::column<"id">().asc());
    const auto rows = co_await query.get_many();
    ruvia::model_boxed_array<DeptOptionDto> result;
    result.reserve(rows.size());
    for (const auto& row : rows) {
        result.emplace_back(ruvia::from_entity<DeptOptionDto>(row));
    }
    co_return result;
}

ruvia::task<void> DeptService::create(ruvia::context& c, const CreateDeptBody& body) {
    const auto code = body.get<"code">() ? body.get<"code">()->view() : std::string_view{};
    const auto parentId = body.get<"parent_id">() ? body.get<"parent_id">()->view() : std::string_view{};
    const auto leaderId = body.get<"leader_id">() ? body.get<"leader_id">()->view() : std::string_view{};
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    infra::database::CommitId xid;
    co_await infra::database::commitAndNotify(infra::database::onCommit(c, xid), [&id, &body, code, parentId, leaderId, &xid](ruvia::db_transaction& tx) -> ruvia::task<void> {
        if (!parentId.empty()) {
            co_await ruvia::pg_transaction(tx).advisory_lock(message::lock::kDepartmentHierarchy);
        }
        auto materializedPath = co_await validateRelations(tx, parentId, leaderId, std::nullopt);
        co_await ensureCodeAvailable(tx, code, std::nullopt);
        materializedPath.append(id).push_back('/');
        entities::DeptEntity department;
        ruvia::apply_model_patch(department, body);
        department.set<"id">(id);
        department.set<"materialized_path">(std::move(materializedPath));
        if (code.empty()) {
            department.set_null<"code">();
        }
        if (parentId.empty()) {
            department.set_null<"parent_id">();
        }
        if (leaderId.empty()) {
            department.set_null<"leader_id">();
        }
        auto insert = tx.repository<entities::DeptEntity>().insert_builder();
        insert.values(department);
        (void)co_await xid.execute(insert);
    },
                                              [&c] {
                                                  common::changed(c, message::live::topic::kAuth);
                                              });
}

ruvia::task<void> DeptService::update(ruvia::context& c, std::string_view id, const UpdateDeptBody& body) {
    (void)co_await infra::database::commitAndNotify(infra::database::onRow<entities::DeptEntity>(c, id), [id, &body](ruvia::db_transaction& tx) -> ruvia::task<bool> {
        if (body.is_present<"parent_id">()) {
            co_await ruvia::pg_transaction(tx).advisory_lock(message::lock::kDepartmentHierarchy);
        }
        // 路径重写还会更新后代行；先取候选编码，避免后代改码反向等待。
        if (body.get<"code">()) {
            co_await ensureCodeAvailable(tx, body.get<"code">()->view(), id);
        }
        using entities::DeptEntity;
        auto query = tx.repository<DeptEntity>().query_builder();
        query.select({ { "id" }, { "materialized_path" } }).where(sql::activeId<DeptEntity>(id)).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto current = co_await query.get_first();
        if (!current) {
            service::common::fail(14001, "部门不存在", 404);
        }
        const std::string oldPath = [&] {
            const auto raw = std::string(current->get<"materialized_path">());
            return raw.size() > 1 && raw.back() == '/' ? raw : "/" + current->get<"id">() + "/";
        }();

        const auto parentId = body.get<"parent_id">() ? body.get<"parent_id">()->view() : std::string_view{};
        const auto leaderId = body.get<"leader_id">() ? body.get<"leader_id">()->view() : std::string_view{};
        std::string parentPath = "/";
        if (body.get<"parent_id">() || body.get<"leader_id">()) {
            parentPath = co_await validateRelations(tx, parentId, leaderId, id);
        }

        std::vector<ruvia::db_assignment> changes;
        if (body.get<"name">()) {
            changes.push_back(DeptEntity::column<"name">().set(body.get<"name">()->view()));
        }
        if (body.is_present<"code">()) {
            const auto& code = body.get<"code">();
            changes.push_back(DeptEntity::column<"code">().set_null_if_empty(code ? code->view() : std::string_view{}));
        }
        std::optional<std::string> nextPath;
        if (body.is_present<"parent_id">()) {
            changes.push_back(DeptEntity::column<"parent_id">().set_null_if_empty(parentId));
            if (!parentId.empty() && parentPath.starts_with(oldPath)) {
                service::common::fail(14003, "不能将部门移动到其子部门下", 400);
            }
            parentPath.append(current->get<"id">()).push_back('/');
            if (parentPath != oldPath) {
                nextPath = std::move(parentPath);
                changes.push_back(DeptEntity::column<"materialized_path">().set(*nextPath));
            }
        }
        if (body.is_present<"leader_id">()) {
            changes.push_back(DeptEntity::column<"leader_id">().set_null_if_empty(leaderId));
        }
        if (body.get<"sort_order">()) {
            changes.push_back(DeptEntity::column<"sort_order">().set(static_cast<std::int32_t>(*body.get<"sort_order">())));
        }
        if (body.get<"status">()) {
            changes.push_back(DeptEntity::column<"status">().set(body.get<"status">()->view()));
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
    },
                                                    [&c](bool changed) {
                                                        if (changed) {
                                                            common::changed(c, message::live::topic::kAuth);
                                                        }
                                                    });
}

ruvia::task<void> DeptService::remove(ruvia::context& c, std::string_view id) {
    co_await infra::database::commitAndNotify(infra::database::onRow<entities::DeptEntity>(c, id), [id](ruvia::db_transaction& tx) -> ruvia::task<void> {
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
    },
                                              [&c] {
                                                  common::changed(c, message::live::topic::kAuth);
                                              });
}

} // namespace service::dept
