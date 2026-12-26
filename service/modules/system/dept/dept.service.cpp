#include "service/modules/system/dept/dept.service.h"

#include <array>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/entity_interop.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/entity_patch.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/entities/identity.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/dept/dept.error.h"
#include "service/modules/system/identity/identity.service.h"

namespace service::dept {

namespace {

namespace sql = service::common::database;

ruvia::db_query_builder<service::entities::DeptEntity> departmentSelect(ruvia::db_executor database) {
    using service::entities::DeptEntity;
    auto query = database.repository<service::entities::DeptEntity>().query_builder("d");
    query.select({ { "id", service::entities::DeptEntity::column<"id">("d").to_expr().cast(ruvia::db_data_type::text) }, service::entities::DeptEntity::column<"name">("d").select(), service::entities::DeptEntity::column<"code">("d").coalesce_text(), service::entities::DeptEntity::column<"parent_id">("d").coalesce_text(), service::entities::DeptEntity::column<"name">("parent").coalesce_text("", "parent_name"), service::entities::DeptEntity::column<"leader_id">("d").coalesce_text(), { "leader_name", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("u", "nickname"), ruvia::db_expr::table_column("u", "username"), ruvia::db_expr::value("") }) }, service::entities::DeptEntity::column<"sort_order">("d").select(), service::entities::DeptEntity::column<"status">("d").select(), { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::DeptEntity::column<"created_at">("d").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::DeptEntity::column<"updated_at">("d").to_expr() }) } });
    query.join<service::entities::DeptEntity>(ruvia::db_join_type::left, "parent", service::entities::DeptEntity::column<"id">("parent") == service::entities::DeptEntity::column<"parent_id">("d"))
        .left_join(identity::userNamesQuery(false), "u", ruvia::db_expr::table_column("u", "id") == service::entities::DeptEntity::column<"leader_id">("d").to_expr());
    return query;
}

ruvia::task<service::common::Result<std::string>> validateRelations(
    ruvia::db_transaction& tx,
    std::string_view parentId,
    std::string_view leaderId,
    std::optional<std::string_view> currentId
) {
    if (currentId && parentId == *currentId) {
        co_return service::common::err(14003, "上级部门不能是自身", 400);
    }
    std::string parentPath = "/";
    if (!parentId.empty()) {
        auto query = tx.repository<service::entities::DeptEntity>().query_builder();
        query.select({ { "id" }, { "materialized_path" } }).where(sql::activeId<service::entities::DeptEntity>(parentId));
        const auto parent = co_await query.get_first();
        if (!parent) {
            co_return service::common::err(14003, "上级部门不存在", 400);
        }
        parentPath = parent->get<"materialized_path">();
        if (parentPath.size() <= 1 || parentPath.back() != '/') {
            parentPath = "/" + parent->get<"id">() + "/";
        }
    }
    if (!leaderId.empty()) {
        if (!co_await identity::enabledUserExists(tx, leaderId)) {
            co_return service::common::err(14004, "负责人不存在或已禁用", 400);
        }
    }
    co_return parentPath;
}

ruvia::task<service::common::Result<void>> ensureCodeAvailable(
    ruvia::db_transaction& tx,
    std::string_view code,
    std::optional<std::string_view> excludedId
) {
    if (code.empty()) {
        co_return service::common::Result<void>{};
    }
    co_await ruvia::pg_transaction(tx).advisory_lock(code, message::lock::kDepartmentCodeSeed);
    ruvia::db_find_options options;
    options.where_ = service::entities::DeptEntity::column<"code">() == code;
    if (excludedId) {
        options.where_ = std::move(options.where_) && service::entities::DeptEntity::column<"id">() != *excludedId;
    }
    if (co_await tx.repository<service::entities::DeptEntity>().exists(options)) {
        co_return service::common::err(14002, "部门编码已存在", 409);
    }
    co_return service::common::Result<void>{};
}

} // namespace

ruvia::db_query DeptService::directoryQuery(Directory scope) {
    using Dept = service::entities::DeptEntity;
    ruvia::db_query query;
    query.select({ Dept::column<"id">().to_expr(), Dept::column<"name">().to_expr(), Dept::column<"materialized_path">().to_expr(), Dept::column<"status">().to_expr() })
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
    using Dept = service::entities::DeptEntity;
    auto query = directoryQuery(Directory::Enabled);
    query.select({ sql::text("department"), sql::text(Dept::column<"id">().to_expr()), Dept::column<"name">().to_expr() });
    return query;
}

ruvia::task<bool> DeptService::exists(ruvia::db_executor database, std::string_view id) {
    co_return co_await database.repository<service::entities::DeptEntity>().exists({ .where_ = sql::activeId<service::entities::DeptEntity>(id) });
}

ruvia::task<bool> DeptService::enabled(ruvia::db_transaction& tx, std::string_view id) {
    using Dept = service::entities::DeptEntity;
    co_return co_await tx.repository<Dept>().exists({ .where_ = sql::activeId<Dept>(id) && Dept::column<"status">() == "enabled" });
}

ruvia::task<service::common::Result<DeptPageDataDto>> DeptService::list(
    ruvia::db_executor database,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> keyword,
    std::optional<std::string_view> status,
    std::optional<std::string_view> parentId
) {
    const auto paging = service::common::tryNormalizePage(page, pageSize);
    if (!paging) {
        co_return service::common::err(paging.error());
    }
    page = paging->page;
    pageSize = paging->pageSize;
    auto where = service::entities::DeptEntity::column<"deleted_at">().is_null();
    if (keyword && !keyword->empty()) {
        const auto pattern = "%" + std::string(*keyword) + "%";
        where =
            std::move(where) && (ruvia::pg_column<service::entities::DeptEntity, "name">().ilike(pattern) || ruvia::pg_column<service::entities::DeptEntity, "code">().ilike(pattern));
    }
    if (status && (*status == "enabled" || *status == "disabled")) {
        where = std::move(where) && service::entities::DeptEntity::column<"status">() == *status;
    }
    if (parentId) {
        where = std::move(where) &&
            (parentId->empty() ? service::entities::DeptEntity::column<"parent_id">().is_null()
                               : service::entities::DeptEntity::column<"parent_id">() == *parentId);
    }
    auto query = departmentSelect(database);
    query.where(std::move(where))
        .order_by(ruvia::db_expr::column(service::entities::DeptEntity::column_name<"sort_order">()))
        .add_order_by(ruvia::db_expr::column(service::entities::DeptEntity::column_name<"id">()))
        .limit(pageSize)
        .offset(paging->offset);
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

ruvia::task<ruvia::model_boxed_array<DeptOptionDto>> DeptService::options(ruvia::db_executor database) {
    using service::entities::DeptEntity;
    auto query = database.repository<service::entities::DeptEntity>().query_builder();
    query.select({ { "id" }, { "name" }, service::entities::DeptEntity::column<"parent_id">().coalesce_text() })
        .where(service::entities::DeptEntity::column<"deleted_at">().is_null())
        .order_by(service::entities::DeptEntity::column<"sort_order">().asc())
        .add_order_by(service::entities::DeptEntity::column<"id">().asc());
    const auto rows = co_await query.get_many();
    ruvia::model_boxed_array<DeptOptionDto> result;
    result.reserve(rows.size());
    for (const auto& row : rows) {
        result.emplace_back(ruvia::from_entity<DeptOptionDto>(row));
    }
    co_return result;
}

ruvia::task<service::common::Result<void>> DeptService::create(service::middleware::RequestContext& c, const CreateDeptBody& body) {
    const auto code = body.get<"code">() ? body.get<"code">()->view() : std::string_view{};
    const auto parentId = body.get<"parent_id">() ? body.get<"parent_id">()->view() : std::string_view{};
    const auto leaderId = body.get<"leader_id">() ? body.get<"leader_id">()->view() : std::string_view{};
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    infra::database::CommitId xid;
    co_return co_await infra::database::commitAndNotify(
        infra::database::onCommit(c, xid),
        [&id, &body, code, parentId, leaderId, &xid](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
            if (!parentId.empty()) {
                co_await ruvia::pg_transaction(tx).advisory_lock(message::lock::kDepartmentHierarchy);
            }
            auto materializedPath = co_await validateRelations(tx, parentId, leaderId, std::nullopt);
            if (!materializedPath) {
                co_return service::common::err(std::move(materializedPath.error()));
            }
            if (auto codeAvailable = co_await ensureCodeAvailable(tx, code, std::nullopt); !codeAvailable) {
                co_return service::common::err(std::move(codeAvailable.error()));
            }
            materializedPath->append(id).push_back('/');
            service::entities::DeptEntity department;
            ruvia::apply_model_patch(department, body);
            department.set<"id">(id);
            department.set<"materialized_path">(std::move(*materializedPath));
            if (code.empty()) {
                department.set_null<"code">();
            }
            if (parentId.empty()) {
                department.set_null<"parent_id">();
            }
            if (leaderId.empty()) {
                department.set_null<"leader_id">();
            }
            auto insert = tx.repository<service::entities::DeptEntity>().insert_builder();
            insert.values(department);
            (void)co_await xid.execute(insert);
            co_return service::common::Result<void>{};
        },
        [&c] {
            common::changed(c, message::live::topic::kAuth);
        }
    );
}

ruvia::task<service::common::Result<void>> DeptService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeptBody& body) {
    const auto outcome = co_await infra::database::commitAndNotify(
        infra::database::onRow<service::entities::DeptEntity>(c, id),
        [id, &body](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<bool>> {
            if (body.is_present<"parent_id">()) {
                co_await ruvia::pg_transaction(tx).advisory_lock(message::lock::kDepartmentHierarchy);
            }
            // 路径重写还会更新后代行；先取候选编码，避免后代改码反向等待。
            if (body.get<"code">()) {
                if (auto codeAvailable = co_await ensureCodeAvailable(tx, body.get<"code">()->view(), id); !codeAvailable) {
                    co_return service::common::err(std::move(codeAvailable.error()));
                }
            }
            using service::entities::DeptEntity;
            auto query = tx.repository<DeptEntity>().query_builder();
            query.where(sql::activeId<DeptEntity>(id)).lock({ .mode_ = ruvia::db_row_lock::update });
            const auto current = co_await query.get_first();
            if (!current) {
                co_return service::common::err(14001, "部门不存在", 404);
            }
            const std::string oldPath = [&] {
                const auto raw = std::string(current->get<"materialized_path">());
                return raw.size() > 1 && raw.back() == '/' ? raw : "/" + current->get<"id">() + "/";
            }();

            const auto parentId = body.get<"parent_id">() ? body.get<"parent_id">()->view() : std::string_view{};
            const auto leaderId = body.get<"leader_id">() ? body.get<"leader_id">()->view() : std::string_view{};
            std::string parentPath = "/";
            if (body.get<"parent_id">() || body.get<"leader_id">()) {
                auto validated = co_await validateRelations(tx, parentId, leaderId, id);
                if (!validated) {
                    co_return service::common::err(std::move(validated.error()));
                }
                parentPath = std::move(*validated);
            }

            DeptEntity patch;
            ruvia::apply_model_patch(patch, body);
            if (body.is_present<"code">() && (!body.get<"code">() || body.get<"code">()->empty())) {
                patch.set_null<"code">();
            }
            if (body.is_present<"parent_id">() && parentId.empty()) {
                patch.set_null<"parent_id">();
            }
            if (body.is_present<"leader_id">() && leaderId.empty()) {
                patch.set_null<"leader_id">();
            }
            std::optional<std::string> nextPath;
            if (body.is_present<"parent_id">()) {
                if (!parentId.empty() && parentPath.starts_with(oldPath)) {
                    co_return service::common::err(14003, "不能将部门移动到其子部门下", 400);
                }
                parentPath.append(current->get<"id">()).push_back('/');
                if (parentPath != oldPath) {
                    nextPath = std::move(parentPath);
                    patch.set<"materialized_path">(*nextPath);
                }
            }
            service::common::discardUnchangedColumns(patch, *current);
            if (!patch.is_dirty()) {
                co_return false;
            }
            auto update = tx.repository<DeptEntity>().update_builder();
            update.set(patch).set(DeptEntity::column<"updated_at">().set_now()).where(DeptEntity::column<"id">() == id);
            (void)co_await update.execute();
            if (nextPath) {
                const auto pathCol = ruvia::db_expr::column(service::entities::DeptEntity::column_name<"materialized_path">());
                const auto suffix = ruvia::db_expr::call(
                    "substr",
                    { pathCol, ruvia::db_expr::value(static_cast<std::int32_t>(oldPath.size() + 1)) }
                );
                auto subtreeUpdate = tx.repository<service::entities::DeptEntity>().update_builder();
                subtreeUpdate
                    .set(service::entities::DeptEntity::column<"materialized_path">().set(ruvia::db_expr::value(*nextPath).concat(suffix)))
                    .set(service::entities::DeptEntity::column<"updated_at">().set_now())
                    .where(ruvia::db_expr::call("starts_with", { pathCol, ruvia::db_expr::value(oldPath) }).is_true())
                    .and_where(ruvia::db_expr::column(service::entities::DeptEntity::column_name<"id">()) != ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
                (void)co_await subtreeUpdate.execute();
            }
            co_return true;
        },
        [&c](bool changed) {
            if (changed) {
                common::changed(c, message::live::topic::kAuth);
            }
        }
    );
    if (!outcome) {
        co_return service::common::err(outcome.error());
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> DeptService::remove(service::middleware::RequestContext& c, std::string_view id) {
    co_return co_await infra::database::commitAndNotify(
        infra::database::onRow<service::entities::DeptEntity>(c, id),
        [id](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
            co_await ruvia::pg_transaction(tx).advisory_lock(service::message::lock::kDepartmentHierarchy);
            ruvia::db_find_options existing;
            existing.where_ = sql::activeId<service::entities::DeptEntity>(id);
            if (!co_await tx.repository<service::entities::DeptEntity>().exists(existing)) {
                co_return service::common::err(14001, "部门不存在", 404);
            }
            ruvia::db_find_options children;
            children.where_ =
                service::entities::DeptEntity::column<"parent_id">() == id && service::entities::DeptEntity::column<"deleted_at">().is_null();
            if (co_await tx.repository<service::entities::DeptEntity>().exists(children)) {
                co_return service::common::err(14005, "部门存在子部门，不能删除", 409);
            }
            const ruvia::db_assignment deletionChanges[]{
                service::entities::DeptEntity::column<"deleted_at">().set_now(),
                service::entities::DeptEntity::column<"updated_at">().set_now()
            };
            (void)co_await tx.repository<service::entities::DeptEntity>().update(
                service::entities::DeptEntity::column<"id">() == id,
                deletionChanges
            );
            co_return service::common::Result<void>{};
        },
        [&c] {
            common::changed(c, message::live::topic::kAuth);
        }
    );
}

} // namespace service::dept
