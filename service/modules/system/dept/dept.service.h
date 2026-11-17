#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <db_query.h>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/uuid.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/dept/dept.types.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/uuid.h"

namespace service::dept {

namespace db = service::common::database;

class DeptService {
  public:
    static DeptService& instance() {
        thread_local DeptService service;
        return service;
    }

    template <typename Context>
    ruvia::task<DeptPageDataDto> list(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string> keyword, std::optional<std::string> status, std::optional<std::string> parentId) {
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        ruvia::db_find_options options;
        options.where_ = entities::DeptEntity::column<"deleted_at">().is_null();
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + *keyword + "%";
            options.where_ =
                std::move(options.where_) && (entities::DeptEntity::column<"name">().ilike(pattern) || entities::DeptEntity::column<"code">().ilike(pattern));
        }
        if (status && (*status == "enabled" || *status == "disabled")) {
            options.where_ = std::move(options.where_) && entities::DeptEntity::column<"status">() == *status;
        }
        if (parentId) {
            options.where_ = std::move(options.where_) &&
                (parentId->empty() ? entities::DeptEntity::column<"parent_id">().is_null()
                                   : entities::DeptEntity::column<"parent_id">() == *parentId);
        }
        const auto total = static_cast<std::int64_t>(
            co_await c.db().template repository<entities::DeptEntity>().count(options)
        );
        auto query = departmentSelect(c);
        query.where(ruvia::db_predicate(ruvia::db_expr(options.where_).owned()))
            .order_by(ruvia::db_expr::column(entities::DeptEntity::column_name<"sort_order">()))
            .add_order_by(ruvia::db_expr::column(entities::DeptEntity::column_name<"id">()))
            .limit(pageSize)
            .offset((page - 1) * pageSize);
        const auto rows = co_await query.template get_many<entities::DepartmentDetails>();
        ruvia::boxed_array<DeptItemDto> departments;
        for (const auto& row : rows) {
            auto& item = departments.emplace_back();
            fill(item, row);
        }
        DeptPageDataDto result;
        result.set<"list">(std::move(departments))
            .template set<"total">(total)
            .template set<"page">(page)
            .template set<"pageSize">(pageSize)
            .template set<"totalPages">(total == 0 ? 0 : (total + pageSize - 1) / pageSize);
        co_return result;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeptOptionDto>> options(Context& c) {
        ruvia::db_find_options options;
        options.where_ = entities::DeptEntity::column<"deleted_at">().is_null();

        const std::array<ruvia::db_order_term, 2> findOrder1{ { { entities::DeptEntity::column<"sort_order">() }, { entities::DeptEntity::column<"id">() } } };
        options.order_ = findOrder1;
        const auto rows = co_await c.db().template repository<entities::DeptEntity>().find(options);
        ruvia::boxed_array<DeptOptionDto> result;
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.set<"id">(row.template get<"id">())
                .template set<"name">(row.template get<"name">())
                .template set<"parentId">(row.template is_null<"parent_id">() ? std::string_view{} : std::string_view(row.template get<"parent_id">()));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> create(Context& c, const CreateDeptBody& body) {
        const std::string name(body.get<"name">().view());
        const std::string code = body.get<"code">() ? std::string(body.get<"code">()->view()) : "";
        const std::string parentId =
            body.get<"parentId">() ? std::string(body.get<"parentId">()->view()) : "";
        const std::string leaderId =
            body.get<"leaderId">() ? std::string(body.get<"leaderId">()->view()) : "";
        const auto sortOrder =
            body.get<"sortOrder">() ? static_cast<std::int64_t>(*body.get<"sortOrder">()) : 0;
        const std::string status =
            body.get<"status">() ? std::string(body.get<"status">()->view()) : "enabled";
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        co_await validateRelations(c, parentId, leaderId, std::nullopt);
        co_await ensureCodeAvailable(c, code, std::nullopt);
        entities::DeptEntity department;
        department.set<"id">(id);
        department.set<"name">(name);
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
        (void)co_await c.db().template repository<entities::DeptEntity>().insert(department);
    }

    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const UpdateDeptBody& body) {
        ruvia::db_find_options existing;
        existing.where_ = db::activeId<entities::DeptEntity>(id);
        if (!co_await c.db().template repository<entities::DeptEntity>().exists(existing)) {
            service::common::fail(14001, "部门不存在", 404);
        }

        const std::string parentId =
            body.get<"parentId">() ? std::string(body.get<"parentId">()->view()) : "";
        const std::string leaderId =
            body.get<"leaderId">() ? std::string(body.get<"leaderId">()->view()) : "";
        if (body.get<"parentId">() || body.get<"leaderId">()) {
            co_await validateRelations(c, parentId, leaderId, std::string(id));
        }
        if (body.get<"code">()) {
            co_await ensureCodeAvailable(c, std::string(body.get<"code">()->view()), std::string(id));
        }

        ruvia::db_query query;
        std::vector<ruvia::db_assignment> changes;
        bool changed = false;
        auto append = [&](std::string_view column, const ruvia::db_expr& value) {
            changes.push_back({ column, value });
            changed = true;
        };
        if (body.get<"name">()) {
            append(entities::DeptEntity::column_name<"name">(), ruvia::db_expr::value(body.get<"name">()->view()).expression(query));
        }
        if (body.get<"code">()) {
            append(entities::DeptEntity::column_name<"code">(), ruvia::db_expr::null_if(ruvia::db_expr::value(body.get<"code">()->view()).expression(query), ruvia::db_expr::value("").expression(query)).expression(query));
        }
        if (body.get<"parentId">()) {
            append(entities::DeptEntity::column_name<"parent_id">(), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr::value(parentId).expression(query), ruvia::db_expr::value("").expression(query)).expression(query)).cast(ruvia::db_data_type::uuid).expression(query));
        }
        if (body.get<"leaderId">()) {
            append(entities::DeptEntity::column_name<"leader_id">(), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr::value(leaderId).expression(query), ruvia::db_expr::value("").expression(query)).expression(query)).cast(ruvia::db_data_type::uuid).expression(query));
        }
        if (body.get<"sortOrder">()) {
            append(entities::DeptEntity::column_name<"sort_order">(), ruvia::db_expr::value(static_cast<std::int64_t>(*body.get<"sortOrder">())).expression(query));
        }
        if (body.get<"status">()) {
            append(entities::DeptEntity::column_name<"status">(), ruvia::db_expr::value(body.get<"status">()->view()).expression(query));
        }
        if (!changed) {
            co_return;
        }
        changes.push_back({ entities::DeptEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(query) });
        (void)co_await c.db().template repository<entities::DeptEntity>().update(entities::DeptEntity::column<"id">() == id, changes);
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id) {
        ruvia::db_find_options existing;
        existing.where_ = db::activeId<entities::DeptEntity>(id);
        if (!co_await c.db().template repository<entities::DeptEntity>().exists(existing)) {
            service::common::fail(14001, "部门不存在", 404);
        }
        ruvia::db_find_options children;
        children.where_ =
            entities::DeptEntity::column<"parent_id">() == id && entities::DeptEntity::column<"deleted_at">().is_null();
        if (co_await c.db().template repository<entities::DeptEntity>().exists(children)) {
            service::common::fail(14005, "部门存在子部门，不能删除", 409);
        }
        ruvia::db_query expressions;
        const ruvia::db_assignment deletionChanges[]{
            { entities::DeptEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(expressions) },
            { entities::DeptEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(expressions) }
        };
        (void)co_await c.db().template repository<entities::DeptEntity>().update(
            entities::DeptEntity::column<"id">() == id,
            deletionChanges
        );
    }

  private:
    template <typename Context>
    static ruvia::db_query_builder<entities::DeptEntity, ruvia::db_executor>
    departmentDescendant(Context& c, std::string_view currentId, std::string_view parentId) {
        using namespace ruvia;
        db_query expressions;
        auto departments = c.db().template repository<entities::DeptEntity>();
        auto seed = departments.query_builder("seed");
        seed.select({ { "id" } })
            .where(ruvia::db_predicate(ruvia::db_expr(entities::DeptEntity::column<"parent_id">() == currentId && entities::DeptEntity::column<"deleted_at">().is_null()).owned()));
        auto recursive = departments.query_builder("d");
        recursive.select({ { "id" } })
            .join_cte(db_join_type::inner, "descendants", "x", ruvia::db_expr::binary(entities::DeptEntity::column<"parent_id">().with_alias("d").to_expr(), db_binary_operator::equal, entities::DeptEntity::column<"id">().with_alias("x").to_expr()).expression(expressions))
            .where(ruvia::db_predicate(ruvia::db_expr(entities::DeptEntity::column<"deleted_at">().is_null()).owned()));
        seed.combine(db_set_operation::union_all, recursive);
        auto query = departments.query_builder("candidate");
        query.with("descendants", seed, { .recursive_ = true })
            .join_cte(db_join_type::inner, "descendants", "x", ruvia::db_expr::binary(entities::DeptEntity::column<"id">().with_alias("candidate").to_expr(), db_binary_operator::equal, entities::DeptEntity::column<"id">().with_alias("x").to_expr()).expression(expressions))
            .where(ruvia::db_predicate(ruvia::db_expr(entities::DeptEntity::column<"id">() == parentId).owned()));
        return query;
    }

    template <typename Context>
    static ruvia::db_query_builder<entities::DeptEntity, ruvia::db_executor> departmentSelect(Context& c) {
        using namespace ruvia;
        using entities::DeptEntity;
        db_query expressions;
        auto query = c.db().template repository<DeptEntity>().query_builder("d");
        query.select({ { "id", ruvia::db_expr(DeptEntity::column<"id">().with_alias("d").to_expr()).cast(db_data_type::text).expression(expressions) }, { "name", DeptEntity::column<"name">().with_alias("d").to_expr() }, { "code", ruvia::db_expr::coalesce({ ruvia::db_expr(DeptEntity::column<"code">().with_alias("d").to_expr()).cast(db_data_type::text).expression(expressions), ruvia::db_expr::value("").expression(expressions) }).expression(expressions) }, { "parent_id", ruvia::db_expr::coalesce({ ruvia::db_expr(DeptEntity::column<"parent_id">().with_alias("d").to_expr()).cast(db_data_type::text).expression(expressions), ruvia::db_expr::value("").expression(expressions) }).expression(expressions) }, { "parent_name", ruvia::db_expr::coalesce({ ruvia::db_expr(DeptEntity::column<"name">().with_alias("parent").to_expr()).cast(db_data_type::text).expression(expressions), ruvia::db_expr::value("").expression(expressions) }).expression(expressions) }, { "leader_id", ruvia::db_expr::coalesce({ ruvia::db_expr(DeptEntity::column<"leader_id">().with_alias("d").to_expr()).cast(db_data_type::text).expression(expressions), ruvia::db_expr::value("").expression(expressions) }).expression(expressions) }, { "leader_name", ruvia::db_expr::coalesce({ service::user::entities::UserEntity::column<"nickname">().with_alias("u").to_expr(), service::user::entities::UserEntity::column<"username">().with_alias("u").to_expr(), ruvia::db_expr::value("").expression(expressions) }).expression(expressions) }, { "sort_order", DeptEntity::column<"sort_order">().with_alias("d").to_expr() }, { "status", DeptEntity::column<"status">().with_alias("d").to_expr() }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { DeptEntity::column<"created_at">().with_alias("d").to_expr() }).expression(expressions) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { DeptEntity::column<"updated_at">().with_alias("d").to_expr() }).expression(expressions) } });
        query.template join<DeptEntity>(db_join_type::left, "parent", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(DeptEntity::column<"id">().with_alias("parent").to_expr(), db_binary_operator::equal, DeptEntity::column<"parent_id">().with_alias("d").to_expr()).expression(expressions)).owned()))
            .template join<service::user::entities::UserEntity>(db_join_type::left, "u", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::binary(service::user::entities::UserEntity::column<"id">().with_alias("u").to_expr(), db_binary_operator::equal, DeptEntity::column<"leader_id">().with_alias("d").to_expr()).expression(expressions), db_binary_operator::and_, ruvia::db_expr::unary(db_unary_operator::is_null, service::user::entities::UserEntity::column<"deleted_at">().with_alias("u").to_expr()).expression(expressions)).expression(expressions)).owned()));
        return query;
    }

    static void fill(DeptItemDto& item, const entities::DepartmentDetails& row) {
        item.set<"id">(row.template get<"id">());
        item.set<"name">(row.template get<"name">());
        item.set<"code">(row.template get<"code">());
        item.set<"parentId">(row.template get<"parent_id">());
        item.set<"parentName">(row.template get<"parent_name">());
        item.set<"leaderId">(row.template get<"leader_id">());
        item.set<"leaderName">(row.template get<"leader_name">());
        item.set<"sortOrder">(row.template get<"sort_order">());
        item.set<"status">(row.template get<"status">());
        item.set<"createdAt">(row.template get<"created_at">());
        item.set<"updatedAt">(row.template get<"updated_at">());
    }

    template <typename Context>
    ruvia::task<void> validateRelations(Context& c, std::string_view parentId, std::string_view leaderId, std::optional<std::string> currentId) {
        if (currentId && parentId == *currentId) {
            service::common::fail(14003, "上级部门不能是自身", 400);
        }
        if (!parentId.empty()) {
            ruvia::db_find_options parent;
            parent.where_ = db::activeId<entities::DeptEntity>(parentId);
            if (!co_await c.db().template repository<entities::DeptEntity>().exists(parent)) {
                service::common::fail(14003, "上级部门不存在", 400);
            }
            if (currentId) {
                auto descendants = departmentDescendant(c, *currentId, parentId);
                if (co_await descendants.get_exists()) {
                    service::common::fail(14003, "不能将部门移动到其子部门下", 400);
                }
            }
        }
        if (!leaderId.empty()) {
            ruvia::db_find_options leader;
            leader.where_ = db::activeId<service::user::entities::UserEntity>(leaderId) &&
                service::user::entities::UserEntity::column<"status">() == "enabled";
            if (!co_await c.db().template repository<service::user::entities::UserEntity>().exists(leader)) {
                service::common::fail(14004, "负责人不存在或已禁用", 400);
            }
        }
    }

    template <typename Context>
    ruvia::task<void> ensureCodeAvailable(Context& c, const std::string& code, std::optional<std::string> excludedId) {
        if (code.empty()) {
            co_return;
        }
        ruvia::db_find_options options;
        options.where_ = entities::DeptEntity::column<"code">() == code;
        if (excludedId) {
            options.where_ = std::move(options.where_) && entities::DeptEntity::column<"id">() != *excludedId;
        }
        if (co_await c.db().template repository<entities::DeptEntity>().exists(options)) {
            service::common::fail(14002, "部门编码已存在", 409);
        }
    }
};

} // namespace service::dept
