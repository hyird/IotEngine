#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/uuid.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/dept/dept.error.h"
#include "service/modules/system/dept/dept.types.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/uuid.h"

namespace service::dept {

namespace sql = service::common::database;

class DeptService {
  public:
    static DeptService& instance() {
        thread_local DeptService service;
        return service;
    }

    template <typename Context>
    ruvia::task<DeptPageDataDto> list(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string_view> keyword, std::optional<std::string_view> status, std::optional<std::string_view> parentId) {
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        ruvia::db_find_options options;
        options.where_ = entities::DeptEntity::column<"deleted_at">().is_null();
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + std::string(*keyword) + "%";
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
            co_await db(c).template repository<entities::DeptEntity>().count(options)
        );
        auto query = departmentSelect(c);
        query.where(options.where_)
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
        const auto rows = co_await db(c).template repository<entities::DeptEntity>().find(options);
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
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        auto tx = co_await db(c).begin_transaction();
        co_await validateRelations(c, parentId, leaderId, std::nullopt);
        co_await ensureCodeAvailable(c, code, std::nullopt);
        std::string materializedPath = "/" + id + "/";
        if (!parentId.empty()) {
            ruvia::db_find_options parentOptions;
            parentOptions.where_ = sql::activeId<entities::DeptEntity>(parentId);
            const auto parent = co_await tx.template repository<entities::DeptEntity>().find_first(parentOptions);
            if (!parent) {
                service::common::fail(14003, "上级部门不存在", 400);
            }
            const auto parentPath = std::string(parent->template get<"materialized_path">());
            const auto normalizedParent = parentPath.size() > 1 && parentPath.back() == '/'
                ? parentPath
                : "/" + std::string(parentId) + "/";
            materializedPath = normalizedParent + id + "/";
        }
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
        (void)co_await tx.template repository<entities::DeptEntity>().insert(department);
        co_await tx.commit();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const UpdateDeptBody& body) {
        auto tx = co_await db(c).begin_transaction();
        ruvia::db_find_options existingOptions;
        existingOptions.where_ = sql::activeId<entities::DeptEntity>(id);
        const auto current = co_await tx.template repository<entities::DeptEntity>().find_first(existingOptions);
        if (!current) {
            service::common::fail(14001, "部门不存在", 404);
        }
        const std::string oldPath = [&] {
            const auto raw = std::string(current->template get<"materialized_path">());
            return raw.size() > 1 && raw.back() == '/' ? raw : "/" + std::string(id) + "/";
        }();

        const auto parentId =
            body.get<"parentId">() ? body.get<"parentId">()->view() : std::string_view{};
        const auto leaderId =
            body.get<"leaderId">() ? body.get<"leaderId">()->view() : std::string_view{};
        if (body.get<"parentId">() || body.get<"leaderId">()) {
            co_await validateRelations(c, parentId, leaderId, id);
        }
        if (body.get<"code">()) {
            co_await ensureCodeAvailable(c, body.get<"code">()->view(), id);
        }

        std::vector<ruvia::db_assignment> changes;
        bool changed = false;
        auto append = [&](std::string_view column, const ruvia::db_expr& value) {
            changes.push_back({ column, value });
            changed = true;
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
            std::string candidatePath = "/" + std::string(id) + "/";
            if (!cleared) {
                ruvia::db_find_options parentOptions;
                parentOptions.where_ = sql::activeId<entities::DeptEntity>(parentId);
                const auto parent = co_await tx.template repository<entities::DeptEntity>().find_first(parentOptions);
                if (!parent) {
                    service::common::fail(14003, "上级部门不存在", 400);
                }
                const auto parentPathRaw = std::string(parent->template get<"materialized_path">());
                const auto parentPath = parentPathRaw.size() > 1 && parentPathRaw.back() == '/'
                    ? parentPathRaw
                    : "/" + std::string(parentId) + "/";
                if (parentPath.starts_with(oldPath)) {
                    service::common::fail(14003, "不能将部门移动到其子部门下", 400);
                }
                candidatePath = parentPath + std::string(id) + "/";
            }
            if (candidatePath != oldPath) {
                nextPath = std::move(candidatePath);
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
        if (!changed) {
            co_await tx.commit();
            co_return;
        }
        changes.push_back({ entities::DeptEntity::column_name<"updated_at">(), ruvia::db_expr::now() });
        (void)co_await tx.template repository<entities::DeptEntity>().update(entities::DeptEntity::column<"id">() == id, changes);
        if (nextPath) {
            const auto pathCol = ruvia::db_expr::column(entities::DeptEntity::column_name<"materialized_path">());
            const auto suffix = ruvia::db_expr::call(
                "substr",
                { pathCol, ruvia::db_expr::value(static_cast<std::int32_t>(oldPath.size() + 1)) }
            );
            auto subtreeUpdate = tx.template repository<entities::DeptEntity>().update_builder();
            subtreeUpdate
                .set({
                    entities::DeptEntity::column_name<"materialized_path">(),
                    ruvia::db_expr::binary(ruvia::db_expr::value(*nextPath), ruvia::db_binary_operator::concat, suffix),
                })
                .set({ entities::DeptEntity::column_name<"updated_at">(), ruvia::db_expr::now() })
                .where(ruvia::db_expr::call("starts_with", { pathCol, ruvia::db_expr::value(oldPath) }).is_true())
                .and_where(ruvia::db_expr::column(entities::DeptEntity::column_name<"id">()) != ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
            (void)co_await subtreeUpdate.execute();
        }
        co_await tx.commit();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id) {
        ruvia::db_find_options existing;
        existing.where_ = sql::activeId<entities::DeptEntity>(id);
        if (!co_await db(c).template repository<entities::DeptEntity>().exists(existing)) {
            service::common::fail(14001, "部门不存在", 404);
        }
        ruvia::db_find_options children;
        children.where_ =
            entities::DeptEntity::column<"parent_id">() == id && entities::DeptEntity::column<"deleted_at">().is_null();
        if (co_await db(c).template repository<entities::DeptEntity>().exists(children)) {
            service::common::fail(14005, "部门存在子部门，不能删除", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            { entities::DeptEntity::column_name<"deleted_at">(), ruvia::db_expr::now() },
            { entities::DeptEntity::column_name<"updated_at">(), ruvia::db_expr::now() }
        };
        (void)co_await db(c).template repository<entities::DeptEntity>().update(
            entities::DeptEntity::column<"id">() == id,
            deletionChanges
        );
        co_await service::system::OutboxService::notifyCommitted(c);
    }

  private:
    template <typename Context>
    static ruvia::db_query_builder<entities::DeptEntity>
    departmentDescendant(Context& c, std::string_view currentId, std::string_view parentId) {
        auto departments = ruvia::db(c).template repository<entities::DeptEntity>();
        auto seed = departments.query_builder("seed");
        seed.select({ { "id" } })
            .where(entities::DeptEntity::column<"parent_id">() == currentId && entities::DeptEntity::column<"deleted_at">().is_null());
        auto recursive = departments.query_builder("d");
        recursive.select({ { "id" } })
            .join_cte(ruvia::db_join_type::inner, "descendants", "x", entities::DeptEntity::column<"parent_id">().with_alias("d") == entities::DeptEntity::column<"id">().with_alias("x"))
            .where(entities::DeptEntity::column<"deleted_at">().is_null());
        seed.combine(ruvia::db_set_operation::union_all, recursive);
        auto query = departments.query_builder("candidate");
        query.with("descendants", seed, { .recursive_ = true })
            .join_cte(ruvia::db_join_type::inner, "descendants", "x", entities::DeptEntity::column<"id">().with_alias("candidate") == entities::DeptEntity::column<"id">().with_alias("x"))
            .where(entities::DeptEntity::column<"id">() == parentId);
        return query;
    }

    template <typename Context>
    static ruvia::db_query_builder<entities::DeptEntity> departmentSelect(Context& c) {
        using entities::DeptEntity;
        auto query = ruvia::db(c).template repository<DeptEntity>().query_builder("d");
        query.select({ { "id", DeptEntity::column<"id">().with_alias("d").to_expr().cast(ruvia::db_data_type::text) }, { "name", DeptEntity::column<"name">().with_alias("d").to_expr() }, { "code", ruvia::db_expr::coalesce({ DeptEntity::column<"code">().with_alias("d").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) }, { "parent_id", ruvia::db_expr::coalesce({ DeptEntity::column<"parent_id">().with_alias("d").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) }, { "parent_name", ruvia::db_expr::coalesce({ DeptEntity::column<"name">().with_alias("parent").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) }, { "leader_id", ruvia::db_expr::coalesce({ DeptEntity::column<"leader_id">().with_alias("d").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) }, { "leader_name", ruvia::db_expr::coalesce({ service::user::entities::UserEntity::column<"nickname">().with_alias("u").to_expr(), service::user::entities::UserEntity::column<"username">().with_alias("u").to_expr(), ruvia::db_expr::value("") }) }, { "sort_order", DeptEntity::column<"sort_order">().with_alias("d").to_expr() }, { "status", DeptEntity::column<"status">().with_alias("d").to_expr() }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { DeptEntity::column<"created_at">().with_alias("d").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { DeptEntity::column<"updated_at">().with_alias("d").to_expr() }) } });
        query.template join<DeptEntity>(ruvia::db_join_type::left, "parent", DeptEntity::column<"id">().with_alias("parent") == DeptEntity::column<"parent_id">().with_alias("d"))
            .template join<service::user::entities::UserEntity>(ruvia::db_join_type::left, "u", service::user::entities::UserEntity::column<"id">().with_alias("u") == DeptEntity::column<"leader_id">().with_alias("d") && service::user::entities::UserEntity::column<"deleted_at">().with_alias("u").is_null());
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
    ruvia::task<void> validateRelations(Context& c, std::string_view parentId, std::string_view leaderId, std::optional<std::string_view> currentId) {
        if (currentId && parentId == *currentId) {
            service::common::fail(14003, "上级部门不能是自身", 400);
        }
        if (!parentId.empty()) {
            ruvia::db_find_options parent;
            parent.where_ = sql::activeId<entities::DeptEntity>(parentId);
            if (!co_await db(c).template repository<entities::DeptEntity>().exists(parent)) {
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
            leader.where_ = sql::activeId<service::user::entities::UserEntity>(leaderId) &&
                service::user::entities::UserEntity::column<"status">() == "enabled";
            if (!co_await db(c).template repository<service::user::entities::UserEntity>().exists(leader)) {
                service::common::fail(14004, "负责人不存在或已禁用", 400);
            }
        }
    }

    template <typename Context>
    ruvia::task<void> ensureCodeAvailable(Context& c, std::string_view code, std::optional<std::string_view> excludedId) {
        if (code.empty()) {
            co_return;
        }
        ruvia::db_find_options options;
        options.where_ = entities::DeptEntity::column<"code">() == code;
        if (excludedId) {
            options.where_ = std::move(options.where_) && entities::DeptEntity::column<"id">() != *excludedId;
        }
        if (co_await db(c).template repository<entities::DeptEntity>().exists(options)) {
            service::common::fail(14002, "部门编码已存在", 409);
        }
    }
};

} // namespace service::dept
