#include "service/modules/device/group/group.service.h"

#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.error.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_access_policy.service.h"
#include "service/modules/device_access/device_scope_query.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/role/role.service.h"

namespace service::device {

namespace {

namespace sql = service::common::database;

ruvia::task<void> ensureNameAvailable(ruvia::db_transaction& tx, std::string_view name, std::string_view excluded = {}) {
    using Group = entities::DeviceGroupEntity;
    co_await ruvia::pg_transaction(tx).advisory_lock(name, message::lock::kDeviceGroupNameSeed);
    auto groups = tx.repository<Group>().query_builder();
    groups.where(Group::column<"deleted_at">().is_null() && Group::column<"name">() == name);
    if (!excluded.empty()) {
        groups.and_where(Group::column<"id">() != excluded);
    }
    if (co_await groups.get_exists()) {
        service::common::fail(kGroupConflictErrorCode, "设备分组名称已存在", 409);
    }
}

std::string parentId(const std::optional<ruvia::model_string>& parent) {
    if (!parent || parent->view().empty()) {
        return {};
    }
    const auto parsed = ruvia::uuid::try_parse(parent->view());
    if (!parsed) {
        service::common::fail(18008, "上级分组必须是 UUID", 400);
    }
    return parsed->to_string();
}

ruvia::task<void> lockGroup(ruvia::db_transaction& tx, std::string_view id, ruvia::db_row_lock mode) {
    using Group = entities::DeviceGroupEntity;
    auto group = tx.repository<Group>().query_builder();
    group.select({ Group::column<"id">().select() }).where(sql::activeId<Group>(id)).lock({ .mode_ = mode });
    if (!co_await group.get_scalar<std::string>()) {
        if (mode == ruvia::db_row_lock::share) {
            service::common::fail(18008, "上级分组不存在", 400);
        }
        service::common::fail(kGroupNotFoundErrorCode, "设备分组不存在", 404);
    }
}

// 只锁移动的分组及候选祖先。相向移动按相同的 UUID 顺序取锁，等待后按锁定行的父引用重新判环。
ruvia::task<bool> lockParentChange(ruvia::db_transaction& tx, std::string_view id, std::string_view parent) {
    using Group = entities::DeviceGroupEntity;
    const auto current = ruvia::uuid::try_parse(id).value().to_string();
    ruvia::db_query ancestorBase;
    ancestorBase
        .select({ Group::column<"id">("g").to_expr(), Group::column<"parent_id">("g").to_expr() })
        .from(Group::table_name(), "g")
        .where((Group::column<"id">("g").to_expr() == sql::nullableUuid(parent)) && Group::column<"deleted_at">("g").is_null());
    ruvia::db_query ancestorStep;
    ancestorStep
        .select({ Group::column<"id">("p").to_expr(), Group::column<"parent_id">("p").to_expr() })
        .from(Group::table_name(), "p")
        .join(ruvia::db_join_type::inner, "group_ancestors", "a", Group::column<"id">("p") == Group::column<"parent_id">("a"))
        .where(Group::column<"deleted_at">("p").is_null());
    ancestorBase.combine(ruvia::db_set_operation::union_, ancestorStep);

    const std::array<ruvia::borrowed_text, 2> ancestorColumns{ { "id", "parent_id" } };
    ruvia::db_query ancestors;
    ancestors.select(ruvia::db_expr::column("id")).from("group_ancestors");
    auto query = tx.repository<Group>().query_builder();
    query.with("group_ancestors", ancestorBase, { .recursive_ = true, .columns_ = ancestorColumns })
        .select({ Group::column<"id">().select(), Group::column<"parent_id">().coalesce_text() })
        .where((Group::column<"id">() == id || Group::column<"id">().in(ancestors)) && Group::column<"deleted_at">().is_null())
        .order_by(Group::column<"id">().asc())
        .lock({ .mode_ = ruvia::db_row_lock::update });
    const auto rows = co_await query.get_many();
    std::map<std::string_view, std::string_view> parents;
    for (const auto& row : rows) {
        parents.emplace(row.get<"id">(), row.get<"parent_id">());
    }
    const auto source = parents.find(current);
    if (source == parents.end()) {
        service::common::fail(kGroupNotFoundErrorCode, "设备分组不存在", 404);
    }
    auto candidate = parent;
    for (std::size_t depth = 0; !candidate.empty(); ++depth) {
        if (candidate == current || depth == parents.size()) {
            service::common::fail(18009, "上级分组不能是自身或其下级分组", 409);
        }
        const auto next = parents.find(candidate);
        if (next == parents.end()) {
            if (depth == 0) {
                service::common::fail(18008, "上级分组不存在", 400);
            }
            service::common::fail(18009, "上级分组已变更，请刷新后重试", 409);
        }
        candidate = next->second;
    }
    co_return source->second != parent;
}

ruvia::task<void> requireGroupManageOwner(service::middleware::RequestContext& c, std::string_view id) {
    using Group = entities::DeviceGroupEntity;
    auto query = db(c).repository<Group>().query_builder();
    query.select({ { "created_by", sql::text(Group::column<"created_by">().to_expr()) } }).where(sql::activeId<Group>(id));
    const auto ownerId = co_await query.get_scalar<std::string>();
    if (!ownerId) {
        service::common::fail(kGroupNotFoundErrorCode, "设备分组不存在", 404);
    }
    if (c.userId == *ownerId) {
        co_return;
    }
    if (!(co_await role::RoleService::authority(db(c), c.userId)).superadmin) {
        service::common::fail(18015, "只能管理自己创建的设备分组", 403);
    }
}

} // namespace

ruvia::task<ruvia::model_boxed_array<DeviceGroupItemDto>> DeviceGroupService::list(service::middleware::RequestContext& c) {
    const auto actor = co_await DeviceAccessService::actor(c);
    auto queryBuilder = db(c).repository<entities::DeviceGroupEntity>().query_builder("g");
    queryBuilder.with("listed_groups", DeviceScopeQuery::visibleGroups(actor)).from_cte("listed_groups");

    queryBuilder.select({ { "id", sql::text(entities::DeviceGroupEntity::column<"id">("g").to_expr()) }, entities::DeviceGroupEntity::column<"name">("g").select(), { "parent_id", ruvia::db_expr::coalesce({ sql::text(entities::DeviceGroupEntity::column<"parent_id">("g").to_expr()), ruvia::db_expr::value("") }) }, entities::DeviceGroupEntity::column<"status">("g").select(), entities::DeviceGroupEntity::column<"sort_order">("g").select(), entities::DeviceGroupEntity::column<"remark">("g").coalesce(""), { "device_count", ruvia::db_expr::table_column("g", "device_count") }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::DeviceGroupEntity::column<"created_at">("g").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::DeviceGroupEntity::column<"updated_at">("g").to_expr() }) }, { "created_by", sql::text(entities::DeviceGroupEntity::column<"created_by">("g").to_expr()) } }).order_by(entities::DeviceGroupEntity::column<"sort_order">("g").asc()).add_order_by(entities::DeviceGroupEntity::column<"id">("g").asc());
    const auto rows = co_await queryBuilder.get_many<entities::DeviceGroupDetails>();
    ruvia::model_boxed_array<DeviceGroupItemDto> result{};
    result.reserve(rows.size());
    for (const auto& row : rows) {
        result.emplace_back(ruvia::from_entity<DeviceGroupItemDto>(row))
            .set<"canShare">(actor.canGroupShare && DeviceAccessPolicy::ownsGroup(actor, row.get<"created_by">()));
    }
    co_return result;
}

ruvia::task<void> DeviceGroupService::create(service::middleware::RequestContext& c, const CreateDeviceGroupBody& body) {
    const auto parent = parentId(body.get<"parentId">());
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    infra::database::CommitId xid;
    co_await infra::database::commitAndNotify(infra::database::onCommit(c, xid), [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ensureNameAvailable(transaction, body.get<"name">().view());
        entities::DeviceGroupEntity group;
        ruvia::apply_model_patch(group, body);
        group.set<"id">(id).set<"created_by">(c.userId);
        if (!parent.empty()) {
            co_await lockGroup(transaction, parent, ruvia::db_row_lock::share);
            group.set<"parent_id">(parent);
        }
        if (const auto sort = body.get<"sortOrder">()) {
            group.set<"sort_order">(*sort);
        }
        if (group.has_value<"remark">() && group.get<"remark">().empty()) {
            group.set_null<"remark">();
        }
        auto insert = transaction.repository<entities::DeviceGroupEntity>().insert_builder();
        insert.values(group);
        (void)co_await xid.execute(insert);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "device_group",
            id
        );
    },
                                              [&] {
                                                  common::changed(c, message::live::topic::kAuth);
                                                  common::changed(c, message::live::topic::kDeviceGroup, id);
                                              });
}

ruvia::task<void> DeviceGroupService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceGroupBody& body) {
    co_await requireGroupManageOwner(c, id);

    using Group = entities::DeviceGroupEntity;
    Group changes;
    ruvia::apply_model_patch(changes, body);
    if (const auto sort = body.get<"sortOrder">()) {
        changes.set<"sort_order">(*sort);
    }
    if (changes.has_value<"remark">() && changes.get<"remark">().empty()) {
        changes.set_null<"remark">();
    }
    const auto& parent = body.get<"parentId">();
    if (!changes.is_dirty() && !parent) {
        co_return;
    }
    const auto next = parentId(parent);
    (void)co_await infra::database::commitAndNotify(infra::database::onRow<Group>(c, id), [&](ruvia::db_transaction& tx) -> ruvia::task<bool> {
        if (const auto& name = body.get<"name">()) {
            co_await ensureNameAvailable(tx, name->view(), id);
        }
        auto update = tx.repository<Group>().update_builder();
        if (changes.is_dirty()) {
            update.set(changes);
        }
        bool moved = false;
        if (parent) {
            moved = co_await lockParentChange(tx, id, next);
            update.set(Group::column<"parent_id">().set_null_if_empty(next));
        }
        update.set(Group::column<"updated_at">().set_now()).where(sql::activeId<Group>(id));
        if (!(co_await update.execute()).affected_rows()) {
            service::common::fail(kGroupNotFoundErrorCode, "设备分组不存在", 404);
        }
        co_return moved;
    },
                                                    [&](bool moved) {
                                                        if (moved) {
                                                            common::changed(c, message::live::topic::kDeviceAccess);
                                                        }
                                                        common::changed(c, message::live::topic::kDeviceGroup, id);
                                                    });
}

ruvia::task<void> DeviceGroupService::remove(service::middleware::RequestContext& c, std::string_view id) {
    co_await requireGroupManageOwner(c, id);
    co_await infra::database::commitAndNotify(infra::database::onRow<entities::DeviceGroupEntity>(c, id), [id](ruvia::db_transaction& tx) -> ruvia::task<void> {
        co_await lockGroup(tx, id, ruvia::db_row_lock::update);
        ruvia::db_query childGroups;
        childGroups.select(sql::integer(1))
            .from(entities::DeviceGroupEntity::table_name())
            .where((ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"parent_id">()) == sql::uuid(id)) && ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
        ruvia::db_query childDevices;
        childDevices.select(sql::integer(1))
            .from(entities::DeviceEntity::table_name())
            .where((ruvia::db_expr::column(entities::DeviceEntity::column_name<"group_id">()) == sql::uuid(id)) && ruvia::db_expr::column(entities::DeviceEntity::column_name<"deleted_at">()).is_null());
        auto usedBuilder = tx.repository<entities::DeviceGroupEntity>().query_builder();
        usedBuilder.from_nothing().select({ { "used", ruvia::db_predicate::exists(childGroups) || ruvia::db_predicate::exists(childDevices) } });
        if ((co_await usedBuilder.get_scalar<bool>()).value()) {
            service::common::fail(18009, "请先移除子分组和设备", 409);
        }
        auto removeQueryBuilder = tx.repository<entities::DeviceGroupEntity>().update_builder();
        removeQueryBuilder.set(entities::DeviceGroupEntity::column<"deleted_at">().set_now()).set(entities::DeviceGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id));
        (void)co_await removeQueryBuilder.execute();
    },
                                              [&] {
                                                  common::changed(c, message::live::topic::kDeviceGroup, id);
                                              });
}

} // namespace service::device
