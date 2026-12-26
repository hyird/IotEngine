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
#include "service/common/database/entity_patch.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/entities/device.entity.h"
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

ruvia::task<service::common::Result<void>> ensureNameAvailable(ruvia::db_transaction& tx, std::string_view name, std::string_view excluded = {}) {
    using Group = service::entities::DeviceGroupEntity;
    co_await ruvia::pg_transaction(tx).advisory_lock(name, message::lock::kDeviceGroupNameSeed);
    auto groups = tx.repository<Group>().query_builder();
    groups.where(Group::column<"deleted_at">().is_null() && Group::column<"name">() == name);
    if (!excluded.empty()) {
        groups.and_where(Group::column<"id">() != excluded);
    }
    if (co_await groups.get_exists()) {
        co_return service::common::err(kGroupConflictErrorCode, "设备分组名称已存在", 409);
    }
    co_return service::common::Result<void>{};
}

service::common::Result<std::string> parentId(const std::optional<ruvia::model_string>& parent) {
    if (!parent || parent->view().empty()) {
        return std::string{};
    }
    const auto parsed = ruvia::uuid::try_parse(parent->view());
    if (!parsed) {
        return service::common::err(18008, "上级分组必须是 UUID", 400);
    }
    return parsed->to_string();
}

ruvia::task<service::common::Result<void>> lockGroup(ruvia::db_transaction& tx, std::string_view id, ruvia::db_row_lock mode) {
    using Group = service::entities::DeviceGroupEntity;
    auto group = tx.repository<Group>().query_builder();
    group.select({ Group::column<"id">().select() }).where(sql::activeId<Group>(id)).lock({ .mode_ = mode });
    if (!co_await group.get_scalar<std::string>()) {
        if (mode == ruvia::db_row_lock::share) {
            co_return service::common::err(18008, "上级分组不存在", 400);
        }
        co_return service::common::err(kGroupNotFoundErrorCode, "设备分组不存在", 404);
    }
    co_return service::common::Result<void>{};
}

// 只锁移动的分组及候选祖先。相向移动按相同的 UUID 顺序取锁，等待后按锁定行的父引用重新判环。
ruvia::task<service::common::Result<bool>> lockParentChange(ruvia::db_transaction& tx, std::string_view id, std::string_view parent) {
    using Group = service::entities::DeviceGroupEntity;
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
        co_return service::common::err(kGroupNotFoundErrorCode, "设备分组不存在", 404);
    }
    auto candidate = parent;
    for (std::size_t depth = 0; !candidate.empty(); ++depth) {
        if (candidate == current || depth == parents.size()) {
            co_return service::common::err(18009, "上级分组不能是自身或其下级分组", 409);
        }
        const auto next = parents.find(candidate);
        if (next == parents.end()) {
            if (depth == 0) {
                co_return service::common::err(18008, "上级分组不存在", 400);
            }
            co_return service::common::err(18009, "上级分组已变更，请刷新后重试", 409);
        }
        candidate = next->second;
    }
    co_return source->second != parent;
}

ruvia::task<service::common::Result<void>> requireGroupManageOwner(service::middleware::RequestContext& c, std::string_view id) {
    using Group = service::entities::DeviceGroupEntity;
    auto query = db(c).repository<Group>().query_builder();
    query.select({ { "created_by", sql::text(Group::column<"created_by">().to_expr()) } }).where(sql::activeId<Group>(id));
    const auto ownerId = co_await query.get_scalar<std::string>();
    if (!ownerId) {
        co_return service::common::err(kGroupNotFoundErrorCode, "设备分组不存在", 404);
    }
    if (c.userId == *ownerId) {
        co_return service::common::Result<void>{};
    }
    const auto authority = co_await role::RoleService::authority(db(c), c.userId);
    if (!authority) {
        co_return service::common::err(authority.error());
    }
    if (!authority->superadmin) {
        co_return service::common::err(18015, "只能管理自己创建的设备分组", 403);
    }
    co_return service::common::Result<void>{};
}

} // namespace

ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceGroupItemDto>>> DeviceGroupService::list(service::middleware::RequestContext& c) {
    const auto actor = co_await DeviceAccessService::actor(c);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    auto queryBuilder = db(c).repository<service::entities::DeviceGroupEntity>().query_builder("g");
    queryBuilder.with("listed_groups", DeviceScopeQuery::visibleGroups(*actor)).from_cte("listed_groups");

    queryBuilder.select({ { "id", sql::text(service::entities::DeviceGroupEntity::column<"id">("g").to_expr()) }, service::entities::DeviceGroupEntity::column<"name">("g").select(), { "parent_id", ruvia::db_expr::coalesce({ sql::text(service::entities::DeviceGroupEntity::column<"parent_id">("g").to_expr()), ruvia::db_expr::value("") }) }, service::entities::DeviceGroupEntity::column<"status">("g").select(), service::entities::DeviceGroupEntity::column<"sort_order">("g").select(), service::entities::DeviceGroupEntity::column<"remark">("g").coalesce(""), { "device_count", ruvia::db_expr::table_column("g", "device_count") }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::DeviceGroupEntity::column<"created_at">("g").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::DeviceGroupEntity::column<"updated_at">("g").to_expr() }) }, { "created_by", sql::text(service::entities::DeviceGroupEntity::column<"created_by">("g").to_expr()) } }).order_by(service::entities::DeviceGroupEntity::column<"sort_order">("g").asc()).add_order_by(service::entities::DeviceGroupEntity::column<"id">("g").asc());
    auto rows = co_await queryBuilder.get_many<entities::DeviceGroupDetails>();
    ruvia::model_boxed_array<DeviceGroupItemDto> result{};
    result.reserve(rows.size());
    for (auto& row : rows) {
        const bool canShare = actor->canGroupShare && DeviceAccessPolicy::ownsGroup(*actor, row.get<"created_by">());
        result.emplace_back(ruvia::from_entity<DeviceGroupItemDto>(std::move(row))).set<"canShare">(canShare);
    }
    co_return result;
}

ruvia::task<service::common::Result<void>> DeviceGroupService::create(service::middleware::RequestContext& c, const CreateDeviceGroupBody& body) {
    const auto parent = parentId(body.get<"parentId">());
    if (!parent) {
        co_return service::common::err(parent.error());
    }
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    infra::database::CommitId xid;
    co_return co_await infra::database::commitAndNotify(infra::database::onCommit(c, xid), [&](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<void>> {
        if (auto available = co_await ensureNameAvailable(transaction, body.get<"name">().view()); !available) {
            co_return service::common::err(std::move(available.error()));
        }
        service::entities::DeviceGroupEntity group;
        ruvia::apply_model_patch(group, body);
        group.set<"id">(id).set<"created_by">(c.userId);
        if (!parent->empty()) {
            if (auto locked = co_await lockGroup(transaction, *parent, ruvia::db_row_lock::share); !locked) {
                co_return service::common::err(std::move(locked.error()));
            }
            group.set<"parent_id">(*parent);
        }
        if (const auto sort = body.get<"sortOrder">()) {
            group.set<"sort_order">(*sort);
        }
        if (group.has_value<"remark">() && group.get<"remark">().empty()) {
            group.set_null<"remark">();
        }
        auto insert = transaction.repository<service::entities::DeviceGroupEntity>().insert_builder();
        insert.values(group);
        (void)co_await xid.execute(insert);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "device_group",
            id
        );
        co_return service::common::Result<void>{};
    },
                                                        [&] {
                                                            common::changed(c, message::live::topic::kAuth);
                                                            common::changed(c, message::live::topic::kDeviceGroup, id);
                                                        });
}

ruvia::task<service::common::Result<void>> DeviceGroupService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceGroupBody& body) {
    if (auto owned = co_await requireGroupManageOwner(c, id); !owned) {
        co_return service::common::err(std::move(owned.error()));
    }

    using Group = service::entities::DeviceGroupEntity;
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
        co_return service::common::Result<void>{};
    }
    const auto next = parentId(parent);
    if (!next) {
        co_return service::common::err(next.error());
    }
    const auto updated = co_await infra::database::commitAndNotify(infra::database::onRow<Group>(c, id), [&](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<bool>> {
        // 移动时源分组也必须按 UUID 顺序取锁，不能先单独锁住它。
        bool moved = false;
        if (parent) {
            const auto locked = co_await lockParentChange(tx, id, *next);
            if (!locked) {
                co_return service::common::err(locked.error());
            }
            moved = *locked;
        }
        auto patch = changes.clone();
        if (patch.is_dirty()) {
            auto currentQuery = tx.repository<Group>().query_builder();
            currentQuery.where(sql::activeId<Group>(id));
            if (!parent) {
                currentQuery.lock({ .mode_ = ruvia::db_row_lock::update });
            }
            const auto current = co_await currentQuery.get_first();
            if (!current) {
                co_return service::common::err(kGroupNotFoundErrorCode, "设备分组不存在", 404);
            }
            service::common::discardUnchangedColumns(patch, *current);
            if (const auto& name = body.get<"name">(); name && patch.is_set<"name">()) {
                if (auto available = co_await ensureNameAvailable(tx, name->view(), id); !available) {
                    co_return service::common::err(std::move(available.error()));
                }
            }
        }
        if (!patch.is_dirty() && !moved) {
            co_return false;
        }
        auto update = tx.repository<Group>().update_builder();
        if (patch.is_dirty()) {
            update.set(patch);
        }
        if (moved) {
            update.set(Group::column<"parent_id">().set_null_if_empty(*next));
        }
        update.set(Group::column<"updated_at">().set_now()).where(sql::activeId<Group>(id));
        (void)co_await update.execute();
        co_return moved;
    },
                                                                   [&](bool moved) {
                                                                       if (moved) {
                                                                           common::changed(c, message::live::topic::kDeviceAccess);
                                                                       }
                                                                       common::changed(c, message::live::topic::kDeviceGroup, id);
                                                                   });
    if (!updated) {
        co_return service::common::err(updated.error());
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> DeviceGroupService::remove(service::middleware::RequestContext& c, std::string_view id) {
    if (auto owned = co_await requireGroupManageOwner(c, id); !owned) {
        co_return service::common::err(std::move(owned.error()));
    }
    co_return co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::DeviceGroupEntity>(c, id), [id](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
        if (auto locked = co_await lockGroup(tx, id, ruvia::db_row_lock::update); !locked) {
            co_return service::common::err(std::move(locked.error()));
        }
        ruvia::db_query childGroups;
        childGroups.select(sql::integer(1))
            .from(service::entities::DeviceGroupEntity::table_name())
            .where((ruvia::db_expr::column(service::entities::DeviceGroupEntity::column_name<"parent_id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
        ruvia::db_query childDevices;
        childDevices.select(sql::integer(1))
            .from(service::entities::DeviceEntity::table_name())
            .where((ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"group_id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"deleted_at">()).is_null());
        auto usedBuilder = tx.repository<service::entities::DeviceGroupEntity>().query_builder();
        usedBuilder.from_nothing().select({ { "used", ruvia::db_predicate::exists(childGroups) || ruvia::db_predicate::exists(childDevices) } });
        if ((co_await usedBuilder.get_scalar<bool>()).value()) {
            co_return service::common::err(18009, "请先移除子分组和设备", 409);
        }
        auto removeQueryBuilder = tx.repository<service::entities::DeviceGroupEntity>().update_builder();
        removeQueryBuilder.set(service::entities::DeviceGroupEntity::column<"deleted_at">().set_now()).set(service::entities::DeviceGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id));
        (void)co_await removeQueryBuilder.execute();
        co_return service::common::Result<void>{};
    },
                                                        [&] {
                                                            common::changed(c, message::live::topic::kDeviceGroup, id);
                                                        });
}

} // namespace service::device
