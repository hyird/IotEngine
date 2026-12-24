#include "service/modules/device/group/group.service.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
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

ruvia::task<void> validateParent(service::middleware::RequestContext& c, const std::optional<ruvia::model_string>& parent, std::optional<std::string_view> currentId) {
    using Group = entities::DeviceGroupEntity;
    if (!parent || parent->view().empty()) {
        co_return;
    }
    if (!ruvia::uuid::try_parse(parent->view())) {
        service::common::fail(18008, "上级分组必须是 UUID", 400);
    }
    if (currentId && parent->view() == *currentId) {
        service::common::fail(18009, "上级分组不能是自身", 409);
    }
    if (!currentId) {
        auto queryBuilder = db(c).repository<Group>().query_builder();
        queryBuilder.where(sql::activeId<Group>(parent->view()));
        if (!co_await queryBuilder.get_exists()) {
            service::common::fail(18008, "上级分组不存在", 400);
        }
        co_return;
    }
    ruvia::db_query ancestorBase;
    ancestorBase
        .select(Group::column<"id">("g").to_expr())
        .select(Group::column<"parent_id">("g").to_expr())
        .from(Group::table_name(), "g")
        .where((Group::column<"id">("g").to_expr() == sql::uuid(parent->view())) && Group::column<"deleted_at">("g").is_null());
    ruvia::db_query ancestorStep;
    ancestorStep
        .select(Group::column<"id">("p").to_expr())
        .select(Group::column<"parent_id">("p").to_expr())
        .from(Group::table_name(), "p")
        .join(ruvia::db_join_type::inner, "group_ancestors", "a", Group::column<"id">("p") == Group::column<"parent_id">("a"))
        .where(Group::column<"deleted_at">("p").is_null());
    ancestorBase.combine(ruvia::db_set_operation::union_, ancestorStep);

    const std::array<ruvia::borrowed_text, 2> ancestorColumns{ { "id", "parent_id" } };
    auto queryBuilder = db(c).repository<Group>().query_builder("a");
    queryBuilder.with("group_ancestors", ancestorBase, { .recursive_ = true, .columns_ = ancestorColumns })
        .select({ { "id", ruvia::db_expr::table_column("a", "id").cast(ruvia::db_data_type::text) } })
        .from_cte("group_ancestors");
    const auto ancestors = co_await queryBuilder.get_scalars<std::string>();
    if (ancestors.empty()) {
        service::common::fail(18008, "上级分组不存在", 400);
    }
    if (std::ranges::find(ancestors, *currentId) != ancestors.end()) {
        service::common::fail(18009, "上级分组不能是自身或其下级分组", 409);
    }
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
    co_await validateParent(c, body.get<"parentId">(), std::nullopt);
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    co_await db(c).in_transaction([&c, &id, &body](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        entities::DeviceGroupEntity group;
        ruvia::apply_model_patch(group, body);
        group.set<"id">(id).set<"created_by">(c.userId);
        if (const auto& parent = body.get<"parentId">(); parent && !parent->view().empty()) {
            group.set<"parent_id">(*parent);
        }
        if (const auto sort = body.get<"sortOrder">()) {
            group.set<"sort_order">(*sort);
        }
        if (group.has_value<"remark">() && group.get<"remark">().empty()) {
            group.set_null<"remark">();
        }
        (void)co_await transaction.repository<entities::DeviceGroupEntity>().insert(group);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "device_group",
            id
        );
    });
    common::changed(c, message::live::topic::kAuth);
    common::changed(c, message::live::topic::kDeviceGroup, id);
}

ruvia::task<void> DeviceGroupService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceGroupBody& body) {
    co_await requireGroupManageOwner(c, id);
    co_await validateParent(c, body.get<"parentId">(), id);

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
    auto updateBuilder = db(c).repository<Group>().update_builder();
    if (changes.is_dirty()) {
        updateBuilder.set(changes);
    }
    if (parent) {
        updateBuilder.set(Group::column<"parent_id">().set_null_if_empty(parent->view()));
    }
    updateBuilder.set(Group::column<"updated_at">().set_now()).where(Group::column<"id">() == id);
    if ((co_await updateBuilder.execute()).affected_rows()) {
        common::changed(c, message::live::topic::kDeviceGroup, id);
    }
}

ruvia::task<void> DeviceGroupService::remove(service::middleware::RequestContext& c, std::string_view id) {
    co_await requireGroupManageOwner(c, id);
    ruvia::db_query childGroups;
    childGroups.select(sql::integer(1))
        .from(entities::DeviceGroupEntity::table_name())
        .where((ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"parent_id">()) == sql::uuid(id)) && ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
    ruvia::db_query childDevices;
    childDevices.select(sql::integer(1))
        .from(entities::DeviceEntity::table_name())
        .where((ruvia::db_expr::column(entities::DeviceEntity::column_name<"group_id">()) == sql::uuid(id)) && ruvia::db_expr::column(entities::DeviceEntity::column_name<"deleted_at">()).is_null());
    auto usedBuilder = db(c).repository<entities::DeviceGroupEntity>().query_builder();
    usedBuilder.from_nothing().select({ { "used", ruvia::db_predicate::exists(childGroups) || ruvia::db_predicate::exists(childDevices) } });
    if ((co_await usedBuilder.get_scalar<bool>()).value()) {
        service::common::fail(18009, "请先移除子分组和设备", 409);
    }
    auto removeQueryBuilder = db(c).repository<entities::DeviceGroupEntity>().update_builder();
    removeQueryBuilder.set(entities::DeviceGroupEntity::column<"deleted_at">().set_now()).set(entities::DeviceGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id));
    if ((co_await removeQueryBuilder.execute()).affected_rows()) {
        common::changed(c, message::live::topic::kDeviceGroup, id);
    }
}

} // namespace service::device
