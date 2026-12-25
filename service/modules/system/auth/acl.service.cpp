#include <algorithm>
#include <array>
#include <initializer_list>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/live/live.message.h"
#include "service/common/types/uuid.h"
#include "service/entities/auth.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/modules/system/role/role.service.h"

namespace service::auth {

namespace {

namespace sql = service::common::database;

std::string fixedGrantActions(std::initializer_list<std::string_view> actions) {
    ruvia::model_array<ruvia::model_string> list;
    list.reserve(actions.size());
    for (const auto action : actions) {
        list.emplace_back(action);
    }
    return ruvia::to_json(list);
}

template <typename Database>
ruvia::task<service::common::Result<AclActor>> loadActorImpl(Database database, std::string_view userId) {
    if (auto valid = service::common::checkUuid(service::common::kUnauthorizedErrorCode, userId, "未登录"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    auto access = co_await role::RoleService::authority(database, userId, role::RoleService::Scope::Resource);
    if (!access) {
        co_return service::common::err(std::move(access.error()));
    }
    co_return AclActor{ std::string(userId), std::move(access->departmentId), std::move(access->departmentPath), access->allows("*") };
}

template <typename Database>
ruvia::task<bool> hasAccessImpl(
    Database database,
    const AclActor& actor,
    std::string_view resourceType,
    std::string_view resourceId,
    std::string_view requiredAction
) {
    if (actor.superadmin) {
        co_return true;
    }
    if (resourceId.empty()) {
        co_return false;
    }
    auto query = database.template repository<service::entities::ResourceGrantEntity>().query_builder("allowed");
    query.with("allowed", ResourceAcl::accessibleIdsQuery(actor, resourceType, requiredAction)).from_cte("allowed").select({ { "id", ruvia::db_expr::table_column("allowed", "resource_id") } }).where(ruvia::db_expr::table_column("allowed", "resource_id") == ruvia::db_expr::value(resourceId));
    co_return co_await query.get_exists();
}

template <typename Database>
ruvia::task<void> upsertGrantRow(
    Database database,
    service::common::UuidV7State& uuidState,
    std::string_view subjectType,
    std::string_view subjectId,
    std::string_view resourceType,
    std::string_view resourceId,
    std::string_view actionsJson,
    std::string_view createdBy
) {
    using Grant = service::entities::ResourceGrantEntity;
    using Type = ruvia::db_data_type;
    const auto grantId = service::infra::nextUuidV7(uuidState);
    const std::array<std::string_view, 7> cols{
        Grant::column_name<"id">(),
        Grant::column_name<"subject_type">(),
        Grant::column_name<"subject_id">(),
        Grant::column_name<"resource_type">(),
        Grant::column_name<"resource_id">(),
        Grant::column_name<"actions">(),
        Grant::column_name<"created_by">(),
    };
    ruvia::db_values_builder values(cols);
    values.row({
        ruvia::db_expr::value(grantId).cast(Type::uuid),
        ruvia::db_expr::value(subjectType),
        ruvia::db_expr::value(subjectId).cast(Type::uuid),
        ruvia::db_expr::value(resourceType),
        ruvia::db_expr::value(resourceId),
        ruvia::db_expr::value(actionsJson).cast(Type::jsonb),
        ruvia::db_expr::value(createdBy).cast(Type::uuid),
    });
    const std::array<ruvia::borrowed_text, 4> conflictCols{ { "subject_type", "subject_id", "resource_type", "resource_id" } };
    const std::array<ruvia::db_assignment, 2> updateCols{ {
        Grant::column<"actions">().set(ruvia::db_expr::value(actionsJson).cast(Type::jsonb)),
        Grant::column<"updated_at">().set_now(),
    } };
    auto builder = database.template repository<Grant>().insert_builder();
    builder.insert_from(cols, values.query())
        .on_conflict(ruvia::db_do_update{ ruvia::db_conflict_columns(conflictCols), { .update_set_ = updateCols } });
    (void)co_await builder.execute();
}

} // namespace

ruvia::db_predicate ResourceAcl::actionsMatchExpr(const ruvia::db_expr& actionsCol, std::string_view requiredAction) {
    if (!isSupportedAction(requiredAction)) {
        return ruvia::db_expr::value(false).is_true();
    }
    if (requiredAction == "manage") {
        return ruvia::pg_expr::json_has_key(actionsCol, "manage");
    }
    if (requiredAction == "write" || requiredAction == "control" || requiredAction == "share") {
        return ruvia::pg_expr::json_has_any_key(actionsCol, { requiredAction, "manage" });
    }
    // Any valid grant implies "read".
    return ruvia::pg_expr::json_has_any_key(actionsCol, { "read", "write", "control", "share", "manage" });
}

ruvia::task<service::common::Result<AclActor>> ResourceAcl::loadActor(ruvia::db_executor database, std::string_view userId) {
    return loadActorImpl<ruvia::db_executor>(std::move(database), userId);
}

ruvia::task<service::common::Result<AclActor>> ResourceAcl::loadActor(ruvia::db_transaction& transaction, std::string_view userId) {
    return loadActorImpl<ruvia::db_transaction&>(transaction, userId);
}

ruvia::task<service::common::Result<AclActor>> ResourceAcl::loadActor(service::middleware::RequestContext& c, std::string_view userId) {
    if (const auto* cached = c.requestAcl(userId)) {
        co_return AclActor{ cached->userId, cached->departmentId, cached->departmentPath, cached->superadmin };
    }
    auto loaded = co_await c.authorization<service::common::Result<AclActor>>(
        "acl-actor:" + std::string(userId),
        [&c, userId]() {
            return loadActorImpl<ruvia::db_executor>(db(c), userId);
        }
    );
    if (loaded) {
        c.bindRequestAcl(service::middleware::RequestAclSnapshot{
            .userId = loaded->userId,
            .departmentId = loaded->departmentId,
            .departmentPath = loaded->departmentPath,
            .superadmin = loaded->superadmin,
        });
    }
    co_return loaded;
}

ruvia::db_query ResourceAcl::matchingGrants(std::string_view userId, std::string_view departmentPath, std::string_view resourceType) {
    using Grant = service::entities::ResourceGrantEntity;
    using Dept = dept::DeptService;
    ruvia::db_query query;
    query.select({ Grant::column<"resource_id">("g").to_expr(), Grant::column<"actions">("g").to_expr() })
        .from(Grant::table_name(), "g")
        .where(Grant::column<"resource_type">("g") == resourceType);
    const auto type = Grant::column<"subject_type">("g").to_expr();
    const auto subject = Grant::column<"subject_id">("g").to_expr();
    auto match = type == "user" && subject == sql::uuid(userId);
    if (!departmentPath.empty()) {
        const auto department = ruvia::db_expr::table_column("d", "id");
        query.join(ruvia::db_join_type::left, Dept::directoryQuery(Dept::Directory::Existing), "d", type == "dept" && department == subject);
        match.or_where(department.is_not_null() && ruvia::db_expr::call("starts_with", { ruvia::db_expr::value(departmentPath), ruvia::db_expr::table_column("d", "materialized_path") }).is_true());
    }
    query.and_where(match);
    return query;
}

ruvia::db_query ResourceAcl::accessibleIdsQuery(
    const AclActor& actor,
    std::string_view resourceType,
    std::string_view requiredAction
) {
    using Grant = service::entities::ResourceGrantEntity;
    auto ids = matchingGrants(actor.userId, actor.departmentPath, resourceType);
    ids.select(sql::text(Grant::column<"resource_id">("g").to_expr()).as("resource_id"))
        .and_where(actionsMatchExpr(Grant::column<"actions">("g").to_expr(), requiredAction));
    return ids;
}

ruvia::task<std::unordered_set<std::string>> ResourceAcl::accessibleIds(ruvia::db_executor database, const AclActor& actor, std::string_view resourceType, std::string_view requiredAction) {
    auto query = database.repository<service::entities::ResourceGrantEntity>().query_builder("allowed");
    query.with("allowed", accessibleIdsQuery(actor, resourceType, requiredAction)).from_cte("allowed").select({ { "id", ruvia::db_expr::table_column("allowed", "resource_id") } });
    auto rows = co_await query.get_scalars<std::string>();
    std::unordered_set<std::string> allowed;
    allowed.reserve(rows.size());
    for (auto& value : rows) {
        if (!value.empty()) {
            allowed.emplace(std::move(value));
        }
    }
    co_return allowed;
}

ruvia::task<bool> ResourceAcl::hasAccess(
    ruvia::db_executor database,
    const AclActor& actor,
    std::string_view resourceType,
    std::string_view resourceId,
    std::string_view requiredAction
) {
    return hasAccessImpl<ruvia::db_executor>(std::move(database), actor, resourceType, resourceId, requiredAction);
}

ruvia::task<bool> ResourceAcl::hasAccess(
    ruvia::db_transaction& transaction,
    const AclActor& actor,
    std::string_view resourceType,
    std::string_view resourceId,
    std::string_view requiredAction
) {
    return hasAccessImpl<ruvia::db_transaction&>(transaction, actor, resourceType, resourceId, requiredAction);
}

ruvia::task<service::common::Result<void>> ResourceAcl::requireAccess(
    ruvia::db_executor database,
    std::string_view userId,
    std::string_view resourceType,
    std::string_view resourceId,
    std::string_view requiredAction
) {
    if (!isSupportedAction(requiredAction)) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无效的授权动作", 403);
    }
    const auto actor = co_await loadActor(database, userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (!co_await hasAccess(database, *actor, resourceType, resourceId, requiredAction)) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限访问该资源", 403);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> ResourceAcl::requireAccess(
    service::middleware::RequestContext& c,
    std::string_view userId,
    std::string_view resourceType,
    std::string_view resourceId,
    std::string_view requiredAction
) {
    if (!isSupportedAction(requiredAction)) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无效的授权动作", 403);
    }
    const auto actor = co_await loadActor(c, userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (!co_await hasAccess(db(c), *actor, resourceType, resourceId, requiredAction)) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限访问该资源", 403);
    }
    co_return service::common::Result<void>{};
}

ruvia::db_query ResourceAcl::shareTargets(const ruvia::db_query& owner) {
    auto targets = identity::shareUsersQuery(owner);
    targets.combine(ruvia::db_set_operation::union_all, dept::DeptService::shareDepartmentsQuery());
    return targets;
}

ruvia::db_query ResourceAcl::shares(std::string_view resourceType) {
    using Grant = service::entities::ResourceGrantEntity;
    using Dept = dept::DeptService;
    const ruvia::db_expr isUser = Grant::column<"subject_type">("g").to_expr() == "user";
    const auto subjectId = Grant::column<"subject_id">("g").to_expr();
    const auto type = ruvia::db_expr::case_when({ { isUser, sql::text("user") } }, sql::text("department"));
    const auto name = ruvia::db_expr::case_when(
        { { isUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::db_expr::table_column("u", "nickname"), ruvia::db_expr::value("")), ruvia::db_expr::table_column("u", "username"), ruvia::db_expr::value("已删除用户") }) } },
        ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("d", "name"), ruvia::db_expr::value("已删除部门") })
    );
    const auto actions = ruvia::pg_column<Grant, "actions">("g");
    const auto level = ruvia::db_expr::case_when({ { actions.json_has_any_key({ "control", "write" }), sql::text("operate") } }, sql::text("view"));
    ruvia::db_query query;
    query.select({ sql::text(Grant::column<"id">("g").to_expr()).as("id"), Grant::column<"resource_id">("g").to_expr(), type.as("subject_type"), sql::text(subjectId).as("subject_id"), name.as("subject_name"), level.as("access_level"), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"created_at">("g").to_expr() }).as("created_at"), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"updated_at">("g").to_expr() }).as("updated_at") })
        .from(Grant::table_name(), "g")
        .join(ruvia::db_join_type::left, identity::userNamesQuery(true), "u", isUser.is_true() && ruvia::db_expr::table_column("u", "id") == subjectId)
        .join(ruvia::db_join_type::left, Dept::directoryQuery(Dept::Directory::All), "d", isUser.is_false() && ruvia::db_expr::table_column("d", "id") == subjectId)
        .where(Grant::column<"resource_type">("g") == resourceType)
        .and_where(ruvia::db_expr(actions.json_has_key("manage")).is_false());
    return query;
}

ruvia::task<bool> ResourceAcl::replaceShares(ruvia::db_transaction& tx, service::common::UuidV7State& uuidState, std::string_view resourceType, std::string_view resourceId, std::string_view actorUserId, const std::vector<Share>& shares) {
    using Grant = service::entities::ResourceGrantEntity;
    auto removeBuilder = tx.repository<Grant>().delete_builder();
    removeBuilder.where(Grant::column<"resource_type">() == resourceType)
        .and_where(Grant::column<"resource_id">() == resourceId)
        .and_where(ruvia::db_expr(ruvia::pg_column<Grant, "actions">().json_has_key("manage")).is_false());
    const auto removed = (co_await removeBuilder.execute()).affected_rows();
    static const auto viewActions = fixedGrantActions({ "read" });
    static const auto operateActions = fixedGrantActions({ "read", "control" });
    for (const auto& share : shares) {
        const auto& actions = share.accessLevel == "operate" ? operateActions : viewActions;
        co_await upsertGrantRow<ruvia::db_transaction&>(tx, uuidState, share.subjectType == "user" ? "user" : "dept", share.subjectId, resourceType, resourceId, actions, actorUserId);
    }
    co_return removed != 0 || !shares.empty();
}

ruvia::task<void> ResourceAcl::grantCreatorManage(
    ruvia::db_transaction& tx,
    service::common::UuidV7State& uuidState,
    std::string_view actorUserId,
    std::string_view resourceType,
    std::string_view resourceId
) {
    if (!ruvia::uuid::try_parse(actorUserId) || resourceId.empty() || !isSupportedResourceType(resourceType)) {
        co_return;
    }
    static const auto creatorActions = fixedGrantActions({ "read", "write", "control", "share", "manage" });
    co_await upsertGrantRow<ruvia::db_transaction&>(
        tx,
        uuidState,
        "user",
        actorUserId,
        resourceType,
        resourceId,
        creatorActions,
        actorUserId
    );
}

ruvia::task<service::common::Result<ruvia::model_array<ResourceGrantItemDto>>> ResourceAcl::listGrants(
    ruvia::db_executor database,
    std::string_view actorUserId,
    std::string_view resourceType,
    std::string_view resourceId
) {
    if (!isSupportedResourceType(resourceType) || resourceId.empty()) {
        co_return service::common::err(service::common::kValidationErrorCode, "资源类型或资源 ID 无效", 400);
    }
    const auto actor = co_await loadActor(database, actorUserId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (!actor->superadmin && !co_await hasAccess(database, *actor, resourceType, resourceId, "manage")) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限查看资源授权", 403);
    }
    using Grant = service::entities::ResourceGrantEntity;
    auto query = database.repository<Grant>().query_builder("g");
    query.select({
                     { "id", Grant::column<"id">("g").to_expr().cast(ruvia::db_data_type::text) },
                     Grant::column<"subject_type">("g").select(),
                     { "subject_id", Grant::column<"subject_id">("g").to_expr().cast(ruvia::db_data_type::text) },
                     Grant::column<"resource_type">("g").select(),
                     Grant::column<"resource_id">("g").select(),
                     { "actions", Grant::column<"actions">("g").to_expr().cast(ruvia::db_data_type::text) },
                     Grant::column<"created_by">("g").coalesce_text(),
                     { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"created_at">("g").to_expr() }) },
                     { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"updated_at">("g").to_expr() }) },
                 })
        .where(Grant::column<"resource_type">("g") == resourceType)
        .and_where(Grant::column<"resource_id">("g") == resourceId)
        .order_by(Grant::column<"subject_type">("g").asc())
        .add_order_by(Grant::column<"id">("g").asc());
    const auto rows = co_await query.get_many<Grant>();
    ruvia::model_array<ResourceGrantItemDto> items;
    items.reserve(rows.size());
    for (const auto& row : rows) {
        auto& dto = items.emplace_back(ruvia::from_entity<ResourceGrantItemDto>(row));
        auto parsedActions = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(row.get<"actions">());
        if (parsedActions.has_value()) {
            dto.set<"actionList">(std::move(parsedActions).value());
        } else {
            dto.set<"actionList">(ruvia::model_array<ruvia::model_string>{});
        }
    }
    co_return items;
}

ruvia::task<service::common::Result<void>> ResourceAcl::upsertGrant(
    service::middleware::RequestContext& c,
    const UpsertResourceGrantBody& body
) {
    const auto resourceType = body.get<"resourceType">().view();
    const auto resourceId = body.get<"resourceId">().view();
    const auto subjectType = body.get<"subjectType">().view();
    const auto subjectId = body.get<"subjectId">().view();
    if (!isSupportedResourceType(resourceType) || resourceId.empty() || resourceId.size() > 128) {
        co_return service::common::err(service::common::kValidationErrorCode, "资源类型或资源 ID 无效", 400);
    }
    const auto actionsJson = normalizeActionsJson(body.get<"actions">());
    if (!actionsJson) {
        co_return service::common::err(actionsJson.error());
    }
    const auto actor = co_await loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (!actor->superadmin && !co_await hasAccess(c, *actor, resourceType, resourceId, "manage")) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限管理资源授权", 403);
    }
    if (subjectType == "user") {
        if (!co_await identity::userExists(db(c), subjectId)) {
            co_return service::common::err(12001, "目标用户不存在", 404);
        }
    } else {
        if (!co_await dept::DeptService::exists(db(c), subjectId)) {
            co_return service::common::err(14001, "目标部门不存在", 404);
        }
    }

    co_await upsertGrantRow<ruvia::db_executor>(
        db(c),
        c.worker_state<service::common::UuidV7State>(),
        subjectType,
        subjectId,
        resourceType,
        resourceId,
        *actionsJson,
        c.userId
    );
    common::changed(c, message::live::topic::kAuth);
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> ResourceAcl::revokeGrant(
    service::middleware::RequestContext& c,
    const RevokeResourceGrantBody& body
) {
    const auto resourceType = body.get<"resourceType">().view();
    const auto resourceId = body.get<"resourceId">().view();
    const auto subjectType = body.get<"subjectType">().view();
    const auto subjectId = body.get<"subjectId">().view();
    if (!isSupportedResourceType(resourceType) || resourceId.empty()) {
        co_return service::common::err(service::common::kValidationErrorCode, "资源类型或资源 ID 无效", 400);
    }
    const auto actor = co_await loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (!actor->superadmin && !co_await hasAccess(c, *actor, resourceType, resourceId, "manage")) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限撤销资源授权", 403);
    }
    using Grant = service::entities::ResourceGrantEntity;
    auto removeBuilder = db(c).repository<Grant>().delete_builder();
    removeBuilder.where(Grant::column<"subject_type">() == subjectType)
        .and_where(Grant::column<"subject_id">() == subjectId)
        .and_where(Grant::column<"resource_type">() == resourceType)
        .and_where(Grant::column<"resource_id">() == resourceId);
    if ((co_await removeBuilder.execute()).affected_rows() != 0) {
        common::changed(c, message::live::topic::kAuth);
    }
    co_return service::common::Result<void>{};
}

} // namespace service::auth
