#include "service/modules/system/auth/auth.service.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message_live.h"
#include "service/common/worker.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/role/role.types.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/crypto.h"
#include "service/utils/log.h"
#include "service/utils/password.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::auth {

namespace {

namespace sql = service::common::database;

class LoginRateLimiter final {
  public:
    static constexpr int limit = 5;
    static constexpr int ipLimit = 25;
    static constexpr int refreshLimit = 30;
    static constexpr std::string_view windowMilliseconds = "900000";
    static constexpr std::string_view refreshWindowMilliseconds = "60000";

    static ruvia::task<bool> lockedKey(ruvia::context& context, std::string_view redisKey, int threshold) {
        const auto reply = co_await ruvia::redis(context).get(redisKey);
        if (!reply) {
            co_return false;
        }
        co_return entities::LoginFailureCounter::decode(*reply).failures >= threshold;
    }

    static ruvia::task<int> incrementKey(ruvia::context& context, std::string_view redisKey, std::string_view windowMs) {
        const std::array<std::string_view, 1> keys{ redisKey };
        const std::array<std::string_view, 1> args{ windowMs };
        static const ruvia::redis_script increment{ entities::kIncrementRateLimitScript };
        const auto reply = co_await ruvia::redis(context).eval_script(increment, keys, args);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            throw std::runtime_error("invalid rate limit increment");
        }
        co_return static_cast<int>(reply.integer());
    }

    static ruvia::task<int> failure(ruvia::context& context, std::string_view scope) {
        return incrementKey(context, entities::LoginFailureCounter::key(scope), windowMilliseconds);
    }

    static ruvia::task<void> clear(ruvia::context& context, std::string_view scope) {
        (void)co_await ruvia::redis(context).del(entities::LoginFailureCounter::key(scope));
    }
};

ruvia::task<void> revokeSessionOnRefreshFailure(ruvia::db_transaction& tx, std::string_view sessionId) {
    using Session = entities::AuthSessionEntity;
    const ruvia::db_assignment revokeCols[]{
        Session::column<"revoked_at">().set_now(),
        Session::column<"updated_at">().set_now(),
    };
    (void)co_await tx.repository<Session>().update(
        Session::column<"id">() == sessionId && Session::column<"revoked_at">().is_null(),
        revokeCols
    );
}

std::string resolveClientIpSafe(ruvia::context& c) {
    try {
        return service::common::clientIp(c);
    } catch (const std::logic_error&) {
        return "127.0.0.1";
    }
}

std::string trimmedHeader(ruvia::context& c, std::string_view name) {
    const auto value = c.request().header(name).value_or("");
    constexpr std::size_t kMaxLength = 512;
    return std::string(value.substr(0, kMaxLength));
}

ruvia::task<void> publishSessionRevocation(ruvia::context& c, std::string_view sessionId) {
    try {
        const auto& identity = c.worker_state<std::optional<service::common::WorkerIdentity>>();
        if (!identity) {
            co_return;
        }
        const auto payload = service::message::live::encodeAuthRevoke("session", sessionId);
        (void)co_await ruvia::redis(c).publish(service::message::live::authRevokeChannel(identity->channels), payload);
    } catch (const std::exception& error) {
        LOG_WARN << "publish session revocation failed: " << error.what();
    }
}

template <typename Database>
ruvia::db_query_builder<service::role::entities::RoleEntity>
enabledRoles(Database&& database, std::string_view userId) {
    auto query = database.template repository<service::role::entities::RoleEntity>().query_builder("r");
    query.template join<service::user::entities::UserRoleEntity>(ruvia::db_join_type::inner, "ur", service::user::entities::UserRoleEntity::column<"role_id">("ur") == service::role::entities::RoleEntity::column<"id">("r"))
        .where(service::user::entities::UserRoleEntity::column<"user_id">("ur").to_expr() == userId)
        .and_where(service::role::entities::RoleEntity::column<"status">() == "enabled" && service::role::entities::RoleEntity::column<"deleted_at">().is_null());
    return query;
}

template <typename Database>
ruvia::task<AclActor> loadActorImpl(Database database, std::string_view userId) {
    service::common::requireUuid(service::common::kUnauthorizedErrorCode, userId, "未登录");
    using User = service::user::entities::UserEntity;
    using Dept = service::dept::entities::DeptEntity;
    using UserRole = service::user::entities::UserRoleEntity;
    using Role = service::role::entities::RoleEntity;

    auto query = database.template repository<User>().query_builder("u");
    const auto isAdminExpr = ruvia::db_expr::coalesce({
        ruvia::pg_expr::bool_or((Role::column<"code">("r").to_expr() == "superadmin") || ruvia::pg_expr::json_has_key(Role::column<"permissions">("r").to_expr(), "*")),
        ruvia::db_expr::value(false),
    });
    query.select({
                     User::column<"department_id">("u").coalesce_text(),
                     Dept::column<"materialized_path">("d").coalesce("", "department_path"),
                     { "superadmin", isAdminExpr },
                 })
        .template join<Dept>(ruvia::db_join_type::left, "d", Dept::column<"id">("d") == User::column<"department_id">("u") && Dept::column<"deleted_at">("d").is_null())
        .template join<UserRole>(ruvia::db_join_type::left, "ur", UserRole::column<"user_id">("ur") == User::column<"id">("u"))
        .template join<Role>(ruvia::db_join_type::left, "r", Role::column<"id">("r") == UserRole::column<"role_id">("ur") && Role::column<"deleted_at">("r").is_null() && Role::column<"status">("r") == "enabled")
        .where(User::column<"id">("u").to_expr() == sql::uuid(userId))
        .and_where(User::column<"deleted_at">("u").is_null())
        .and_where(User::column<"status">("u") == "enabled")
        .group_by({ User::column<"id">("u").to_expr(), Dept::column<"materialized_path">("d").to_expr() });
    const auto access = co_await query.template get_first<entities::ActorAccess>();
    if (!access) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    AclActor actor;
    actor.userId = userId;
    actor.departmentId = access->template get<"department_id">();
    actor.departmentPath = access->template get<"department_path">();
    actor.superadmin = access->template get<"superadmin">();
    co_return actor;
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
    using Grant = entities::ResourceGrantEntity;
    using Dept = service::dept::entities::DeptEntity;

    auto query = database.template repository<Grant>().query_builder("g");
    query.select({ Grant::column<"id">("g").select() })
        .template join<Dept>(ruvia::db_join_type::left, "d", Grant::column<"subject_type">("g") == "dept" && Dept::column<"id">("d") == Grant::column<"subject_id">("g") && Dept::column<"deleted_at">("d").is_null())
        .where(Grant::column<"resource_type">("g").to_expr() == ruvia::db_expr::value(resourceType))
        .and_where(Grant::column<"resource_id">("g").to_expr() == ruvia::db_expr::value(resourceId))
        .and_where(ResourceAcl::actionsMatchExpr(Grant::column<"actions">("g").to_expr(), requiredAction));

    auto subjectMatch = (Grant::column<"subject_type">("g").to_expr() == "user") && (Grant::column<"subject_id">("g").to_expr() == sql::uuid(actor.userId));
    if (!actor.departmentPath.empty()) {
        const auto deptMatch = (Grant::column<"subject_type">("g").to_expr() == "dept") && (Dept::column<"id">("d").is_not_null() && ruvia::db_expr::call("starts_with", { ruvia::db_expr::value(actor.departmentPath), Dept::column<"materialized_path">("d").to_expr() }).is_true());
        subjectMatch.or_where(deptMatch);
    }
    query.and_where(subjectMatch);
    co_return co_await query.get_exists();
}

template <typename Database>
ruvia::task<bool> isSuperAdminImpl(Database database, std::string_view userId) {
    if (userId.empty()) {
        co_return false;
    }
    auto query = enabledRoles(database, userId);
    query.and_where(service::role::entities::RoleEntity::column<"code">() == service::role::kSuperAdminRoleCode);
    co_return co_await query.get_exists();
}

ruvia::task<AuthUserInfoDto> buildUser(
    ruvia::db_executor database,
    std::string_view userId,
    std::string_view username,
    std::string_view nickname,
    std::string_view status
) {
    AuthUserInfoDto user;
    user.set<"id">(userId).set<"username">(username).set<"nickname">(nickname).set<"status">(status);

    auto roleQuery = enabledRoles(database, userId);
    roleQuery.select({ { "id" }, { "name" }, { "code" } }).order_by(ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"id">()));
    const auto roles = co_await roleQuery.get_many();
    auto& roleItems = user.ensure<"roles">();
    for (const auto& row : roles) {
        auto& role = roleItems.emplace_back();
        role.set<"id">(row.get<"id">())
            .set<"name">(row.get<"name">())
            .set<"code">(row.get<"code">());
    }

    constexpr char kPermissionColumn[] = "permission";
    auto permissionQuery = enabledRoles(database, userId);
    const std::array<ruvia::pg_source_column, 1> sourceColumns1{ { { .name_ = kPermissionColumn } } };
    ruvia::pg_query_builder(permissionQuery.select({ { kPermissionColumn, ruvia::db_expr::table_column("p", kPermissionColumn) } })
                                .distinct())
        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements_text", { service::role::entities::RoleEntity::column<"permissions">("r").to_expr() }), "p", {}, { .lateral_ = true, .columns_ = sourceColumns1 })
        .builder()
        .order_by(ruvia::db_expr::table_column("p", kPermissionColumn));
    const auto permissions = co_await permissionQuery.get_scalars<std::string>();
    auto& permissionItems = user.ensure<"permissions">();
    for (const auto& permission : permissions) {
        permissionItems.emplace_back(permission);
    }
    co_return user;
}

ruvia::task<void> verifyActiveSessionDb(
    ruvia::db_executor database,
    std::shared_ptr<AuthSessionCache> cache,
    service::middleware::AccessTokenCheck& check
) {
    if (!ruvia::uuid::try_parse(check.sessionId) || !ruvia::uuid::try_parse(check.userId)) {
        service::common::fail(service::common::kTokenInvalidErrorCode, "Token 无效", 401);
    }
    if (cache) {
        if (const auto cachedEpoch = cache->lookupVerified(check.sessionId, check.userId, check.tokenVersion)) {
            check.authEpoch = *cachedEpoch;
            co_return;
        }
    }
    using Session = entities::AuthSessionEntity;
    using User = service::user::entities::UserEntity;
    auto query = database.repository<Session>().query_builder("s");
    query.select({ { "id", Session::column<"id">("s").to_expr().cast(ruvia::db_data_type::text) } })
        .join<User>(ruvia::db_join_type::inner, "u", User::column<"id">("u") == Session::column<"user_id">("s"))
        .where(Session::column<"id">("s").to_expr() == sql::uuid(check.sessionId))
        .and_where(Session::column<"user_id">("s").to_expr() == sql::uuid(check.userId))
        .and_where(Session::column<"revoked_at">("s").is_null())
        .and_where(Session::column<"expires_at">("s").to_expr() > ruvia::pg_expr::clock_timestamp())
        .and_where(User::column<"deleted_at">("u").is_null())
        .and_where(User::column<"status">("u") == "enabled")
        .and_where(User::column<"token_version">("u").to_expr() == ruvia::db_expr::value(check.tokenVersion));
    if (!co_await query.get_exists()) {
        if (cache) {
            cache->recordRevokedSession(check.sessionId);
        }
        service::common::fail(service::common::kTokenInvalidErrorCode, "Token 已失效", 401);
    }
    if (cache) {
        cache->storeVerified(check.sessionId, check.userId, check.tokenVersion);
        check.authEpoch = cache->epochFor(check.userId);
    }
}

ruvia::task<AuthUserInfoDto> currentWithDb(ruvia::db_executor database, std::string_view userId) {
    ruvia::db_find_options options;
    options.where_ = sql::activeId<service::user::entities::UserEntity>(userId);
    const auto user = co_await database.repository<service::user::entities::UserEntity>().find_first(options);
    if (!user) {
        service::common::fail(11008, "用户不存在", 404);
    }
    if (user->get<"status">() != "enabled") {
        service::common::fail(11002, "用户已被禁用", 403);
    }
    co_return co_await buildUser(
        database,
        userId,
        user->get<"username">(),
        user->is_null<"nickname">() ? std::string_view{} : std::string_view(user->get<"nickname">()),
        user->get<"status">()
    );
}

} // namespace

ruvia::db_predicate ResourceAcl::actionsMatchExpr(const ruvia::db_expr& actionsCol, std::string_view requiredAction) {
    if (requiredAction == "manage") {
        return ruvia::pg_expr::json_has_key(actionsCol, "manage");
    }
    if (requiredAction == "write" || requiredAction == "control" || requiredAction == "share") {
        return ruvia::pg_expr::json_has_any_key(actionsCol, { requiredAction, "manage" });
    }
    // Any valid grant implies "read".
    return ruvia::pg_expr::json_has_any_key(actionsCol, { "read", "write", "control", "share", "manage" });
}

ruvia::task<AclActor> ResourceAcl::loadActor(ruvia::db_executor database, std::string_view userId) {
    return loadActorImpl<ruvia::db_executor>(std::move(database), userId);
}

ruvia::task<AclActor> ResourceAcl::loadActor(ruvia::db_transaction& transaction, std::string_view userId) {
    return loadActorImpl<ruvia::db_transaction&>(transaction, userId);
}

ruvia::db_query ResourceAcl::accessibleIdsQuery(
    const AclActor& actor,
    std::string_view resourceType,
    std::string_view requiredAction
) {
    using Grant = entities::ResourceGrantEntity;
    using Dept = service::dept::entities::DeptEntity;

    const auto userMatch = (Grant::column<"subject_type">("g").to_expr() == "user") && (Grant::column<"subject_id">("g").to_expr() == sql::uuid(actor.userId));
    auto subjectMatch = userMatch;
    if (!actor.departmentPath.empty()) {
        const auto deptMatch = (Grant::column<"subject_type">("g").to_expr() == "dept") && (Dept::column<"id">("d").is_not_null() && ruvia::db_expr::call("starts_with", { ruvia::db_expr::value(actor.departmentPath), Dept::column<"materialized_path">("d").to_expr() }).is_true());
        subjectMatch = userMatch || deptMatch;
    }
    ruvia::db_query ids;
    ids.select({ (Grant::column<"resource_id">("g").to_expr()).cast(ruvia::db_data_type::text) })
        .from(Grant::table_name(), "g")
        .join(ruvia::db_join_type::left, Dept::table_name(), "d", Grant::column<"subject_type">("g") == "dept" && Dept::column<"id">("d") == Grant::column<"subject_id">("g") && Dept::column<"deleted_at">("d").is_null())
        .where(Grant::column<"resource_type">("g").to_expr() == ruvia::db_expr::value(resourceType))
        .and_where(actionsMatchExpr(Grant::column<"actions">("g").to_expr(), requiredAction))
        .and_where(subjectMatch);
    return ids;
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

ruvia::task<void> ResourceAcl::requireAccess(
    ruvia::db_executor database,
    std::string_view userId,
    std::string_view resourceType,
    std::string_view resourceId,
    std::string_view requiredAction
) {
    const auto actor = co_await loadActor(database, userId);
    if (!co_await hasAccess(database, actor, resourceType, resourceId, requiredAction)) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限访问该资源", 403);
    }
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
    using Grant = entities::ResourceGrantEntity;
    using Type = ruvia::db_data_type;
    const auto grantId = service::utils::nextUuid(uuidState);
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
        .on_conflict({ .conflict_target_ = conflictCols, .update_set_ = updateCols });
    (void)co_await builder.execute();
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
    co_await upsertGrantRow<ruvia::db_transaction&>(
        tx,
        uuidState,
        "user",
        actorUserId,
        resourceType,
        resourceId,
        R"(["read","write","control","share","manage"])",
        actorUserId
    );
}

ruvia::task<ruvia::model_array<ResourceGrantItemDto>> ResourceAcl::listGrants(
    ruvia::context& c,
    std::string_view actorUserId,
    std::string_view resourceType,
    std::string_view resourceId
) {
    if (!isSupportedResourceType(resourceType) || resourceId.empty()) {
        service::common::fail(service::common::kValidationErrorCode, "资源类型或资源 ID 无效", 400);
    }
    const auto actor = co_await loadActor(c, actorUserId);
    if (!actor.superadmin && !co_await hasAccess(c, actor, resourceType, resourceId, "manage")) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限查看资源授权", 403);
    }
    using Grant = entities::ResourceGrantEntity;
    auto query = ruvia::db(c).repository<Grant>().query_builder("g");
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
    for (const auto& row : rows) {
        ResourceGrantItemDto dto;
        dto.set<"id">(row.get<"id">())
            .set<"subjectType">(row.get<"subject_type">())
            .set<"subjectId">(row.get<"subject_id">())
            .set<"resourceType">(row.get<"resource_type">())
            .set<"resourceId">(row.get<"resource_id">())
            .set<"createdBy">(row.get<"created_by">())
            .set<"createdAt">(row.get<"created_at">())
            .set<"updatedAt">(row.get<"updated_at">());
        auto parsedActions = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(row.get<"actions">());
        if (parsedActions.has_value()) {
            dto.set<"actions">(std::move(parsedActions).value());
        } else {
            dto.set<"actions">(ruvia::model_array<ruvia::model_string>{});
        }
        items.emplace_back(std::move(dto));
    }
    co_return items;
}

ruvia::task<void> ResourceAcl::upsertGrant(
    ruvia::context& c,
    std::string_view actorUserId,
    const UpsertResourceGrantBody& body
) {
    const auto resourceType = body.get<"resourceType">().view();
    const auto resourceId = body.get<"resourceId">().view();
    const auto subjectType = body.get<"subjectType">().view();
    const auto subjectId = body.get<"subjectId">().view();
    if (!isSupportedResourceType(resourceType) || resourceId.empty() || resourceId.size() > 128) {
        service::common::fail(service::common::kValidationErrorCode, "资源类型或资源 ID 无效", 400);
    }
    const auto actionsJson = normalizeActionsJson(body.get<"actions">());
    const auto actor = co_await loadActor(c, actorUserId);
    if (!actor.superadmin && !co_await hasAccess(c, actor, resourceType, resourceId, "manage")) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限管理资源授权", 403);
    }
    if (subjectType == "user") {
        ruvia::db_find_options opts;
        opts.where_ = sql::activeId<service::user::entities::UserEntity>(subjectId);
        if (!co_await ruvia::db(c).repository<service::user::entities::UserEntity>().exists(opts)) {
            service::common::fail(12001, "目标用户不存在", 404);
        }
    } else {
        ruvia::db_find_options opts;
        opts.where_ = sql::activeId<service::dept::entities::DeptEntity>(subjectId);
        if (!co_await ruvia::db(c).repository<service::dept::entities::DeptEntity>().exists(opts)) {
            service::common::fail(14001, "目标部门不存在", 404);
        }
    }

    co_await upsertGrantRow<ruvia::db_executor>(
        ruvia::db(c),
        c.worker_state<service::common::UuidV7State>(),
        subjectType,
        subjectId,
        resourceType,
        resourceId,
        actionsJson,
        actorUserId
    );
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> ResourceAcl::revokeGrant(
    ruvia::context& c,
    std::string_view actorUserId,
    const RevokeResourceGrantBody& body
) {
    const auto resourceType = body.get<"resourceType">().view();
    const auto resourceId = body.get<"resourceId">().view();
    const auto subjectType = body.get<"subjectType">().view();
    const auto subjectId = body.get<"subjectId">().view();
    if (!isSupportedResourceType(resourceType) || resourceId.empty()) {
        service::common::fail(service::common::kValidationErrorCode, "资源类型或资源 ID 无效", 400);
    }
    const auto actor = co_await loadActor(c, actorUserId);
    if (!actor.superadmin && !co_await hasAccess(c, actor, resourceType, resourceId, "manage")) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限撤销资源授权", 403);
    }
    using Grant = entities::ResourceGrantEntity;
    auto removeBuilder = ruvia::db(c).repository<Grant>().delete_builder();
    removeBuilder.where(Grant::column<"subject_type">() == subjectType)
        .and_where(Grant::column<"subject_id">() == subjectId)
        .and_where(Grant::column<"resource_type">() == resourceType)
        .and_where(Grant::column<"resource_id">() == resourceId);
    if ((co_await removeBuilder.execute()).affected_rows() > 0) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

bool AuthService::isCachedSessionRevoked(ruvia::context& c, const service::middleware::AuthenticatedUser& user) {
    if (const auto cache = sessionCache(c)) {
        return cache->isKnownRevoked(user.userId, user.sessionId, user.tokenVersion == 0 && user.authEpoch == 0 ? 0 : user.authEpoch);
    }
    return false;
}

ruvia::task<void> AuthService::verifyActiveSession(ruvia::context& c, service::middleware::AccessTokenCheck& check) {
    return verifyActiveSessionDb(ruvia::db(c), sessionCache(c), check);
}

ruvia::task<void> AuthService::verifyActiveSession(ruvia::upgraded_context& c, service::middleware::AccessTokenCheck& check) {
    return verifyActiveSessionDb(ruvia::db(c), sessionCache(c), check);
}

ruvia::task<void> AuthService::requirePermission(
    service::middleware::RequestContext& c,
    std::string_view userId,
    std::string_view permission
) {
    auto granted = [&c, userId, permission]() -> ruvia::task<bool> {
        auto query = enabledRoles(db(c), userId);
        query.join<service::user::entities::UserEntity>(ruvia::db_join_type::inner, "u", service::user::entities::UserEntity::column<"id">("u") == service::user::entities::UserRoleEntity::column<"user_id">("ur"))
            .and_where(service::user::entities::UserEntity::column<"status">("u") == "enabled" && service::user::entities::UserEntity::column<"deleted_at">("u").is_null())
            .and_where(service::role::entities::RoleEntity::column<"code">("r") == "superadmin" || ruvia::pg_expr::json_has_key(service::role::entities::RoleEntity::column<"permissions">("r").to_expr(), "*") || ruvia::pg_expr::json_has_key(service::role::entities::RoleEntity::column<"permissions">("r").to_expr(), permission));
        co_return co_await query.get_exists();
    };
    const bool allowed = co_await c.authorization<bool>(
        "permission:" + std::string(userId) + ':' + std::string(permission),
        granted
    );
    if (!allowed) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
}

ruvia::task<LoginResultDto> AuthService::login(ruvia::context& c, const LoginBody& body) {
    const std::string username(body.get<"username">().view());
    const std::string password(body.get<"password">().view());
    const std::string clientIp = resolveClientIpSafe(c);
    const std::string ipScope = "ip:" + clientIp;
    const std::string pairScope = "ip-user:" + clientIp + ":" + username;
    if (co_await LoginRateLimiter::lockedKey(c, entities::LoginFailureCounter::key(ipScope), LoginRateLimiter::ipLimit) ||
        co_await LoginRateLimiter::lockedKey(c, entities::LoginFailureCounter::key(pairScope), LoginRateLimiter::limit)) {
        service::common::fail(kLoginRateLimitedErrorCode, "登录失败次数过多，请 15 分钟后再试", 429);
    }

    ruvia::db_find_options options;
    options.where_ = service::user::entities::UserEntity::column<"username">() == username &&
        service::user::entities::UserEntity::column<"deleted_at">().is_null();
    const auto user = co_await ruvia::db(c).repository<service::user::entities::UserEntity>().find_first(options);

    if (!user || !(co_await service::utils::comparePasswordAsync(c.worker(), password, std::string(user->get<"password_hash">()), c.stop_token()))) {
        const int ipFailures = co_await LoginRateLimiter::failure(c, ipScope);
        const int pairFailures = co_await LoginRateLimiter::failure(c, pairScope);
        const int remaining = std::min(LoginRateLimiter::ipLimit - ipFailures, LoginRateLimiter::limit - pairFailures);
        const auto message = remaining > 0 ? "用户名或密码错误，还剩 " +
                std::to_string(remaining) + " 次尝试机会"
                                           : "登录失败次数过多，请 15 分钟后再试";
        if (remaining > 0) {
            service::common::fail(kInvalidCredentialsErrorCode, message, 401);
        }
        service::common::fail(kLoginRateLimitedErrorCode, message, 429);
    }

    if (user->get<"status">() != "enabled") {
        service::common::fail(11002, "用户已被禁用", 403);
    }
    co_await LoginRateLimiter::clear(c, pairScope);

    const std::string userId(user->get<"id">());
    const std::string nickname(user->is_null<"nickname">() ? std::string_view{} : user->get<"nickname">());
    const std::string status(user->get<"status">());
    const std::int64_t tokenVersion = user->get<"token_version">();
    const auto sessionId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    const JwtPayload payload{ userId, username, {}, sessionId, tokenVersion };
    const auto accessToken = AuthTokenService::signAccessToken(c, payload);
    const auto refreshToken = AuthTokenService::signRefreshToken(c, payload);
    const auto refreshHash = service::utils::sha256Hex(refreshToken);
    const auto refreshDuration = AuthTokenService::duration(
        c.env().get("JWT_REFRESH_EXPIRES_IN").value_or(""),
        std::chrono::hours(24 * 30),
        "JWT_REFRESH_EXPIRES_IN"
    );
    const std::string userAgent = trimmedHeader(c, "User-Agent");

    using Session = entities::AuthSessionEntity;
    using Type = ruvia::db_data_type;
    const std::vector<ruvia::pg_named_argument> secsArg{
        { "secs", (ruvia::db_expr::value(static_cast<double>(refreshDuration.count()))).cast(Type::double_) }
    };
    const auto expiresExpr = ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, secsArg);
    const std::array<std::string_view, 7> cols{
        Session::column_name<"id">(),
        Session::column_name<"user_id">(),
        Session::column_name<"refresh_token_hash">(),
        Session::column_name<"token_version">(),
        Session::column_name<"expires_at">(),
        Session::column_name<"client_ip">(),
        Session::column_name<"user_agent">(),
    };
    ruvia::db_values_builder values(cols);
    values.row({
        sql::uuid(sessionId),
        sql::uuid(userId),
        ruvia::db_expr::value(refreshHash),
        ruvia::db_expr::value(tokenVersion),
        expiresExpr,
        ruvia::db_expr::value(clientIp),
        ruvia::db_expr::value(userAgent),
    });
    auto insertSession = ruvia::db(c).repository<Session>().insert_builder();
    insertSession.insert_from(cols, values.query());
    (void)co_await insertSession.execute();

    if (const auto cache = sessionCache(c)) {
        cache->storeVerified(sessionId, userId, tokenVersion);
    }

    LoginResultDto result;
    result.set<"token">(accessToken)
        .set<"refreshToken">(refreshToken)
        .set<"user">(co_await buildUser(ruvia::db(c), userId, username, nickname, status));
    co_return result;
}

ruvia::task<LoginResultDto> AuthService::refresh(ruvia::context& c, const RefreshBody& body) {
    const std::string clientIp = resolveClientIpSafe(c);
    const auto rateKey = entities::LoginFailureCounter::refreshKey(clientIp);
    if (co_await LoginRateLimiter::lockedKey(c, rateKey, LoginRateLimiter::refreshLimit)) {
        service::common::fail(kLoginRateLimitedErrorCode, "刷新请求过于频繁，请稍后再试", 429);
    }

    const std::string rawToken(body.get<"refreshToken">().view());
    JwtPayload payload;
    bool verifiedToken = false;
    try {
        payload = AuthTokenService::verifyRefreshToken(c, rawToken);
        verifiedToken = true;
    } catch (...) {
        verifiedToken = false;
    }
    if (!verifiedToken) {
        (void)co_await LoginRateLimiter::incrementKey(c, rateKey, LoginRateLimiter::refreshWindowMilliseconds);
        service::common::fail(service::common::kTokenInvalidErrorCode, "刷新令牌无效", 401);
    }

    const auto presentedHash = service::utils::sha256Hex(rawToken);
    using Session = entities::AuthSessionEntity;
    using User = service::user::entities::UserEntity;
    using Type = ruvia::db_data_type;

    struct RotatedSession {
        JwtPayload claims;
        std::string nickname;
        std::string status;
        std::string accessToken;
        std::string refreshToken;
    };
    enum class RefreshFailure { Missing,
                                Invalid,
                                Conflict };
    using RefreshResult = std::variant<RotatedSession, RefreshFailure>;

    // Return rejections rather than throwing so any revocation commits before the 401.
    const auto rotation = co_await ruvia::db(c).in_transaction([&c, &payload, &presentedHash](ruvia::db_transaction& tx) -> ruvia::task<RefreshResult> {
        auto sessionBuilder = tx.repository<Session>().query_builder("s");
        sessionBuilder.select({
                                  { "user_id", Session::column<"user_id">("s").to_expr().cast(Type::text) },
                                  Session::column<"refresh_token_hash">("s").select(),
                                  { "revoked", Session::column<"revoked_at">("s").is_not_null() },
                                  { "expired", Session::column<"expires_at">("s").to_expr() <= ruvia::pg_expr::clock_timestamp() },
                              })
            .where(Session::column<"id">("s").to_expr() == sql::uuid(payload.sessionId))
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto session = co_await sessionBuilder.get_first<entities::RefreshSession>();
        if (!session) {
            co_return RefreshFailure::Missing;
        }
        const auto& sessionUserId = session->get<"user_id">();
        const auto& storedHash = session->get<"refresh_token_hash">();
        const bool isRevoked = session->get<"revoked">();
        const bool isExpired = session->get<"expired">();

        ruvia::db_find_options userOptions;
        userOptions.where_ = sql::activeId<User>(payload.userId);
        const auto user = co_await tx.repository<User>().find_first(userOptions);

        const bool validUser = user && user->get<"status">() == "enabled" &&
            user->get<"token_version">() == payload.tokenVersion;
        if (isRevoked || isExpired || !validUser ||
            sessionUserId != payload.userId || storedHash != presentedHash) {
            co_await revokeSessionOnRefreshFailure(tx, payload.sessionId);
            co_return RefreshFailure::Invalid;
        }

        JwtPayload next{ user->get<"id">(), user->get<"username">(), {}, payload.sessionId, user->get<"token_version">() };
        auto nextAccess = AuthTokenService::signAccessToken(c, next);
        auto nextRefresh = AuthTokenService::signRefreshToken(c, next);
        const auto nextHash = service::utils::sha256Hex(nextRefresh);
        const auto refreshDuration = AuthTokenService::duration(
            c.env().get("JWT_REFRESH_EXPIRES_IN").value_or(""),
            std::chrono::hours(24 * 30),
            "JWT_REFRESH_EXPIRES_IN"
        );
        const std::vector<ruvia::pg_named_argument> secsArg{
            { "secs", (ruvia::db_expr::value(static_cast<double>(refreshDuration.count()))).cast(Type::double_) }
        };
        const auto expiresExpr = ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, secsArg);

        auto casUpdate = tx.repository<Session>().update_builder();
        casUpdate
            .set(Session::column<"refresh_token_hash">().set(nextHash))
            .set(Session::column<"expires_at">().set(expiresExpr))
            .set(Session::column<"updated_at">().set_now())
            .where(Session::column<"id">().to_expr() == sql::uuid(payload.sessionId))
            .and_where(Session::column<"refresh_token_hash">() == presentedHash)
            .and_where(Session::column<"revoked_at">().is_null());
        if ((co_await casUpdate.execute()).affected_rows() != 1) {
            co_await revokeSessionOnRefreshFailure(tx, payload.sessionId);
            co_return RefreshFailure::Conflict;
        }
        co_return RotatedSession{
            std::move(next),
            user->is_null<"nickname">() ? std::string{} : user->get<"nickname">(),
            user->get<"status">(),
            std::move(nextAccess),
            std::move(nextRefresh),
        };
    });

    if (const auto* failure = std::get_if<RefreshFailure>(&rotation)) {
        std::string_view message = "刷新令牌无效";
        if (*failure != RefreshFailure::Missing) {
            if (const auto cache = sessionCache(c)) {
                cache->applyRevocation("session", payload.sessionId);
            }
            co_await publishSessionRevocation(c, payload.sessionId);
            message = *failure == RefreshFailure::Conflict ? "刷新令牌并发冲突，会话已注销" : "刷新令牌无效或已失效";
        }
        (void)co_await LoginRateLimiter::incrementKey(c, rateKey, LoginRateLimiter::refreshWindowMilliseconds);
        service::common::fail(service::common::kTokenInvalidErrorCode, message, 401);
    }

    const auto& session = std::get<RotatedSession>(rotation);
    const auto& claims = session.claims;
    if (const auto cache = sessionCache(c)) {
        cache->storeVerified(claims.sessionId, claims.userId, claims.tokenVersion);
    }

    LoginResultDto result;
    result.set<"token">(session.accessToken)
        .set<"refreshToken">(session.refreshToken)
        .set<"user">(co_await buildUser(ruvia::db(c), claims.userId, claims.username, session.nickname, session.status));
    co_return result;
}

ruvia::task<void> AuthService::logout(ruvia::context& c) {
    const auto token = ruvia::extract_bearer_token(c.request().header("Authorization").value_or(""));
    if (!token) {
        co_return;
    }
    JwtPayload payload;
    try {
        payload = AuthTokenService::verifyAccessToken(c, *token);
    } catch (...) {
        co_return;
    }
    using Session = entities::AuthSessionEntity;
    const ruvia::db_assignment revokeCols[]{
        Session::column<"revoked_at">().set_now(),
        Session::column<"updated_at">().set_now(),
    };
    (void)co_await ruvia::db(c).repository<Session>().update(
        Session::column<"id">() == payload.sessionId &&
            Session::column<"user_id">() == payload.userId &&
            Session::column<"revoked_at">().is_null(),
        revokeCols
    );
    if (const auto cache = sessionCache(c)) {
        cache->applyRevocation("session", payload.sessionId);
    }
    co_await publishSessionRevocation(c, payload.sessionId);
}

ruvia::task<AuthUserInfoDto> AuthService::current(ruvia::context& c, std::string_view userId) {
    return currentWithDb(ruvia::db(c), userId);
}

ruvia::task<AuthUserInfoDto> AuthService::current(service::middleware::RequestContext& c, std::string_view userId) {
    return currentWithDb(db(c), userId);
}

ruvia::task<bool> AuthService::isSuperAdmin(ruvia::db_executor database, std::string_view userId) {
    return isSuperAdminImpl<ruvia::db_executor>(std::move(database), userId);
}

ruvia::task<bool> AuthService::isSuperAdmin(ruvia::db_transaction& transaction, std::string_view userId) {
    return isSuperAdminImpl<ruvia::db_transaction&>(transaction, userId);
}

ruvia::task<std::set<std::string, std::less<>>> AuthService::loadUserPermissions(ruvia::db_executor database, std::string_view userId) {
    std::set<std::string, std::less<>> permissions;
    if (userId.empty()) {
        co_return permissions;
    }
    constexpr char kPermissionColumn[] = "permission";
    const std::array<ruvia::pg_source_column, 1> sourceColumns{ { { .name_ = kPermissionColumn } } };
    auto query = database.repository<service::role::entities::RoleEntity>().query_builder("r");
    ruvia::pg_query_builder(query.select({ { kPermissionColumn, ruvia::db_expr::table_column("p", kPermissionColumn) } })
                                .distinct()
                                .join<service::user::entities::UserRoleEntity>(
                                    ruvia::db_join_type::inner,
                                    "ur",
                                    service::user::entities::UserRoleEntity::column<"role_id">("ur").to_expr() ==
                                        service::role::entities::RoleEntity::column<"id">("r").to_expr()
                                ))
        .join_function(
            ruvia::pg_join_type::cross,
            ruvia::db_expr::call("jsonb_array_elements_text", { service::role::entities::RoleEntity::column<"permissions">("r").to_expr() }),
            "p",
            {},
            { .lateral_ = true, .columns_ = sourceColumns }
        )
        .builder()
        .where(service::user::entities::UserRoleEntity::column<"user_id">("ur").to_expr() == userId)
        .and_where(service::role::entities::RoleEntity::column<"status">("r") == "enabled")
        .and_where(service::role::entities::RoleEntity::column<"deleted_at">("r").is_null());
    auto rows = co_await query.get_scalars<std::string>();
    for (auto& permission : rows) {
        permissions.emplace(std::move(permission));
    }
    co_return permissions;
}

} // namespace service::auth
