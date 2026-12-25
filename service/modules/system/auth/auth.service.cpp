#include "service/modules/system/auth/auth.service.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/live/live.message.h"
#include "service/common/types/uuid.h"
#include "service/infra/database/commit.h"
#include "service/infra/security/password.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"
#include "service/modules/system/role/role.service.h"
#include "service/utils/crypto.h"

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

    static ruvia::task<std::int64_t> incrementKey(ruvia::context& context, std::string_view redisKey, std::string_view windowMs) {
        const std::array<std::string_view, 1> keys{ redisKey };
        const std::array<std::string_view, 1> args{ windowMs };
        static const ruvia::redis_script increment{ entities::kIncrementRateLimitScript };
        const auto reply = co_await ruvia::redis(context).eval_script(increment, keys, args);
        if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() < 1) {
            throw std::runtime_error("invalid rate limit increment");
        }
        co_return reply.integer();
    }

    static ruvia::task<std::int64_t> failure(ruvia::context& context, std::string_view scope) {
        const auto key = entities::LoginFailureCounter::key(scope);
        co_return co_await incrementKey(context, key, windowMilliseconds);
    }

    static ruvia::task<void> clear(ruvia::context& context, std::string_view scope) {
        (void)co_await ruvia::redis(context).del(entities::LoginFailureCounter::key(scope));
    }
};

std::string fixedGrantActions(std::initializer_list<std::string_view> actions) {
    ruvia::model_array<ruvia::model_string> list;
    list.reserve(actions.size());
    for (const auto action : actions) {
        list.emplace_back(action);
    }
    return ruvia::to_json(list);
}

using Revocation = service::system::entities::OutboxEventEntity;

Revocation sessionRevocation(service::common::UuidV7State& state, std::string_view id) {
    Revocation event;
    event.set<"id">(service::infra::nextUuidV7(state));
    event.set<"event_type">(service::message::live::kAuthRevoked);
    event.set<"aggregate_type">("session");
    event.set<"aggregate_id">(id);
    event.set<"action">("revoke");
    event.set<"schema_version">(1);
    return event;
}

ruvia::task<bool> revokeSession(ruvia::db_transaction& tx, service::common::UuidV7State& state, const JwtPayload& payload) {
    using Session = entities::AuthSessionEntity;
    auto revoke = tx.repository<Session>().update_builder();
    revoke.set(Session::column<"revoked_at">().set_now())
        .set(Session::column<"updated_at">().set_now())
        .where(Session::column<"id">() == payload.sessionId && Session::column<"user_id">() == payload.userId && Session::column<"revoked_at">().is_null());
    if ((co_await revoke.execute()).affected_rows() == 0) {
        co_return false;
    }
    const auto event = sessionRevocation(state, payload.sessionId);
    (void)co_await tx.repository<Revocation>().insert(event);
    co_return true;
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

template <typename Database>
ruvia::task<AclActor> loadActorImpl(Database database, std::string_view userId) {
    service::common::requireUuid(service::common::kUnauthorizedErrorCode, userId, "未登录");
    auto access = co_await role::RoleService::authority(database, userId, role::RoleService::Scope::Resource);
    co_return AclActor{ std::string(userId), std::move(access.departmentId), std::move(access.departmentPath), access.allows("*") };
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
    auto query = database.template repository<entities::ResourceGrantEntity>().query_builder("allowed");
    query.with("allowed", ResourceAcl::accessibleIdsQuery(actor, resourceType, requiredAction)).from_cte("allowed").select({ { "id", ruvia::db_expr::table_column("allowed", "resource_id") } }).where(ruvia::db_expr::table_column("allowed", "resource_id") == ruvia::db_expr::value(resourceId));
    co_return co_await query.get_exists();
}

template <typename Database>
ruvia::task<AuthUserInfoDto> buildUser(
    Database& database,
    std::string_view userId,
    std::string_view username,
    std::string_view nickname,
    std::string_view status
) {
    AuthUserInfoDto user;
    user.set<"id">(userId).set<"username">(username).set<"nickname">(nickname).set<"status">(status);

    const auto authority = co_await role::RoleService::authority(database, userId, role::RoleService::Scope::Active, &user.ensure<"roles">());
    auto& permissionItems = user.ensure<"permissions">();
    for (const auto& permission : authority.permissions) {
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
    if (cache && cache->isKnownRevoked(check.sessionId, check.authEpoch)) {
        service::common::fail(service::common::kTokenInvalidErrorCode, "Token 已失效", 401);
    }
    using Session = entities::AuthSessionEntity;
    auto query = database.repository<Session>().query_builder("s");
    const auto expires = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, Session::column<"expires_at">("s").to_expr());
    const auto now = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp());
    const auto remaining = ruvia::db_expr::call("floor", { (expires - now) * sql::integer(1000) }).cast(ruvia::db_data_type::big_int);
    query.select({ { "remaining_ms", remaining } })
        .inner_join(identity::sessionOwnerQuery(check.userId, check.tokenVersion), "u", ruvia::db_expr::table_column("u", "id") == Session::column<"user_id">("s").to_expr())
        .where(Session::column<"id">("s").to_expr() == sql::uuid(check.sessionId))
        .and_where(Session::column<"revoked_at">("s").is_null())
        .and_where(Session::column<"token_version">("s") == check.tokenVersion);
    for (;;) {
        const auto verification = cache ? cache->beginVerification() : AuthSessionCache::Verification{};
        const auto started = std::chrono::steady_clock::now();
        const auto ttl = co_await query.get_scalar<std::int64_t>();
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);
        if (!ttl || *ttl <= elapsed.count() || (check.expiresAt && std::chrono::system_clock::now() >= *check.expiresAt) ||
            (cache && cache->isKnownRevoked(check.sessionId, verification.authEpoch))) {
            service::common::fail(service::common::kTokenInvalidErrorCode, "Token 已失效", 401);
        }
        if (!cache || !cache->needsRecheck(verification)) {
            check.authEpoch = verification.authEpoch;
            co_return;
        }
        // A gap, legacy event or tombstone reclamation crossed this read.
        // Do not accept its pre-invalidation snapshot.
    }
}

ruvia::task<AuthUserInfoDto> currentWithDb(ruvia::db_executor database, std::string_view userId) {
    const auto user = co_await identity::account(database, userId);
    if (!user) {
        service::common::fail(11008, "用户不存在", 404);
    }
    if (user->status != "enabled") {
        service::common::fail(11002, "用户已被禁用", 403);
    }
    co_return co_await buildUser(database, user->id, user->username, user->nickname, user->status);
}

} // namespace

ruvia::db_predicate ResourceAcl::actionsMatchExpr(const ruvia::db_expr& actionsCol, std::string_view requiredAction) {
    if (!isSupportedAction(requiredAction)) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无效的授权动作", 403);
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

ruvia::task<AclActor> ResourceAcl::loadActor(ruvia::db_executor database, std::string_view userId) {
    return loadActorImpl<ruvia::db_executor>(std::move(database), userId);
}

ruvia::task<AclActor> ResourceAcl::loadActor(ruvia::db_transaction& transaction, std::string_view userId) {
    return loadActorImpl<ruvia::db_transaction&>(transaction, userId);
}

ruvia::db_query ResourceAcl::matchingGrants(std::string_view userId, std::string_view departmentPath, std::string_view resourceType) {
    using Grant = entities::ResourceGrantEntity;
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
    using Grant = entities::ResourceGrantEntity;
    auto ids = matchingGrants(actor.userId, actor.departmentPath, resourceType);
    ids.select(sql::text(Grant::column<"resource_id">("g").to_expr()).as("resource_id"))
        .and_where(actionsMatchExpr(Grant::column<"actions">("g").to_expr(), requiredAction));
    return ids;
}

ruvia::task<std::unordered_set<std::string>> ResourceAcl::accessibleIds(ruvia::db_executor database, const AclActor& actor, std::string_view resourceType, std::string_view requiredAction) {
    auto query = database.repository<entities::ResourceGrantEntity>().query_builder("allowed");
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

ruvia::db_query ResourceAcl::shareTargets(const ruvia::db_query& owner) {
    auto targets = identity::shareUsersQuery(owner);
    targets.combine(ruvia::db_set_operation::union_all, dept::DeptService::shareDepartmentsQuery());
    return targets;
}

ruvia::db_query ResourceAcl::shares(std::string_view resourceType) {
    using Grant = entities::ResourceGrantEntity;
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
    using Grant = entities::ResourceGrantEntity;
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
        if (!co_await identity::userExists(ruvia::db(c), subjectId)) {
            service::common::fail(12001, "目标用户不存在", 404);
        }
    } else {
        if (!co_await dept::DeptService::exists(ruvia::db(c), subjectId)) {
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
    common::changed(c, message::live::topic::kAuth);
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
    if ((co_await removeBuilder.execute()).affected_rows() != 0) {
        common::changed(c, message::live::topic::kAuth);
    }
}

ruvia::task<std::vector<std::string>> AuthService::revokeUserSessions(ruvia::db_transaction& tx, service::common::UuidV7State& state, std::string_view userId) {
    // The caller holds the account lock shared by login/refresh. RETURNING
    // identifies exactly the sessions this transaction revoked, even if a
    // logout raced it. A later login can never be a target of an outbox retry.
    using Session = entities::AuthSessionEntity;
    auto revoke = tx.repository<Session>().update_builder();
    revoke.set(Session::column<"revoked_at">().set_now())
        .set(Session::column<"updated_at">().set_now())
        .where(Session::column<"user_id">() == userId && Session::column<"revoked_at">().is_null())
        .returning({ { "id", sql::text(Session::column<"id">().to_expr()) } });
    auto ids = co_await revoke.get_scalars<std::string>();
    constexpr std::size_t batchSize = 512;
    std::vector<Revocation> events;
    events.reserve((std::min)(ids.size(), batchSize));
    for (const auto& id : ids) {
        events.push_back(sessionRevocation(state, id));
        if (events.size() == batchSize) {
            (void)co_await tx.repository<Revocation>().insert(events);
            events.clear();
        }
    }
    if (!events.empty()) {
        (void)co_await tx.repository<Revocation>().insert(events);
    }
    co_return ids;
}

void AuthService::invalidateLocal(ruvia::context& c, std::span<const std::string> sessionIds) {
    if (const auto cache = sessionCache(c)) {
        for (const auto& id : sessionIds) {
            cache->applyRevocation("session", id);
        }
    }
}

bool AuthService::isCachedSessionRevoked(ruvia::context& c, const service::middleware::AuthenticatedUser& user) {
    if (const auto cache = sessionCache(c)) {
        return cache->isKnownRevoked(user.sessionId, user.authEpoch);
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
        const auto authority = co_await role::RoleService::authority(db(c), userId);
        co_return authority.allows(permission);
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

    auto user = co_await identity::loginCredentials(ruvia::db(c), username);
    if (!user || !(co_await service::infra::comparePasswordAsync(c.worker(), password, std::move(user->passwordHash), c.stop_token()))) {
        const auto ipFailures = co_await LoginRateLimiter::failure(c, ipScope);
        const auto pairFailures = co_await LoginRateLimiter::failure(c, pairScope);
        const auto remaining = (std::min)(LoginRateLimiter::ipLimit - ipFailures, LoginRateLimiter::limit - pairFailures);
        const auto message = remaining > 0 ? "用户名或密码错误，还剩 " +
                std::to_string(remaining) + " 次尝试机会"
                                           : "登录失败次数过多，请 15 分钟后再试";
        if (remaining > 0) {
            service::common::fail(kInvalidCredentialsErrorCode, message, 401);
        }
        service::common::fail(kLoginRateLimitedErrorCode, message, 429);
    }

    if (!user->enabled) {
        service::common::fail(11002, "用户已被禁用", 403);
    }
    co_await LoginRateLimiter::clear(c, pairScope);

    const auto& userId = user->id;
    const auto tokenVersion = user->tokenVersion;
    const auto sessionId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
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
    co_return co_await ruvia::db(c).in_transaction([&userId, tokenVersion, &cols, &values, &accessToken, &refreshToken](ruvia::db_transaction& tx) -> ruvia::task<LoginResultDto> {
        const auto owner = co_await identity::lockSessionOwner(tx, userId, tokenVersion);
        if (!owner) {
            service::common::fail(kInvalidCredentialsErrorCode, "用户名或密码错误", 401);
        }
        auto insertSession = tx.repository<Session>().insert_builder();
        insertSession.insert_from(cols, values.query());
        (void)co_await insertSession.execute();
        LoginResultDto result;
        result.set<"token">(accessToken).set<"refreshToken">(refreshToken).set<"user">(co_await buildUser(tx, owner->id, owner->username, owner->nickname, owner->status));
        co_return result;
    });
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
    } catch (const JwtInvalidError&) {
        verifiedToken = false;
    } catch (const JwtExpiredError&) {
        verifiedToken = false;
    }
    if (!verifiedToken) {
        (void)co_await LoginRateLimiter::incrementKey(c, rateKey, LoginRateLimiter::refreshWindowMilliseconds);
        service::common::fail(service::common::kTokenInvalidErrorCode, "刷新令牌无效", 401);
    }

    const auto presentedHash = service::utils::sha256Hex(rawToken);
    using Session = entities::AuthSessionEntity;
    using Type = ruvia::db_data_type;

    enum class RefreshFailure { Missing,
                                Invalid,
                                Conflict };
    using RefreshResult = std::variant<LoginResultDto, RefreshFailure>;

    // Return rejections rather than throwing so any revocation commits before the 401.
    bool revoked = false;
    auto rotation = co_await infra::database::commitAndNotify(infra::database::onRow<Session>(c, payload.sessionId), [&c, &payload, &presentedHash, &revoked](ruvia::db_transaction& tx) -> ruvia::task<RefreshResult> {
        const auto user = co_await identity::lockSessionOwner(tx, payload.userId, payload.tokenVersion);
        auto sessionBuilder = tx.repository<Session>().query_builder("s");
        sessionBuilder.select({
                                  { "user_id", Session::column<"user_id">("s").to_expr().cast(Type::text) },
                                  Session::column<"refresh_token_hash">("s").select(),
                                  Session::column<"token_version">("s").select(),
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

        const bool hashMatches = ruvia::constant_time_bytes_equal(std::as_bytes(std::span(storedHash)), std::as_bytes(std::span(presentedHash)));
        if (isRevoked || isExpired || !user || sessionUserId != payload.userId || session->get<"token_version">() != payload.tokenVersion || !hashMatches) {
            revoked = co_await revokeSession(tx, c.worker_state<service::common::UuidV7State>(), payload);
            co_return RefreshFailure::Invalid;
        }

        JwtPayload next{ user->id, user->username, {}, payload.sessionId, user->tokenVersion };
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
            revoked = co_await revokeSession(tx, c.worker_state<service::common::UuidV7State>(), payload);
            co_return RefreshFailure::Conflict;
        }
        LoginResultDto result;
        result.set<"token">(std::move(nextAccess)).set<"refreshToken">(std::move(nextRefresh)).set<"user">(co_await buildUser(tx, user->id, user->username, user->nickname, user->status));
        co_return result;
    },
                                                              [&](const RefreshResult&) {
                                                                  if (revoked) {
                                                                      common::outboxReady(c);
                                                                  }
                                                              });

    if (const auto* failure = std::get_if<RefreshFailure>(&rotation)) {
        std::string_view message = "刷新令牌无效";
        if (*failure != RefreshFailure::Missing) {
            invalidateLocal(c, { &payload.sessionId, 1 });
            message = *failure == RefreshFailure::Conflict ? "刷新令牌并发冲突，会话已注销" : "刷新令牌无效或已失效";
        }
        (void)co_await LoginRateLimiter::incrementKey(c, rateKey, LoginRateLimiter::refreshWindowMilliseconds);
        service::common::fail(service::common::kTokenInvalidErrorCode, message, 401);
    }

    co_return std::get<LoginResultDto>(std::move(rotation));
}

ruvia::task<void> AuthService::logout(ruvia::context& c) {
    const auto token = ruvia::extract_bearer_token(service::middleware::authorizationHeader(c));
    if (!token) {
        co_return;
    }
    JwtPayload payload;
    try {
        payload = AuthTokenService::verifyAccessToken(c, *token);
    } catch (const JwtExpiredError&) {
        co_return;
    } catch (const JwtInvalidError&) {
        co_return;
    }
    (void)co_await infra::database::commitAndNotify(
        infra::database::onRow<entities::AuthSessionEntity>(c, payload.sessionId),
        [&c, &payload](ruvia::db_transaction& tx) {
            return revokeSession(tx, c.worker_state<service::common::UuidV7State>(), payload);
        },
        [&](bool revoked) {
            if (revoked) {
                common::outboxReady(c);
            }
        }
    );
    invalidateLocal(c, { &payload.sessionId, 1 });
}

ruvia::task<AuthUserInfoDto> AuthService::current(ruvia::context& c, std::string_view userId) {
    return currentWithDb(ruvia::db(c), userId);
}

ruvia::task<AuthUserInfoDto> AuthService::current(service::middleware::RequestContext& c, std::string_view userId) {
    return currentWithDb(db(c), userId);
}
} // namespace service::auth
