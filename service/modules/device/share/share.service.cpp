#include "service/modules/device/share/share.service.h"

#include <array>
#include <functional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/system/audit/audit.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/modules/system/outbox/outbox.service.h"

namespace service::device {

namespace {

namespace sql = service::common::database;

constexpr std::string_view kSubjectTypeColumn = "subject_type";
constexpr std::string_view kSubjectIdColumn = "subject_id";
constexpr std::string_view kSubjectNameColumn = "subject_name";
constexpr std::string_view kInheritedColumn = "inherited";

ruvia::db_query shareRows(std::string_view resourceType, bool inherited) {
    const auto field = [](std::string_view name) {
        return ruvia::db_expr::table_column("s", name);
    };
    const bool group = resourceType == "device_group";
    ruvia::db_query query;
    query.select({ field("id"), field("subject_type"), field("subject_id"), field("subject_name"), field("access_level"), sql::text(group ? "group" : "device"), group ? sql::text(ruvia::db_expr::table_column("source_group", "id")) : sql::text(""), group ? ruvia::db_expr::table_column("source_group", "name") : sql::text(""), sql::boolean(inherited), field("created_at"), field("updated_at") })
        .from(auth::ResourceAcl::shares(resourceType), "s");
    if (group) {
        query.join(ruvia::db_join_type::inner, inherited ? "ancestor_group" : entities::DeviceGroupEntity::table_name(), "source_group", sql::text(ruvia::db_expr::table_column("source_group", "id")) == field("resource_id"));
    }
    return query;
}

void selectShares(auto& queryBuilder, const ruvia::db_query& shares) {
    const std::array<ruvia::borrowed_text, 11> columns{ { "id", "subject_type", "subject_id", "subject_name", "access_level", "source_type", "source_group_id", "source_group_name", "inherited", "created_at", "updated_at" } };
    queryBuilder.with("device_share", shares, { .columns_ = columns });
    queryBuilder.select({ { "id", ruvia::db_expr::table_column("device_share", "id") }, { "subject_type", ruvia::db_expr::table_column("device_share", "subject_type") }, { "subject_id", ruvia::db_expr::table_column("device_share", "subject_id") }, { "subject_name", ruvia::db_expr::table_column("device_share", "subject_name") }, { "access_level", ruvia::db_expr::table_column("device_share", "access_level") }, { "source_type", ruvia::db_expr::table_column("device_share", "source_type") }, { "source_group_id", ruvia::db_expr::table_column("device_share", "source_group_id") }, { "source_group_name", ruvia::db_expr::table_column("device_share", "source_group_name") }, { "inherited", ruvia::db_expr::table_column("device_share", "inherited") }, { "created_at", ruvia::db_expr::table_column("device_share", "created_at") }, { "updated_at", ruvia::db_expr::table_column("device_share", "updated_at") } }).from_cte("device_share").order_by(ruvia::db_expr::table_column("device_share", kSubjectTypeColumn)).add_order_by(ruvia::db_expr::table_column("device_share", kSubjectNameColumn)).add_order_by(ruvia::db_expr::table_column("device_share", kInheritedColumn)).add_order_by(ruvia::db_expr::table_column("device_share", "id"));
}

ruvia::model_boxed_array<DeviceShareItemDto> shareItems(const ruvia::entity_rows<entities::DeviceShare>& rows) {
    ruvia::model_boxed_array<DeviceShareItemDto> result{};
    for (const auto& row : rows) {
        result.emplace_back().set<"id">(row.get<"id">()).set<"subjectType">(row.get<"subject_type">()).set<"subjectId">(row.get<"subject_id">()).set<"subjectName">(row.get<"subject_name">()).set<"accessLevel">(row.get<"access_level">()).set<"sourceType">(row.get<"source_type">()).set<"sourceGroupId">(row.get<"source_group_id">()).set<"sourceGroupName">(row.get<"source_group_name">()).set<"inherited">(row.get<"inherited">()).set<"createdAt">(row.get<"created_at">()).set<"updatedAt">(row.get<"updated_at">());
    }
    return result;
}

ruvia::task<ruvia::model_boxed_array<DeviceShareTargetDto>> loadShareTargets(service::middleware::RequestContext& c, const ruvia::db_query& owner) {
    auto users = auth::ResourceAcl::shareTargets(owner);
    const std::array<ruvia::borrowed_text, 3> sourceColumns{ { "subject_type", "subject_id", "subject_name" } };
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("share_target");
    queryBuilder.with("share_target", users, { .columns_ = sourceColumns })
        .select({ { "subject_type", ruvia::db_expr::table_column("share_target", "subject_type") }, { "subject_id", ruvia::db_expr::table_column("share_target", "subject_id") }, { "subject_name", ruvia::db_expr::table_column("share_target", "subject_name") } })
        .from_cte("share_target")
        .order_by(ruvia::db_expr::table_column("share_target", kSubjectTypeColumn))
        .add_order_by(ruvia::db_expr::table_column("share_target", kSubjectNameColumn))
        .add_order_by(ruvia::db_expr::table_column("share_target", kSubjectIdColumn));
    const auto rows = co_await queryBuilder.get_many<entities::DeviceShareTarget>();
    ruvia::model_boxed_array<DeviceShareTargetDto> result{};
    for (const auto& row : rows) {
        result.emplace_back().set<"subjectType">(row.get<"subject_type">()).set<"subjectId">(row.get<"subject_id">()).set<"subjectName">(row.get<"subject_name">());
    }
    co_return result;
}

std::vector<auth::ResourceAcl::Share> normalizeShares(const ReplaceDeviceSharesBody& body) {
    std::vector<auth::ResourceAcl::Share> shares;
    shares.reserve(body.get<"shares">().size());
    std::set<std::string, std::less<>> uniqueSubjects;
    for (const auto& item : body.get<"shares">()) {
        if (!item.get<"subjectType">() || !item.get<"subjectId">() || !item.get<"accessLevel">()) {
            service::common::fail(18010, "分享对象参数不完整", 400);
        }
        auth::ResourceAcl::Share share{ std::string(item.get<"subjectType">()->view()),
                                        std::string(item.get<"subjectId">()->view()),
                                        std::string(item.get<"accessLevel">()->view()) };
        if (share.subjectType != "user" && share.subjectType != "department") {
            service::common::fail(18010, "分享对象类型无效", 400);
        }
        if (!ruvia::uuid::try_parse(share.subjectId)) {
            service::common::fail(18010, "分享对象 ID 必须是 UUID", 400);
        }
        if (share.accessLevel != "view" && share.accessLevel != "operate") {
            service::common::fail(18010, "设备访问级别无效", 400);
        }
        if (!uniqueSubjects.emplace(share.subjectType + ":" + share.subjectId).second) {
            service::common::fail(18010, "分享对象不能重复", 400);
        }
        shares.emplace_back(std::move(share));
    }
    return shares;
}

ruvia::task<void> validateShareTargets(ruvia::db_transaction& transaction, const std::vector<auth::ResourceAcl::Share>& shares, std::string_view ownerId) {
    for (const auto& share : shares) {
        if (share.subjectType == "user") {
            if (share.subjectId == ownerId) {
                service::common::fail(18010, "不能向资源所有者重复授权", 400);
            }
            if (!co_await identity::enabledUserExists(transaction, share.subjectId)) {
                service::common::fail(18010, "包含不存在或已禁用的用户", 400);
            }
        } else {
            if (!co_await dept::DeptService::enabled(transaction, share.subjectId)) {
                service::common::fail(18010, "包含不存在或已禁用的部门", 400);
            }
        }
    }
}

ruvia::task<void> replaceResourceShares(
    ruvia::db_transaction& transaction,
    service::common::UuidV7State& uuidState,
    std::string_view resourceType,
    std::string_view resourceId,
    std::string_view actorUserId,
    std::string_view auditAction,
    const std::vector<auth::ResourceAcl::Share>& shares
) {
    co_await auth::ResourceAcl::replaceShares(transaction, uuidState, resourceType, resourceId, actorUserId, shares);
    const auto details = "{\"share_count\":" + std::to_string(shares.size()) + "}";
    co_await service::audit::recordSuccess(transaction, uuidState, actorUserId, auditAction, resourceType, resourceId, details);
}

} // namespace

ruvia::task<ruvia::model_boxed_array<DeviceShareItemDto>> DeviceShareService::list(service::middleware::RequestContext& c, std::string_view deviceId) {
    (void)co_await DeviceAccessService::require(c, deviceId, DeviceAccessLevel::owner, c.userId);
    ruvia::db_query currentDevice;
    currentDevice.select(ruvia::db_expr::column(entities::DeviceEntity::column_name<"group_id">()))
        .from(entities::DeviceEntity::table_name())
        .where(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId));
    ruvia::db_query ancestor;
    ruvia::db_query ancestorRecursive;
    ancestor.select({ entities::DeviceGroupEntity::column<"id">("device_group").to_expr(), entities::DeviceGroupEntity::column<"parent_id">("device_group").to_expr(), entities::DeviceGroupEntity::column<"name">("device_group").to_expr() })
        .from(entities::DeviceGroupEntity::table_name(), "device_group")
        .join(ruvia::db_join_type::inner, "current_device", "current_device", entities::DeviceEntity::column<"group_id">("current_device") == entities::DeviceGroupEntity::column<"id">("device_group"))
        .where(entities::DeviceGroupEntity::column<"deleted_at">("device_group").is_null());
    ancestorRecursive
        .select({ entities::DeviceGroupEntity::column<"id">("parent").to_expr(), entities::DeviceGroupEntity::column<"parent_id">("parent").to_expr(), entities::DeviceGroupEntity::column<"name">("parent").to_expr() })
        .from(entities::DeviceGroupEntity::table_name(), "parent")
        .join(ruvia::db_join_type::inner, "ancestor_group", "child", entities::DeviceGroupEntity::column<"parent_id">("child") == entities::DeviceGroupEntity::column<"id">("parent"))
        .where(entities::DeviceGroupEntity::column<"deleted_at">("parent").is_null());
    ancestor.combine(ruvia::db_set_operation::union_all, ancestorRecursive);

    auto direct = shareRows("device", false);
    direct.where(ruvia::db_expr::table_column("s", "resource_id") == ruvia::db_expr::value(deviceId));
    direct.combine(ruvia::db_set_operation::union_all, shareRows("device_group", true));
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("device_share");
    const std::array<ruvia::borrowed_text, 3> columns{ { "id", "parent_id", "name" } };
    queryBuilder.with("current_device", currentDevice).with("ancestor_group", ancestor, { .recursive_ = true, .columns_ = columns });
    selectShares(queryBuilder, direct);
    co_return shareItems(co_await queryBuilder.get_many<entities::DeviceShare>());
}

ruvia::task<ruvia::model_boxed_array<DeviceShareTargetDto>> DeviceShareService::targets(service::middleware::RequestContext& c, std::string_view deviceId) {
    (void)co_await DeviceAccessService::require(c, deviceId, DeviceAccessLevel::owner, c.userId);
    ruvia::db_query owner;
    owner.select(ruvia::db_expr::column(entities::DeviceEntity::column_name<"created_by">()))
        .from(entities::DeviceEntity::table_name())
        .where(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId))
        .limit(1);
    co_return co_await loadShareTargets(c, owner);
}

ruvia::task<void> DeviceShareService::replace(service::middleware::RequestContext& c, std::string_view deviceId, const ReplaceDeviceSharesBody& body) {
    auto decision =
        co_await DeviceAccessService::require(c, deviceId, DeviceAccessLevel::owner, c.userId);
    auto shares = normalizeShares(body);

    co_await db(c).in_transaction([&c, deviceId, &decision, &shares](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto deviceQueryBuilder = transaction.repository<entities::DeviceEntity>().query_builder();
        deviceQueryBuilder.select({ { "created_by", sql::text(ruvia::db_expr::column(entities::DeviceEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId)) && ruvia::db_expr::column(entities::DeviceEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto ownerId = co_await deviceQueryBuilder.get_scalar<std::string>();
        if (!ownerId) {
            service::common::fail(18001, "设备不存在", 404);
        }
        co_await validateShareTargets(transaction, shares, *ownerId);
        co_await replaceResourceShares(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            "device",
            deviceId,
            decision.actor.userId,
            "device.share.replace",
            shares
        );
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<ruvia::model_boxed_array<DeviceShareItemDto>> DeviceShareService::listGroup(service::middleware::RequestContext& c, std::string_view groupId) {
    (void)co_await DeviceAccessService::requireGroupOwner(c, groupId, c.userId);
    auto direct = shareRows("device_group", false);
    direct.where(ruvia::db_expr::table_column("s", "resource_id") == ruvia::db_expr::value(groupId));
    auto queryBuilder = db(c).repository<entities::DeviceGroupEntity>().query_builder("device_share");
    selectShares(queryBuilder, direct);
    co_return shareItems(co_await queryBuilder.get_many<entities::DeviceShare>());
}

ruvia::task<ruvia::model_boxed_array<DeviceShareTargetDto>> DeviceShareService::groupTargets(service::middleware::RequestContext& c, std::string_view groupId) {
    (void)co_await DeviceAccessService::requireGroupOwner(c, groupId, c.userId);
    ruvia::db_query owner;
    owner.select(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"created_by">()))
        .from(entities::DeviceGroupEntity::table_name())
        .where(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(groupId))
        .limit(1);
    co_return co_await loadShareTargets(c, owner);
}

ruvia::task<void> DeviceShareService::replaceGroup(service::middleware::RequestContext& c, std::string_view groupId, const ReplaceDeviceSharesBody& body) {
    auto actor = co_await DeviceAccessService::requireGroupOwner(c, groupId, c.userId);
    auto shares = normalizeShares(body);
    co_await db(c).in_transaction([&c, groupId, &actor, &shares](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto groupQueryBuilder = transaction.repository<entities::DeviceGroupEntity>().query_builder();
        groupQueryBuilder.select({ { "created_by", sql::text(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(groupId)) && ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto ownerId = co_await groupQueryBuilder.get_scalar<std::string>();
        if (!ownerId) {
            service::common::fail(18007, "设备分组不存在", 404);
        }
        co_await validateShareTargets(transaction, shares, *ownerId);
        co_await replaceResourceShares(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            "device_group",
            groupId,
            actor.userId,
            "device_group.share.replace",
            shares
        );
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

} // namespace service::device
