#include "service/modules/device/share/share.service.h"

#include <array>
#include <cstdint>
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
#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/entities/device.entity.h"
#include "service/infra/database/commit.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/system/audit/audit.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/identity/identity.service.h"

namespace service::device {

namespace {

namespace sql = service::common::database;

RUVIA_MODEL(ShareAuditDetails, RUVIA_REQUIRED_FIELD(share_count, std::uint64_t));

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
        query.join(ruvia::db_join_type::inner, inherited ? "ancestor_group" : service::entities::DeviceGroupEntity::table_name(), "source_group", sql::text(ruvia::db_expr::table_column("source_group", "id")) == field("resource_id"));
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
    result.reserve(rows.size());
    for (const auto& row : rows) {
        result.push_back(ruvia::from_entity<DeviceShareItemDto>(row));
    }
    return result;
}

ruvia::task<ruvia::model_boxed_array<DeviceShareTargetDto>> loadShareTargets(service::middleware::RequestContext& c, const ruvia::db_query& owner) {
    auto users = auth::ResourceAcl::shareTargets(owner);
    const std::array<ruvia::borrowed_text, 3> sourceColumns{ { "subject_type", "subject_id", "subject_name" } };
    auto queryBuilder = db(c).repository<service::entities::DeviceEntity>().query_builder("share_target");
    queryBuilder.with("share_target", users, { .columns_ = sourceColumns })
        .select({ { "subject_type", ruvia::db_expr::table_column("share_target", "subject_type") }, { "subject_id", ruvia::db_expr::table_column("share_target", "subject_id") }, { "subject_name", ruvia::db_expr::table_column("share_target", "subject_name") } })
        .from_cte("share_target")
        .order_by(ruvia::db_expr::table_column("share_target", kSubjectTypeColumn))
        .add_order_by(ruvia::db_expr::table_column("share_target", kSubjectNameColumn))
        .add_order_by(ruvia::db_expr::table_column("share_target", kSubjectIdColumn));
    const auto rows = co_await queryBuilder.get_many<entities::DeviceShareTarget>();
    ruvia::model_boxed_array<DeviceShareTargetDto> result{};
    result.reserve(rows.size());
    for (const auto& row : rows) {
        result.push_back(ruvia::from_entity<DeviceShareTargetDto>(row));
    }
    co_return result;
}

service::common::Result<std::vector<auth::ResourceAcl::Share>> normalizeShares(const ReplaceDeviceSharesBody& body) {
    std::vector<auth::ResourceAcl::Share> shares;
    shares.reserve(body.get<"shares">().size());
    std::set<std::string, std::less<>> uniqueSubjects;
    for (const auto& item : body.get<"shares">()) {
        if (!item.get<"subjectType">() || !item.get<"subjectId">() || !item.get<"accessLevel">()) {
            return service::common::err(18010, "分享对象参数不完整", 400);
        }
        auth::ResourceAcl::Share share{ std::string(item.get<"subjectType">()->view()),
                                        std::string(item.get<"subjectId">()->view()),
                                        std::string(item.get<"accessLevel">()->view()) };
        if (share.subjectType != "user" && share.subjectType != "department") {
            return service::common::err(18010, "分享对象类型无效", 400);
        }
        const auto subject = ruvia::uuid::try_parse(share.subjectId);
        if (!subject) {
            return service::common::err(18010, "分享对象 ID 必须是 UUID", 400);
        }
        share.subjectId = subject->to_string();
        if (share.accessLevel != "view" && share.accessLevel != "operate") {
            return service::common::err(18010, "设备访问级别无效", 400);
        }
        if (!uniqueSubjects.emplace(share.subjectType + ":" + share.subjectId).second) {
            return service::common::err(18010, "分享对象不能重复", 400);
        }
        shares.emplace_back(std::move(share));
    }
    return shares;
}

ruvia::task<service::common::Result<void>> validateShareTargets(ruvia::db_transaction& transaction, const std::vector<auth::ResourceAcl::Share>& shares, std::string_view ownerId) {
    for (const auto& share : shares) {
        if (share.subjectType == "user") {
            if (share.subjectId == ownerId) {
                co_return service::common::err(18010, "不能向资源所有者重复授权", 400);
            }
            if (!co_await identity::enabledUserExists(transaction, share.subjectId)) {
                co_return service::common::err(18010, "包含不存在或已禁用的用户", 400);
            }
        } else {
            if (!co_await dept::DeptService::enabled(transaction, share.subjectId)) {
                co_return service::common::err(18010, "包含不存在或已禁用的部门", 400);
            }
        }
    }
    co_return service::common::Result<void>{};
}

ruvia::task<bool> replaceResourceShares(
    ruvia::db_transaction& transaction,
    service::common::UuidV7State& uuidState,
    std::string_view resourceType,
    std::string_view resourceId,
    std::string_view actorUserId,
    std::string_view auditAction,
    const std::vector<auth::ResourceAcl::Share>& shares
) {
    const bool changed = co_await auth::ResourceAcl::replaceShares(transaction, uuidState, resourceType, resourceId, actorUserId, shares);
    ShareAuditDetails audit{};
    audit.set<"share_count">(shares.size());
    const auto details = ruvia::to_json(audit);
    co_await service::audit::recordSuccess(transaction, uuidState, actorUserId, auditAction, resourceType, resourceId, details);
    co_return changed;
}

} // namespace

ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceShareItemDto>>> DeviceShareService::list(service::middleware::RequestContext& c, std::string_view deviceId) {
    if (auto access = co_await DeviceAccessService::require(c, deviceId, DeviceAccessLevel::owner); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    ruvia::db_query currentDevice;
    currentDevice.select(ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"group_id">()))
        .from(service::entities::DeviceEntity::table_name())
        .where(ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId));
    ruvia::db_query ancestor;
    ruvia::db_query ancestorRecursive;
    ancestor.select({ service::entities::DeviceGroupEntity::column<"id">("device_group").to_expr(), service::entities::DeviceGroupEntity::column<"parent_id">("device_group").to_expr(), service::entities::DeviceGroupEntity::column<"name">("device_group").to_expr() })
        .from(service::entities::DeviceGroupEntity::table_name(), "device_group")
        .join(ruvia::db_join_type::inner, "current_device", "current_device", service::entities::DeviceEntity::column<"group_id">("current_device") == service::entities::DeviceGroupEntity::column<"id">("device_group"))
        .where(service::entities::DeviceGroupEntity::column<"deleted_at">("device_group").is_null());
    ancestorRecursive
        .select({ service::entities::DeviceGroupEntity::column<"id">("parent").to_expr(), service::entities::DeviceGroupEntity::column<"parent_id">("parent").to_expr(), service::entities::DeviceGroupEntity::column<"name">("parent").to_expr() })
        .from(service::entities::DeviceGroupEntity::table_name(), "parent")
        .join(ruvia::db_join_type::inner, "ancestor_group", "child", service::entities::DeviceGroupEntity::column<"parent_id">("child") == service::entities::DeviceGroupEntity::column<"id">("parent"))
        .where(service::entities::DeviceGroupEntity::column<"deleted_at">("parent").is_null());
    ancestor.combine(ruvia::db_set_operation::union_all, ancestorRecursive);

    auto direct = shareRows("device", false);
    direct.where(ruvia::db_expr::table_column("s", "resource_id") == sql::text(sql::uuid(deviceId)));
    direct.combine(ruvia::db_set_operation::union_all, shareRows("device_group", true));
    auto queryBuilder = db(c).repository<service::entities::DeviceEntity>().query_builder("device_share");
    const std::array<ruvia::borrowed_text, 3> columns{ { "id", "parent_id", "name" } };
    queryBuilder.with("current_device", currentDevice).with("ancestor_group", ancestor, { .recursive_ = true, .columns_ = columns });
    selectShares(queryBuilder, direct);
    co_return shareItems(co_await queryBuilder.get_many<entities::DeviceShare>());
}

ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceShareTargetDto>>> DeviceShareService::targets(service::middleware::RequestContext& c, std::string_view deviceId) {
    if (auto access = co_await DeviceAccessService::require(c, deviceId, DeviceAccessLevel::owner); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    ruvia::db_query owner;
    owner.select(ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"created_by">()))
        .from(service::entities::DeviceEntity::table_name())
        .where(ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId))
        .limit(1);
    co_return co_await loadShareTargets(c, owner);
}

ruvia::task<service::common::Result<void>> DeviceShareService::replace(service::middleware::RequestContext& c, std::string_view deviceId, const ReplaceDeviceSharesBody& body) {
    if (auto access = co_await DeviceAccessService::require(c, deviceId, DeviceAccessLevel::owner); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    auto shares = normalizeShares(body);
    if (!shares) {
        co_return service::common::err(std::move(shares.error()));
    }

    const auto replaced = co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::DeviceEntity>(c, deviceId), [&c, deviceId, &shares](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<bool>> {
        auto deviceQueryBuilder = transaction.repository<service::entities::DeviceEntity>().query_builder();
        deviceQueryBuilder.select({ { "created_by", sql::text(ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId)) && ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto ownerId = co_await deviceQueryBuilder.get_scalar<std::string>();
        if (!ownerId) {
            co_return service::common::err(18001, "设备不存在", 404);
        }
        if (auto valid = co_await validateShareTargets(transaction, *shares, *ownerId); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        co_return co_await replaceResourceShares(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            "device",
            ruvia::uuid::try_parse(deviceId).value().to_string(),
            c.userId,
            "device.share.replace",
            *shares
        );
    },
                                                                    [&c](bool changed) {
                                                                        if (changed) {
                                                                            common::changed(c, message::live::topic::kAuth);
                                                                        }
                                                                    });
    if (!replaced) {
        co_return service::common::err(replaced.error());
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceShareItemDto>>> DeviceShareService::listGroup(service::middleware::RequestContext& c, std::string_view groupId) {
    if (auto owned = co_await DeviceAccessService::requireGroupOwner(c, groupId); !owned) {
        co_return service::common::err(std::move(owned.error()));
    }
    auto direct = shareRows("device_group", false);
    direct.where(ruvia::db_expr::table_column("s", "resource_id") == sql::text(sql::uuid(groupId)));
    auto queryBuilder = db(c).repository<service::entities::DeviceGroupEntity>().query_builder("device_share");
    selectShares(queryBuilder, direct);
    co_return shareItems(co_await queryBuilder.get_many<entities::DeviceShare>());
}

ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceShareTargetDto>>> DeviceShareService::groupTargets(service::middleware::RequestContext& c, std::string_view groupId) {
    if (auto owned = co_await DeviceAccessService::requireGroupOwner(c, groupId); !owned) {
        co_return service::common::err(std::move(owned.error()));
    }
    ruvia::db_query owner;
    owner.select(ruvia::db_expr::column(service::entities::DeviceGroupEntity::column_name<"created_by">()))
        .from(service::entities::DeviceGroupEntity::table_name())
        .where(ruvia::db_expr::column(service::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(groupId))
        .limit(1);
    co_return co_await loadShareTargets(c, owner);
}

ruvia::task<service::common::Result<void>> DeviceShareService::replaceGroup(service::middleware::RequestContext& c, std::string_view groupId, const ReplaceDeviceSharesBody& body) {
    if (auto owned = co_await DeviceAccessService::requireGroupOwner(c, groupId); !owned) {
        co_return service::common::err(std::move(owned.error()));
    }
    auto shares = normalizeShares(body);
    if (!shares) {
        co_return service::common::err(std::move(shares.error()));
    }
    const auto replaced = co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::DeviceGroupEntity>(c, groupId), [&c, groupId, &shares](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<bool>> {
        auto groupQueryBuilder = transaction.repository<service::entities::DeviceGroupEntity>().query_builder();
        groupQueryBuilder.select({ { "created_by", sql::text(ruvia::db_expr::column(service::entities::DeviceGroupEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(service::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(groupId)) && ruvia::db_expr::column(service::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto ownerId = co_await groupQueryBuilder.get_scalar<std::string>();
        if (!ownerId) {
            co_return service::common::err(18007, "设备分组不存在", 404);
        }
        if (auto valid = co_await validateShareTargets(transaction, *shares, *ownerId); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        co_return co_await replaceResourceShares(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            "device_group",
            ruvia::uuid::try_parse(groupId).value().to_string(),
            c.userId,
            "device_group.share.replace",
            *shares
        );
    },
                                                                    [&c](bool changed) {
                                                                        if (changed) {
                                                                            common::changed(c, message::live::topic::kAuth);
                                                                        }
                                                                    });
    if (!replaced) {
        co_return service::common::err(replaced.error());
    }
    co_return service::common::Result<void>{};
}

} // namespace service::device
