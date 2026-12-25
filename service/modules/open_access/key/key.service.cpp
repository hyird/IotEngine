#include "service/modules/open_access/key/key.service.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <system_error>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/function_ref.h>
#include <ruvia/model_scalars.h>

#include "service/common/access/access.port.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/entities/device.entity.h"
#include "service/entities/open_access.entity.h"
#include "service/entities/outbox.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_scope_query.service.h"
#include "service/modules/open_access/authorization/authorization.internal.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/query/page.internal.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/crypto.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace sql = service::common::database;

namespace {

using Outbox = service::entities::OutboxEventEntity;
using KeyMutation = ruvia::task<service::common::Result<std::optional<std::string>>>;

// 首投随密钥变更认领。别的业务唤醒 Outbox 时不得抢先重建；请求中断后租约自动到期。
ruvia::task<void> stageKeyRefresh(ruvia::db_transaction& tx, std::string_view eventId, std::string_view id, std::string_view action, infra::database::CommitId& xid) {
    const ruvia::pg_named_argument lease[]{ { "secs", ruvia::db_expr::value(5.0) } };
    const auto until = ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, lease);
    const std::array<std::string_view, 8> columns{ "id", "event_type", "aggregate_type", "aggregate_id", "action", "schema_version", "claim_id", "available_at" };
    ruvia::db_values_builder values(columns);
    values.row({ sql::uuid(eventId), sql::text("config.changed"), sql::text("access_key"), sql::text(id), sql::text(action), sql::integer(1), sql::uuid(eventId), until });
    auto insert = tx.repository<Outbox>().insert_builder();
    insert.insert_from(columns, values.query());
    (void)co_await xid.execute(insert);
}

ruvia::task<service::common::Result<void>> writeKey(service::middleware::RequestContext& c, std::string_view id, std::string_view action, ruvia::function_ref<KeyMutation(ruvia::db_transaction&)> write) {
    const auto eventId = infra::nextUuidV7(c.worker_state<common::UuidV7State>());
    std::optional<std::string> deliveryDevices;
    const auto invalidate = [&] {
        if (deliveryDevices) {
            invalidateTargets(c, *deliveryDevices);
        }
        common::changed(c, message::live::topic::kAuth);
    };
    const auto resumeReports = [&] {
        if (deliveryDevices) {
            common::reportsReady(c);
        }
    };
    infra::database::CommitId xid;
    auto committed = co_await infra::database::commitOrRecover(
        infra::database::onCommit(c, xid),
        [&](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
            auto devices = co_await write(tx);
            if (!devices) {
                co_return service::common::err(std::move(devices.error()));
            }
            deliveryDevices = std::move(*devices);
            co_await stageKeyRefresh(tx, eventId, id, action, xid);
            co_return service::common::Result<void>{};
        },
        [&] {
            invalidate();
            common::outboxReady(c);
            resumeReports();
        }
    );
    if (!committed) {
        co_return committed;
    }

    std::exception_ptr failure;
    std::optional<service::common::DomainError> portError;
    try {
        // 提交后立即拦住受影响设备的首报。投递和订阅读取可能被同一张表阻塞，
        // 等首投授权结算后再唤醒投递，避免两者占满本 Worker 的数据库连接。
        invalidate();
        const auto& accessControl = c.worker_state<common::AccessControlPort>();
        if (!accessControl) {
            portError = service::common::DomainError::of(service::common::kServiceUnavailableErrorCode, "Access control port is not registered", 503);
        } else {
            co_await accessControl.refresh(common::connectionContext(c), eventId);
        }
    } catch (...) {
        failure = std::current_exception();
    }
    const bool failed = static_cast<bool>(failure) || portError.has_value();

    bool published = false;
    bool uncertain = false;
    try {
        auto settle = db(c).repository<Outbox>().update_builder();
        settle.set(Outbox::column<"claim_id">().set_null())
            .where(Outbox::column<"id">() == eventId)
            .and_where(Outbox::column<"claim_id">() == eventId)
            .and_where(Outbox::column<"available_at">().to_expr() > ruvia::pg_expr::clock_timestamp())
            .and_where(Outbox::column<"published_at">().is_null())
            .and_where(Outbox::column<"dead_lettered_at">().is_null());
        if (failed) {
            settle.set(Outbox::column<"available_at">().set_now());
        } else {
            settle.set(Outbox::column<"published_at">().set_now())
                .set(Outbox::column<"attempts">().increment(1));
        }
        published = (co_await settle.execute()).affected_rows() == 1 && !failed;
    } catch (const std::exception& error) {
        // 投影已可用时，不能因结算回包丢失而丢掉只返回一次的新凭据。
        uncertain = infra::database::commitUncertain(std::current_exception());
        LOG_WARN << "access session settlement failed: " << error.what();
    }
    if (uncertain && co_await infra::database::awaitSettlement(infra::database::onRow<Outbox>(c, eventId)) && !failed) {
        try {
            auto ack = db(c).repository<Outbox>().query_builder();
            ack.where(Outbox::column<"id">() == eventId && Outbox::column<"published_at">().is_not_null());
            published = co_await ack.get_exists();
        } catch (const std::system_error& error) {
            // 请求可能已取消，保留首投凭据并唤醒两条恢复路径。
            LOG_WARN << "access settlement verification failed: " << error.what();
            common::outboxPublished(c);
        }
    }
    if (published) {
        common::outboxPublished(c);
    } else {
        common::outboxReady(c);
    }
    resumeReports();
    if (failure) {
        std::rethrow_exception(failure);
    }
    if (portError) {
        co_return service::common::err(std::move(*portError));
    }
    co_return service::common::Result<void>{};
}

std::vector<std::string> accessDeviceIds(const ruvia::model_array<ruvia::model_string>& values) {
    std::vector<std::string> ids;
    ids.reserve(values.size());
    for (const auto& value : values) {
        ids.push_back(ruvia::uuid{ value.view() }.to_string());
    }
    std::sort(ids.begin(), ids.end());
    ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
    return ids;
}

ruvia::task<void> insertDevices(ruvia::db_transaction& transaction, std::string_view keyId, const std::vector<std::string>& devices) {
    if (!devices.empty()) {
        const std::array<std::string_view, 2> insertColumns{ service::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), service::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() };
        auto insertBuilder = transaction.repository<service::entities::OpenAccessKeyDeviceEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        for (const auto& device : devices) {
            insertValues.row({ sql::uuid(keyId), sql::uuid(device) });
        }
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
    }
}

ruvia::task<service::common::Result<void>> ensureKeyNameAvailable(service::middleware::RequestContext& c, std::string_view name, std::optional<std::string_view> except) {
    auto predicate = (service::entities::OpenAccessKeyEntity::column<"name">().to_expr() == name) && service::entities::OpenAccessKeyEntity::column<"deleted_at">().is_null();
    if (except) {
        predicate.and_where(service::entities::OpenAccessKeyEntity::column<"id">().to_expr() != sql::uuid(*except));
    }
    auto queryBuilder = db(c).repository<service::entities::OpenAccessKeyEntity>().query_builder();
    queryBuilder.where(predicate);
    if (co_await queryBuilder.get_exists()) {
        co_return service::common::err(kConflictErrorCode, "调用配置名称已存在", 409);
    }
    co_return service::common::Result<void>{};
}

} // namespace

AccessKeyService::Credential AccessKeyService::issue() {
    std::array<std::byte, 24> random;
    if (!ruvia::fill_random_bytes(random)) {
        throw std::runtime_error("access-key random generation failed");
    }
    Credential credential;
    credential.key = "ak_" + ruvia::encode_lower_hex(random);
    credential.prefix = credential.key.substr(0, 14);
    credential.hash = service::utils::sha256Hex(credential.key);
    return credential;
}

ruvia::task<service::common::Result<std::string>> AccessKeyService::list(service::middleware::RequestContext& c) {
    const auto scopeResult = co_await KeyAuthorization::readScope(c, "key");
    if (!scopeResult) {
        co_return service::common::err(scopeResult.error());
    }
    const auto& scope = *scopeResult;
    ruvia::db_query listed;
    const auto keyId = service::entities::OpenAccessKeyEntity::column<"id">("key").to_expr();
    const auto bindingId = service::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr();
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(keyId), sql::text("name"), service::entities::OpenAccessKeyEntity::column<"name">("key").to_expr(), sql::text("accessKeyPrefix"), service::entities::OpenAccessKeyEntity::column<"access_key_prefix">("key").to_expr(), sql::text("status"), service::entities::OpenAccessKeyEntity::column<"status">("key").to_expr(), sql::text("scopes"), service::entities::OpenAccessKeyEntity::column<"scopes">("key").to_expr(), sql::text("expiresAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenAccessKeyEntity::column<"expires_at">("key").to_expr() }), sql::text("lastUsedAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenAccessKeyEntity::column<"last_used_at">("key").to_expr() }), sql::text("lastUsedIp"), service::entities::OpenAccessKeyEntity::column<"last_used_ip">("key").to_expr(), sql::text("remark"), service::entities::OpenAccessKeyEntity::column<"remark">("key").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenAccessKeyEntity::column<"created_at">("key").to_expr() }), sql::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenAccessKeyEntity::column<"updated_at">("key").to_expr() }), sql::text("webhookCount"), ruvia::db_expr::count(service::entities::OpenDeliveryTargetEntity::column<"id">("webhook").to_expr(), ruvia::db_set_quantifier::distinct), sql::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(ruvia::db_expr::aggregate("jsonb_agg", { bindingId }, ruvia::db_set_quantifier::distinct), bindingId.is_not_null()), emptyJsonArray() }) });
    listed.select({ ruvia::db_expr(item).as("item"), service::entities::OpenAccessKeyEntity::column<"created_at">("key").to_expr() })
        .from(service::entities::OpenAccessKeyEntity::table_name(), "key")
        .join(ruvia::db_join_type::left, service::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", service::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr() == keyId)
        .join(ruvia::db_join_type::left, service::entities::OpenDeliveryTargetEntity::table_name(), "webhook", (service::entities::OpenDeliveryTargetEntity::column<"access_key_id">("webhook").to_expr() == keyId) && (service::entities::OpenDeliveryTargetEntity::column<"kind">("webhook") == "webhook") && service::entities::OpenDeliveryTargetEntity::column<"deleted_at">("webhook").is_null())
        .where(service::entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null())
        .group_by({ keyId });
    if (scope) {
        listed.and_where(*scope);
    }
    const std::array<ruvia::db_order_term, 1> keyOrder{ { service::entities::OpenAccessKeyEntity::column<"created_at">("listed").desc() } };
    auto queryBuilder = db(c).repository<service::entities::OpenAccessKeyEntity>().query_builder("listed");
    queryBuilder.select({ { "item", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("listed", "item"), keyOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<service::common::Result<std::string>> AccessKeyService::deviceOptions(service::middleware::RequestContext& c) {
    const auto actorResult = co_await service::device::DeviceAccessService::actor(c);
    if (!actorResult) {
        co_return service::common::err(actorResult.error());
    }
    const auto& actor = *actorResult;
    auto queryBuilder = service::device::DeviceScopeQuery::visibleDevices(db(c), actor, "d");
    const auto params = service::entities::DeviceEntity::column<"protocol_params">("d").to_expr();
    const auto canCommand = service::device::DeviceScopeQuery::allowsKeyCommand("d");
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"id">())), sql::text("name"), ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"name">()), sql::text("deviceCode"), ruvia::pg_expr::json_get_text(params, "device_code"), sql::text("canCommand"), canCommand });
    const std::array<ruvia::db_order_term, 2> deviceOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"name">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ },
                                                             ruvia::db_order_term{ ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"id">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };

    queryBuilder.select({ { "value0", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, deviceOrder), emptyJsonArray() })) } });
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<service::common::Result<CreatedAccessKey>> AccessKeyService::create(service::middleware::RequestContext& c, const CreateAccessKeyBody& payload) {
    const auto name = service::utils::trim(payload.get<"name">().view());
    const auto status = payload.get<"status">().view();
    const auto scopes = accessStringSet(payload.get<"scopes">());
    const auto devices = accessDeviceIds(payload.get<"deviceIds">());
    if (auto accessible = co_await KeyAuthorization::ensureDevicesAccessible(c, devices, scopes.contains(kScopeCommand)); !accessible) {
        co_return service::common::err(std::move(accessible.error()));
    }
    const auto expiresAt = trimAccessText(payload.get<"expiresAt">());
    const auto remark = trimAccessText(payload.get<"remark">());
    if (auto available = co_await ensureKeyNameAvailable(c, name, std::nullopt); !available) {
        co_return service::common::err(std::move(available.error()));
    }

    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    auto [rawKey, prefix, keyHash] = issue();
    auto scopeValues = accessStrings(scopes);
    const auto scopeJson = ruvia::to_json(scopeValues);
    const auto expiresAtValue = expiresAt.value_or("");
    const auto remarkValue = remark.value_or("");
    auto apply = [&](ruvia::db_transaction& transaction) -> KeyMutation {
        const std::array<std::string_view, 9> insertColumns{ service::entities::OpenAccessKeyEntity::column_name<"id">(), service::entities::OpenAccessKeyEntity::column_name<"name">(), service::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), service::entities::OpenAccessKeyEntity::column_name<"access_key_hash">(), service::entities::OpenAccessKeyEntity::column_name<"status">(), service::entities::OpenAccessKeyEntity::column_name<"scopes">(), service::entities::OpenAccessKeyEntity::column_name<"expires_at">(), service::entities::OpenAccessKeyEntity::column_name<"remark">(), service::entities::OpenAccessKeyEntity::column_name<"created_by">() };
        auto insertBuilder = transaction.repository<service::entities::OpenAccessKeyEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ sql::uuid(id), ruvia::db_expr::value(name), ruvia::db_expr::value(prefix), ruvia::db_expr::value(keyHash), ruvia::db_expr::value(status), ruvia::db_expr::value(scopeJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue), ruvia::db_expr::value("")).cast(ruvia::db_data_type::timestamp_tz), ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue), ruvia::db_expr::value("")), sql::uuid(c.userId) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        co_await insertDevices(transaction, id, devices);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "open_access_key",
            id
        );
        // 新密钥还没有目标。更新管理页，不阻塞设备采集。
        co_return std::optional<std::string>{ std::string{} };
    };
    if (auto written = co_await writeKey(c, id, "created", apply); !written) {
        co_return service::common::err(std::move(written.error()));
    }

    CreatedAccessKey result;
    result.set<"id">(id).set<"name">(name).set<"status">(status).set<"scopes">(std::move(scopeValues)).set<"deviceIds">(accessStrings(devices)).set<"accessKey">(std::move(rawKey)).set<"accessKeyPrefix">(std::move(prefix));
    if (expiresAt) {
        result.set<"expiresAt">(*expiresAt);
    } else {
        result.set_null<"expiresAt">();
    }
    co_return result;
}

ruvia::task<service::common::Result<void>> AccessKeyService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateAccessKeyBody& payload) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "调用配置 ID 无效"); !valid) {
        co_return valid;
    }
    auto existingResult = co_await KeyAuthorization::loadKey(c, id);
    if (!existingResult) {
        co_return service::common::err(std::move(existingResult.error()));
    }
    auto existing = std::move(*existingResult);
    if (!existing.deviceIds.empty()) {
        if (auto accessible = co_await KeyAuthorization::ensureDevicesAccessible(c, existing.deviceIds, false); !accessible) {
            co_return accessible;
        }
    }
    const auto name = trimAccessText(payload.get<"name">()).value_or(existing.name);
    const auto status = trimAccessText(payload.get<"status">()).value_or(existing.status);
    const auto scopes = payload.get<"scopes">() ? accessStringSet(*payload.get<"scopes">()) : std::move(existing.scopes);
    const auto devices = payload.get<"deviceIds">() ? accessDeviceIds(*payload.get<"deviceIds">()) : std::move(existing.deviceIds);
    if (auto accessible = co_await KeyAuthorization::ensureDevicesAccessible(c, devices, scopes.contains(kScopeCommand)); !accessible) {
        co_return accessible;
    }
    if (auto available = co_await ensureKeyNameAvailable(c, name, id); !available) {
        co_return available;
    }
    const auto expiresAt = payload.is_present<"expiresAt">() ? trimAccessText(payload.get<"expiresAt">()) : existing.expiresAt;
    const auto remark = payload.is_present<"remark">() ? trimAccessText(payload.get<"remark">()) : existing.remark;
    auto apply = [&](ruvia::db_transaction& transaction) -> KeyMutation {
        using Key = service::entities::OpenAccessKeyEntity;
        const bool inspect = payload.get<"status">() || payload.get<"scopes">() || payload.is_present<"expiresAt">();
        const auto eligibility = [] {
            const auto expiry = Key::column<"expires_at">();
            return ruvia::db_expr::case_when({ { realtimeGrant(), ruvia::db_expr::coalesce({ sql::text(expiry.to_expr()), sql::text("forever") }) } }, sql::text(""));
        };
        std::optional<std::string> before;
        if (inspect) {
            // 在同一把行锁内比较，未更改的权限、时区等价的过期值都不暂停采集。
            auto previous = transaction.repository<Key>().query_builder();
            previous.select(eligibility(), "eligibility").where(sql::activeId<Key>(id)).lock({ .mode_ = ruvia::db_row_lock::update });
            before = co_await previous.get_scalar<std::string>();
        }
        auto builder = transaction.repository<Key>().update_builder();
        builder.set(Key::column<"updated_at">().set_now()).where(sql::activeId<Key>(id));
        if (payload.get<"name">()) {
            builder.set(Key::column<"name">().set(name));
        }
        if (payload.get<"status">()) {
            builder.set(Key::column<"status">().set(status));
        }
        if (payload.get<"scopes">()) {
            builder.set(Key::column<"scopes">().set(ruvia::db_expr::value(ruvia::to_json(accessStrings(scopes))).cast(ruvia::db_data_type::jsonb)));
        }
        if (payload.is_present<"expiresAt">()) {
            builder.set(Key::column<"expires_at">().set_null_if_empty(expiresAt ? std::string_view(*expiresAt) : std::string_view{}));
        }
        if (payload.is_present<"remark">()) {
            builder.set(Key::column<"remark">().set_null_if_empty(remark ? std::string_view(*remark) : std::string_view{}));
        }
        if (!inspect && !payload.get<"deviceIds">()) {
            if (!(co_await builder.execute()).affected_rows()) {
                co_return common::err(kNotFoundErrorCode, "调用配置不存在", 404);
            }
            co_return std::optional<std::string>{};
        }
        builder.returning({ { "eligibility", eligibility() } });
        const auto after = co_await builder.get_scalar<std::string>();
        if (!after) {
            co_return common::err(kNotFoundErrorCode, "调用配置不存在", 404);
        }
        const bool realtimeChanged = inspect && before != after;
        if (!payload.get<"deviceIds">()) {
            if (realtimeChanged) {
                co_return std::optional<std::string>{ co_await boundDeviceIds(transaction, id) };
            }
            co_return std::optional<std::string>{ std::string{} };
        }

        // 使用本事务真正替换的绑定，不能依赖鉴权时读取的旧集合。
        using Binding = service::entities::OpenAccessKeyDeviceEntity;
        auto remove = transaction.repository<Binding>().delete_builder();
        remove.where(Binding::column<"access_key_id">() == id)
            .returning({ { "device_id", sql::text(Binding::column<"device_id">().to_expr()) } });
        auto previous = co_await remove.get_scalars<std::string>();
        co_await insertDevices(transaction, id, devices);
        if (after->empty() && !realtimeChanged) {
            co_return std::optional<std::string>{ std::string{} };
        }
        std::ranges::sort(previous);
        std::vector<std::string> affected;
        if (realtimeChanged) {
            std::ranges::set_union(previous, devices, std::back_inserter(affected));
        } else {
            std::ranges::set_symmetric_difference(previous, devices, std::back_inserter(affected));
        }
        co_return std::optional<std::string>{ message::live::joinIds(affected) };
    };
    co_return co_await writeKey(c, id, "updated", apply);
}

ruvia::task<service::common::Result<RotatedAccessKey>> AccessKeyService::rotate(service::middleware::RequestContext& c, std::string_view id) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "调用配置 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    const auto existing = co_await KeyAuthorization::loadKey(c, id, "manage");
    if (!existing) {
        co_return service::common::err(existing.error());
    }
    if (!existing->deviceIds.empty()) {
        if (auto accessible = co_await KeyAuthorization::ensureDevicesAccessible(c, existing->deviceIds, existing->scopes.contains(kScopeCommand)); !accessible) {
            co_return service::common::err(std::move(accessible.error()));
        }
    }
    auto [rawKey, prefix, keyHash] = issue();
    auto apply = [&](ruvia::db_transaction& transaction) -> KeyMutation {
        auto updateBuilder = transaction.repository<service::entities::OpenAccessKeyEntity>().update_builder();
        updateBuilder.set(service::entities::OpenAccessKeyEntity::column<"access_key_hash">().set(keyHash)).set(service::entities::OpenAccessKeyEntity::column<"access_key_prefix">().set(prefix)).set(service::entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((service::entities::OpenAccessKeyEntity::column<"id">().to_expr() == sql::uuid(id)) && service::entities::OpenAccessKeyEntity::column<"deleted_at">().is_null());
        if (!(co_await updateBuilder.execute()).affected_rows()) {
            co_return common::err(kNotFoundErrorCode, "调用配置不存在", 404);
        }
        co_return std::optional<std::string>{};
    };
    if (auto written = co_await writeKey(c, id, "rotated", apply); !written) {
        co_return service::common::err(std::move(written.error()));
    }
    RotatedAccessKey result;
    result.set<"id">(id).set<"name">(existing->name).set<"accessKey">(std::move(rawKey)).set<"accessKeyPrefix">(std::move(prefix));
    co_return result;
}

ruvia::task<service::common::Result<void>> AccessKeyService::remove(service::middleware::RequestContext& c, std::string_view id) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "调用配置 ID 无效"); !valid) {
        co_return valid;
    }
    if (auto authorized = co_await KeyAuthorization::requireKey(c, id, "manage"); !authorized) {
        co_return service::common::err(std::move(authorized.error()));
    }
    auto apply = [&](ruvia::db_transaction& transaction) -> KeyMutation {
        using Key = service::entities::OpenAccessKeyEntity;
        using Target = service::entities::OpenDeliveryTargetEntity;
        auto key = transaction.repository<Key>().update_builder();
        key.set(Key::column<"deleted_at">().set_now()).set(Key::column<"updated_at">().set_now()).where(sql::activeId<Key>(id)).returning({ { "realtime", realtimeGrant() } });
        const auto realtime = co_await key.get_scalar<bool>();
        if (!realtime) {
            co_return common::err(kNotFoundErrorCode, "调用配置不存在", 404);
        }
        auto targets = transaction.repository<Target>().update_builder();
        targets.set(Target::column<"deleted_at">().set_now()).set(Target::column<"updated_at">().set_now()).where((Target::column<"access_key_id">().to_expr() == sql::uuid(id)) && Target::column<"deleted_at">().is_null());
        if (!*realtime) {
            if (!(co_await targets.execute()).affected_rows()) {
                co_return std::optional<std::string>{};
            }
            co_return std::optional<std::string>{ std::string{} };
        }
        const auto types = ruvia::pg_column<Target, "event_types">();
        targets.returning({ { "reports", Target::column<"status">() == "enabled" && types.json_has_any_key({ "device.data.reported", "device.image.reported" }) } });
        const auto removed = co_await targets.get_scalars<bool>();
        if (removed.empty()) {
            co_return std::optional<std::string>{};
        }
        if (std::ranges::find(removed, true) == removed.end()) {
            co_return std::optional<std::string>{ std::string{} };
        }
        co_return std::optional<std::string>{ co_await boundDeviceIds(transaction, id) };
    };
    co_return co_await writeKey(c, id, "deleted", apply);
}

} // namespace service::open_access
