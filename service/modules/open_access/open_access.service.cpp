#include "service/modules/open_access/open_access.service.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/access/access.message.h"
#include "service/common/access/access.port.h"
#include "service/common/configuration/configuration.message.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/security/secret_key.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/command/command.service.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/open_access/open_access.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/text.h"
#include "service/utils/uuid.h"

namespace service::open_access {

namespace {

namespace sql = service::common::database;

struct KeyState final {
    std::string name;
    std::string status;
    std::string createdBy;
    std::set<std::string, std::less<>> scopes;
    std::vector<std::string> deviceIds;
    std::optional<std::string> expiresAt;
    std::optional<std::string> remark;
};

struct WebhookState final {
    std::string accessKeyId;
    std::string name;
    std::string url;
    std::string status;
    std::int64_t timeout{ 5 };
    bool skipTlsVerify{ false };
    std::string headers{ "{}" };
    std::set<std::string, std::less<>> events;
    std::optional<std::string> secret;
    std::optional<std::string> storedSecret;
};

ruvia::db_expr emptyJsonArray() {
    return ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
}

ruvia::task<void> bumpCatalogRevision(service::middleware::RequestContext& c) {
    try {
        (void)co_await redis(c).command("INCR", service::message::access::session::kCatalogRevisionKey);
    } catch (const std::exception& error) {
        LOG_WARN << "open access catalog revision update failed: " << error.what();
    }
}

ruvia::task<void> refreshProjection(service::middleware::RequestContext& c) {
    return service::common::requirePort<service::common::AccessControlPort>(c, "Access control port is not registered")
        .refresh(service::common::connectionContext(c));
}

ruvia::task<std::optional<service::message::access::session::Entry>> loadSession(
    ruvia::context& c,
    std::string_view rawKey
) {
    static const ruvia::redis_script script{ entities::kLoadSessionScript };
    const auto keyHash = service::utils::sha256Hex(rawKey);
    const std::string_view keys[]{ service::message::access::session::kActiveVersionKey };
    const std::string_view args[]{ keyHash, service::message::access::session::kVersionPrefix };
    const auto reply = co_await ruvia::redis(c).eval_script(script, keys, args);
    if (reply.kind() == ruvia::redis_value::kind_type::null) {
        co_return std::nullopt;
    }
    if (!reply.is_string()) {
        service::utils::redis::throwValue("load projected access session", reply);
    }
    co_return service::message::access::session::decode(reply.string());
}

ruvia::task<std::optional<service::message::realtime::Device>> loadRealtimeDevice(
    ruvia::context& c,
    std::string_view deviceId
) {
    const auto version = co_await ruvia::redis(c).get(service::message::projection::kRuntimeActiveVersionKey);
    if (!version) {
        throw std::runtime_error("runtime is not ready");
    }
    const auto deviceKey = service::message::projection::realtimeDeviceKey(*version, deviceId);
    const auto pointsKey = service::message::projection::realtimeDevicePointsKey(*version, deviceId);
    auto pipeline = ruvia::redis(c).pipeline();
    pipeline.hget_all(deviceKey);
    pipeline.lrange(pointsKey, 0, -1);
    auto [fields, points] = co_await std::move(pipeline).exec_as<std::vector<ruvia::redis_key_value>, std::vector<std::string>>();
    service::message::realtime::Device result;
    for (auto& field : fields) {
        if (field.key() == "id") {
            result.id = std::move(field).take_value();
        } else if (field.key() == "code") {
            result.code = std::move(field).take_value();
        } else if (field.key() == "name") {
            result.name = std::move(field).take_value();
        }
    }
    if (result.id.empty()) {
        co_return std::nullopt;
    }
    result.points.reserve(points.size());
    for (const auto& point : points) {
        auto decoded = service::message::realtime::decodePoint(point);
        if (!decoded) {
            throw std::runtime_error("invalid realtime point projection");
        }
        result.points.push_back(std::move(*decoded));
    }
    co_return result;
}

std::string requestAccessKey(const ruvia::context_request& request) {
    return service::utils::trim(request.header("X-Access-Key").value_or(""));
}

template <typename Range>
std::string stringArrayJson(const Range& values) {
    std::string result{ "[" };
    bool first = true;
    for (const auto& value : values) {
        if (!first) {
            result.push_back(',');
        }
        first = false;
        result += service::utils::jsonQuoted(value);
    }
    result.push_back(']');
    return result;
}

std::set<std::string, std::less<>> parseStringArray(std::string_view json) {
    std::set<std::string, std::less<>> result;
    const auto value = ruvia::json_value::parse(json);
    if (!value.has_value() || !value.value().is_array()) {
        return result;
    }
    const auto parsed = value.value().get<ruvia::model_array<ruvia::model_string>>();
    if (!parsed) {
        return result;
    }
    for (const auto& item : *parsed) {
        result.emplace(item.view());
    }
    return result;
}

ruvia::task<void> ensureDevicesAccessible(service::middleware::RequestContext& c, const std::vector<std::string>& ids, bool requireOperate) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c, c.userId);
    auto queryBuilder = db(c).repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
    service::device::DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);

    queryBuilder.select({ { "value0", ruvia::db_expr::count() } }).from_cte("scoped_device").where(service::device::entities::DeviceEntity::column<"id">().in(ids) && (ruvia::db_expr::column("access_rank") >= sql::integer(requireOperate ? 2 : 1)));
    const auto visible = (co_await queryBuilder.get_scalar<std::int64_t>()).value_or(-1);
    if (visible != static_cast<std::int64_t>(ids.size())) {
        service::common::fail(19011, requireOperate ? "所选设备中包含无控制权限的设备" : "所选设备中包含无访问权限的设备", 403);
    }
}

ruvia::task<void> replaceDevices(ruvia::db_transaction& transaction, std::string_view keyId, const std::vector<std::string>& devices) {
    auto removeBuilder = transaction.repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().delete_builder();
    removeBuilder.where(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()) == sql::uuid(keyId));
    (void)co_await removeBuilder.execute();
    if (!devices.empty()) {
        const std::array<std::string_view, 2> insertColumns{ service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() };
        auto insertBuilder = transaction.repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        for (const auto& device : devices) {
            insertValues.row({ sql::uuid(keyId), sql::uuid(device) });
        }
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
    }
}

ruvia::task<void> ensureKeyNameAvailable(service::middleware::RequestContext& c, std::string_view name, std::optional<std::string_view> except) {
    auto predicate = (ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()) == name) && ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null();
    if (except) {
        predicate.and_where(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) != sql::uuid(*except));
    }
    auto queryBuilder = db(c).repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder();
    queryBuilder.where(predicate);
    if (co_await queryBuilder.get_exists()) {
        service::common::fail(19003, "调用配置名称已存在", 409);
    }
}

ruvia::task<void> ensureWebhookNameAvailable(service::middleware::RequestContext& c, std::string_view accessKeyId, std::string_view name, std::optional<std::string_view> except) {
    auto predicate = (ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()) == sql::uuid(accessKeyId)) && (ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">()) == name) && ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null();
    if (except) {
        predicate.and_where(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()) != sql::uuid(*except));
    }
    auto queryBuilder = db(c).repository<service::open_access::entities::OpenWebhookEntity>().query_builder();
    queryBuilder.where(predicate);
    if (co_await queryBuilder.get_exists()) {
        service::common::fail(19003, "同一调用配置下的 Webhook 名称已存在", 409);
    }
}

ruvia::task<KeyState> requireKey(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction = "write") {
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    auto queryBuilder = db(c).repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder();
    queryBuilder.select({ service::open_access::entities::OpenAccessKeyEntity::column<"name">().select(), { "status", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"status">())) }, { "scopes", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">())) }, { "expires_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">()) }) }, service::open_access::entities::OpenAccessKeyEntity::column<"remark">().select(), { "created_by", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null());
    auto row = co_await queryBuilder.get_first();
    if (!row) {
        service::common::fail(19001, "调用配置不存在", 404);
    }
    KeyState state;
    state.name = std::move(*row).take<"name">();
    state.status = std::move(*row).take<"status">();
    state.scopes = parseStringArray(row->get<"scopes">());
    if (row->has_value<"expires_at">()) {
        state.expiresAt = std::move(*row).take<"expires_at">();
    }
    if (row->has_value<"remark">()) {
        state.remark = std::move(*row).take<"remark">();
    }
    state.createdBy = std::move(*row).take<"created_by">();
    if (!actor.superadmin && state.createdBy != actor.userId &&
        !co_await service::auth::ResourceAcl::hasAccess(c, actor, "open_access_key", id, requiredAction)) {
        service::common::fail(19011, "无权访问该调用配置", 403);
    }
    auto devicesQueryBuilder = db(c).repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().query_builder();
    devicesQueryBuilder.select({ { "device_id", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">())) } }).where(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()) == sql::uuid(id)).order_by(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">()));
    state.deviceIds = co_await devicesQueryBuilder.get_scalars<std::string>();
    co_return state;
}

ruvia::task<WebhookState> requireWebhook(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction = "write") {
    auto queryBuilder = db(c).repository<service::open_access::entities::OpenWebhookEntity>().query_builder();
    queryBuilder.select({ { "access_key_id", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">())) }, service::open_access::entities::OpenWebhookEntity::column<"name">().select(), service::open_access::entities::OpenWebhookEntity::column<"url">().select(), { "status", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"status">())) }, service::open_access::entities::OpenWebhookEntity::column<"timeout_seconds">().select(), service::open_access::entities::OpenWebhookEntity::column<"skip_tls_verify">().select(), { "headers", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"headers">())) }, { "event_types", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"event_types">())) }, service::open_access::entities::OpenWebhookEntity::column<"secret">().select() }).where((ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null());
    auto row = co_await queryBuilder.get_first();
    if (!row) {
        service::common::fail(19001, "Webhook 不存在", 404);
    }
    WebhookState state;
    state.accessKeyId = std::move(*row).take<"access_key_id">();
    state.name = std::move(*row).take<"name">();
    state.url = std::move(*row).take<"url">();
    state.status = std::move(*row).take<"status">();
    state.timeout = row->get<"timeout_seconds">();
    state.skipTlsVerify = row->get<"skip_tls_verify">();
    state.headers = std::move(*row).take<"headers">();
    state.events = parseStringArray(row->get<"event_types">());
    if (row->has_value<"secret">() && !row->get<"secret">().empty()) {
        state.storedSecret = std::move(*row).take<"secret">();
        state.secret = service::common::decryptPersistedSecret(
            service::common::masterSecretKey(c),
            "open_webhook:secret:" + std::string(id),
            *state.storedSecret
        );
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor.superadmin &&
        !co_await service::auth::ResourceAcl::hasAccess(c, actor, "open_webhook", id, requiredAction)) {
        (void)co_await requireKey(c, state.accessKeyId, requiredAction);
    }
    co_return state;
}

ruvia::task<void> requireSessionDevice(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    service::common::requireUuid(19002, deviceId, "设备 ID 无效");
    if (!session.allowsDevice(deviceId)) {
        service::common::fail(19011, "AccessKey 无权访问该设备", 403);
    }
    auto queryBuilder = ruvia::db(c).repository<service::device::entities::DeviceEntity>().query_builder();
    queryBuilder.where((service::device::entities::DeviceEntity::column<"id">().to_expr() == sql::uuid(deviceId)) && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
    if (!co_await queryBuilder.get_exists()) {
        service::common::fail(19001, "设备不存在", 404);
    }
}

} // namespace

ruvia::task<std::string> AccessService::listKeys(service::middleware::RequestContext& c) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c, c.userId);
    ruvia::db_query listed;
    const auto keyId = service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr();
    const auto bindingId = service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr();
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(keyId), sql::text("name"), service::open_access::entities::OpenAccessKeyEntity::column<"name">("key").to_expr(), sql::text("accessKeyPrefix"), service::open_access::entities::OpenAccessKeyEntity::column<"access_key_prefix">("key").to_expr(), sql::text("status"), service::open_access::entities::OpenAccessKeyEntity::column<"status">("key").to_expr(), sql::text("scopes"), service::open_access::entities::OpenAccessKeyEntity::column<"scopes">("key").to_expr(), sql::text("expiresAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenAccessKeyEntity::column<"expires_at">("key").to_expr() }), sql::text("lastUsedAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenAccessKeyEntity::column<"last_used_at">("key").to_expr() }), sql::text("lastUsedIp"), service::open_access::entities::OpenAccessKeyEntity::column<"last_used_ip">("key").to_expr(), sql::text("remark"), service::open_access::entities::OpenAccessKeyEntity::column<"remark">("key").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenAccessKeyEntity::column<"created_at">("key").to_expr() }), sql::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenAccessKeyEntity::column<"updated_at">("key").to_expr() }), sql::text("webhookCount"), ruvia::db_expr::count(service::open_access::entities::OpenWebhookEntity::column<"id">("webhook").to_expr(), ruvia::db_set_quantifier::distinct), sql::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(ruvia::db_expr::aggregate("jsonb_agg", { bindingId }, ruvia::db_set_quantifier::distinct), bindingId.is_not_null()), emptyJsonArray() }) });
    listed.select({ ruvia::db_expr(item).as("item"), service::open_access::entities::OpenAccessKeyEntity::column<"created_at">("key").to_expr() })
        .from(service::open_access::entities::OpenAccessKeyEntity::table_name(), "key")
        .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr() == keyId)
        .join(ruvia::db_join_type::left, service::open_access::entities::OpenWebhookEntity::table_name(), "webhook", (service::open_access::entities::OpenWebhookEntity::column<"access_key_id">("webhook").to_expr() == keyId) && service::open_access::entities::OpenWebhookEntity::column<"deleted_at">("webhook").is_null())
        .where(service::open_access::entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null())
        .group_by({ keyId });
    if (!actor.superadmin) {
        const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        const auto ownerMatch = service::open_access::entities::OpenAccessKeyEntity::column<"created_by">("key").to_expr() == sql::uuid(actor.userId);
        const auto grantMatch = ruvia::db_expr::binary(service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "open_access_key", "read")))
                                    .is_true();
        listed.and_where(ownerMatch || grantMatch);
    }
    const std::array<ruvia::db_order_term, 1> keyOrder{ { service::open_access::entities::OpenAccessKeyEntity::column<"created_at">("listed").desc() } };
    auto queryBuilder = db(c).repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder("listed");
    queryBuilder.select({ { "item", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("listed", "item"), keyOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<std::string> AccessService::deviceOptions(service::middleware::RequestContext& c) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c, c.userId);
    auto queryBuilder = db(c).repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
    service::device::DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
    const auto params = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
    const auto canCommand = (ruvia::db_expr::column("access_rank") >= sql::integer(2)) && service::device::DeviceAccessService::remoteControlEnabled(params).is_true();
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">())), sql::text("name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()), sql::text("deviceCode"), ruvia::pg_expr::json_get_text(params, "device_code"), sql::text("canCommand"), canCommand });
    const std::array<ruvia::db_order_term, 2> deviceOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ },
                                                             ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };

    queryBuilder.select({ { "value0", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, deviceOrder), emptyJsonArray() })) } }).from_cte("scoped_device").where(ruvia::db_expr::column("access_rank") > sql::integer(0));
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<std::string> AccessService::createKey(service::middleware::RequestContext& c, const CreateAccessKeyBody& payload) {
    const auto name = service::utils::trim(payload.get<"name">().view());
    const auto status = payload.get<"status">().view();
    const auto scopes = accessStringSet(payload.get<"scopes">());
    const auto devices = accessDeviceIds(payload.get<"deviceIds">());
    co_await ensureDevicesAccessible(c, devices, scopes.contains(kScopeCommand));
    const auto expiresAt = trimAccessText(payload.get<"expiresAt">());
    const auto remark = trimAccessText(payload.get<"remark">());
    co_await ensureKeyNameAvailable(c, name, std::nullopt);

    const auto id = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    const auto rawKey = service::open_access::generateAccessKey();
    const auto prefix = rawKey.substr(0, 14);
    const auto keyHash = service::utils::sha256Hex(rawKey);
    const auto scopeJson = stringArrayJson(scopes);
    const auto expiresAtValue = expiresAt.value_or("");
    const auto remarkValue = remark.value_or("");
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const std::array<std::string_view, 9> insertColumns{ service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_hash">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"status">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">() };
        auto insertBuilder = transaction.repository<service::open_access::entities::OpenAccessKeyEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ sql::uuid(id), ruvia::db_expr::value(name), ruvia::db_expr::value(prefix), ruvia::db_expr::value(keyHash), ruvia::db_expr::value(status), ruvia::db_expr::value(scopeJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue), ruvia::db_expr::value("")).cast(ruvia::db_data_type::timestamp_tz), ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue), ruvia::db_expr::value("")), sql::uuid(c.userId) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        co_await replaceDevices(transaction, id, devices);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "open_access_key",
            id
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "created", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await bumpCatalogRevision(c);
    co_await refreshProjection(c);

    co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"name\":" + service::utils::jsonQuoted(name) +
        ",\"status\":" + service::utils::jsonQuoted(status) + ",\"scopes\":" + scopeJson +
        ",\"expiresAt\":" + (expiresAt ? service::utils::jsonQuoted(*expiresAt) : std::string("null")) +
        ",\"deviceIds\":" + stringArrayJson(devices) + ",\"accessKey\":" + service::utils::jsonQuoted(rawKey) +
        ",\"accessKeyPrefix\":" + service::utils::jsonQuoted(prefix) + "}";
}

ruvia::task<void> AccessService::updateKey(service::middleware::RequestContext& c, std::string_view id, const UpdateAccessKeyBody& payload) {
    service::common::requireUuid(19002, id, "调用配置 ID 无效");
    const auto existing = co_await requireKey(c, id);
    if (!existing.deviceIds.empty()) {
        co_await ensureDevicesAccessible(c, existing.deviceIds, false);
    }
    const auto name = trimAccessText(payload.get<"name">()).value_or(existing.name);
    const auto status = trimAccessText(payload.get<"status">()).value_or(existing.status);
    const auto scopes = payload.get<"scopes">() ? accessStringSet(*payload.get<"scopes">()) : existing.scopes;
    const auto devices = payload.get<"deviceIds">() ? accessDeviceIds(*payload.get<"deviceIds">()) : existing.deviceIds;
    co_await ensureDevicesAccessible(c, devices, scopes.contains(kScopeCommand));
    co_await ensureKeyNameAvailable(c, name, id);
    const auto expiresAt = payload.is_present<"expiresAt">() ? trimAccessText(payload.get<"expiresAt">()) : existing.expiresAt;
    const auto remark = payload.is_present<"remark">() ? trimAccessText(payload.get<"remark">()) : existing.remark;
    const auto scopeJson = stringArrayJson(scopes);
    const auto expiresAtValue = expiresAt.value_or("");
    const auto remarkValue = remark.value_or("");
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto updateBuilder = transaction.repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
        updateBuilder.set(service::open_access::entities::OpenAccessKeyEntity::column<"name">().set(name)).set(service::open_access::entities::OpenAccessKeyEntity::column<"status">().set(status)).set(service::open_access::entities::OpenAccessKeyEntity::column<"scopes">().set(ruvia::db_expr::value(scopeJson).cast(ruvia::db_data_type::jsonb))).set(service::open_access::entities::OpenAccessKeyEntity::column<"expires_at">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue), ruvia::db_expr::value("")).cast(ruvia::db_data_type::timestamp_tz))).set(service::open_access::entities::OpenAccessKeyEntity::column<"remark">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue), ruvia::db_expr::value("")))).set(service::open_access::entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null());
        (void)co_await updateBuilder.execute();
        if (payload.get<"deviceIds">()) {
            co_await replaceDevices(transaction, id, devices);
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await bumpCatalogRevision(c);
    co_await refreshProjection(c);
}

ruvia::task<std::string> AccessService::rotateKey(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(19002, id, "调用配置 ID 无效");
    const auto existing = co_await requireKey(c, id, "manage");
    if (!existing.deviceIds.empty()) {
        co_await ensureDevicesAccessible(c, existing.deviceIds, existing.scopes.contains(kScopeCommand));
    }
    const auto rawKey = service::open_access::generateAccessKey();
    const auto prefix = rawKey.substr(0, 14);
    const auto keyHash = service::utils::sha256Hex(rawKey);
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto updateBuilder = transaction.repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
        updateBuilder.set(service::open_access::entities::OpenAccessKeyEntity::column<"access_key_hash">().set(keyHash)).set(service::open_access::entities::OpenAccessKeyEntity::column<"access_key_prefix">().set(prefix)).set(service::open_access::entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null());
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "rotated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await bumpCatalogRevision(c);
    co_await refreshProjection(c);
    co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"name\":" + service::utils::jsonQuoted(existing.name) +
        ",\"accessKey\":" + service::utils::jsonQuoted(rawKey) + ",\"accessKeyPrefix\":" + service::utils::jsonQuoted(prefix) +
        "}";
}

ruvia::task<void> AccessService::removeKey(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(19002, id, "调用配置 ID 无效");
    (void)co_await requireKey(c, id, "manage");
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto webhookUpdateBuilder = transaction.repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
        webhookUpdateBuilder.set(service::open_access::entities::OpenWebhookEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenWebhookEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null());
        (void)co_await webhookUpdateBuilder.execute();
        auto mqttUpdateBuilder = transaction.repository<service::open_access::entities::OpenMqttEntity>().update_builder();
        mqttUpdateBuilder.set(service::open_access::entities::OpenMqttEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenMqttEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null());
        (void)co_await mqttUpdateBuilder.execute();
        auto keyUpdateBuilder = transaction.repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
        keyUpdateBuilder.set(service::open_access::entities::OpenAccessKeyEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null());
        (void)co_await keyUpdateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "deleted", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await bumpCatalogRevision(c);
    co_await refreshProjection(c);
}

ruvia::task<std::string> AccessService::listWebhooks(service::middleware::RequestContext& c, const WebhookQueryParams& filters) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c, c.userId);
    ruvia::db_query listed;
    const auto webhookId = service::open_access::entities::OpenWebhookEntity::column<"id">("webhook").to_expr();
    const auto bindingDevice = service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr();
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(webhookId), sql::text("accessKeyId"), sql::text(service::open_access::entities::OpenWebhookEntity::column<"access_key_id">("webhook").to_expr()), sql::text("accessKeyName"), service::open_access::entities::OpenAccessKeyEntity::column<"name">("key").to_expr(), sql::text("name"), service::open_access::entities::OpenWebhookEntity::column<"name">("webhook").to_expr(), sql::text("url"), service::open_access::entities::OpenWebhookEntity::column<"url">("webhook").to_expr(), sql::text("status"), service::open_access::entities::OpenWebhookEntity::column<"status">("webhook").to_expr(), sql::text("timeoutSeconds"), service::open_access::entities::OpenWebhookEntity::column<"timeout_seconds">("webhook").to_expr(), sql::text("skipTlsVerify"), service::open_access::entities::OpenWebhookEntity::column<"skip_tls_verify">("webhook").to_expr(), sql::text("headers"), service::open_access::entities::OpenWebhookEntity::column<"headers">("webhook").to_expr(), sql::text("eventTypes"), service::open_access::entities::OpenWebhookEntity::column<"event_types">("webhook").to_expr(), sql::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(ruvia::pg_expr::jsonb_agg(bindingDevice), bindingDevice.is_not_null()), emptyJsonArray() }), sql::text("hasSecret"), service::open_access::entities::OpenWebhookEntity::column<"secret">("webhook").is_not_null(), sql::text("lastTriggeredAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenWebhookEntity::column<"last_triggered_at">("webhook").to_expr() }), sql::text("lastSuccessAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenWebhookEntity::column<"last_success_at">("webhook").to_expr() }), sql::text("lastFailureAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenWebhookEntity::column<"last_failure_at">("webhook").to_expr() }), sql::text("lastHttpStatus"), service::open_access::entities::OpenWebhookEntity::column<"last_http_status">("webhook").to_expr(), sql::text("lastError"), service::open_access::entities::OpenWebhookEntity::column<"last_error">("webhook").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenWebhookEntity::column<"created_at">("webhook").to_expr() }), sql::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenWebhookEntity::column<"updated_at">("webhook").to_expr() }) });
    listed.select({ ruvia::db_expr(item).as("item"), service::open_access::entities::OpenWebhookEntity::column<"created_at">("webhook").to_expr() })
        .from(service::open_access::entities::OpenWebhookEntity::table_name(), "webhook")
        .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyEntity::table_name(), "key", (service::open_access::entities::OpenAccessKeyEntity::column<"id">("key") == service::open_access::entities::OpenWebhookEntity::column<"access_key_id">("webhook")) && service::open_access::entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null())
        .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding") == service::open_access::entities::OpenAccessKeyEntity::column<"id">("key"))
        .where(service::open_access::entities::OpenWebhookEntity::column<"deleted_at">("webhook").is_null())
        .group_by({ webhookId, service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr() });
    if (!actor.superadmin) {
        const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        const auto keyOwner = service::open_access::entities::OpenAccessKeyEntity::column<"created_by">("key").to_expr() == sql::uuid(actor.userId);
        const auto keyGrant = ruvia::db_expr::binary(service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "open_access_key", "read")))
                                  .is_true();
        const auto webhookGrant = ruvia::db_expr::binary(service::open_access::entities::OpenWebhookEntity::column<"id">("webhook").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "open_webhook", "read")))
                                      .is_true();
        listed.and_where((keyOwner || keyGrant) || webhookGrant);
    }
    if (const auto& key = filters.get<"accessKeyId">(); key && !key->view().empty()) {
        service::common::requireUuid(19002, key->view(), "调用配置 ID 无效");
        listed.and_where(service::open_access::entities::OpenWebhookEntity::column<"access_key_id">("webhook").to_expr() == sql::uuid(key->view()));
    }
    const std::array<ruvia::db_order_term, 1> webhookOrder{ { service::open_access::entities::OpenWebhookEntity::column<"created_at">("listed").desc() } };
    auto queryBuilder = db(c).repository<service::open_access::entities::OpenWebhookEntity>().query_builder("listed");
    queryBuilder.select({ { "item", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("listed", "item"), webhookOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<std::string> AccessService::createWebhook(service::middleware::RequestContext& c, const CreateWebhookBody& payload) {
    if (const auto& headers = payload.get<"headers">(); headers && !isWebhookHeaders(*headers)) {
        service::common::fail(19002, "自定义 Header 包含非法或保留字段", 400);
    }
    const auto accessKeyId = payload.get<"accessKeyId">().view();
    const auto key = co_await requireKey(c, accessKeyId);
    if (!key.deviceIds.empty()) {
        co_await ensureDevicesAccessible(c, key.deviceIds, false);
    }
    const auto name = service::utils::trim(payload.get<"name">().view());
    const auto url = service::utils::trim(payload.get<"url">().view());
    const auto status = payload.get<"status">().view();
    const auto timeout = payload.get<"timeoutSeconds">();
    const auto skipTlsVerify = payload.get<"skipTlsVerify">();
    const std::string headers(payload.get<"headers">() ? payload.get<"headers">()->view() : "{}");
    const auto events = payload.get<"eventTypes">() ? accessStringSet(*payload.get<"eventTypes">()) : std::set<std::string, std::less<>>{ "device.data.reported" };
    const auto secret = trimAccessText(payload.get<"secret">());
    co_await ensureWebhookNameAvailable(c, accessKeyId, name, std::nullopt);
    const auto id = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    const auto eventJson = stringArrayJson(events);
    const auto encryptedSecret = secret && !secret->empty()
        ? service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_webhook:secret:" + id, *secret)
        : std::string{};
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const std::array<std::string_view, 10> insertColumns{ service::open_access::entities::OpenWebhookEntity::column_name<"id">(), service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), service::open_access::entities::OpenWebhookEntity::column_name<"name">(), service::open_access::entities::OpenWebhookEntity::column_name<"url">(), service::open_access::entities::OpenWebhookEntity::column_name<"status">(), service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">(), service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">(), service::open_access::entities::OpenWebhookEntity::column_name<"headers">(), service::open_access::entities::OpenWebhookEntity::column_name<"event_types">(), service::open_access::entities::OpenWebhookEntity::column_name<"secret">() };
        auto insertBuilder = transaction.repository<service::open_access::entities::OpenWebhookEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ sql::uuid(id), sql::uuid(accessKeyId), ruvia::db_expr::value(name), ruvia::db_expr::value(url), ruvia::db_expr::value(status), ruvia::db_expr::value(timeout), ruvia::db_expr::value(skipTlsVerify), ruvia::db_expr::value(headers).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedSecret), ruvia::db_expr::value("")) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "open_webhook",
            id
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "created", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await bumpCatalogRevision(c);
    co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"accessKeyId\":" + service::utils::jsonQuoted(accessKeyId) +
        ",\"name\":" + service::utils::jsonQuoted(name) + ",\"url\":" + service::utils::jsonQuoted(url) +
        ",\"status\":" + service::utils::jsonQuoted(status) + ",\"timeoutSeconds\":" + std::to_string(timeout) +
        ",\"skipTlsVerify\":" + (skipTlsVerify ? "true" : "false") +
        ",\"headers\":" + headers + ",\"eventTypes\":" + stringArrayJson(events) +
        ",\"hasSecret\":" + (secret && !secret->empty() ? "true" : "false") + "}";
}

ruvia::task<void> AccessService::updateWebhook(service::middleware::RequestContext& c, std::string_view id, const UpdateWebhookBody& payload) {
    if (const auto& headers = payload.get<"headers">(); headers && !isWebhookHeaders(*headers)) {
        service::common::fail(19002, "自定义 Header 包含非法或保留字段", 400);
    }
    service::common::requireUuid(19002, id, "Webhook ID 无效");
    const auto existing = co_await requireWebhook(c, id);
    const auto accessKeyId = trimAccessText(payload.get<"accessKeyId">()).value_or(existing.accessKeyId);
    if (accessKeyId != existing.accessKeyId) {
        const auto key = co_await requireKey(c, accessKeyId);
        if (!key.deviceIds.empty()) {
            co_await ensureDevicesAccessible(c, key.deviceIds, false);
        }
    }
    const auto name = trimAccessText(payload.get<"name">()).value_or(existing.name);
    const auto url = trimAccessText(payload.get<"url">()).value_or(existing.url);
    const auto status = trimAccessText(payload.get<"status">()).value_or(existing.status);
    const auto timeout = payload.get<"timeoutSeconds">().value_or(existing.timeout);
    const auto skipTlsVerify = payload.get<"skipTlsVerify">().value_or(existing.skipTlsVerify);
    const std::string headers(payload.get<"headers">() ? payload.get<"headers">()->view() : existing.headers);
    const auto events = payload.get<"eventTypes">() ? accessStringSet(*payload.get<"eventTypes">()) : existing.events;
    const bool secretProvided = payload.is_present<"secret">();
    const auto secret = secretProvided ? trimAccessText(payload.get<"secret">()) : existing.secret;
    co_await ensureWebhookNameAvailable(c, accessKeyId, name, id);
    const auto eventJson = stringArrayJson(events);
    const auto encryptedSecret = secret && !secret->empty()
        ? (!secretProvided && existing.storedSecret && !existing.storedSecret->empty()
               ? *existing.storedSecret
               : service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_webhook:secret:" + std::string(id), *secret))
        : std::string{};
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto updateBuilder = transaction.repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
        updateBuilder.set(service::open_access::entities::OpenWebhookEntity::column<"access_key_id">().set(sql::uuid(accessKeyId))).set(service::open_access::entities::OpenWebhookEntity::column<"name">().set(name)).set(service::open_access::entities::OpenWebhookEntity::column<"url">().set(url)).set(service::open_access::entities::OpenWebhookEntity::column<"status">().set(status)).set(service::open_access::entities::OpenWebhookEntity::column<"timeout_seconds">().set(timeout)).set(service::open_access::entities::OpenWebhookEntity::column<"skip_tls_verify">().set(skipTlsVerify)).set(service::open_access::entities::OpenWebhookEntity::column<"headers">().set(ruvia::db_expr::value(headers).cast(ruvia::db_data_type::jsonb))).set(service::open_access::entities::OpenWebhookEntity::column<"event_types">().set(ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb))).set(service::open_access::entities::OpenWebhookEntity::column<"secret">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedSecret), ruvia::db_expr::value("")))).set(service::open_access::entities::OpenWebhookEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null());
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await bumpCatalogRevision(c);
}

ruvia::task<void> AccessService::removeWebhook(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(19002, id, "Webhook ID 无效");
    (void)co_await requireWebhook(c, id, "manage");
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto updateBuilder = transaction.repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
        updateBuilder.set(service::open_access::entities::OpenWebhookEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenWebhookEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null());
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "deleted", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await bumpCatalogRevision(c);
}

ruvia::task<ruvia::model_boxed_array<MqttItem>> AccessService::listMqtt(service::middleware::RequestContext& c, const WebhookQueryParams& filters) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c, c.userId);
    auto qBuilder = db(c).repository<service::open_access::entities::OpenMqttEntity>().query_builder("m");
    qBuilder.select({ { "id", sql::text(service::open_access::entities::OpenMqttEntity::column<"id">("m").to_expr()) }, { "access_key_id", sql::text(service::open_access::entities::OpenMqttEntity::column<"access_key_id">("m").to_expr()) }, service::open_access::entities::OpenAccessKeyEntity::column<"name">("k").as("access_key_name"), service::open_access::entities::OpenMqttEntity::column<"name">("m").select(), service::open_access::entities::OpenMqttEntity::column<"broker_url">("m").select(), service::open_access::entities::OpenMqttEntity::column<"status">("m").select(), service::open_access::entities::OpenMqttEntity::column<"timeout_seconds">("m").select(), { "event_types", sql::text(service::open_access::entities::OpenMqttEntity::column<"event_types">("m").to_expr()) }, service::open_access::entities::OpenMqttEntity::column<"username">("m").select(), { "has_password", service::open_access::entities::OpenMqttEntity::column<"password">("m").is_not_null() }, { "last_triggered_at", ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenMqttEntity::column<"last_triggered_at">("m").to_expr() }) }, { "last_success_at", ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenMqttEntity::column<"last_success_at">("m").to_expr() }) }, { "last_failure_at", ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenMqttEntity::column<"last_failure_at">("m").to_expr() }) }, service::open_access::entities::OpenMqttEntity::column<"last_error">("m").select(), { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenMqttEntity::column<"created_at">("m").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenMqttEntity::column<"updated_at">("m").to_expr() }) } }).join<service::open_access::entities::OpenAccessKeyEntity>(ruvia::db_join_type::inner, "k", service::open_access::entities::OpenAccessKeyEntity::column<"id">("k") == service::open_access::entities::OpenMqttEntity::column<"access_key_id">("m")).where(service::open_access::entities::OpenMqttEntity::column<"deleted_at">("m").is_null()).and_where(service::open_access::entities::OpenAccessKeyEntity::column<"deleted_at">("k").is_null()).order_by(service::open_access::entities::OpenMqttEntity::column<"created_at">("m").desc());
    if (!actor.superadmin) {
        const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        const auto keyOwner = service::open_access::entities::OpenAccessKeyEntity::column<"created_by">("k").to_expr() == sql::uuid(actor.userId);
        const auto keyGrant = ruvia::db_expr::binary(service::open_access::entities::OpenAccessKeyEntity::column<"id">("k").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "open_access_key", "read")))
                                  .is_true();
        qBuilder.and_where(keyOwner || keyGrant);
    }
    if (const auto& key = filters.get<"accessKeyId">(); key) {
        qBuilder.and_where(service::open_access::entities::OpenMqttEntity::column<"access_key_id">("m").to_expr() == sql::uuid(key->view()));
    }
    const auto rows = co_await qBuilder.get_many<entities::MqttListRow>();
    ruvia::model_boxed_array<MqttItem> result;
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"id">(row.get<"id">()).set<"accessKeyId">(row.get<"access_key_id">()).set<"accessKeyName">(row.get<"access_key_name">()).set<"name">(row.get<"name">()).set<"brokerUrl">(row.get<"broker_url">()).set<"status">(row.get<"status">()).set<"timeoutSeconds">(row.get<"timeout_seconds">()).set<"hasPassword">(row.get<"has_password">()).set<"createdAt">(row.get<"created_at">()).set<"updatedAt">(row.get<"updated_at">());
        ruvia::model_array<ruvia::model_string> events;
        for (const auto& event : parseStringArray(row.get<"event_types">())) {
            events.push_back(ruvia::model_string(event));
        }
        item.set<"eventTypes">(std::move(events));
        const auto nullable = [&]<ruvia::fixed_string Name, ruvia::fixed_string Column>() {
            if (row.template has_value<Column>()) {
                item.template set<Name>(row.template get<Column>());
            } else {
                item.template set<Name>(nullptr);
            }
        };
        nullable.template operator()<"username", "username">();
        nullable.template operator()<"lastTriggeredAt", "last_triggered_at">();
        nullable.template operator()<"lastSuccessAt", "last_success_at">();
        nullable.template operator()<"lastFailureAt", "last_failure_at">();
        nullable.template operator()<"lastError", "last_error">();
    }
    co_return result;
}

ruvia::task<void> AccessService::saveMqtt(service::middleware::RequestContext& c, std::optional<std::string_view> id, const MqttSaveBody& payload) {
    const auto keyId = payload.get<"accessKeyId">().view();
    const auto key = co_await requireKey(c, keyId);
    co_await ensureDevicesAccessible(c, key.deviceIds, false);
    const auto events = accessStringSet(payload.get<"eventTypes">());
    for (const auto& event : events) {
        const auto scope = event.starts_with("device.alert.") ? kScopeAlert : event.starts_with("device.command.") ? kScopeCommand
                                                                                                                   : kScopeRealtime;
        if (!key.scopes.contains(scope)) {
            service::common::fail(19011, "事件超出调用配置的开放权限", 403);
        }
    }
    std::string password;
    std::string existingCiphertext;
    if (id) {
        auto currentBuilder = db(c).repository<service::open_access::entities::OpenMqttEntity>().query_builder();
        currentBuilder.select({ service::open_access::entities::OpenMqttEntity::column<"password">().select(), { "access_key_id", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">())) } }).where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) == sql::uuid(*id)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null());
        auto current = co_await currentBuilder.get_first();
        if (!current) {
            service::common::fail(19001, "MQTT 配置不存在", 404);
        }
        const auto& existingKeyId = current->get<"access_key_id">();
        if (existingKeyId != keyId) {
            (void)co_await requireKey(c, existingKeyId);
        }
        if (current->has_value<"password">() && !current->get<"password">().empty()) {
            existingCiphertext = std::move(*current).take<"password">();
            password = service::common::decryptPersistedSecret(
                service::common::masterSecretKey(c),
                "open_mqtt:password:" + std::string(*id),
                existingCiphertext
            );
        }
    }
    const bool passwordProvided = payload.is_present<"password">();
    if (passwordProvided) {
        password = payload.get<"password">() ? std::string(payload.get<"password">()->view()) : "";
    }
    const auto username = payload.get<"username">() ? std::string(payload.get<"username">()->view()) : "";
    if (!service::utils::mqtt::validText(username) || password.size() > 65535 || (!password.empty() && username.empty())) {
        service::common::fail(19002, "MQTT 凭据无效；设置密码时必须提供用户名", 400);
    }
    const auto name = service::utils::trim(payload.get<"name">().view());
    auto duplicateBuilder = db(c).repository<service::open_access::entities::OpenMqttEntity>().query_builder();
    duplicateBuilder.where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">()) == sql::uuid(keyId)) && (ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"name">()) == ruvia::db_expr::value(name)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null());
    if (id) {
        duplicateBuilder.and_where(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) != sql::uuid(*id));
    }
    if (co_await duplicateBuilder.get_exists()) {
        service::common::fail(19003, "同一调用配置下的 MQTT 名称已存在", 409);
    }
    const auto targetId = id ? std::string(*id) : service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    const auto encryptedPassword = password.empty()
        ? std::string{}
        : (!passwordProvided && !existingCiphertext.empty()
               ? existingCiphertext
               : service::common::encryptPersistedSecret(
                     service::common::masterSecretKey(c),
                     "open_mqtt:password:" + targetId,
                     password
                 ));
    const auto eventJson = stringArrayJson(events);
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const auto userValue = ruvia::db_expr::null_if(ruvia::db_expr::value(username), ruvia::db_expr::value(""));
        const auto passwordValue = ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedPassword), ruvia::db_expr::value(""));
        const auto eventValue = ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb);
        if (id) {
            auto update = transaction.repository<service::open_access::entities::OpenMqttEntity>().update_builder();
            update.set(service::open_access::entities::OpenMqttEntity::column<"access_key_id">().set(sql::uuid(keyId))).set(service::open_access::entities::OpenMqttEntity::column<"name">().set(name)).set(service::open_access::entities::OpenMqttEntity::column<"broker_url">().set(payload.get<"brokerUrl">().view())).set(service::open_access::entities::OpenMqttEntity::column<"username">().set(userValue)).set(service::open_access::entities::OpenMqttEntity::column<"password">().set(passwordValue)).set(service::open_access::entities::OpenMqttEntity::column<"status">().set(payload.get<"status">().view())).set(service::open_access::entities::OpenMqttEntity::column<"timeout_seconds">().set(payload.get<"timeoutSeconds">())).set(service::open_access::entities::OpenMqttEntity::column<"event_types">().set(eventValue)).set(service::open_access::entities::OpenMqttEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) == sql::uuid(targetId));
            (void)co_await update.execute();
        } else {
            const std::array<std::string_view, 9> qColumns{ service::open_access::entities::OpenMqttEntity::column_name<"id">(), service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), service::open_access::entities::OpenMqttEntity::column_name<"name">(), service::open_access::entities::OpenMqttEntity::column_name<"broker_url">(), service::open_access::entities::OpenMqttEntity::column_name<"username">(), service::open_access::entities::OpenMqttEntity::column_name<"password">(), service::open_access::entities::OpenMqttEntity::column_name<"status">(), service::open_access::entities::OpenMqttEntity::column_name<"timeout_seconds">(), service::open_access::entities::OpenMqttEntity::column_name<"event_types">() };
            auto qBuilder = transaction.repository<service::open_access::entities::OpenMqttEntity>().insert_builder();
            ruvia::db_values_builder qValues(qColumns);
            qValues.row({ sql::uuid(targetId), sql::uuid(keyId), ruvia::db_expr::value(name), ruvia::db_expr::value(payload.get<"brokerUrl">().view()), userValue, passwordValue, ruvia::db_expr::value(payload.get<"status">().view()), ruvia::db_expr::value(payload.get<"timeoutSeconds">()), eventValue });
            qBuilder.insert_from(qColumns, qValues.query());
            (void)co_await qBuilder.execute();
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "mqtt", id ? "updated" : "created", targetId, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await bumpCatalogRevision(c);
}

ruvia::task<void> AccessService::removeMqtt(service::middleware::RequestContext& c, std::string_view id) {
    auto lookup = db(c).repository<service::open_access::entities::OpenMqttEntity>().query_builder();
    lookup.select({ { "access_key_id", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">())) } }).where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null());
    const auto keyId = co_await lookup.get_scalar<std::string>();
    if (!keyId) {
        service::common::fail(19001, "MQTT 配置不存在", 404);
    }
    (void)co_await requireKey(c, *keyId);
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto qBuilder = transaction.repository<service::open_access::entities::OpenMqttEntity>().update_builder();
        qBuilder.set(service::open_access::entities::OpenMqttEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenMqttEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null());
        if ((co_await qBuilder.execute()).affected_rows() == 0) {
            service::common::fail(19001, "MQTT 配置不存在", 404);
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "mqtt", "deleted", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await bumpCatalogRevision(c);
}

ruvia::task<std::string> AccessService::listLogs(service::middleware::RequestContext& c, const AccessLogParams& filters) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c, c.userId);
    const auto pageNumber = filters.get<"page">();
    const auto pageSize = filters.get<"pageSize">();
    if (pageNumber - 1 > (std::numeric_limits<std::int64_t>::max)() / pageSize) {
        service::common::fail(19002, "分页超出允许范围", 400);
    }
    const service::common::Page pagination{ pageNumber, pageSize, (pageNumber - 1) * pageSize };
    const auto accessKeyId = trimAccessText(filters.get<"accessKeyId">());
    const auto webhookId = trimAccessText(filters.get<"webhookId">());
    const auto mqttId = trimAccessText(filters.get<"mqttId">());
    const auto deviceId = trimAccessText(filters.get<"deviceId">());
    const auto direction = trimAccessText(filters.get<"direction">());
    const auto action = trimAccessText(filters.get<"action">());
    const auto status = trimAccessText(filters.get<"status">());
    const auto eventType = trimAccessText(filters.get<"eventType">());
    const auto applyFilters = [&](ruvia::db_query& query, std::string_view alias) {
        ruvia::db_predicate predicate;
        const auto addUuid = [&](std::string_view value, std::string_view column) {
            if (!value.empty()) {
                predicate.and_where(ruvia::db_expr::table_column(alias, column) == sql::uuid(value));
            }
        };
        const auto addText = [&](const std::optional<std::string_view>& value, std::string_view column) {
            if (value && !value->empty()) {
                predicate.and_where(ruvia::db_expr::table_column(alias, column) == *value);
            }
        };
        addUuid(accessKeyId.value_or(""), "access_key_id");
        addUuid(webhookId.value_or(""), "webhook_id");
        addUuid(mqttId.value_or(""), "mqtt_id");
        addUuid(deviceId.value_or(""), "device_id");
        addText(direction, "direction");
        addText(action, "action");
        addText(status, "status");
        addText(eventType, "event_type");
        if (!predicate.empty()) {
            query.where(predicate);
        }
    };
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count())
        .from(service::open_access::entities::OpenAccessLogEntity::table_name(), "log");
    if (!actor.superadmin) {
        counted.join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyEntity::table_name(), "owner_key", service::open_access::entities::OpenAccessKeyEntity::column<"id">("owner_key") == service::open_access::entities::OpenAccessLogEntity::column<"access_key_id">("log"));
    }
    applyFilters(counted, "log");
    std::optional<service::auth::AclActor> aclActor;
    auto logScopePredicate = [&](const service::auth::AclActor& scopeActor) {
        const auto keyOwner = service::open_access::entities::OpenAccessKeyEntity::column<"created_by">("owner_key").to_expr() == sql::uuid(actor.userId);
        const auto keyGrant = ruvia::db_expr::binary(service::open_access::entities::OpenAccessKeyEntity::column<"id">("owner_key").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(scopeActor, "open_access_key", "read")))
                                  .is_true();
        const auto webhookGrant = ruvia::db_expr::binary(service::open_access::entities::OpenAccessLogEntity::column<"webhook_id">("log").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(scopeActor, "open_webhook", "read")))
                                      .is_true();
        return (keyOwner || keyGrant) || webhookGrant;
    };
    if (!actor.superadmin) {
        aclActor.emplace(co_await service::auth::ResourceAcl::loadActor(c, c.userId));
        counted.and_where(logScopePredicate(*aclActor));
    }
    ruvia::db_query pageRows;
    pageRows.select(ruvia::db_selection::star("log")).from(service::open_access::entities::OpenAccessLogEntity::table_name(), "log");
    if (!actor.superadmin) {
        pageRows.join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyEntity::table_name(), "owner_key", service::open_access::entities::OpenAccessKeyEntity::column<"id">("owner_key") == service::open_access::entities::OpenAccessLogEntity::column<"access_key_id">("log"));
    }
    applyFilters(pageRows, "log");
    if (!actor.superadmin) {
        pageRows.and_where(logScopePredicate(*aclActor));
    }
    pageRows.order_by(service::open_access::entities::OpenAccessLogEntity::column<"created_at">("log").to_expr(), ruvia::order_direction::desc)
        .add_order_by(service::open_access::entities::OpenAccessLogEntity::column<"id">("log").to_expr(), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    ruvia::db_query page;
    page.select({ ruvia::db_selection::star("page_rows"), service::open_access::entities::OpenAccessKeyEntity::column<"name">("key").as("access_key_name"), service::open_access::entities::OpenWebhookEntity::column<"name">("webhook").as("webhook_name"), service::open_access::entities::OpenMqttEntity::column<"name">("mqtt").as("mqtt_name") })
        .from(pageRows, "page_rows")
        .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyEntity::table_name(), "key", service::open_access::entities::OpenAccessKeyEntity::column<"id">("key") == service::open_access::entities::OpenAccessLogEntity::column<"access_key_id">("page_rows"))
        .join(ruvia::db_join_type::left, service::open_access::entities::OpenWebhookEntity::table_name(), "webhook", service::open_access::entities::OpenWebhookEntity::column<"id">("webhook") == service::open_access::entities::OpenAccessLogEntity::column<"webhook_id">("page_rows"))
        .join(ruvia::db_join_type::left, service::open_access::entities::OpenMqttEntity::table_name(), "mqtt", service::open_access::entities::OpenMqttEntity::column<"id">("mqtt") == service::open_access::entities::OpenAccessLogEntity::column<"mqtt_id">("page_rows"));
    auto queryBuilder = db(c).repository<service::open_access::entities::OpenAccessLogEntity>().query_builder("page");
    queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
    const auto total = ruvia::db_expr::subquery(counted);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::open_access::entities::OpenAccessLogEntity::column<"id">("page").to_expr()), sql::text("accessKeyId"), sql::text(service::open_access::entities::OpenAccessLogEntity::column<"access_key_id">("page").to_expr()), sql::text("accessKeyName"), ruvia::db_expr::table_column("page", "access_key_name"), sql::text("webhookId"), sql::text(service::open_access::entities::OpenAccessLogEntity::column<"webhook_id">("page").to_expr()), sql::text("webhookName"), ruvia::db_expr::table_column("page", "webhook_name"), sql::text("mqttId"), sql::text(service::open_access::entities::OpenAccessLogEntity::column<"mqtt_id">("page").to_expr()), sql::text("mqttName"), ruvia::db_expr::table_column("page", "mqtt_name"), sql::text("direction"), service::open_access::entities::OpenAccessLogEntity::column<"direction">("page").to_expr(), sql::text("action"), service::open_access::entities::OpenAccessLogEntity::column<"action">("page").to_expr(), sql::text("eventType"), service::open_access::entities::OpenAccessLogEntity::column<"event_type">("page").to_expr(), sql::text("status"), service::open_access::entities::OpenAccessLogEntity::column<"status">("page").to_expr(), sql::text("httpMethod"), service::open_access::entities::OpenAccessLogEntity::column<"http_method">("page").to_expr(), sql::text("target"), service::open_access::entities::OpenAccessLogEntity::column<"target">("page").to_expr(), sql::text("requestIp"), service::open_access::entities::OpenAccessLogEntity::column<"request_ip">("page").to_expr(), sql::text("httpStatus"), service::open_access::entities::OpenAccessLogEntity::column<"http_status">("page").to_expr(), sql::text("deviceId"), sql::text(service::open_access::entities::OpenAccessLogEntity::column<"device_id">("page").to_expr()), sql::text("deviceCode"), service::open_access::entities::OpenAccessLogEntity::column<"device_code">("page").to_expr(), sql::text("message"), service::open_access::entities::OpenAccessLogEntity::column<"message">("page").to_expr(), sql::text("requestPayload"), service::open_access::entities::OpenAccessLogEntity::column<"request_payload">("page").to_expr(), sql::text("responsePayload"), service::open_access::entities::OpenAccessLogEntity::column<"response_payload">("page").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::open_access::entities::OpenAccessLogEntity::column<"created_at">("page").to_expr() }) });
    const std::array<ruvia::db_order_term, 2> logOrder{ { service::open_access::entities::OpenAccessLogEntity::column<"created_at">("page").desc(),
                                                          service::open_access::entities::OpenAccessLogEntity::column<"id">("page").desc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, logOrder), emptyJsonArray() });
    const auto totalPages = ruvia::db_expr::call("ceil", { ruvia::db_expr(total).cast(ruvia::db_data_type::numeric) / ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::numeric) }).cast(ruvia::db_data_type::big_int);
    queryBuilder.select({ { "value0", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), ruvia::db_expr::value(pagination.page).cast(ruvia::db_data_type::big_int), sql::text("pageSize"), ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::big_int), sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) } }).from_cte("page");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<AccessSession> AccessService::authenticate(ruvia::context& c, std::string_view requiredScope) {
    const auto raw = requestAccessKey(c.request());
    if (raw.empty()) {
        service::common::fail(19010, "缺少 X-Access-Key", 401);
    }
    auto projected = co_await loadSession(c, raw);
    if (!projected) {
        service::common::fail(19010, "AccessKey 无效", 401);
    }
    if (projected->status != "enabled") {
        service::common::fail(19011, "AccessKey 已被禁用", 403);
    }
    if (service::message::access::session::expired(*projected, service::message::utcNowMilliseconds())) {
        service::common::fail(19010, "AccessKey 已过期", 401);
    }
    AccessSession session;
    session.id = std::move(projected->id);
    session.name = std::move(projected->name);
    session.scopes = std::move(projected->scopes);
    session.deviceIds = std::move(projected->deviceIds);
    session.expiresAtMs = projected->expiresAtMs;
    if (!requiredScope.empty() && !session.allows(requiredScope)) {
        service::common::fail(19011, "AccessKey 未开通所需权限", 403);
    }
    co_return session;
}

ruvia::task<void> AccessService::audit(
    ruvia::context& c,
    std::string_view action,
    const AccessSession& session,
    std::string_view deviceId,
    std::string_view requestPayload,
    std::string_view responsePayload
) {
    try {
        service::message::access::AuditRequest payload;
        payload.set<"action">(action)
            .set<"accessKeyId">(session.id)
            .set<"method">(c.request().method())
            .set<"target">(c.request().path())
            .set<"requestIp">(service::common::clientIp(c))
            .set<"httpStatus">(200)
            .set<"deviceId">(deviceId);
        payload.set<"requestPayload">(ruvia::json_value::parse(requestPayload).value());
        payload.set<"responsePayload">(ruvia::json_value::parse(responsePayload).value());
        co_await service::common::requirePort<service::common::AccessControlPort>(c, "Access control port is not registered")
            .audit(c, payload);
    } catch (const std::exception& error) {
        // Open-access audit is best effort.
        LOG_WARN << "open access audit failed: " << error.what();
    }
}

ruvia::task<std::string> AccessService::publicDevices(ruvia::context& c, const AccessSession& session) {
    const auto pagination = service::common::page(c.request());
    const auto keyword = service::utils::trim(c.request().query("keyword").value_or(""));
    ruvia::db_query visible;
    const auto deviceId = service::device::entities::DeviceEntity::column<"id">("device").to_expr();
    const auto code = ruvia::pg_expr::json_get_text(service::device::entities::DeviceEntity::column<"protocol_params">("device").to_expr(), "device_code");
    const auto name = service::device::entities::DeviceEntity::column<"name">("device").to_expr();
    visible.select({ deviceId, name, code.as("code") })
        .from(service::device::entities::DeviceEntity::table_name(), "device")
        .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr() == deviceId)
        .where(service::open_access::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr() == sql::uuid(session.id) && service::device::entities::DeviceEntity::column<"deleted_at">("device").is_null());
    if (!keyword.empty()) {
        const auto pattern = "%" + std::string(keyword) + "%";
        visible.and_where(ruvia::pg_expr::ilike(sql::text(deviceId), pattern) || ruvia::pg_expr::ilike(name, pattern) || ruvia::pg_expr::ilike(ruvia::db_expr::coalesce({ code, sql::text("") }), pattern));
    }
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count()).from(visible, "visible");
    ruvia::db_query page;
    page.select(ruvia::db_selection::star("visible"))
        .from(visible, "visible")
        .order_by(service::device::entities::DeviceEntity::column<"name">("visible").to_expr())
        .add_order_by(service::device::entities::DeviceEntity::column<"id">("visible").to_expr())
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    auto queryBuilder = ruvia::db(c).repository<service::device::entities::DeviceEntity>().query_builder("page");
    queryBuilder.with("visible", visible).with("counted", counted).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::device::entities::DeviceEntity::column<"id">("page").to_expr()), sql::text("code"), ruvia::db_expr::table_column("page", "code"), sql::text("name"), service::device::entities::DeviceEntity::column<"name">("page").to_expr() });
    const auto total = ruvia::db_expr::subquery(counted);
    const std::array<ruvia::db_order_term, 2> deviceListOrder{ { service::device::entities::DeviceEntity::column<"name">("page").asc(),
                                                                 service::device::entities::DeviceEntity::column<"id">("page").asc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, deviceListOrder), emptyJsonArray() });
    const auto totalPages = ruvia::db_expr::call("ceil", { ruvia::db_expr(total).cast(ruvia::db_data_type::numeric) / ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::numeric) }).cast(ruvia::db_data_type::big_int);
    queryBuilder.select({ { "value0", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), ruvia::db_expr::value(pagination.page).cast(ruvia::db_data_type::big_int), sql::text("pageSize"), ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::big_int), sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) } }).from_cte("page");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<std::string> AccessService::publicRealtime(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    service::common::requireUuid(19002, deviceId, "设备 ID 无效");
    if (!session.allowsDevice(deviceId)) {
        service::common::fail(19011, "AccessKey 无权访问该设备", 403);
    }
    co_return co_await realtimeData(c, deviceId);
}

ruvia::task<std::string> AccessService::publicHistory(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    co_await requireSessionDevice(c, session, deviceId);
    const auto start = service::utils::trim(c.request().query("startTime").value_or(""));
    const auto end = service::utils::trim(c.request().query("endTime").value_or(""));
    if (start.empty() || end.empty()) {
        service::common::fail(19002, "startTime 和 endTime 不能为空", 400);
    }
    if (!service::common::parseUtcTimestamp(start) || !service::common::parseUtcTimestamp(end)) {
        service::common::fail(19002, "时间范围格式错误", 400);
    }
    const auto pagination = service::common::page(c.request());
    const auto query = publicHistoryQuery(ruvia::db(c), deviceId, start, end, pagination.pageSize, pagination.offset, pagination.page);
    co_return (co_await query.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<service::device::DeviceCommandCreateDto> AccessService::publicCommand(ruvia::context& c, const AccessSession& session, const service::device::DeviceCommandBody& body) {
    const auto id = body.get<"deviceId">() ? std::string(body.get<"deviceId">()->view()) : std::string{};
    service::common::requireUuid(19002, id, "设备 ID 无效");
    if (!session.allowsDevice(id)) {
        service::common::fail(19011, "AccessKey 无权控制该设备", 403);
    }
    auto result = co_await service::command::CommandService::createExternal(c, id, body, session.id);
    co_await audit(c, "command", session, id);
    co_return result;
}

ruvia::task<std::string> AccessService::publicAlerts(ruvia::context& c, const AccessSession& session) {
    const auto pagination = service::common::page(c.request());
    std::optional<std::string> deviceFilter;
    if (const auto device = c.request().query("deviceId"); device && !device->empty()) {
        service::common::requireUuid(19002, *device, "设备 ID 无效");
        if (!session.allowsDevice(*device)) {
            service::common::fail(19011, "AccessKey 无权访问该设备", 403);
        }
        deviceFilter = std::string(*device);
    }
    const auto status = c.request().query("status");
    const auto severity = c.request().query("severity");
    const auto applyFilters = [&](ruvia::db_query& query, std::string_view recordAlias, std::string_view bindingAlias) {
        auto predicate = ruvia::db_expr::table_column(bindingAlias, service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()) == sql::uuid(session.id);
        if (deviceFilter) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">()) == sql::uuid(*deviceFilter));
        }
        if (status && !status->empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::alert::entities::OpenAlertRecordEntity::column_name<"status">()) == *status);
        }
        if (severity && !severity->empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::alert::entities::OpenAlertRecordEntity::column_name<"severity">()) == *severity);
        }
        query.where(predicate);
    };
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count())
        .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
        .join_using(ruvia::db_join_type::inner, entities::OpenAccessKeyDeviceEntity::table_name(), "binding", { entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() });
    applyFilters(counted, "record", "binding");
    ruvia::db_query pageRows;
    pageRows.select(ruvia::db_selection::star("record"))
        .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
        .join_using(ruvia::db_join_type::inner, entities::OpenAccessKeyDeviceEntity::table_name(), "binding", { entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() });
    applyFilters(pageRows, "record", "binding");
    pageRows.order_by(service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("record").to_expr(), ruvia::order_direction::desc)
        .add_order_by(service::alert::entities::OpenAlertRecordEntity::column<"id">("record").to_expr(), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    ruvia::db_query page;
    page.select({ ruvia::db_selection::star("page_rows"), service::device::entities::DeviceEntity::column<"name">("device").as("device_name"), ruvia::pg_expr::json_get_text(service::device::entities::DeviceEntity::column<"protocol_params">("device").to_expr(), "device_code").as("device_code") })
        .from(pageRows, "page_rows")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), "device", service::device::entities::DeviceEntity::column<"id">("device") == service::alert::entities::OpenAlertRecordEntity::column<"device_id">("page_rows"));
    auto queryBuilder = ruvia::db(c).repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("page");
    queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::alert::entities::OpenAlertRecordEntity::column<"id">("page").to_expr()), sql::text("device"), ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::alert::entities::OpenAlertRecordEntity::column<"device_id">("page").to_expr()), sql::text("code"), ruvia::db_expr::table_column("page", "device_code"), sql::text("name"), ruvia::db_expr::table_column("page", "device_name") }), sql::text("ruleId"), sql::text(service::alert::entities::OpenAlertRecordEntity::column<"rule_id">("page").to_expr()), sql::text("severity"), service::alert::entities::OpenAlertRecordEntity::column<"severity">("page").to_expr(), sql::text("status"), service::alert::entities::OpenAlertRecordEntity::column<"status">("page").to_expr(), sql::text("message"), service::alert::entities::OpenAlertRecordEntity::column<"message">("page").to_expr(), sql::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("page").to_expr() }) });
    const auto total = ruvia::db_expr::subquery(counted);
    const std::array<ruvia::db_order_term, 2> alertOrder{ { service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("page").desc(),
                                                            service::alert::entities::OpenAlertRecordEntity::column<"id">("page").desc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, alertOrder), emptyJsonArray() });
    const auto totalPages = ruvia::db_expr::call("ceil", { ruvia::db_expr(total).cast(ruvia::db_data_type::numeric) / ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::numeric) }).cast(ruvia::db_data_type::big_int);
    queryBuilder.select({ { "value0", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), ruvia::db_expr::value(pagination.page).cast(ruvia::db_data_type::big_int), sql::text("pageSize"), ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::big_int), sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) } }).from_cte("page");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<std::string> AccessService::realtimeData(ruvia::context& c, std::string_view deviceId) {
    const auto device = co_await loadRealtimeDevice(c, deviceId);
    if (!device) {
        service::common::fail(19001, "设备不存在", 404);
    }
    const auto latest = co_await ruvia::redis(c).hget_all(service::message::telemetry::latestKey(device->id));
    std::map<std::string_view, std::string_view, std::less<>> latestFields;
    for (const auto& entry : latest) {
        latestFields.emplace(entry.key(), entry.value());
    }
    std::string body = "{\"device\":{\"id\":" + service::utils::jsonQuoted(deviceId) +
        ",\"code\":" + service::utils::jsonQuoted(device->code) +
        ",\"name\":" + service::utils::jsonQuoted(device->name) + "},\"points\":[";
    for (std::size_t index = 0; index < device->points.size(); ++index) {
        if (index != 0) {
            body.push_back(',');
        }
        std::string value = "null";
        std::string time = "null";
        if (const auto data = latestFields.find(device->points[index].id); data != latestFields.end()) {
            const auto json = ruvia::json_value::parse(data->second).value();
            const auto dataType = json.get<ruvia::model_string>("dataType").take_value();
            if (const auto current = json.get<ruvia::json_value>("value").take_value()) {
                value = service::message::telemetry::canonicalPointJson(
                    current->view(),
                    dataType ? dataType->view() : std::string_view{}
                );
            }
            if (const auto observed = json.get<std::int64_t>("observedAt").take_value()) {
                time = service::utils::jsonQuoted(service::common::utcTimestampFromMilliseconds(static_cast<std::int64_t>(*observed)));
            }
        }
        body += "{\"id\":" + service::utils::jsonQuoted(device->points[index].id) +
            ",\"name\":" + service::utils::jsonQuoted(device->points[index].name) +
            ",\"value\":" + value +
            ",\"unit\":" + service::utils::jsonQuoted(device->points[index].unit) +
            ",\"time\":" + time + "}";
    }
    body += "]}";
    co_return body;
}

} // namespace service::open_access
