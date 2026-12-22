#include "service/modules/link/link.service.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <utility>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/security/secret_key.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/link.internal.h"
#include "service/modules/link/target/target.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"

namespace service::link {

std::string required(const std::optional<ruvia::model_string>& value, std::string_view message) {
    if (!value || value->view().empty()) {
        service::common::fail(kInvalidRequestErrorCode, message, 400);
    }
    return std::string(value->view());
}

namespace {

namespace sql = service::common::database;

const ruvia::model_array<LinkTargetBody>& requiredTargets(const LinkEndpointBody& endpoint) {
    if (!endpoint.get<"targets">()) {
        service::common::fail(kInvalidRequestErrorCode, "目标列表不能为空", 400);
    }
    return *endpoint.get<"targets">();
}

void validateStatus(std::string_view status) {
    if (status != "enabled" && status != "disabled") {
        service::common::fail(kInvalidRequestErrorCode, "状态无效", 400);
    }
}

void requireCollector(const SaveLinkBody& body) {
    if (body.get<"execution">() && body.get<"execution">()->view() == "edge") {
        service::common::fail(kInvalidRequestErrorCode, "边缘连接参数请在设备表单中配置", 400);
    }
}

ruvia::task<void> ensureAvailable(service::middleware::RequestContext& c, const std::string& name, const std::string& mode, const std::string& ip, std::int64_t port, const std::optional<std::string>& excludedId) {
    const auto endpoint = entities::LinkEntity::column<"endpoint">().to_expr();
    const auto endpointPort = ruvia::pg_expr::json_get_text(endpoint, "port");
    const auto endpointPortText = ruvia::db_expr::coalesce({ endpointPort, ruvia::db_expr::value("") });
    const auto endpointPortIsInteger = ruvia::pg_expr::regex(endpointPortText, "^[0-9]{1,5}$");
    const auto safeEndpointPort = ruvia::db_expr::case_when({ { endpointPortIsInteger, ruvia::db_expr(endpointPort).cast(ruvia::db_data_type::integer) } }, ruvia::db_expr::value(0).cast(ruvia::db_data_type::integer));
    const auto nameTaken = entities::LinkEntity::column<"name">().to_expr() == ruvia::db_expr::value(name);
    auto queryBuilder = db(c).repository<entities::LinkEntity>().query_builder();
    queryBuilder.select({ { "value0", sql::integer(1) } }).where(entities::LinkEntity::column<"deleted_at">().is_null());
    if (mode == "TCP Server") {
        const auto serverAddress = entities::LinkEntity::column<"execution">() == "collector" &&
            ruvia::pg_expr::json_text_equals(endpoint, "mode", mode) &&
            ruvia::pg_expr::json_text_equals(endpoint, "ip", ip) && safeEndpointPort == ruvia::db_expr::value(port);
        queryBuilder.and_where(nameTaken || serverAddress);
    } else {
        queryBuilder.and_where(nameTaken);
    }
    if (excludedId) {
        queryBuilder.and_where(entities::LinkEntity::column<"id">().to_expr() != sql::uuid(*excludedId));
    }
    if (co_await queryBuilder.get_exists()) {
        service::common::fail(kDuplicateNameErrorCode, "链路名称或监听地址已存在", 409);
    }
}

struct CollectorLink final {
    std::string id;
    std::string name;
    std::string protocol;
    std::string endpointJson;
    std::string status;
};

ruvia::task<CollectorLink> prepareLink(service::middleware::RequestContext& c, const SaveLinkBody& body, const entities::EditableLink* current = nullptr, std::optional<std::string> excludedId = std::nullopt) {
    auto name = std::string(body.get<"name">().view());
    auto protocol = std::string(body.get<"protocol">().view());
    const auto& endpoint = body.get<"endpoint">();
    const auto mode = required(endpoint.get<"mode">(), "链路模式不能为空");
    if (current && (current->is_null<"mode">() || mode != current->get<"mode">() || protocol != current->get<"protocol">())) {
        service::common::fail(kImmutableConfigurationErrorCode, "链路模式和协议创建后不能修改", 400);
    }
    const auto ip = endpoint.get<"ip">() ? std::string(endpoint.get<"ip">()->view()) : "";
    const auto port = endpoint.get<"port">() ? static_cast<std::int64_t>(*endpoint.get<"port">()) : 0;
    auto status = body.get<"status">() ? std::string(body.get<"status">()->view()) : "enabled";
    validateStatus(status);
    const auto& targets = requiredTargets(endpoint);
    const auto stored = current ? LinkTargetService::extractStoredMqttPasswords(current->get<"endpoint">()) : std::map<std::string, std::string, std::less<>>{};
    const auto* passwords = current ? &stored : nullptr;
    LinkTargetService::validateConfiguration(mode, protocol, ip, port, targets, passwords);
    co_await ensureAvailable(c, name, mode, ip, port, excludedId);
    auto id = excludedId ? std::move(*excludedId) : service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    auto endpointJson = LinkTargetService::serializeEndpoint(mode, ip, port, targets, service::common::masterSecretKey(c), id, passwords);
    co_return CollectorLink{ std::move(id), std::move(name), std::move(protocol), std::move(endpointJson), std::move(status) };
}

} // namespace

ruvia::task<void> LinkService::create(service::middleware::RequestContext& c, const SaveLinkBody& body) {
    requireCollector(body);
    const auto config = co_await prepareLink(c, body);
    co_await db(c).in_transaction([&c, &config](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        const auto& [id, name, protocol, endpointJson, status] = config;
        entities::LinkEntity link;
        link.set<"id">(id);
        link.set<"name">(name);
        link.set<"protocol">(protocol);
        link.set<"endpoint">(endpointJson);
        link.set<"status">(status);
        link.set<"created_by">(c.userId);
        link.set<"execution">("collector");
        (void)co_await transaction.repository<entities::LinkEntity>().insert(link);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "link",
            id
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "created", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> LinkService::update(service::middleware::RequestContext& c, std::string_view id, const SaveLinkBody& body) {
    requireCollector(body);
    auto lookupBuilder = db(c).repository<entities::LinkEntity>().query_builder();
    lookupBuilder.select({ { "mode", ruvia::pg_expr::json_get_text(entities::LinkEntity::column<"endpoint">().to_expr(), "mode") }, entities::LinkEntity::column<"protocol">().select(), { "created_by", sql::text(entities::LinkEntity::column<"created_by">().to_expr()) }, { "endpoint", sql::text(entities::LinkEntity::column<"endpoint">().to_expr()) } }).where(sql::activeId<entities::LinkEntity>(id) && entities::LinkEntity::column<"execution">() == "collector");
    const auto current = co_await lookupBuilder.get_first<entities::EditableLink>();
    if (!current) {
        service::common::fail(kNotFoundErrorCode, "链路不存在", 404);
    }
    co_await requireLinkAccess(c, c.userId, id, current->get<"created_by">(), "write");
    const auto config = co_await prepareLink(c, body, &*current, std::string(id));
    const auto changed = co_await db(c).in_transaction([&c, &config](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto queryBuilder = transaction.repository<entities::LinkEntity>().update_builder();
        queryBuilder.set(entities::LinkEntity::column<"name">().set(config.name)).set(entities::LinkEntity::column<"endpoint">().set(ruvia::db_expr::value(config.endpointJson).cast(ruvia::db_data_type::jsonb))).set(entities::LinkEntity::column<"status">().set(config.status)).set(entities::LinkEntity::column<"updated_at">().set_now()).where(entities::LinkEntity::column<"id">() == config.id && entities::LinkEntity::column<"deleted_at">().is_null() && entities::LinkEntity::column<"execution">() == "collector");
        const auto nameChanged = entities::LinkEntity::column<"name">().to_expr().is_distinct_from(ruvia::db_expr::value(config.name));
        const auto endpointChanged = entities::LinkEntity::column<"endpoint">().to_expr().is_distinct_from(ruvia::db_expr::value(config.endpointJson).cast(ruvia::db_data_type::jsonb));
        const auto statusChanged = entities::LinkEntity::column<"status">().to_expr().is_distinct_from(ruvia::db_expr::value(config.status));
        queryBuilder.and_where((nameChanged || endpointChanged) || statusChanged);
        const auto updated = co_await queryBuilder.execute();
        if (updated.affected_rows() == 0) {
            co_return false;
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "updated", config.id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
        co_return true;
    });
    if (changed) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

ruvia::task<void> LinkService::remove(service::middleware::RequestContext& c, std::string_view id) {
    co_await db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        ruvia::db_find_options options;
        options.where_ = entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null();
        const auto link = co_await transaction.repository<entities::LinkEntity>().find_first(options);
        if (!link) {
            service::common::fail(kNotFoundErrorCode, "链路不存在", 404);
        }
        if (link->get<"execution">() == "edge") {
            service::common::fail(kInvalidRequestErrorCode, "边缘连接由设备配置管理，不能单独删除", 400);
        }
        co_await requireLinkAccess(transaction, c.userId, id, link->get<"created_by">(), "manage");
        ruvia::db_find_options used;
        used.where_ = service::device::entities::DeviceEntity::column<"link_id">() == id &&
            service::device::entities::DeviceEntity::column<"deleted_at">().is_null();
        if (co_await transaction.repository<service::device::entities::DeviceEntity>().exists(used)) {
            service::common::fail(kLinkInUseErrorCode, "链路已被设备使用，请先删除关联设备", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            entities::LinkEntity::column<"deleted_at">().set_now(),
            entities::LinkEntity::column<"updated_at">().set_now()
        };
        (void)co_await transaction.repository<entities::LinkEntity>().update(
            entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null(),
            deletionChanges
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "deleted", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

} // namespace service::link
