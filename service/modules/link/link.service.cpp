#include "service/modules/link/link.service.h"

#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/security/secret_key.h"
#include "service/common/types/uuid.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/link.internal.h"
#include "service/modules/link/target/target.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/mqtt.h"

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

// 客户端按规范化 Broker 和端口排序，跨链路以相同顺序占用候选身份。
ruvia::task<void> ensureMqttClientsAvailable(ruvia::db_transaction& transaction, const LinkTargetService::MqttClients& clients, const std::optional<std::string>& excludedId) {
    using Link = entities::LinkEntity;
    std::vector<ruvia::db_expr> clientIds;
    clientIds.reserve(clients.size());
    for (const auto& [broker, client] : clients) {
        auto key = std::to_string(broker.first.size()) + ":" + broker.first + ":" + std::to_string(broker.second) + ":";
        key.append(client);
        co_await ruvia::pg_transaction(transaction).advisory_lock(key, message::lock::kMqttClientSeed);
        clientIds.push_back(ruvia::db_expr::value(client));
    }
    const auto targets = ruvia::pg_expr::json_get(Link::column<"endpoint">().to_expr(), "targets");
    const auto target = ruvia::db_expr::table_column("target", "value");
    const auto clientId = ruvia::pg_expr::json_path_text(target, { "mqtt", "clientId" });
    const std::array<ruvia::pg_source_column, 1> columns{ { { .name_ = "value" } } };
    auto query = transaction.repository<Link>().query_builder();
    ruvia::pg_query_builder(query).join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { targets }), "target", {}, { .lateral_ = true, .columns_ = columns });
    query.select({ { "host", ruvia::pg_expr::json_get_text(target, "ip") }, { "port", ruvia::pg_expr::json_get_text(target, "port").cast(ruvia::db_data_type::big_int) }, { "client_id", clientId } })
        .where(Link::column<"deleted_at">().is_null() && Link::column<"protocol">() == "MQTT")
        .and_where(clientId == ruvia::pg_expr::any(ruvia::pg_expr::array(clientIds)));
    if (excludedId) {
        query.and_where(Link::column<"id">() != *excludedId);
    }
    const auto matches = co_await query.get_many<entities::MqttClient>();
    for (const auto& match : matches) {
        const auto found = clients.find({ service::utils::mqtt::brokerHostKey(match.get<"host">()), match.get<"port">() });
        if (found != clients.end() && found->second == match.get<"client_id">()) {
            service::common::fail(kDuplicateTargetErrorCode, "同一 MQTT Broker 的 Client ID 已被其他链路使用", 409);
        }
    }
}

ruvia::task<void> ensureAvailable(ruvia::db_transaction& transaction, const std::string& name, const std::string& mode, const std::string& ip, std::int64_t port, const std::optional<std::string>& excludedId) {
    co_await ruvia::pg_transaction(transaction).advisory_lock(name, message::lock::kLinkNameSeed);
    const auto nameTaken = entities::LinkEntity::column<"name">().to_expr() == ruvia::db_expr::value(name);
    auto queryBuilder = transaction.repository<entities::LinkEntity>().query_builder();
    queryBuilder.select({ { "value0", sql::integer(1) } }).where(entities::LinkEntity::column<"deleted_at">().is_null());
    if (mode == "TCP Server") {
        const auto listener = ip + ":" + std::to_string(port);
        co_await ruvia::pg_transaction(transaction).advisory_lock(listener, message::lock::kLinkListenerSeed);
        const auto endpoint = entities::LinkEntity::column<"endpoint">().to_expr();
        const auto endpointPort = ruvia::pg_expr::json_get_text(endpoint, "port");
        const auto endpointPortText = ruvia::db_expr::coalesce({ endpointPort, ruvia::db_expr::value("") });
        const auto endpointPortIsInteger = ruvia::pg_expr::regex(endpointPortText, "^[0-9]{1,5}$");
        const auto safeEndpointPort = ruvia::db_expr::case_when({ { endpointPortIsInteger, ruvia::db_expr(endpointPort).cast(ruvia::db_data_type::integer) } }, ruvia::db_expr::value(0).cast(ruvia::db_data_type::integer));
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

ruvia::task<CollectorLink> prepareLink(service::middleware::RequestContext& c, ruvia::db_transaction& transaction, const SaveLinkBody& body, const entities::EditableLink* current = nullptr, std::optional<std::string> excludedId = std::nullopt) {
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
    const auto clients = LinkTargetService::validateConfiguration(mode, protocol, ip, port, targets, passwords);
    co_await ensureAvailable(transaction, name, mode, ip, port, excludedId);
    if (!clients.empty()) {
        co_await ensureMqttClientsAvailable(transaction, clients, excludedId);
    }
    auto id = excludedId ? std::move(*excludedId) : service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    auto endpointJson = LinkTargetService::serializeEndpoint(mode, ip, port, targets, service::common::masterSecretKey(c), id, passwords);
    co_return CollectorLink{ std::move(id), std::move(name), std::move(protocol), std::move(endpointJson), std::move(status) };
}

} // namespace

ruvia::task<void> LinkService::create(service::middleware::RequestContext& c, const SaveLinkBody& body) {
    requireCollector(body);
    infra::database::CommitId xid;
    (void)co_await infra::database::commitAndNotify(
        infra::database::onCommit(c, xid),
        [&c, &body, &xid](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
            auto [id, name, protocol, endpointJson, status] = co_await prepareLink(c, transaction, body);
            entities::LinkEntity link;
            link.set<"id">(id);
            link.set<"name">(name);
            link.set<"protocol">(protocol);
            link.set<"endpoint">(endpointJson);
            link.set<"status">(status);
            link.set<"created_by">(c.userId);
            link.set<"execution">("collector");
            auto insert = transaction.repository<entities::LinkEntity>().insert_builder();
            insert.values(link);
            (void)co_await xid.execute(insert);
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.worker_state<service::common::UuidV7State>(),
                c.userId,
                "link",
                id
            );
            co_return std::move(id);
        },
        [&](const std::string& linkId) {
            common::configurationChanged(c);
            common::changed(c, message::live::topic::kAuth);
            common::changed(c, message::live::topic::kLink, linkId);
        }
    );
}

ruvia::task<void> LinkService::update(service::middleware::RequestContext& c, std::string_view id, const SaveLinkBody& body) {
    requireCollector(body);
    (void)co_await infra::database::commitAndNotify(
        infra::database::onRow<entities::LinkEntity>(c, id),
        [&c, id, &body](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            auto lookupBuilder = transaction.repository<entities::LinkEntity>().query_builder();
            lookupBuilder.select({ { "mode", ruvia::pg_expr::json_get_text(entities::LinkEntity::column<"endpoint">().to_expr(), "mode") }, entities::LinkEntity::column<"protocol">().select(), { "created_by", sql::text(entities::LinkEntity::column<"created_by">().to_expr()) }, { "endpoint", sql::text(entities::LinkEntity::column<"endpoint">().to_expr()) } }).where(sql::activeId<entities::LinkEntity>(id) && entities::LinkEntity::column<"execution">() == "collector");
            lookupBuilder.lock({ .mode_ = ruvia::db_row_lock::update });
            const auto current = co_await lookupBuilder.get_first<entities::EditableLink>();
            if (!current) {
                service::common::fail(kNotFoundErrorCode, "链路不存在", 404);
            }
            co_await requireLinkAccess(transaction, c.userId, id, current->get<"created_by">(), "write");
            const auto config = co_await prepareLink(c, transaction, body, &*current, std::string(id));
            auto queryBuilder = transaction.repository<entities::LinkEntity>().update_builder();
            queryBuilder.set(entities::LinkEntity::column<"name">().set(config.name)).set(entities::LinkEntity::column<"endpoint">().set(ruvia::db_expr::value(config.endpointJson).cast(ruvia::db_data_type::jsonb))).set(entities::LinkEntity::column<"status">().set(config.status)).set(entities::LinkEntity::column<"updated_at">().set_now()).where(entities::LinkEntity::column<"id">() == config.id && entities::LinkEntity::column<"deleted_at">().is_null() && entities::LinkEntity::column<"execution">() == "collector");
            const auto nameChanged = entities::LinkEntity::column<"name">().to_expr().is_distinct_from(ruvia::db_expr::value(config.name));
            const auto endpointChanged = entities::LinkEntity::column<"endpoint">().to_expr().is_distinct_from(ruvia::db_expr::value(config.endpointJson).cast(ruvia::db_data_type::jsonb));
            const auto statusChanged = entities::LinkEntity::column<"status">().to_expr().is_distinct_from(ruvia::db_expr::value(config.status));
            queryBuilder.and_where((nameChanged || endpointChanged) || statusChanged);
            co_return (co_await queryBuilder.execute()).affected_rows() != 0;
        },
        [&](bool updated) {
            if (updated) {
                common::configurationChanged(c);
                common::changed(c, message::live::topic::kLink, id);
            }
        }
    );
}

ruvia::task<void> LinkService::remove(service::middleware::RequestContext& c, std::string_view id) {
    (void)co_await infra::database::commitAndNotify(
        infra::database::onRow<entities::LinkEntity>(c, id),
        [&c, id](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            ruvia::db_find_options options;
            options.where_ = entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null();
            options.lock_ = ruvia::db_lock_options{};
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
            co_return link->get<"debug_enabled">();
        },
        [&](bool debugging) {
            if (debugging) {
                common::outboxPublished(c);
            }
            common::configurationChanged(c);
            common::changed(c, message::live::topic::kLink, id);
        }
    );
}

} // namespace service::link
