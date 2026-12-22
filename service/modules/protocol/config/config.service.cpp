#include "service/modules/protocol/config/config.service.h"

#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/protocol/config/bindings.internal.h"
#include "service/modules/protocol/config/write.internal.h"
#include "service/modules/protocol/external_io/external_io.service.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/system/outbox/outbox.service.h"

namespace service::protocol {

namespace {

void validateProtocol(std::string_view protocol) {
    if (protocol != "SL651" && protocol != "Modbus" && protocol != "S7" &&
        protocol != "MC" && protocol != "FINS" && protocol != "DLT645" && protocol != "MQTT" && protocol != "ExternalIO") {
        service::common::fail(16003, "不支持的协议类型", 400);
    }
}

void validateName(std::string_view name) {
    if (name.empty() || name.size() > 64) {
        service::common::fail(16002, "配置名称长度必须在 1 - 64 之间", 400);
    }
}

ruvia::task<void> ensureNameAvailable(service::middleware::RequestContext& c, std::string_view name, std::optional<std::string_view> excludedId) {
    ruvia::db_find_options options;
    options.where_ = entities::ProtocolConfigEntity::column<"deleted_at">().is_null() &&
        entities::ProtocolConfigEntity::column<"name">() == name;
    if (excludedId) {
        options.where_ = std::move(options.where_) && entities::ProtocolConfigEntity::column<"id">() != *excludedId;
    }
    if (co_await db(c).repository<entities::ProtocolConfigEntity>().exists(options)) {
        service::common::fail(16005, "配置名称已存在", 409);
    }
}

} // namespace

ruvia::task<void> ProtocolConfigService::create(service::middleware::RequestContext& c, const CreateProtocolBody& body) {
    const std::string protocol(body.get<"protocol">().view());
    const std::string name(body.get<"name">().view());
    validateProtocol(protocol);
    validateName(name);
    if (body.is_null<"config">()) {
        service::common::fail(16004, "config 必须是对象", 400);
    }
    if (!body.get<"config">()) {
        service::common::fail(16004, "config 不能为空", 400);
    }
    internal::validateNewConfig(c, protocol, *body.get<"config">());
    co_await ensureNameAvailable(c, name, std::nullopt);
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const auto& config = body.get<"config">();
    const auto& remark = body.get<"remark">();
    const bool enabled = body.get<"enabled">().value_or(true);
    co_await db(c).in_transaction([&c, &id, &name, &protocol, &config, &remark, enabled](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        entities::ProtocolConfigEntity configuration;
        configuration.set<"id">(id);
        configuration.set<"protocol">(protocol);
        configuration.set<"name">(name);
        configuration.set<"enabled">(enabled);
        configuration.set<"config">(protocol == "ExternalIO" ? ProtocolExternalIoService::externalIoConfigJson(config->view()) : std::string(config->view()));
        configuration.set<"created_by">(c.userId);
        if (remark && !remark->view().empty()) {
            configuration.set<"remark">(remark->view());
        } else {
            configuration.set_null<"remark">();
        }
        (void)co_await transaction.repository<entities::ProtocolConfigEntity>().insert(configuration);
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "created", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> ProtocolConfigService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateProtocolBody& body) {
    const auto protocol = co_await internal::ownedProtocol(c, id);
    if (const auto& requested = body.get<"protocol">()) {
        if (requested->view().empty()) {
            service::common::fail(16003, "protocol 不能为空", 400);
        }
        if (requested->view() != protocol) {
            service::common::fail(16006, "协议类型不可修改", 409);
        }
    }
    if (const auto& name = body.get<"name">()) {
        validateName(name->view());
        co_await ensureNameAvailable(c, name->view(), id);
    }
    const auto events = co_await db(c).in_transaction([&c, id, &body, &protocol](ruvia::db_transaction& transaction) -> ruvia::task<std::vector<std::string>> {
        const auto locked = co_await internal::lockConfig(transaction, id);
        if (body.is_null<"config">()) {
            service::common::fail(16004, "config 必须是对象", 400);
        }
        auto nodeIds = co_await internal::edgeNodeReferences(transaction, id);
        const auto& name = body.get<"name">();
        const auto& remark = body.get<"remark">();
        const auto& config = body.get<"config">();
        const auto& enabled = body.get<"enabled">();
        if (config) {
            co_await internal::validateConfigChange(c, transaction, id, protocol, locked.get<"config">(), *config, nodeIds);
        }
        std::vector<ruvia::db_assignment> changes{ entities::ProtocolConfigEntity::column<"updated_at">().set_now() };
        if (name) {
            changes.push_back(entities::ProtocolConfigEntity::column<"name">().set(name->view()));
        }
        if (enabled) {
            changes.push_back(entities::ProtocolConfigEntity::column<"enabled">().set(*enabled));
        }
        if (config) {
            const auto column = entities::ProtocolConfigEntity::column_name<"config">();
            changes.push_back({ column, ruvia::pg_expr::json_concat(ruvia::db_expr::column(column), ruvia::db_expr::value(config->view()).cast(ruvia::db_data_type::jsonb)) });
        }
        if (body.is_present<"remark">()) {
            changes.push_back(entities::ProtocolConfigEntity::column<"remark">().set(remark && !remark->view().empty() ? ruvia::db_expr::value(remark->view()) : ruvia::db_expr::null()));
        }
        co_return co_await internal::stageUpdate(c, transaction, id, changes, std::move(nodeIds));
    });
    co_await internal::publishUpdate(c, id, events);
}

ruvia::task<void> ProtocolConfigService::remove(service::middleware::RequestContext& c, std::string_view id) {
    co_await db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        (void)co_await internal::ownedProtocol(c, id, &transaction);
        ruvia::db_find_options used;
        used.where_ = service::device::entities::DeviceEntity::column<"protocol_config_id">() == id &&
            service::device::entities::DeviceEntity::column<"deleted_at">().is_null();
        if (co_await transaction.repository<service::device::entities::DeviceEntity>().exists(used)) {
            service::common::fail(16008, "协议配置已被设备使用，请先删除关联设备", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            entities::ProtocolConfigEntity::column<"deleted_at">().set_now(),
            entities::ProtocolConfigEntity::column<"updated_at">().set_now()
        };
        (void)co_await transaction.repository<entities::ProtocolConfigEntity>().update(
            service::common::database::activeId<entities::ProtocolConfigEntity>(id),
            deletionChanges
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "deleted", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

} // namespace service::protocol
