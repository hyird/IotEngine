#include "service/modules/protocol/config/config.service.h"

#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/protocol/config/bindings.internal.h"
#include "service/modules/protocol/config/write.internal.h"
#include "service/modules/protocol/external_io/external_io.service.h"
#include "service/modules/protocol/protocol.tables.entity.h"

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
    const auto protocol = body.get<"protocol">().view();
    const auto name = body.get<"name">().view();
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
    entities::ProtocolConfigEntity configuration;
    if (body.is_null<"enabled">() || protocol == "ExternalIO") {
        auto normalized = body.clone();
        if (body.is_null<"enabled">()) {
            normalized.set<"enabled">(true);
        }
        if (protocol == "ExternalIO") {
            normalized.set<"config">(ProtocolExternalIoService::externalIoConfigJson(*std::move(normalized).take<"config">()));
        }
        ruvia::apply_model_patch(configuration, normalized);
    } else {
        ruvia::apply_model_patch(configuration, body);
    }
    configuration.set<"id">(id).set<"created_by">(c.userId);
    if (!body.get<"remark">() || body.get<"remark">()->view().empty()) {
        configuration.set_null<"remark">();
    }
    co_await db(c).in_transaction([&configuration](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        (void)co_await transaction.repository<entities::ProtocolConfigEntity>().insert(configuration);
    });
    common::changed(c, message::live::topic::kProtocol, id);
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

    struct Update final {
        internal::BindingChanges bindings;
        internal::Projection projection;
    };

    const auto result = co_await infra::database::commitAndNotify(db(c), [&c, id, &body, &protocol](ruvia::db_transaction& transaction) -> ruvia::task<Update> {
        Update update;
        const auto locked = co_await internal::lockConfig(transaction, id);
        if (body.is_null<"config">()) {
            service::common::fail(16004, "config 必须是对象", 400);
        }
        const auto& name = body.get<"name">();
        const auto& remark = body.get<"remark">();
        const auto& config = body.get<"config">();
        const auto& enabled = body.get<"enabled">();
        internal::References references;
        if (config || (enabled && *enabled != locked.get<"enabled">())) {
            references = co_await internal::references(transaction, id);
        }
        if (config) {
            update.bindings = co_await internal::validateConfigChange(c, transaction, id, protocol, locked.get<"config">(), *config, references.nodes);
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
        update.projection = co_await internal::stageUpdate(c, transaction, id, changes, std::move(references));
        co_return update;
    },
                                                                  [&](const Update& update) {
                                                                      update.projection.notify(c, id);
                                                                      if (!update.bindings.devices.empty()) {
                                                                          common::changed(c, message::live::topic::kDevice, message::live::joinIds(update.bindings.devices));
                                                                      }
                                                                      if (update.bindings.ioNodes) {
                                                                          common::changed(c, message::live::topic::kEdgeIo, *update.bindings.ioNodes);
                                                                      }
                                                                  });
    co_await result.projection.deliver(c, id);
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
    });
    common::changed(c, message::live::topic::kProtocol, id);
}

} // namespace service::protocol
