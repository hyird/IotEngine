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
#include "service/entities/device.entity.h"
#include "service/entities/protocol.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/protocol/config/bindings.internal.h"
#include "service/modules/protocol/config/write.internal.h"
#include "service/modules/protocol/external_io/external_io.service.h"

namespace service::protocol {

namespace {

service::common::Result<void> validateProtocol(std::string_view protocol) {
    if (protocol != "SL651" && protocol != "Modbus" && protocol != "S7" &&
        protocol != "MC" && protocol != "FINS" && protocol != "DLT645" && protocol != "MQTT" && protocol != "ExternalIO") {
        return service::common::err(16003, "不支持的协议类型", 400);
    }
    return {};
}

service::common::Result<void> validateName(std::string_view name) {
    if (name.empty() || name.size() > 64) {
        return service::common::err(16002, "配置名称长度必须在 1 - 64 之间", 400);
    }
    return {};
}

ruvia::task<service::common::Result<void>> ensureNameAvailable(ruvia::db_transaction& tx, std::string_view name, std::optional<std::string_view> excludedId) {
    co_await ruvia::pg_transaction(tx).advisory_lock(name, message::lock::kProtocolNameSeed);
    ruvia::db_find_options options;
    options.where_ = service::entities::ProtocolConfigEntity::column<"deleted_at">().is_null() &&
        service::entities::ProtocolConfigEntity::column<"name">() == name;
    if (excludedId) {
        options.where_ = std::move(options.where_) && service::entities::ProtocolConfigEntity::column<"id">() != *excludedId;
    }
    if (co_await tx.repository<service::entities::ProtocolConfigEntity>().exists(options)) {
        co_return service::common::err(16005, "配置名称已存在", 409);
    }
    co_return service::common::Result<void>{};
}

} // namespace

service::entities::ProtocolConfigEntity internal::configurationForInsert(const CreateProtocolBody& body) {
    service::entities::ProtocolConfigEntity configuration;
    const bool externalIo = body.get<"protocol">().view() == "ExternalIO";
    if (body.is_null<"enabled">() || externalIo) {
        auto normalized = body.clone();
        if (body.is_null<"enabled">()) {
            normalized.set<"enabled">(true);
        }
        if (externalIo) {
            normalized.set<"config">(ProtocolExternalIoService::externalIoConfigJson(*std::move(normalized).take<"config">()));
        }
        ruvia::apply_model_patch(configuration, std::move(normalized));
    } else {
        ruvia::apply_model_patch(configuration, body);
    }
    // 补丁不写入缺席字段；创建时仍须落库模型默认值或业务赋值。
    if (!body.is_present<"enabled">()) {
        configuration.set<"enabled">(body.get<"enabled">().value_or(true));
    }
    const auto& remark = body.get<"remark">();
    if (!remark || remark->empty()) {
        configuration.set_null<"remark">();
    } else if (!body.is_present<"remark">()) {
        configuration.set<"remark">(remark->view());
    }
    return configuration;
}

ruvia::task<service::common::Result<void>> ProtocolConfigService::create(service::middleware::RequestContext& c, const CreateProtocolBody& body) {
    const auto protocol = body.get<"protocol">().view();
    const auto name = body.get<"name">().view();
    if (auto valid = validateProtocol(protocol); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (auto valid = validateName(name); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (body.is_null<"config">()) {
        co_return service::common::err(16004, "config 必须是对象", 400);
    }
    if (!body.get<"config">()) {
        co_return service::common::err(16004, "config 不能为空", 400);
    }
    if (auto valid = internal::validateNewConfig(c, protocol, *body.get<"config">()); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    auto configuration = internal::configurationForInsert(body);
    configuration.set<"id">(id).set<"created_by">(c.userId);
    infra::database::CommitId xid;
    co_return co_await infra::database::commitAndNotify(
        infra::database::onCommit(c, xid),
        [&configuration, name, &xid](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<void>> {
            if (auto available = co_await ensureNameAvailable(transaction, name, std::nullopt); !available) {
                co_return service::common::err(std::move(available.error()));
            }
            auto insert = transaction.repository<service::entities::ProtocolConfigEntity>().insert_builder();
            insert.values(configuration);
            (void)co_await xid.execute(insert);
            co_return service::common::Result<void>{};
        },
        [&] {
            common::changed(c, message::live::topic::kProtocol, id);
        }
    );
}

ruvia::task<service::common::Result<void>> ProtocolConfigService::update(service::middleware::RequestContext& c, std::string_view configId, const UpdateProtocolBody& body) {
    const auto id = ruvia::uuid::try_parse(configId).value().to_string();
    const auto protocolResult = co_await internal::ownedProtocol(c, id);
    if (!protocolResult) {
        co_return service::common::err(protocolResult.error());
    }
    const auto& protocol = *protocolResult;
    if (const auto& requested = body.get<"protocol">()) {
        if (requested->view().empty()) {
            co_return service::common::err(16003, "protocol 不能为空", 400);
        }
        if (requested->view() != protocol) {
            co_return service::common::err(16006, "协议类型不可修改", 409);
        }
    }
    if (const auto& name = body.get<"name">()) {
        if (auto valid = validateName(name->view()); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
    }

    struct Update final {
        std::optional<std::string> ioNodes;
        internal::Projection projection;
    };

    const auto result = co_await infra::database::commitAndNotify(
        infra::database::onRow<service::entities::ProtocolConfigEntity>(c, id),
        [&c, &id, &body, &protocol](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<Update>> {
            Update update;
            const auto locked = co_await internal::lockConfig(transaction, id);
            if (!locked) {
                co_return service::common::err(locked.error());
            }
            if (body.is_null<"config">()) {
                co_return service::common::err(16004, "config 必须是对象", 400);
            }
            const auto& name = body.get<"name">();
            const auto& remark = body.get<"remark">();
            const auto& config = body.get<"config">();
            const auto& enabled = body.get<"enabled">();
            internal::References references;
            if (config || (enabled && *enabled != locked->get<"enabled">())) {
                references = co_await internal::references(transaction, id);
            }
            if (config) {
                auto ioNodes = co_await internal::validateConfigChange(c, transaction, id, protocol, locked->get<"config">(), *config, references.nodes);
                if (!ioNodes) {
                    co_return service::common::err(std::move(ioNodes.error()));
                }
                update.ioNodes = std::move(*ioNodes);
            }
            std::vector<ruvia::db_assignment> changes{ service::entities::ProtocolConfigEntity::column<"updated_at">().set_now() };
            if (name && name->view() != locked->get<"name">()) {
                if (auto available = co_await ensureNameAvailable(transaction, name->view(), id); !available) {
                    co_return service::common::err(std::move(available.error()));
                }
                changes.push_back(service::entities::ProtocolConfigEntity::column<"name">().set(name->view()));
            }
            if (enabled && *enabled != locked->get<"enabled">()) {
                changes.push_back(service::entities::ProtocolConfigEntity::column<"enabled">().set(*enabled));
            }
            if (config) {
                const auto column = service::entities::ProtocolConfigEntity::column_name<"config">();
                changes.push_back({ column, ruvia::pg_expr::json_concat(ruvia::db_expr::column(column), ruvia::db_expr::value(config->view()).cast(ruvia::db_data_type::jsonb)) });
            }
            if (remark || body.is_null<"remark">()) {
                const auto nextRemark = remark && !remark->view().empty() ? std::optional<std::string_view>(remark->view()) : std::nullopt;
                const bool remarkChanged = nextRemark
                    ? (locked->is_null<"remark">() || locked->get<"remark">() != *nextRemark)
                    : !locked->is_null<"remark">();
                if (remarkChanged) {
                    changes.push_back(service::entities::ProtocolConfigEntity::column<"remark">().set(nextRemark ? ruvia::db_expr::value(*nextRemark) : ruvia::db_expr::null()));
                }
            }
            auto projection = co_await internal::stageUpdate(c, transaction, id, changes, std::move(references));
            if (!projection) {
                co_return service::common::err(std::move(projection.error()));
            }
            update.projection = std::move(*projection);
            co_return update;
        },
        [&](const Update& update) {
            update.projection.notify(c, id);
            if (update.ioNodes) {
                common::changed(c, message::live::topic::kEdgeIo, *update.ioNodes);
            }
        }
    );
    if (!result) {
        co_return service::common::err(result.error());
    }
    co_await result->projection.deliver(c, id);
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> ProtocolConfigService::remove(service::middleware::RequestContext& c, std::string_view id) {
    co_return co_await infra::database::commitAndNotify(
        infra::database::onRow<service::entities::ProtocolConfigEntity>(c, id),
        [&c, id](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<void>> {
            const auto protocol = co_await internal::ownedProtocol(c, id, &transaction);
            if (!protocol) {
                co_return service::common::err(protocol.error());
            }
            ruvia::db_find_options used;
            used.where_ = service::entities::DeviceEntity::column<"protocol_config_id">() == id &&
                service::entities::DeviceEntity::column<"deleted_at">().is_null();
            using Source = service::entities::ExternalIoSourceEntity;
            if (co_await transaction.repository<service::entities::DeviceEntity>().exists(used) ||
                (*protocol == "ExternalIO" && co_await transaction.repository<Source>().exists({ .where_ = Source::column<"protocol_config_id">() == id }))) {
                co_return service::common::err(16008, "协议配置已被设备使用，请先删除关联设备", 409);
            }
            const ruvia::db_assignment deletionChanges[]{
                service::entities::ProtocolConfigEntity::column<"deleted_at">().set_now(),
                service::entities::ProtocolConfigEntity::column<"updated_at">().set_now()
            };
            (void)co_await transaction.repository<service::entities::ProtocolConfigEntity>().update(
                service::common::database::activeId<service::entities::ProtocolConfigEntity>(id),
                deletionChanges
            );
            co_return service::common::Result<void>{};
        },
        [&] {
            common::changed(c, message::live::topic::kProtocol, id);
        }
    );
}

} // namespace service::protocol
