#include <exception>
#include <utility>

#include <ruvia/db_pg_query.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/config/write.internal.h"
#include "service/modules/protocol/derived/derived.service.h"
#include "service/modules/protocol/protocol.error.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/protocol/validation/validation.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/system/role/role.service.h"

namespace service::protocol::internal {

// 更新与加点在事务前检查所有权，删除则在取得配置锁后的事务内检查。
ruvia::task<std::string> ownedProtocol(middleware::RequestContext& c, std::string_view id, ruvia::db_transaction* transaction) {
    auto configs = transaction ? transaction->repository<entities::ProtocolConfigEntity>() : db(c).repository<entities::ProtocolConfigEntity>();
    ruvia::db_find_options options;
    options.where_ = common::database::activeId<entities::ProtocolConfigEntity>(id);
    const auto existing = co_await configs.find_first(options);
    if (!existing) {
        common::fail(kNotFoundErrorCode, "协议配置不存在", 404);
    }
    if (c.userId != existing->get<"created_by">()) {
        const auto authority = co_await (transaction ? service::role::RoleService::authority(*transaction, c.userId) : service::role::RoleService::authority(db(c), c.userId));
        if (!authority.superadmin) {
            common::fail(kPermissionDeniedErrorCode, "只能修改或删除自己创建的协议配置", 403);
        }
    }
    co_return existing->get<"protocol">();
}

void validateNewConfig(middleware::RequestContext& c, std::string_view protocol, const ruvia::json_value& config) {
    ProtocolValidationService::validateConfig(common::requirePort<common::MqttReportPort>(c, "MQTT report port is not registered"), protocol, config, true);
    (void)ProtocolDerivedService::validateDerivedPoints(common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered"), config);
}

ruvia::task<entities::ProtocolConfigEntity> lockConfig(ruvia::db_transaction& transaction, std::string_view id) {
    co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
    ruvia::db_find_options options;
    options.where_ = service::common::database::activeId<entities::ProtocolConfigEntity>(id);
    options.lock_ = ruvia::db_lock_options{};
    auto locked = co_await transaction.repository<entities::ProtocolConfigEntity>().find_first(options);
    if (!locked) {
        service::common::fail(16001, "协议配置不存在", 404);
    }
    co_return std::move(*locked);
}

ruvia::task<std::vector<std::string>> edgeNodeReferences(ruvia::db_transaction& transaction, std::string_view configId) {
    using Device = service::device::entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    const auto edgeNodeId = common::database::text(Link::column<"edge_node_id">("l").to_expr());
    auto query = transaction.repository<Device>().query_builder("d");
    query.select({ { "value0", edgeNodeId } })
        .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .join<Source>(ruvia::db_join_type::left, "io", Source::column<"device_id">("io") == Device::column<"id">("d"))
        .where((Device::column<"protocol_config_id">("d").to_expr() == common::database::uuid(configId)) || (Source::column<"protocol_config_id">("io").to_expr() == common::database::uuid(configId)))
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Link::column<"execution">("l").to_expr() == "edge")
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Link::column<"edge_node_id">("l").is_not_null())
        .distinct()
        .order_by(edgeNodeId);
    return query.get_scalars<std::string>();
}

ruvia::task<std::vector<std::string>> stageUpdate(
    middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view id,
    std::span<const ruvia::db_assignment> changes,
    std::optional<std::vector<std::string>> nodeIds
) {
    (void)co_await transaction.repository<entities::ProtocolConfigEntity>().update(
        service::common::database::activeId<entities::ProtocolConfigEntity>(id),
        changes
    );
    co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "updated", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    if (!nodeIds) {
        nodeIds = co_await edgeNodeReferences(transaction, id);
    }
    for (auto& nodeId : *nodeIds) {
        nodeId = co_await common::stageEdgeSnapshot(c, transaction, nodeId, c.userId);
    }
    co_return std::move(*nodeIds);
}

ruvia::task<void> publishUpdate(middleware::RequestContext& c, std::string_view id, const std::vector<std::string>& events) {
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
            .projectProtocol(service::common::connectionContext(c), id);
    } catch (const std::exception& error) {
        LOG_WARN << "protocol post-update telemetry-projection failed: config=" << id << " error=" << error.what();
    }
    for (const auto& eventId : events) {
        try {
            (void)co_await service::common::queueEdgeSnapshot(c, eventId);
        } catch (const std::exception& error) {
            LOG_WARN << "protocol edge config sync failed: event=" << eventId
                     << " config=" << id << " error=" << error.what();
        }
    }
}

} // namespace service::protocol::internal
