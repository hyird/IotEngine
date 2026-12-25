#include <exception>
#include <utility>

#include <ruvia/db_pg_query.h>

#include "service/common/database/expression.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/worker/port.h"
#include "service/infra/logging/log.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/config/write.internal.h"
#include "service/modules/protocol/derived/derived.service.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/protocol/protocol.error.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/protocol/validation/validation.service.h"
#include "service/modules/system/role/role.service.h"

namespace service::protocol::internal {

// 更新与加点在事务前检查所有权，删除则在取得配置锁后的事务内检查。
ruvia::task<std::string> ownedProtocol(middleware::RequestContext& c, std::string_view id, ruvia::db_transaction* transaction) {
    ruvia::db_find_options options;
    options.where_ = common::database::activeId<entities::ProtocolConfigEntity>(id);
    if (transaction) {
        options.lock_ = ruvia::db_lock_options{};
    }
    const auto existing = co_await (transaction ? transaction->repository<entities::ProtocolConfigEntity>().find_first(options) : db(c).repository<entities::ProtocolConfigEntity>().find_first(options));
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
    ruvia::db_find_options options;
    options.where_ = service::common::database::activeId<entities::ProtocolConfigEntity>(id);
    options.lock_ = ruvia::db_lock_options{};
    auto locked = co_await transaction.repository<entities::ProtocolConfigEntity>().find_first(options);
    if (!locked) {
        service::common::fail(16001, "协议配置不存在", 404);
    }
    co_return std::move(*locked);
}

ruvia::task<References> references(ruvia::db_transaction& transaction, std::string_view configId) {
    using Device = service::device::entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    const auto edgeNodeId = common::database::text(Link::column<"edge_node_id">("l").to_expr());
    auto query = transaction.repository<Device>().query_builder("d");
    query.select({ Device::column<"id">("d").coalesce_text("", "device"), Link::column<"edge_node_id">("l").coalesce_text("", "node") })
        .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .join<Source>(ruvia::db_join_type::left, "io", Source::column<"device_id">("io") == Device::column<"id">("d"))
        .where((Device::column<"protocol_config_id">("d").to_expr() == common::database::uuid(configId)) || (Source::column<"protocol_config_id">("io").to_expr() == common::database::uuid(configId)))
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Link::column<"deleted_at">("l").is_null())
        .order_by(edgeNodeId);
    References result;
    for (auto rows = co_await query.get_many<entities::ConfigBinding>(); auto& row : rows) {
        if (!result.devices.empty()) {
            result.devices.push_back(',');
        }
        result.devices.append(row.get<"device">());
        const auto& node = row.get<"node">();
        if (!node.empty() && (result.nodes.empty() || result.nodes.back() != node)) {
            result.nodes.push_back(std::move(row).take<"node">());
        }
    }
    co_return result;
}

ruvia::task<Projection> stageUpdate(
    middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view id,
    std::span<const ruvia::db_assignment> changes,
    std::optional<References> bindings
) {
    (void)co_await transaction.repository<entities::ProtocolConfigEntity>().update(
        service::common::database::activeId<entities::ProtocolConfigEntity>(id),
        changes
    );
    if (!bindings) {
        bindings = co_await references(transaction, id);
    }
    for (auto& nodeId : bindings->nodes) {
        nodeId = co_await common::stageEdgeSnapshot(c, transaction, nodeId, c.userId);
    }
    co_return Projection{ std::move(bindings->devices), std::move(bindings->nodes) };
}

void Projection::notify(middleware::RequestContext& c, std::string_view id) const {
    if (!devices.empty()) {
        common::configurationChanged(c, devices);
        // 同一方案的主设备和外部 IO 共用一次投影通知；UUID 列表超限时按全域重读。
        const std::string_view ids = devices.size() < 37 * message::live::kMaximumIds ? std::string_view(devices) : std::string_view{};
        common::changed(c, message::live::topic::kDevice, ids);
    }
    if (!events.empty()) {
        common::outboxReady(c);
    }
    common::changed(c, message::live::topic::kProtocol, id);
}

ruvia::task<void> Projection::deliver(middleware::RequestContext& c, std::string_view id) const {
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
