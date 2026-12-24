#include "service/modules/device/debug/debug.service.h"

#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_entity_codec.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/packet_log/packet_log.message.h"
#include "service/infra/database/commit.h"
#include "service/modules/debug/debug.service.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/link/link.tables.entity.h"

namespace service::device {

namespace sql = service::common::database;

ruvia::task<void> DeviceDebugService::renewLease(ruvia::redis_executor redis, std::string_view id) {
    return service::debug::extendLease(std::move(redis), message::packet_log::leaseKey("device", id));
}

ruvia::task<ruvia::model_boxed_array<service::debug::DebugAcquisitionDto>> DeviceDebugService::packets(service::middleware::RequestContext& c, std::string_view id) {
    co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner);
    co_await renewLease(redis(c), id);
    co_return co_await service::debug::packets(redis(c), message::packet_log::deviceIndexKey(id));
}

ruvia::task<void> DeviceDebugService::setEnabled(service::middleware::RequestContext& c, std::string_view id, bool enabled) {
    co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner);
    const auto write = co_await infra::database::commitAndNotify(db(c), [&c, id, enabled](ruvia::db_transaction& transaction) -> ruvia::task<debug::DebugWrite> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        using Link = service::link::entities::LinkEntity;
        using Device = entities::DeviceEntity;
        auto target = transaction.repository<Device>().query_builder("d");
        target.select({ Device::column<"debug_enabled">("d").select(), Link::column<"edge_node_id">("l").coalesce_text() })
            .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
            .where(Device::column<"id">("d") == id && Device::column<"deleted_at">("d").is_null())
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto current = co_await target.get_first<entities::DebugState>();
        if (!current) {
            service::common::fail(18001, "设备不存在", 404);
        }
        const bool changed = current->get<"debug_enabled">() != enabled;
        if (changed || enabled) {
            auto update = transaction.repository<Device>().update_builder();
            update.set(Device::column<"debug_enabled">().set(enabled)).where(sql::activeId<Device>(id));
            if (changed) {
                update.set(Device::column<"updated_at">().set_now());
            }
            (void)co_await update.execute();
        }
        debug::DebugWrite result{ changed, {} };
        const auto& node = current->get<"edge_node_id">();
        if (changed && !node.empty()) {
            result.snapshot = co_await common::stageEdgeSnapshot(c, transaction, node, c.userId);
        }
        co_return result;
    },
                                                                 [&](const debug::DebugWrite& pending) {
                                                                     pending.publish(c, message::live::topic::kDevice, id, enabled);
                                                                 });
    co_await service::debug::setLease(redis(c), message::packet_log::leaseKey("device", id), enabled);
    if (!write.snapshot.empty()) {
        (void)co_await common::queueEdgeSnapshot(c, write.snapshot);
    }
}

} // namespace service::device
