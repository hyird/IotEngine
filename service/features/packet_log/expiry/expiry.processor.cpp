#include "service/features/packet_log/expiry/expiry.processor.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <stdexcept>
#include <string>
#include <type_traits>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/packet_log/packet_log.message.h"
#include "service/common/types/uuid.h"
#include "service/features/packet_log/expiry/expiry.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"

namespace service::packet_log {
namespace {
using Outbox = service::system::entities::OutboxEventEntity;
using Device = service::device::entities::DeviceEntity;
using Link = service::link::entities::LinkEntity;
using Node = service::edge_node::entities::EdgeNodeEntity;

// The acquisition fence is always acquired before the event row, including
// in management writes that supersede this event via the debug trigger.
template <typename Resource>
ruvia::task<void> disable(ruvia::web_worker_context& context, ruvia::db_transaction& tx, std::string_view kind, std::string_view id) {
    auto changed = tx.repository<Resource>().update_builder();
    changed.set(Resource::template column<"debug_enabled">().set(false))
        .set(Resource::template column<"updated_at">().set_now())
        .where(common::database::activeId<Resource>(id) && Resource::template column<"debug_enabled">().is_true());
    if (!(co_await changed.execute()).affected_rows()) {
        co_return;
    }
    Outbox event;
    event.set<"id">(infra::nextUuidV7(context.worker_state<common::UuidV7State>()));
    event.set<"event_type">("config.changed");
    event.set<"aggregate_type">(kind);
    event.set<"aggregate_id">(id);
    event.set<"action">("updated");
    event.set<"schema_version">(1);
    (void)co_await tx.repository<Outbox>().insert(event);

    auto target = tx.repository<Link>().query_builder("l");
    if constexpr (std::is_same_v<Resource, Device>) {
        target.join<Device>(ruvia::db_join_type::inner, "d", Device::column<"link_id">("d") == Link::column<"id">("l"))
            .where(Device::column<"id">("d") == id);
    } else {
        target.where(Link::column<"id">("l") == id);
    }
    target.join<Node>(ruvia::db_join_type::inner, "n", Node::column<"id">("n") == Link::column<"edge_node_id">("l"))
        .and_where(Node::column<"enrollment_status">("n") == "approved")
        .and_where(ruvia::pg_expr::json_get_text(Node::column<"capability">("n").to_expr(), "deviceConfig") == "true")
        .select({ Resource::template column<"created_by">(std::is_same_v<Resource, Device> ? "d" : "l").coalesce_text(), Link::column<"edge_node_id">("l").coalesce_text() });
    if (const auto row = co_await target.get_first<entities::DebugTarget>(); row && ruvia::uuid::try_parse(row->get<"created_by">())) {
        (void)co_await common::stageEdgeSnapshot(context, tx, row->get<"edge_node_id">(), row->get<"created_by">());
    }
}
} // namespace

ruvia::task<void> expireDebug(ruvia::web_worker_context& context, std::string_view eventId, std::string_view claimId, std::string_view kind, std::string_view id) {
    if ((kind != "device" && kind != "link") || !ruvia::uuid::try_parse(id)) {
        throw std::invalid_argument("invalid debug expiry target");
    }
    const auto key = message::packet_log::leaseKey(kind, id);
    const auto ttl = co_await ruvia::redis(context).pttl(key);
    if (ttl.state() != ruvia::redis_ttl_state::missing) {
        auto wait = std::chrono::milliseconds(message::packet_log::kIdle);
        if (ttl.state() == ruvia::redis_ttl_state::expiring && ttl.remaining()) {
            wait = (std::max)(*ttl.remaining(), std::chrono::milliseconds::zero());
        } else {
            (void)co_await ruvia::redis(context).expire(key, std::chrono::seconds(message::packet_log::kIdle));
        }
        const std::array<ruvia::pg_named_argument, 1> delay{ { { "secs", ruvia::db_expr::value(std::chrono::ceil<std::chrono::seconds>(wait).count() + 1) } } };
        auto postpone = ruvia::db(context).repository<Outbox>().update_builder();
        postpone.set(Outbox::column<"available_at">().set(ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, delay)))
            .set(Outbox::column<"claim_id">().set_null())
            .set(Outbox::column<"attempts">().set(0))
            .set(Outbox::column<"last_error">().set_null())
            .where(Outbox::column<"id">() == eventId && Outbox::column<"claim_id">() == claimId);
        (void)co_await postpone.execute();
        co_return;
    }
    co_await ruvia::db(context).in_transaction([&context, eventId, claimId, kind, id](ruvia::db_transaction& tx) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(tx).advisory_lock(message::lock::kAcquisitionConfiguration);
        auto claim = tx.repository<Outbox>().query_builder();
        claim.select({ Outbox::column<"id">().select() })
            .where(Outbox::column<"id">() == eventId && Outbox::column<"claim_id">() == claimId)
            .and_where(Outbox::column<"available_at">().to_expr() > ruvia::pg_expr::clock_timestamp())
            .lock({ .mode_ = ruvia::db_row_lock::update });
        if (!co_await claim.get_scalar<std::string>()) {
            co_return;
        }
        if (kind == "device") {
            co_await disable<Device>(context, tx, kind, id);
        } else {
            co_await disable<Link>(context, tx, kind, id);
        }
    });
}

} // namespace service::packet_log
