#include "service/features/derived/timer.processor.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>

#include "service/common/worker/identity.h"
#include "service/features/ingest/journal.processor.h"
#include "service/infra/redis/commands.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/protocol.tables.entity.h"

namespace service::derived {
namespace {
using Input = message::ParsedDeviceMessage;
using StateRow = device::entities::TelemetryStateEntity;
using Type = ruvia::db_data_type;
constexpr std::size_t kBatchSize = 256;

std::string currentIdentity(const persistence::TimerConfiguration& row, std::string_view digest) {
    const auto& id = row.get<"device_id">();
    const auto& config = row.get<"config">();
    const auto& io = row.get<"io_config">();
    if (io.empty()) {
        return DerivedPointProcessor::identity(id, config, {}, digest);
    }
    const std::array<std::string_view, 2> sources{ config, io };
    return DerivedPointProcessor::identity(id, row.get<"device_config">(), std::span(sources).subspan(row.get<"protocol">() == "ExternalIO" ? 1 : 0), digest);
}
} // namespace

ruvia::task<void> DerivedRuntime::recover(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    const auto& owner = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    auto repository = ruvia::db(context).repository<StateRow>();
    const auto device = StateRow::column<"device_id">().to_expr();
    const auto due = StateRow::column<"derived_due_ms">().to_expr();
    std::string cursor;
    while (!stop.stop_requested()) {
        auto query = repository.query_builder();
        query.select({ { "device_id", device.cast(Type::text) }, { "due", due }, { "origin", ruvia::pg_expr::json_get_text(StateRow::column<"derived">().to_expr(), "trigger") } })
            .where(due.is_not_null());
        if (owner.count > 1) {
            const auto hash = ruvia::db_expr::call("hashtext", { device.cast(Type::text) }).cast(Type::big_int);
            const auto shard = ruvia::db_expr::call("mod", { ruvia::db_expr::call("abs", { hash }), ruvia::db_expr::value(static_cast<std::int64_t>(owner.count)) });
            query.and_where(shard == static_cast<std::int64_t>(owner.index));
        }
        if (!cursor.empty()) {
            query.and_where(device > ruvia::db_expr::value(cursor).cast(Type::uuid));
        }
        query.order_by(StateRow::column<"device_id">().asc()).limit(kBatchSize);
        const auto rows = co_await query.get_many<persistence::PendingTimer>();
        for (const auto& row : rows) {
            cursor = row.get<"device_id">();
            // A partition may have committed a newer sample during this SELECT.
            if (!devices_.contains(cursor)) {
                auto origin = ruvia::parse_json<persistence::Trigger>(row.get<"origin">()).value();
                devices_.emplace(cursor, timers_.emplace(row.get<"due">(), std::make_shared<const persistence::Trigger>(std::move(origin))));
            }
        }
        if (rows.size() < kBatchSize) {
            break;
        }
    }
}

ruvia::task<void> DerivedRuntime::publishDue(ruvia::web_worker_context& context, ruvia::stop_token stop, std::int64_t now) {
    const auto& owner = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    std::vector<Input> inputs;
    std::vector<telemetry::JournalEntry> entries;
    std::vector<std::shared_ptr<const persistence::Trigger>> pending;
    const auto capacity = (std::min)(timers_.size(), kBatchSize);
    inputs.reserve(capacity);
    entries.reserve(capacity);
    pending.reserve(capacity);
    for (const auto& [due, trigger] : timers_) {
        if (due > now || inputs.size() == kBatchSize) {
            break;
        }
        pending.push_back(trigger);
        inputs.push_back(Checkpoint::expiry(*trigger, due));
        entries.push_back({ &inputs.back(), true });
    }
    co_await telemetry::publishJournal(redis, owner.channels, entries);
    // A same-deadline replacement during I/O has a new progress identity.
    for (std::size_t i = 0; i < inputs.size(); ++i) {
        const auto current = devices_.find(inputs[i].deviceId);
        if (current != devices_.end() && current->second->second == pending[i]) {
            timers_.erase(current->second);
            devices_.erase(current);
        }
    }
}

ruvia::task<void> DerivedRuntime::fence(ruvia::web_worker_context& context, std::span<Input> messages) {
    // The caller has already checked the node epoch. A revoked trigger is not a
    // historical sample: route it to advance to retire only that generation.
    std::vector<std::string_view> ids;
    std::multimap<std::string_view, Input*, std::less<>> candidates;
    for (auto& input : messages) {
        if (input.eventKind != "derived_expiry") {
            continue;
        }
        input.derivedRevoked = true;
        if (input.historyOnly) {
            input.historyOnly = false;
        } else {
            ids.push_back(input.deviceId);
            candidates.emplace(input.deviceId, &input);
        }
    }
    if (ids.empty()) {
        co_return;
    }
    using Device = device::entities::DeviceEntity;
    using Link = link::entities::LinkEntity;
    using Model = protocol::entities::ProtocolConfigEntity;
    using Source = device::entities::ExternalIoSourceEntity;
    using Node = edge_node::entities::EdgeNodeEntity;
    const auto io = ruvia::pg_expr::json_get(Node::column<"capability">("n").to_expr(), "externalIo");
    const auto supported = ruvia::pg_expr::json_get_text(io, "supported") == "true";
    auto query = ruvia::db(context).repository<Device>().query_builder("d");
    query.select({ Device::column<"id">("d").coalesce_text("", "device_id"), Device::column<"link_id">("d").coalesce_text(), Link::column<"edge_node_id">("l").coalesce_text("", "node_id"), Model::column<"protocol">("p").select(), Model::column<"config">("p").coalesce_text(), Model::column<"config">("io").coalesce_text("", "io_config"), Source::column<"derived_config">("s").coalesce_text("", "device_config") })
        .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">("p") == Device::column<"protocol_config_id">("d"))
        .join<Node>(ruvia::db_join_type::left, "n", Node::column<"id">("n") == Link::column<"edge_node_id">("l"))
        .join<Source>(ruvia::db_join_type::left, "s", (Source::column<"device_id">("s") == Device::column<"id">("d")) && supported)
        .join<Model>(ruvia::db_join_type::left, "io", Model::column<"id">("io") == Source::column<"protocol_config_id">("s"))
        .where(Device::column<"id">("d").in(ids))
        .and_where(Device::column<"status">("d") == "enabled")
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Link::column<"status">("l") == "enabled")
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Model::column<"enabled">("p").is_true())
        .and_where(Model::column<"deleted_at">("p").is_null());
    const auto rows = co_await query.get_many<persistence::TimerConfiguration>();
    for (const auto& row : rows) {
        const auto [first, end] = candidates.equal_range(row.get<"device_id">());
        for (auto it = first; it != end; ++it) {
            auto& input = *it->second;
            const auto& node = row.get<"node_id">();
            if (row.get<"link_id">() == input.linkId && (node.empty() ? input.configurationDigest.empty() : node == input.connectionId)) {
                input.derivedRevoked = !DerivedPointProcessor::matches(input, currentIdentity(row, input.configurationDigest));
            }
        }
    }
}

} // namespace service::derived
