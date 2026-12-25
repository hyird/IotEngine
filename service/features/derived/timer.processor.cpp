#include "service/features/derived/timer.processor.h"

#include <array>
#include <span>
#include <utility>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>

#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/entities/protocol.entity.h"
#include "service/entities/telemetry.entity.h"
#include "service/features/derived/derived.processor.h"

namespace service::derived {
namespace {

using StateRow = service::entities::TelemetryStateEntity;
using Device = service::entities::DeviceEntity;
using Link = service::entities::LinkEntity;
using Model = service::entities::ProtocolConfigEntity;
using Source = service::entities::ExternalIoSourceEntity;
using Node = service::entities::EdgeNodeEntity;
using Type = ruvia::db_data_type;

std::string currentIdentity(const persistence::CurrentConfiguration& row, std::string_view digest) {
    const auto& id = row.get<"device_id">();
    const auto& config = row.get<"config">();
    const auto& io = row.get<"io_config">();
    if (io.empty()) {
        return DerivedPointProcessor::identity(id, config, {}, digest);
    }
    const std::array<std::string_view, 2> sources{ config, io };
    return DerivedPointProcessor::identity(id, row.get<"device_config">(), std::span(sources).subspan(row.get<"protocol">() == "ExternalIO" ? 1 : 0), digest);
}

void selectConfigurations(ruvia::db_query_builder<Device>& query, const std::vector<std::string_view>& ids) {
    const auto io = ruvia::pg_expr::json_get(Node::column<"capability">("n").to_expr(), "externalIo");
    const auto supported = ruvia::pg_expr::json_get_text(io, "supported") == "true";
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
}

} // namespace

ruvia::task<ruvia::entity_rows<persistence::PendingDeadline>> loadDeadlines(ruvia::db_executor database) {
    const auto due = StateRow::column<"derived_due_ms">();
    auto query = database.repository<StateRow>().query_builder();
    query.select({ { "device_id", StateRow::column<"device_id">().to_expr().cast(Type::text) }, { "due", due.to_expr() } }).where(due.is_not_null());
    co_return co_await query.get_many<persistence::PendingDeadline>();
}

void Deadlines::schedule(const std::string& deviceId, std::optional<std::int64_t> due) {
    if (const auto current = devices_.find(deviceId); current != devices_.end()) {
        if (due && current->second->first == *due) {
            return;
        }
        timers_.erase(current->second);
        devices_.erase(current);
    }
    if (due) {
        devices_.emplace(deviceId, timers_.emplace(*due, deviceId));
    }
}

std::optional<std::int64_t> Deadlines::next() const {
    if (timers_.empty()) {
        return std::nullopt;
    }
    return timers_.begin()->first;
}

std::vector<std::string> Deadlines::take(std::int64_t now, std::size_t limit) {
    std::vector<std::string> result;
    while (!timers_.empty() && timers_.begin()->first <= now && result.size() < limit) {
        devices_.erase(timers_.begin()->second);
        result.push_back(std::move(timers_.begin()->second));
        timers_.erase(timers_.begin());
    }
    return result;
}

ruvia::task<std::set<std::string, std::less<>>> stillConfigured(ruvia::db_executor database, std::vector<const persistence::Trigger*> triggers) {
    std::set<std::string, std::less<>> result;
    if (triggers.empty()) {
        co_return result;
    }
    std::vector<std::string_view> ids;
    ids.reserve(triggers.size());
    std::map<std::string_view, const persistence::Trigger*> byDevice;
    for (const auto* trigger : triggers) {
        ids.push_back(trigger->get<"device">().view());
        byDevice.emplace(ids.back(), trigger);
    }
    auto query = database.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Device>().query_builder("d");
    selectConfigurations(query, ids);
    for (const auto& row : co_await query.get_many<persistence::CurrentConfiguration>()) {
        const auto& trigger = *byDevice.at(row.get<"device_id">());
        const auto digest = trigger.get<"digest">().view();
        const auto& node = row.get<"node_id">();
        const bool sameSource = row.get<"link_id">() == trigger.get<"link">().view() && (node.empty() ? digest.empty() : node == trigger.get<"connection">().view());
        const auto& content = trigger.get<"content">();
        if (sameSource && trigger.get<"key">().view() == currentIdentity(row, content ? content->view() : digest)) {
            result.insert(row.get<"device_id">());
        }
    }
    co_return result;
}

} // namespace service::derived
