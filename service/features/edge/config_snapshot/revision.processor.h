#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/json_value.h>

#include "service/common/database/expression.h"
#include "service/features/edge/config_snapshot/config_snapshot.entity.h"
#include "service/features/edge/config_snapshot/status.internal.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"

namespace service::edge::config::detail {

inline constexpr std::string_view kMissingProtocolMessage = "边缘固件尚未声明支持协议 ";
inline constexpr std::string_view kMissingProtocolCode = "missing_protocol:";

bool needsConfigurationReplay(std::uint64_t desiredRevision, std::uint64_t activeRevision, std::string_view state, std::string_view message);

ruvia::db_predicate capabilityEnabled();

template <typename Database>
auto queueSnapshotQuery(Database&& database, std::string_view nodeId, std::optional<std::uint64_t> observedDesired) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::text;

    const auto status = Node::column<"status">().to_expr();
    const auto desired = configVersion(status, "desiredVersion");
    const auto active = configVersion(status, "activeVersion");
    const auto nowMilliseconds = (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * db_expr::value(std::int64_t{ 1000 })).cast(db_data_type::big_int);
    const auto increment = db_expr::value(std::int64_t{ 1 });
    const auto revision = db_expr::greatest({
        nowMilliseconds,
        desired + increment,
        active + increment,
    });

    const auto config = db_expr::coalesce({ ruvia::pg_expr::json_get(status, "config"), db_expr::value(ruvia::json_object{}.take_string()).cast(db_data_type::jsonb) });
    const auto pending = ruvia::pg_expr::jsonb_build_object({
        text("desiredVersion"),
        revision,
        text("state"),
        text("pending"),
        text("message"),
        text(""),
    });
    auto updateBuilder = database.template repository<Node>().update_builder();
    updateBuilder.set(Node::column<"status">().set(ruvia::pg_expr::jsonb_set(status, { "config" }, ruvia::pg_expr::json_concat(config, pending))))
        .set(Node::column<"updated_at">().set_now())
        .where(Node::column<"id">().to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Node::column<"enrollment_status">() == "approved")
        .and_where(capabilityEnabled())
        .returning({ { "revision", desired } });
    if (observedDesired) {
        // A stale or unverifiable revision can only be superseded once. A
        // concurrent writer that has already done so owns the new revision.
        const auto expected = db_expr::value(static_cast<std::int64_t>(*observedDesired)).cast(db_data_type::big_int);
        updateBuilder.and_where(desired == expected).and_where(active <= desired);
    }
    return updateBuilder;
}

template <typename Database>
auto requeueDesiredQuery(Database&& database, std::string_view nodeId, std::optional<std::uint64_t> reportedRevision = std::nullopt) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Revision = persistence::EdgeConfigRevisionEntity;
    using Snapshot = persistence::EdgeAcquisitionSnapshotEntity;
    using Epoch = service::edge_node::entities::AcquisitionEpochEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    const auto status = Node::column<"status">("node").to_expr();
    const auto node = Node::column<"id">("node").to_expr();
    const auto desired = configVersion(status, "desiredVersion");
    const auto empty = Revision::column<"empty_snapshot">("revision").to_expr();
    const auto known = Revision::column<"revision">("revision").is_not_null();
    const auto hasSnapshot = known && (empty.is_not_null() || Snapshot::column<"revision">("snapshot").is_not_null());
    const auto snapshotEpoch = db_expr::coalesce({
        ruvia::pg_expr::json_get_text(empty, "epoch").cast(db_data_type::big_int),
        ruvia::pg_expr::json_get_text(Snapshot::column<"payload">("snapshot").to_expr(), "epoch").cast(db_data_type::big_int),
        db_expr::value(std::int64_t{ -1 }),
    });
    const auto currentEpoch = db_expr::coalesce({ Epoch::column<"epoch">("epoch").to_expr(), db_expr::value(std::int64_t{ -1 }) });
    auto queryBuilder = database.template repository<Node>().query_builder("node");
    queryBuilder.select({
                            { "desired_revision", desired },
                            { "state", configState(status) },
                            { "message", db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), db_expr::value(std::string_view{}) }) },
                            { "stale_snapshot", db_expr::case_when({ { hasSnapshot, snapshotEpoch < currentEpoch } }, known) },
                            { "has_snapshot", hasSnapshot },
                            Revision::column<"delivery_generation">("revision").select(),
                        })
        .template join<Revision>(ruvia::db_join_type::left, "revision", (Revision::column<"node_id">("revision").to_expr() == node) && (Revision::column<"revision">("revision").to_expr() == desired))
        .template join<Snapshot>(ruvia::db_join_type::left, "snapshot", (Snapshot::column<"node_id">("snapshot") == Revision::column<"node_id">("revision")) && (Snapshot::column<"revision">("snapshot") == Revision::column<"revision">("revision")))
        .template join<Epoch>(ruvia::db_join_type::left, "epoch", Epoch::column<"node_id">("epoch").to_expr() == node)
        .where(node == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Node::column<"enrollment_status">("node") == "approved")
        .and_where(capabilityEnabled());
    if (!reportedRevision) {
        queryBuilder.add_select({ { "active_revision", configVersion(status, "activeVersion") } });
    }
    return queryBuilder;
}

template <typename Database>
auto requeuePendingQuery(Database&& database, std::string_view nodeId, std::uint64_t revision, std::string_view expectedState, std::string_view expectedMessage) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::text;
    const auto status = Node::column<"status">().to_expr();
    const auto statusWithState = ruvia::pg_expr::jsonb_set(status, { "config", "state" }, db_expr::call("to_jsonb", { text("pending") }));
    auto queryBuilder = database.template repository<Node>().update_builder();
    queryBuilder.set(Node::column<"status">().set(ruvia::pg_expr::jsonb_set(statusWithState, { "config", "message" }, db_expr::call("to_jsonb", { text("") }))))
        .set(Node::column<"updated_at">().set_now())
        .where(Node::column<"id">().to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Node::column<"enrollment_status">() == "approved")
        .and_where(capabilityEnabled())
        .and_where(configVersion(status, "desiredVersion") == db_expr::value(static_cast<std::int64_t>(revision)).cast(db_data_type::big_int))
        .and_where(configState(status) == expectedState)
        .and_where(db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), db_expr::value(std::string_view{}) }) == expectedMessage);
    return queryBuilder;
}

template <typename Database>
auto rejectBuildQuery(Database&& database, std::string_view message, std::string_view nodeId, std::uint64_t revision) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::text;
    const auto status = Node::column<"status">().to_expr();
    const auto statusWithState = ruvia::pg_expr::jsonb_set(status, { "config", "state" }, db_expr::call("to_jsonb", { text("rejected") }));
    auto queryBuilder = database.template repository<Node>().update_builder();
    queryBuilder.set(Node::column<"status">().set(ruvia::pg_expr::jsonb_set(statusWithState, { "config", "message" }, db_expr::call("to_jsonb", { text(message) }))))
        .set(Node::column<"updated_at">().set_now())
        .where(Node::column<"id">().to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(configVersion(status, "desiredVersion") == db_expr::value(static_cast<std::int64_t>(revision)).cast(db_data_type::big_int));
    return queryBuilder;
}

} // namespace service::edge::config::detail
