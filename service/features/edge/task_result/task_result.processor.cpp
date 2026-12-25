#include "service/features/edge/task_result/task_result.processor.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <google/protobuf/util/json_util.h>
#include <limits>
#include <optional>
#include <set>
#include <stdexcept>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/crypto.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/command/command.port.h"
#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/live/change.port.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/features/edge/config_snapshot/config_snapshot.entity.h"
#include "service/features/edge/config_snapshot/config_snapshot.protocol.h"
#include "service/features/edge/config_snapshot/revision.processor.h"
#include "service/features/edge/config_snapshot/status.internal.h"
#include "service/features/edge/gateway/gateway.entity.h"
#include "service/features/edge/gateway/gateway.types.h"
#include "service/features/edge/node_snapshot/node_snapshot.entity.h"
#include "service/features/edge/task_result/task_result.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/command/command.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"
#include "service/modules/vpn/vpn.tables.entity.h"

namespace service::edge::projection {
namespace {

RUVIA_MODEL(
    VpnTaskResult,
    RUVIA_REQUIRED_FIELD(configVersion, std::uint64_t),
    RUVIA_REQUIRED_FIELD(errorCode, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(errorMessage, ruvia::model_string)
);

RUVIA_MODEL(
    FirmwareTaskResult,
    RUVIA_REQUIRED_FIELD(state, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(message, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(progressPercent, std::uint32_t),
    RUVIA_REQUIRED_FIELD(downloadedBytes, std::uint64_t),
    RUVIA_REQUIRED_FIELD(totalBytes, std::uint64_t)
);

} // namespace

ruvia::task<void> VpnTaskEvents::expireVpn(
    ruvia::upgraded_context& context,
    const gateway::ConnectionIdentity& identity,
    std::string requestIdBytes,
    std::uint64_t configVersion
) {
    const auto lease = co_await ruvia::redis(context).get(identity.sessionKey);
    if (!lease || *lease != identity.lease) {
        co_return;
    }
    using Peer = service::vpn::entities::VpnPeerEntity;
    using Task = service::edge_node::entities::EdgeTaskEntity;
    using service::common::database::text;
    const auto id = service::common::uuidText(requestIdBytes);
    const auto version = std::to_string(configVersion);
    const auto epoch = std::to_string(identity.epoch);
    const auto expire = [&](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        // 发布与超时均先锁实际冲突的 peer，再按原会话、版本及状态结算任务。
        const auto request = Task::column<"request">().to_expr();
        const auto match = Task::column<"id">() == id &&
            Task::column<"node_id">() == identity.nodeId &&
            Task::column<"task_type">() == "vpn" &&
            Task::column<"status">() == "running" &&
            ruvia::pg_expr::json_text_equals(request, "sessionEpoch", epoch) &&
            ruvia::pg_expr::json_text_equals(request, "configVersion", version);
        ruvia::db_query target;
        target.select(ruvia::pg_expr::json_get_text(request, "peerId")).from(Task::table_name()).where(match);
        using Node = service::edge_node::entities::EdgeNodeEntity;
        auto current = transaction.repository<Peer>().query_builder("peer");
        current.select({ Peer::column<"id">("peer").select() })
            .join<Node>(ruvia::db_join_type::inner, "node", Node::column<"id">("node") == Peer::column<"edge_node_id">("peer"))
            .where(Peer::column<"edge_node_id">("peer") == identity.nodeId)
            .and_where(text(Peer::column<"id">("peer").to_expr()) == ruvia::db_expr::subquery(target))
            .and_where(text(Peer::column<"config_revision">("peer").to_expr()) == text(version))
            .and_where(persistence::helloEpoch(identity.epoch, "node"))
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto peer = co_await current.get_scalar<std::string>();
        if (!peer) {
            co_return false;
        }
        VpnTaskResult receipt;
        receipt.set<"configVersion">(configVersion)
            .set<"errorCode">("timeout")
            .set<"errorMessage">("VPN configuration receipt timed out");
        const auto json = ruvia::to_json(receipt);
        auto fail = transaction.repository<Task>().update_builder();
        fail.set(Task::column<"status">().set("failed"))
            .set(Task::column<"result">().set(ruvia::db_expr::value(json).cast(ruvia::db_data_type::jsonb)))
            .set(Task::column<"updated_at">().set_now())
            .set(Task::column<"completed_at">().set_now())
            .where(match)
            .and_where(ruvia::pg_expr::json_text_equals(request, "peerId", *peer))
            .returning({ Task::column<"created_by">().select() });
        const auto expired = co_await fail.get_first();
        if (!expired) {
            co_return false;
        }

        // This is idempotent configuration, not a physical device command.
        // Recompute current demand at delivery rather than replaying old bytes.
        auto reserve = transaction.repository<Peer>().update_builder();
        reserve.set(Peer::column<"config_revision">().increment(1))
            .set(Peer::column<"config_pending_by">().set(expired->get<"created_by">()))
            .set(Peer::column<"updated_at">().set_now())
            .where(Peer::column<"id">() == *peer);
        (void)co_await reserve.execute();
        co_return true;
    };
    (void)co_await infra::database::commitAndNotify(infra::database::onRow<Task>(context, id), expire, [&](bool expired) {
        if (expired) {
            common::changed(context, message::vpn::kHubReleaseTopic);
            common::changed(context, message::live::topic::kEdge, identity.nodeId);
        }
    });
}

ruvia::task<bool> VpnTaskEvents::vpnNeedsRetry(ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view epoch, std::string_view publicKey) {
    using Peer = service::vpn::entities::VpnPeerEntity;
    using Task = service::edge_node::entities::EdgeTaskEntity;
    using Event = service::system::entities::OutboxEventEntity;
    using service::common::database::text;
    // An old failure is not a reason to replay the peer's newer configuration.
    const auto request = Task::column<"request">("task").to_expr();
    const auto status = Task::column<"status">("task");
    // Pending handoff is recoverable before its enqueue acknowledgement.
    // A repeated report must never take over the gateway's in-flight clock.
    const auto unqueued = (status == "pending") && ruvia::pg_expr::json_get_text(request, "enqueued").is_null();
    auto tasks = transaction.repository<Task>().query_builder("task");
    tasks.join<Peer>(ruvia::db_join_type::inner, "peer", Peer::column<"edge_node_id">("peer") == Task::column<"node_id">("task"))
        .where(Task::column<"node_id">("task") == nodeId)
        .and_where(Task::column<"task_type">("task") == "vpn")
        .and_where((Peer::column<"status">("peer") != "revoked") || Peer::column<"revoked_at">("peer").is_not_null())
        .and_where(ruvia::pg_expr::json_get_text(request, "peerId") == text(Peer::column<"id">("peer").to_expr()))
        .and_where(ruvia::pg_expr::json_get_text(request, "configVersion") == text(Peer::column<"config_revision">("peer").to_expr()))
        .and_where((status == "failed") || unqueued);
    if (!co_await tasks.get_exists()) {
        co_return false;
    }
    // A committed retry already owns delivery even while its next attempt is delayed.
    auto pending = transaction.repository<Event>().query_builder();
    const auto payload = Event::column<"payload">().to_expr();
    pending.where(Event::column<"event_type">() == service::message::vpn::kEdgeCapabilityOperation)
        .and_where(Event::column<"aggregate_id">() == nodeId)
        .and_where(Event::column<"published_at">().is_null())
        .and_where(Event::column<"dead_lettered_at">().is_null())
        .and_where(ruvia::pg_expr::json_path_text_equals(payload, { "data", "sessionEpoch" }, epoch))
        .and_where(ruvia::pg_expr::json_path_text_equals(payload, { "data", "publicKey" }, publicKey));
    co_return !co_await pending.get_exists();
}

ruvia::task<void> VpnTaskEvents::enqueueVpn(ruvia::upgraded_context& context, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view operation, std::string payload) {
    using Event = service::system::entities::OutboxEventEntity;
    using service::common::database::text;
    const auto id = service::infra::nextUuidV7(context.worker_state<service::common::UuidV7State>());
    const std::array<std::string_view, 7> columns{ Event::column<"id">().name(), Event::column<"event_type">().name(), Event::column<"aggregate_type">().name(), Event::column<"aggregate_id">().name(), Event::column<"action">().name(), Event::column<"schema_version">().name(), Event::column<"payload">().name() };
    ruvia::db_values_builder values(columns);
    values.row({ service::common::database::uuid(id), text(operation), text(service::message::vpn::kOutboxAggregate), text(nodeId), text("notify"), ruvia::db_expr::value(1), ruvia::pg_expr::jsonb_build_object({ text("data"), ruvia::db_expr::value(payload).cast(ruvia::db_data_type::jsonb) }) });
    auto insert = transaction.repository<Event>().insert_builder();
    insert.insert_from(columns, values.query());
    (void)co_await insert.execute();
}

ruvia::task<void> TaskResultProjection::confirmFirmwareReboot(ruvia::upgraded_context& context, std::string_view nodeId, std::string_view softwareVersion) {
    using service::common::database::text;
    ruvia::db_query target;
    target
        .select({ service::edge_node::entities::EdgeTaskEntity::column<"id">("task").as("task_id"), service::edge_node::entities::EdgeFirmwareEntity::column<"id">("firmware").as("firmware_id") })
        .from(service::edge_node::entities::EdgeTaskEntity::table_name(), "task")
        .join(ruvia::db_join_type::inner, service::edge_node::entities::EdgeFirmwareEntity::table_name(), "firmware", service::edge_node::entities::EdgeFirmwareEntity::column<"id">("firmware").to_expr().cast(ruvia::db_data_type::text) == ruvia::pg_expr::json_get_text(service::edge_node::entities::EdgeTaskEntity::column<"request">("task").to_expr(), "firmware_id"))
        .where(service::edge_node::entities::EdgeTaskEntity::column<"node_id">("task").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
        .and_where(service::edge_node::entities::EdgeTaskEntity::column<"task_type">("task").to_expr() == ruvia::db_expr::value(std::string_view{ "firmware" }))
        .and_where(service::edge_node::entities::EdgeTaskEntity::column<"status">("task").to_expr() == ruvia::db_expr::value(std::string_view{ "running" }))
        .and_where(ruvia::pg_column<service::edge_node::entities::EdgeTaskEntity, "result">("task").json_text_equals("state", "flashing"))
        .order_by(service::edge_node::entities::EdgeTaskEntity::column<"created_at">("task").to_expr(), ruvia::order_direction::desc)
        .limit(1);

    ruvia::pg_query completed;
    const auto rebootedResult = ruvia::pg_expr::json_concat(
        service::edge_node::entities::EdgeTaskEntity::column<"result">("task").to_expr(),
        ruvia::pg_expr::jsonb_build_object({ text("state"), text("rebooted"), text("message"), text("firmware reboot confirmed"), text("softwareVersion"), text(softwareVersion) })
    );
    completed.update(service::edge_node::entities::EdgeTaskEntity::table_name(), "task")
        .set(service::edge_node::entities::EdgeTaskEntity::column<"status">().set(std::string_view{ "succeeded" }))
        .set(service::edge_node::entities::EdgeTaskEntity::column<"result">().set(rebootedResult))
        .set(service::edge_node::entities::EdgeTaskEntity::column<"updated_at">().set_now())
        .set(service::edge_node::entities::EdgeTaskEntity::column<"completed_at">().set_now())
        .update_from("target")
        .where(service::edge_node::entities::EdgeTaskEntity::column<"id">("task").to_expr() == ruvia::db_expr::table_column("target", "task_id"))
        .returning({ ruvia::db_expr::table_column("target", "firmware_id") });

    auto recoveryBuilder = ruvia::db(context).template repository<service::edge_node::entities::EdgeFirmwareEntity>().update_builder("firmware");
    ruvia::pg_write_query_builder(recoveryBuilder.with("target", target).with("completed", completed.query()).set(service::edge_node::entities::EdgeFirmwareEntity::column<"version">().set(ruvia::db_expr::value(std::string_view(softwareVersion)).cast(ruvia::db_data_type::text)))).update_from_cte("completed").builder().where(service::edge_node::entities::EdgeFirmwareEntity::column<"id">("firmware").to_expr() == ruvia::db_expr::table_column("completed", "firmware_id"));
    if ((co_await recoveryBuilder.execute()).affected_rows() > 0) {
        context.worker_state<common::EdgeFirmwarePort>().scheduleFirmwareCleanup();
        common::changed(context, message::live::topic::kEdge, nodeId);
    }
}

namespace {

// Legacy platform and modem requests can still arrive from the durable queue.
// Their results only advance the issuing node's existing task.
ruvia::task<void> updateControlTask(
    ruvia::upgraded_context& context,
    const gateway::ConnectionIdentity& identity,
    std::string_view requestId,
    ruvia::db_predicate taskType,
    std::string_view status,
    ruvia::db_expr result
) {
    if (requestId.size() != 16) {
        co_return;
    }
    using Task = service::edge_node::entities::EdgeTaskEntity;
    using service::common::database::uuid;
    const auto& nodeId = identity.nodeId;
    const auto id = service::common::uuidText(requestId);
    const bool completed = status == "succeeded" || status == "failed";
    auto update = ruvia::db(context).repository<Task>().update_builder();
    update.set(Task::column<"status">().set(status))
        .set(Task::column<"result">().set(result))
        .set(Task::column<"updated_at">().set_now())
        .set(Task::column<"completed_at">().set(completed ? ruvia::db_expr::now() : ruvia::db_expr::null()))
        .where(Task::column<"id">().to_expr() == uuid(id))
        .and_where(Task::column<"node_id">().to_expr() == uuid(nodeId))
        .and_where(taskType)
        .and_where(persistence::ownsNode(identity))
        .and_where(Task::column<"status">().not_in({ "succeeded", "failed" }));
    if ((co_await update.execute()).affected_rows() != 0) {
        common::changed(context, message::live::topic::kEdge, nodeId);
    }
}

} // namespace

ruvia::task<void> TaskResultProjection::saveNetworkResult(
    ruvia::upgraded_context& context,
    const gateway::ConnectionIdentity& identity,
    const pb::NetworkConfigResult& result
) {
    using Task = service::edge_node::entities::EdgeTaskEntity;
    using service::common::database::boolean;
    using service::common::database::text;
    return updateControlTask(
        context,
        identity,
        result.request_id(),
        Task::column<"task_type">() == "network" &&
            gateway::deliveredControl(Task::column<"status">(), Task::column<"request">().to_expr(), std::nullopt),
        result.success() ? "succeeded" : "failed",
        ruvia::pg_expr::jsonb_build_object({ text("message"), text(result.message()), text("rolled_back"), boolean(result.rolled_back()) })
    );
}

ruvia::task<void> TaskResultProjection::saveModemResult(
    ruvia::upgraded_context& context,
    const gateway::ConnectionIdentity& identity,
    const pb::ModemControlResult& result
) {
    using service::common::database::text;
    std::string_view status = "running";
    switch (result.state()) {
        case pb::MODEM_CONTROL_ACCEPTED:
            status = "accepted";
            break;
        case pb::MODEM_CONTROL_SUCCEEDED:
            status = "succeeded";
            break;
        case pb::MODEM_CONTROL_FAILED:
            status = "failed";
            break;
        default:
            break;
    }
    return updateControlTask(
        context,
        identity,
        result.request_id(),
        service::edge_node::entities::EdgeTaskEntity::column<"task_type">() == "modem",
        status,
        ruvia::pg_expr::jsonb_build_object({ text("message"), text(result.message()), text("apn"), text(result.apn()) })
    );
}

ruvia::task<void> TaskResultProjection::savePlatformResult(
    ruvia::upgraded_context& context,
    const gateway::ConnectionIdentity& identity,
    const pb::PlatformConfigResult& result
) {
    using service::common::database::text;
    return updateControlTask(
        context,
        identity,
        result.request_id(),
        service::edge_node::entities::EdgeTaskEntity::column<"task_type">().in({ "platform_upsert", "platform_delete" }),
        result.success() ? "succeeded" : "failed",
        ruvia::pg_expr::jsonb_build_object({ text("message"), text(result.message()) })
    );
}

// Completes the VPN edge_task; the VPN feature projects the result onto vpn_route.
ruvia::task<void> TaskResultProjection::saveVpnResult(
    ruvia::upgraded_context& context,
    const gateway::ConnectionIdentity& identity,
    const pb::VpnConfigResult& result
) {
    if (result.request_id().size() != 16) {
        co_return;
    }
    const auto lease = co_await ruvia::redis(context).get(identity.sessionKey);
    if (!lease || *lease != identity.lease) {
        co_return;
    }
    const std::string_view nodeId = identity.nodeId;
    const auto id = service::common::uuidText(result.request_id());
    const auto version = std::to_string(result.config_version());
    const auto epoch = std::to_string(identity.epoch);
    const bool applied = result.applied();
    const std::string status = applied ? "succeeded" : "failed";
    VpnTaskResult receipt;
    receipt.set<"configVersion">(result.config_version()).set<"errorCode">(result.error_code()).set<"errorMessage">(result.error_message());
    const auto json = ruvia::to_json(receipt);

    struct Outcome {
        bool transitioned;
        bool enqueued{};
    };

    Outcome outcome{};
    const auto project = [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        using Task = service::edge_node::entities::EdgeTaskEntity;
        const auto request = Task::column<"request">().to_expr();
        // Legacy tasks can predate session stamping. Once a claim has an
        // epoch, even a duplicate receipt must belong to that exact session.
        const auto match = Task::column<"id">() == id &&
            persistence::ownsNode(identity) &&
            Task::column<"node_id">() == nodeId &&
            Task::column<"task_type">() == "vpn" &&
            ruvia::pg_expr::json_text_equals(request, "configVersion", version) &&
            (ruvia::pg_expr::json_get_text(request, "sessionEpoch").is_null() ||
             ruvia::pg_expr::json_text_equals(request, "sessionEpoch", epoch));
        auto transition = transaction.repository<Task>().update_builder();
        transition.set(Task::column<"status">().set(std::string_view(status)))
            .set(Task::column<"result">().set(ruvia::db_expr::value(json).cast(ruvia::db_data_type::jsonb)))
            .set(Task::column<"updated_at">().set_now())
            .set(Task::column<"completed_at">().set_now())
            .where(match)
            .and_where(Task::column<"status">() == "running");
        outcome.transitioned = (co_await transition.execute()).affected_rows() != 0;
        auto completedBuilder = transaction.repository<Task>().query_builder();
        completedBuilder.select({ { "peer_id", ruvia::pg_expr::json_get_text(request, "peerId") }, { "enabled", ruvia::pg_expr::json_get_text(request, "enabled") }, { "config_version", ruvia::pg_expr::json_get_text(request, "configVersion") } })
            .where(match)
            .and_where(Task::column<"status">() == std::string_view(status));
        // Legacy requests without a valid revision are ignored before decoding
        // enabled. For a valid revision malformed booleans must still fail.
        const auto rows = co_await completedBuilder.get_raw_many();
        for (const auto& row : rows) {
            const auto configVersion = row.at("config_version").try_as<std::int64_t>().value_or(std::nullopt);
            if (!configVersion) {
                continue;
            }
            service::message::vpn::EdgeConfigResult event;
            event.set<"peerId">(row.at("peer_id").as<std::string_view>().value_or(std::string_view{}))
                .set<"configVersion">(*configVersion)
                .set<"enabled">(row.at("enabled").as<bool>().value_or(true))
                .set<"applied">(applied)
                .set<"errorMessage">(std::string_view(result.error_message()));
            co_await VpnTaskEvents::enqueueVpn(context, transaction, nodeId, service::message::vpn::kEdgeConfigResultOperation, ruvia::to_json(event));
            outcome.enqueued = true;
        }
    };
    co_await infra::database::commitAndNotify(infra::database::onRow<service::edge_node::entities::EdgeNodeEntity>(context, nodeId), project, [&] {
        if (outcome.enqueued) {
            common::vpnOutboxReady(context);
        }
        if (outcome.transitioned) {
            common::changed(context, message::live::topic::kEdge, nodeId);
        }
    });
}

ruvia::task<void> TaskResultProjection::saveFirmwareResult(
    ruvia::upgraded_context& context,
    const gateway::ConnectionIdentity& identity,
    const pb::FirmwareUpdateResult& result
) {
    using Task = service::edge_node::entities::EdgeTaskEntity;
    const auto& nodeId = identity.nodeId;
    if (result.request_id().size() != 16) {
        co_return;
    }
    const auto id = service::common::uuidText(result.request_id());
    std::string status = "running";
    bool completed = false;
    if (result.state() == pb::FIRMWARE_UPDATE_ACCEPTED) {
        status = "accepted";
    } else if (result.state() == pb::FIRMWARE_UPDATE_FAILED) {
        status = "failed";
        completed = true;
    }
    std::string state = "running";
    if (result.state() == pb::FIRMWARE_UPDATE_ACCEPTED) {
        state = "accepted";
    } else if (result.state() == pb::FIRMWARE_UPDATE_DOWNLOADING) {
        state = "downloading";
    } else if (result.state() == pb::FIRMWARE_UPDATE_VERIFYING) {
        state = "verifying";
    } else if (result.state() == pb::FIRMWARE_UPDATE_FLASHING) {
        state = "flashing";
    } else if (result.state() == pb::FIRMWARE_UPDATE_FAILED) {
        state = "failed";
    }
    FirmwareTaskResult receipt;
    receipt.set<"state">(std::move(state))
        .set<"message">(result.message())
        .set<"progressPercent">(result.progress_percent())
        .set<"downloadedBytes">(result.downloaded_bytes())
        .set<"totalBytes">(result.total_bytes());
    const auto json = ruvia::to_json(receipt);
    auto queryBuilder = ruvia::db(context).repository<Task>().update_builder();
    // 升级前的任务没有投递代次；第一份合法进度就是它唯一的归属凭据。
    const auto epoch = service::common::database::text(std::to_string(identity.epoch));
    queryBuilder.set(Task::column<"status">().set(std::string_view(status)))
        .set(Task::column<"request">().set(ruvia::pg_expr::jsonb_set(Task::column<"request">().to_expr(), { "sessionEpoch" }, ruvia::db_expr::call("to_jsonb", { epoch }))))
        .set(Task::column<"result">().set(ruvia::db_expr::value(json).cast(ruvia::db_data_type::jsonb)))
        .set(Task::column<"updated_at">().set_now())
        .set(Task::column<"completed_at">().set(completed ? ruvia::db_expr::now() : ruvia::db_expr::null()))
        .where(Task::column<"id">() == id)
        .and_where(Task::column<"node_id">() == nodeId)
        .and_where(Task::column<"task_type">() == "firmware")
        .and_where(persistence::ownsNode(identity))
        .and_where(gateway::deliveredControl(Task::column<"status">(), Task::column<"request">().to_expr(), identity.epoch));
    const auto updated = co_await queryBuilder.execute();
    if (updated.affected_rows() != 0) {
        if (completed) {
            context.worker_state<common::EdgeFirmwarePort>().scheduleFirmwareCleanup();
        }
        common::changed(context, message::live::topic::kEdge, nodeId);
    }
}

ruvia::task<void> TaskResultProjection::saveConfigApplied(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::ConfigApplied& result) {
    const auto& nodeId = identity.nodeId;
    if (result.revision() == 0 || result.revision() > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) ||
        result.sha256().size() != ruvia::sha256_digest_size) {
        co_return;
    }
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Revision = service::edge::persistence::EdgeConfigRevisionEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::uuid;
    const auto digest = ruvia::encode_lower_hex(result.sha256());
    const auto revisionValue = db_expr::value(static_cast<std::int64_t>(result.revision())).cast(db_data_type::big_int);
    ruvia::db_query applied;
    applied.update(Revision::table_name())
        .set(Revision::column<"status">().set("applied"))
        .set(Revision::column<"message">().set(""))
        .set(Revision::column<"completed_at">().set_now())
        .where(Revision::column<"node_id">().to_expr() == uuid(nodeId))
        .and_where(Revision::column<"revision">().to_expr() == revisionValue)
        .and_where(Revision::column<"sha256">().to_expr() == std::string_view(digest))
        .and_where(Revision::column<"status">().to_expr() == "pending")
        .and_where(persistence::ownsNode(identity, ruvia::db_row_lock::update))
        .returning({ Revision::column<"node_id">().to_expr() });

    const auto status = Node::column<"status">().to_expr();
    const auto desired = config::detail::configVersion(status, "desiredVersion");
    const auto matches = desired == revisionValue;
    const auto configWithActive = ruvia::pg_expr::jsonb_set(status, { "config", "activeVersion" }, ruvia::db_expr::call("to_jsonb", { revisionValue }));
    const auto configWithState = ruvia::pg_expr::jsonb_set(configWithActive, { "config", "state" }, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::case_when({ { matches, service::common::database::text("applied") } }, config::detail::configState(status)) }));
    const auto configWithMessage = ruvia::pg_expr::jsonb_set(configWithState, { "config", "message" }, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::case_when({ { matches, service::common::database::text("") } }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_path_text(status, { "config", "message" }), ruvia::db_expr::value(std::string_view{}) })) }));
    // A receipt can affect node state only if the revision update matched.
    auto nodeBuilder = ruvia::db(context).template repository<Node>().update_builder();
    ruvia::pg_write_query_builder(nodeBuilder.with("applied", applied)
                                      .set(Node::column<"status">().set(configWithMessage))
                                      .set(Node::column<"updated_at">().set_now()))
        .update_from_cte("applied")
        .builder()
        .where(Node::column<"id">().to_expr() == db_expr::table_column("applied", "node_id"))
        .and_where(config::detail::configVersion(status, "activeVersion") <= revisionValue);
    if ((co_await nodeBuilder.execute()).affected_rows() != 0) {
        common::changed(context, message::live::topic::kEdge, nodeId);
    }
}

ruvia::task<void> TaskResultProjection::saveConfigRejected(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::ConfigRejected& result) {
    const auto& nodeId = identity.nodeId;
    if (result.revision() == 0 || result.revision() > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        co_return;
    }
    using Revision = service::edge::persistence::EdgeConfigRevisionEntity;
    using Node = service::edge_node::entities::EdgeNodeEntity;
    const auto revision = static_cast<std::int64_t>(result.revision());
    const std::string reason = result.code() + ": " + result.message();
    auto rejected = ruvia::db(context).repository<Revision>().update_builder();
    rejected.set(Revision::column<"status">().set("rejected"))
        .set(Revision::column<"message">().set(reason))
        .set(Revision::column<"completed_at">().set_now())
        .where(Revision::column<"node_id">() == nodeId)
        .and_where(Revision::column<"revision">() == revision)
        .and_where(Revision::column<"status">() == "pending")
        .and_where(persistence::ownsNode(identity, ruvia::db_row_lock::update))
        .returning({ Revision::column<"node_id">().select() });

    // 只有本代实际投递、尚未结算的版本能拒绝；迟到的拒绝不能撤销应用确认。
    auto nodeBuilder = config::detail::configStateQuery(ruvia::db(context), nodeId, "rejected", reason);
    ruvia::pg_write_query_builder(nodeBuilder.with("rejected", rejected.query())).update_from_cte("rejected").builder().and_where(Node::column<"id">().to_expr() == ruvia::db_expr::table_column("rejected", "node_id")).and_where(config::detail::configVersion(Node::column<"status">().to_expr(), "desiredVersion") == ruvia::db_expr::value(revision));
    if ((co_await nodeBuilder.execute()).affected_rows() != 0) {
        common::changed(context, message::live::topic::kEdge, nodeId);
    }
}

ruvia::task<void> TaskResultProjection::saveIoResult(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::CommandResult& result) {
    const auto& nodeId = identity.nodeId;
    if (result.command_id().size() != 16 || !result.device_id().empty() || !protocol::persistableCommandResult(result.state(), result.write_ack_missing())) {
        throw std::runtime_error("invalid node IO result");
    }
    using Task = service::edge_node::entities::EdgeTaskEntity;
    const auto id = service::common::uuidText(result.command_id());
    std::string json;
    if (!google::protobuf::util::MessageToJsonString(result, &json).ok()) {
        throw std::runtime_error("cannot encode IO result");
    }
    auto update = ruvia::db(context).repository<Task>().update_builder();
    const auto state = protocol::commandResultDomainState(result.state(), result.write_ack_missing(), result.message());
    update.set(Task::column<"status">().set(result.write_ack_missing() ? "running" : state == "SUCCEEDED" ? "succeeded"
                                                                                                          : "failed"))
        .set(Task::column<"result">().set((ruvia::db_expr::value(json)).cast(ruvia::db_data_type::jsonb)))
        .set(Task::column<"updated_at">().set_now())
        .set(Task::column<"completed_at">().set(result.write_ack_missing() ? ruvia::db_expr::null() : ruvia::db_expr::now()))
        .where(Task::column<"id">() == id && Task::column<"node_id">() == nodeId)
        .and_where(Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() == "running")
        .and_where(ruvia::pg_column<Task, "request">().json_text_equals("session", identity.lease))
        .and_where(persistence::ownsNode(identity))
        .and_where(ruvia::pg_column<Task, "request">().json_text_equals("channel", result.node_io_channel()))
        .and_where(Task::column<"result">().to_expr() != ruvia::db_expr::value(json).cast(ruvia::db_data_type::jsonb));
    if ((co_await update.execute()).affected_rows() != 0) {
        common::changed(context, message::live::topic::kEdgeIo, nodeId);
    }
}

ruvia::task<std::optional<message::ParsedDeviceMessage>> TaskResultProjection::saveCommandResult(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const DeviceProfile& device, std::int64_t receivedAtMs, const pb::CommandResult& result, std::string_view readbackIdBytes) {
    if (result.command_id().size() != 16 || !protocol::persistableCommandResult(result.state(), result.write_ack_missing())) {
        co_return std::nullopt;
    }
    const std::string_view nodeId = identity.nodeId;
    auto commandId = service::common::uuidText(result.command_id());
    auto deviceId = service::common::uuidText(result.device_id());
    using Operation = service::command::entities::CommandOperationEntity;
    auto operationBuilder = ruvia::db(context).template repository<Operation>().query_builder("o");
    using Model = service::protocol::entities::ProtocolConfigEntity;
    const auto modelConfig = Model::column<"config">("m").to_expr();
    operationBuilder.select({ Operation::column<"protocol">("o").select(), { "elements", (Operation::column<"elements">("o").to_expr()).cast(ruvia::db_data_type::text) }, { "model_id", (Model::column<"id">("m").to_expr()).cast(ruvia::db_data_type::text) }, { "storage_policy", config::detail::textDefault(ruvia::pg_expr::json_get_text(modelConfig, "storagePolicy"), "report") } })
        .template join<Model>(ruvia::db_join_type::left, "m", Model::column<"id">("m") == Operation::column<"model_id">("o"))
        .where(Operation::column<"id">("o").to_expr() == ruvia::db_expr::value(commandId).cast(ruvia::db_data_type::uuid))
        .and_where(Operation::column<"device_id">("o").to_expr() == ruvia::db_expr::value(deviceId).cast(ruvia::db_data_type::uuid))
        .and_where(Operation::column<"node_id">("o").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
    operationBuilder.add_select({ { "storage_interval", config::detail::textDefault(ruvia::pg_expr::json_get_text(modelConfig, "storageIntervalSeconds"), "0") } });
    const auto operation = co_await operationBuilder.get_first<persistence::CommandReadback>();
    if (!operation) {
        co_return std::nullopt;
    }
    const auto& commandProtocol = operation->get<"protocol">();
    const auto domainState = protocol::commandResultDomainState(
        result.state(),
        result.write_ack_missing(),
        result.message()
    );
    const bool success = domainState == "SUCCEEDED";
    std::string reason = result.message();
    if (result.write_ack_missing()) {
        reason = "write_ack_missing";
        if (!result.message().empty()) {
            reason += ": " + result.message();
        }
    }
    const auto completedAtMs = message::effectiveObservedAt(
        result.completed_at_ms(),
        receivedAtMs
    );
    // Command status and device state are separate projections. Publish only
    // observed readback scalars through the normal telemetry consumers, also
    // for UNKNOWN/FAILED/READBACK_MISMATCH and late terminal outcomes.
    // Only readings for the submitted command may enter device telemetry.
    // Envelope decoding bounds UUID bytes but does not require exactly 16.
    pb::CommandResult verified;
    if (readbackIdBytes.size() == 16 && !result.actual_values().empty()) {
        const auto submitted = ruvia::parse_json<ruvia::model_array<message::command::StoredCommandElement>>(operation->get<"elements">());
        if (!submitted) {
            throw std::runtime_error("invalid submitted command elements");
        }
        std::set<std::string_view> allowed;
        for (const auto& element : *submitted) {
            allowed.emplace(element.get<"elementId">().view());
        }
        for (const auto& actual : result.actual_values()) {
            if (!allowed.erase(actual.element_id()) || actual.derived() ||
                (actual.has_value() && actual.value().value_case() == pb::ScalarValue::kDoubleValue && !std::isfinite(actual.value().double_value())) ||
                (commandProtocol == "ExternalIO" && actual.has_value() && (actual.value().kind() != pb::VALUE_BOOL || actual.value().value_case() != pb::ScalarValue::kBoolValue))) {
                continue;
            }
            *verified.add_actual_values() = actual;
        }
    }
    const auto modelId = operation->is_null<"model_id">() ? std::string_view{} : std::string_view(operation->get<"model_id">());
    const std::string_view modelPolicy = operation->get<"storage_policy">();
    auto readback = protocol::TelemetryValues::commandReadback(verified, commandProtocol == "ExternalIO");
    if (commandProtocol == "ExternalIO" && (modelId.empty() || (modelPolicy != "report" && modelPolicy != "change"))) {
        readback.reset();
    }
    std::optional<message::ParsedDeviceMessage> sample;
    if (readback) {
        auto& parsed = sample.emplace();
        parsed.acquisitionId = service::common::uuidText(readbackIdBytes);
        parsed.deduplicate = true;
        parsed.sessionEpoch = identity.epoch;
        parsed.linkId = device.linkId;
        parsed.modelId = modelId;
        parsed.deviceId = deviceId;
        parsed.deviceCode = device.deviceCode;
        parsed.protocol = commandProtocol;
        parsed.connectionId = nodeId;
        parsed.occurredAtMs = receivedAtMs;
        parsed.observedAtMs = completedAtMs;
        parsed.storagePolicy = commandProtocol == "ExternalIO" ? modelPolicy : std::string_view(device.storagePolicy);
        parsed.storageIntervalSeconds = commandProtocol == "ExternalIO" ? ConfigSnapshotCodec::storageIntervalSeconds(operation->get<"storage_interval">()) : device.storageIntervalSeconds;
        parsed.onlineWindowMs = device.onlineWindowMs;
        parsed.source = "edge";
        parsed.report = std::move(readback);
    }
    ruvia::model_array<message::command::StoredActualValue> actualValues;
    const auto count = std::min(static_cast<std::size_t>(result.actual_values_size()), message::command::kMaxActualValues);
    actualValues.reserve(count);
    for (std::size_t index = 0; index < count; ++index) {
        const auto& actual = result.actual_values(static_cast<int>(index));
        actualValues.emplace_back()
            .set<"elementId">(actual.element_id())
            .set<"name">(actual.name())
            .set<"kind">(actual.has_value() ? protocol::TelemetryValues::scalarKind(actual.value()) : "UNSPECIFIED")
            .set<"value">(actual.has_value() ? protocol::TelemetryValues::scalarText(actual.value()) : std::string{})
            .set<"unit">(actual.unit());
    }
    const message::CommandResult receipt{
        .commandId = std::move(commandId),
        .deviceId = std::move(deviceId),
        .success = success,
        .reason = std::move(reason),
        .state = std::string(domainState),
        .actualValues = ruvia::to_json(actualValues)
    };
    // 状态与事件提交后才能返回网关继续处理回读样本和 ACK。失败由设备按原标识重投。
    const auto& port = service::common::requirePort<service::common::CommandDispatchPort>(context, "Command dispatch port is not registered");
    co_await port.project(context, { &receipt, 1 });
    co_return sample;
}

} // namespace service::edge::projection
