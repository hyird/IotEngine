#include "service/features/edge/control/control.processor.h"

#include <array>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/messaging/envelope.h"
#include "service/common/security/secret_key.h"
#include "service/common/types/uuid.h"
#include "service/entities/edge_node.entity.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/session/session.processor.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::edge {
namespace {

using Task = service::entities::EdgeTaskEntity;
using common::database::text;
using common::database::uuid;
using message::edge::NodeOperation;

RUVIA_MODEL(IoTimeoutResult, RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(writeAckMissing, bool));
RUVIA_DB_PROJECTION(DurableTask, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(task_type, std::string), RUVIA_DB_COLUMN(delivery, std::string));

common::Result<pb::Envelope> makeEnvelope(ruvia::context& context, std::string_view nodeId, std::int64_t createdAtMs) {
    if (auto valid = common::checkUuid(10002, nodeId, "Invalid edge control payload"); !valid) {
        return common::err(std::move(valid.error()));
    }
    return protocol::outbound(infra::nextUuidV7(context.worker_state<common::UuidV7State>()), createdAtMs, context.worker_state<config::PlatformIdentity>().id, nodeId);
}

common::Result<std::string> encode(const pb::Envelope& envelope) {
    auto wire = protocol::encode(envelope);
    if (wire.empty()) {
        return common::err(10002, "Invalid edge control request", 400);
    }
    return wire;
}

std::string_view taskType(const pb::Envelope& envelope) {
    if (envelope.has_network_config_request()) {
        return "network";
    }
    if (envelope.has_firmware_update_request()) {
        return "firmware";
    }
    throw std::invalid_argument("not a durable edge operation");
}

std::string taskId(const pb::Envelope& envelope) {
    return common::uuidText(envelope.has_network_config_request() ? envelope.network_config_request().request_id() : envelope.firmware_update_request().request_id());
}

std::string deliveryKey(std::string_view nodeId, std::string_view id) {
    return "edge.task:" + std::string(nodeId) + ":" + std::string(id);
}

common::Result<ruvia::db_expr> withDelivery(const ruvia::db_expr& metadata, std::string_view master, std::string_view nodeId, std::string_view id, const pb::Envelope& envelope) {
    auto wire = encode(envelope);
    if (!wire) {
        return common::err(std::move(wire.error()));
    }
    const auto sealed = common::encryptPersistedSecret(master, deliveryKey(nodeId, id), *wire);
    return ruvia::pg_expr::jsonb_set(metadata, { "delivery" }, ruvia::db_expr::call("to_jsonb", { text(sealed) }));
}

// edge_task is the queue. Hello drains it even if the node was offline at commit.
ruvia::task<common::Result<void>> stageTask(ruvia::context& context, ruvia::db_transaction& transaction, common::EdgeTask task) {
    auto envelopeResult = makeEnvelope(context, task.nodeId, message::utcNowMilliseconds());
    if (!envelopeResult) {
        co_return common::err(std::move(envelopeResult.error()));
    }
    auto& envelope = *envelopeResult;
    const auto* bytes = task.request.data();
    const auto size = static_cast<int>(task.request.size());
    const bool parsed = (task.operation == NodeOperation::QueueNetwork && envelope.mutable_network_config_request()->ParseFromArray(bytes, size)) ||
        (task.operation == NodeOperation::QueueFirmware && envelope.mutable_firmware_update_request()->ParseFromArray(bytes, size));
    if (!parsed || taskId(envelope) != task.taskId) {
        co_return common::err(10002, "Invalid edge task request", 400);
    }
    const auto nodeId = common::uuidText(envelope.node_id());
    auto request = withDelivery(ruvia::db_expr::value(task.metadata).cast(ruvia::db_data_type::jsonb), common::masterSecretKey(context), nodeId, task.taskId, envelope);
    if (!request) {
        co_return common::err(std::move(request.error()));
    }
    const std::array<std::string_view, 5> columns{ Task::column_name<"id">(), Task::column_name<"node_id">(), Task::column_name<"task_type">(), Task::column_name<"request">(), Task::column_name<"created_by">() };
    ruvia::db_values_builder values(columns);
    values.row({ uuid(task.taskId), uuid(nodeId), text(taskType(envelope)), *request, uuid(task.userId) });
    auto insert = transaction.repository<Task>().insert_builder();
    insert.insert_from(columns, values.query());
    (void)co_await insert.execute();
    co_return service::common::Result<void>{};
}

const std::string* shortRequestId(const pb::Envelope& envelope) {
    if (envelope.has_log_request()) {
        return &envelope.log_request().request_id();
    }
    if (envelope.has_modbus_gateway_request()) {
        return &envelope.modbus_gateway_request().request_id();
    }
    if (envelope.has_log_level_request()) {
        return &envelope.log_level_request().request_id();
    }
    return nullptr;
}

} // namespace

ruvia::task<std::optional<std::chrono::milliseconds>> NodeCommandDispatcher::expirePendingIo(ruvia::web_worker_context& context) {
    using Expr = ruvia::db_expr;
    using Type = ruvia::db_data_type;
    const auto status = Task::column<"status">();
    const auto pending = status == "pending";
    const auto noResult = Task::column<"result">().to_expr() == Expr::value("{}").cast(Type::jsonb);
    const auto active = Task::column<"task_type">() == message::edge::kIoTaskType && (pending || (status == "running" && noResult));
    const auto rawDeadline = ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "startBeforeMs");
    const auto startBefore = Expr::case_when({ { ruvia::pg_expr::regex(rawDeadline, "^[0-9]{1,18}$"), rawDeadline.cast(Type::big_int) } }, Expr::value(std::int64_t{ 0 }).cast(Type::big_int));
    // 3s IO timeout plus the same 2s reply allowance as the gateway. A missing
    // result keeps the channel reserved; a late real result can still settle it.
    const auto deadline = Expr::case_when({ { pending, startBefore } }, startBefore + 5000);
    const auto now = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, Expr::now()) * Expr::value(std::int64_t{ 1000 });
    IoTimeoutResult unsent;
    unsent.set<"message">("控制发送期限已过，未执行");
    IoTimeoutResult unknown;
    unknown.set<"message">("控制结果未确认，禁止重复执行").set<"writeAckMissing">(true);
    auto expired = ruvia::db(context).repository<Task>().update_builder();
    expired.set(status.set(Expr::case_when({ { pending, text("failed") } }, status.to_expr())))
        .set(Task::column<"result">().set(Expr::case_when({ { pending, Expr::value(ruvia::to_json(unsent)).cast(Type::jsonb) } }, Expr::value(ruvia::to_json(unknown)).cast(Type::jsonb))))
        .set(Task::column<"updated_at">().set_now())
        .set(Task::column<"completed_at">().set(Expr::case_when({ { pending, Expr::now() } }, Expr::null())))
        .where(active)
        .and_where(deadline <= now)
        .returning({ Task::column<"node_id">().select() });
    auto nodes = ruvia::db(context).repository<Task>().query_builder("expired");
    nodes.with("expired", expired.query()).from_cte("expired").select({ Task::column<"node_id">("expired").select() }).distinct();
    const auto ids = co_await nodes.get_scalars<std::string>();
    if (!ids.empty()) {
        common::changed(context, message::live::topic::kEdgeIo, message::live::joinIds(ids));
    }
    auto next = ruvia::db(context).repository<Task>().query_builder();
    const auto remaining = Expr::call("ceil", { (Expr::min)(deadline)-now });
    next.select({ { "delay", remaining.cast(Type::big_int) } }).where(active);
    const auto delay = co_await next.get_scalar<std::int64_t>();
    if (!delay) {
        co_return std::nullopt;
    }
    co_return std::chrono::milliseconds(*delay);
}

ruvia::task<common::Result<void>> NodeCommandDispatcher::executeOperation(ruvia::context& context, NodeOperation operation, std::string_view nodeId, std::string_view requestPayload, common::EdgeControlWindow* window) {
    if (context.stop_token().stop_requested()) {
        co_return common::err(common::kServiceUnavailableErrorCode, "Edge operation cancelled", 503);
    }
    auto envelopeResult = makeEnvelope(context, nodeId, window ? window->startedAtMs : message::utcNowMilliseconds());
    if (!envelopeResult) {
        co_return common::err(std::move(envelopeResult.error()));
    }
    auto& envelope = *envelopeResult;
    const auto* bytes = requestPayload.data();
    const auto size = static_cast<int>(requestPayload.size());
    if (operation == NodeOperation::QueueIo) {
        auto& command = *envelope.mutable_command_request();
        if (!command.ParseFromArray(bytes, size) || command.command_id().size() != 16 || !command.device_id().empty() || !command.external_io() || command.node_io_channel().empty() || command.values_size() != 1 || !command.values(0).has_expected()) {
            co_return common::err(10002, "Invalid node IO request", 400);
        }
        const auto task = co_await ruvia::db(context).repository<Task>().find_first({ .where_ = Task::column<"id">() == common::uuidText(command.command_id()) && Task::column<"node_id">() == nodeId && Task::column<"task_type">() == message::edge::kIoTaskType && Task::column<"status">() == "pending" });
        if (!task) {
            co_return common::err(17006, "Node IO task is unavailable", 409);
        }
        const auto stored = ruvia::parse_json<message::edge::IoTaskRequest>(task->get<"request">());
        if (!stored) {
            throw std::runtime_error("invalid stored IO task request");
        }
        const auto lease = co_await ruvia::redis(context).get(message::edge::sessionKey(nodeId));
        const auto session = lease ? session_state::parse(*lease) : std::nullopt;
        if (!session || *lease != stored->get<"session">().view() || stored->get<"channel">().view() != command.node_io_channel() || command.start_before_ms() != stored->get<"startBeforeMs">() || command.values(0).element_id() != command.node_io_channel() || command.values(0).expected().kind() != pb::VALUE_STRING || command.values(0).expected().string_value() != (stored->get<"value">() ? "1" : "0")) {
            co_return common::err(17006, "Node IO task or session changed", 409);
        }
        envelope.set_session_epoch(session->epoch);
    } else {
        const bool parsed = (operation == NodeOperation::RequestLogs && envelope.mutable_log_request()->ParseFromArray(bytes, size)) ||
            (operation == NodeOperation::ModbusGateway && envelope.mutable_modbus_gateway_request()->ParseFromArray(bytes, size)) ||
            (operation == NodeOperation::SetLogLevel && envelope.mutable_log_level_request()->ParseFromArray(bytes, size));
        if (!window || !parsed || shortRequestId(envelope)->size() != 16) {
            co_return common::err(10002, "Invalid edge control request", 400);
        }
        const auto session = session_state::parse(window->session);
        const auto current = co_await ruvia::redis(context).get(message::edge::sessionKey(nodeId));
        if (!session || !current || *current != window->session || !context.worker_state<std::shared_ptr<SessionDirectory>>()->connected(nodeId)) {
            co_return common::err(17019, "节点已断开或重新连接", 409);
        }
        if (window->deadline.expired() || window->stop.stop_requested()) {
            co_return service::common::Result<void>{};
        }
        envelope.set_session_epoch(session->epoch);
        const auto& admissions = context.worker_state<std::shared_ptr<ControlAdmissions>>();
        const auto& id = *shortRequestId(envelope);
        window->revoke = [admissions, id] {
            std::lock_guard lock(admissions->mutex_);
            admissions->pending_.erase(id);
        };
        std::lock_guard lock(admissions->mutex_);
        admissions->pending_.emplace(id, ControlAdmissions::Permit{ session->epoch, window->deadline, window->stop });
    }
    const auto wire = encode(envelope);
    if (!wire) {
        co_return common::err(wire.error());
    }
    co_await dispatch::enqueue(context, nodeId, message::edge::egressKey(nodeId), *wire, Queue::Task);
    co_return service::common::Result<void>{};
}

bool NodeCommandDispatcher::admitControl(ruvia::upgraded_context& context, const pb::Envelope& envelope) {
    const auto* id = shortRequestId(envelope);
    if (!id) {
        return true;
    }
    auto& admissions = *context.worker_state<std::shared_ptr<ControlAdmissions>>();
    std::lock_guard lock(admissions.mutex_);
    auto entry = admissions.pending_.extract(*id);
    return !entry.empty() && entry.mapped().epoch == envelope.session_epoch() && !entry.mapped().deadline.expired() && !entry.mapped().stop.stop_requested();
}

ruvia::task<bool> NodeCommandDispatcher::claimTask(ruvia::upgraded_context& context, const ruvia::db_query& update) {
    // 显式管线独占一个池槽。认领等待行锁时，心跳与离线视图不能排在同一连接后面。
    const auto results = co_await ruvia::db(context).pipeline().execute(update).flush();
    co_return results.front().exec().affected_rows() != 0;
}

ruvia::task<std::optional<gateway::QueuedEnvelope>> NodeCommandDispatcher::takeDurableTask(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity) {
    const auto& nodeId = identity.nodeId;
    const auto delivery = ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "delivery");
    auto next = ruvia::db(context).repository<Task>().query_builder();
    next.select({ Task::column<"id">().select(), Task::column<"task_type">().select(), { "delivery", delivery } })
        .where(Task::column<"node_id">() == nodeId)
        .and_where(Task::column<"status">() == "pending")
        .and_where(Task::column<"task_type">().in({ "network", "firmware" }))
        .and_where(delivery.is_not_null())
        .order_by(Task::column<"created_at">().to_expr())
        .add_order_by(Task::column<"id">().to_expr());
    const auto task = co_await next.get_first<DurableTask>();
    if (!task) {
        co_return std::nullopt;
    }
    const auto& id = task->get<"id">();
    gateway::QueuedEnvelope item{ common::decryptPersistedSecret(common::masterSecretKey(context), deliveryKey(nodeId, id), task->get<"delivery">()) };
    if (!protocol::decode(item.wire, item.envelope) || taskType(item.envelope) != task->get<"task_type">() || taskId(item.envelope) != id || common::uuidText(item.envelope.node_id()) != nodeId) {
        throw std::runtime_error("invalid persisted edge task");
    }
    // No claim until the full frame is ready. Once claimed, even a process
    // restart is not proof that a physical operation was never sent.
    auto claim = ruvia::db(context).repository<Task>().update_builder();
    const auto epoch = ruvia::db_expr::call("to_jsonb", { text(std::to_string(identity.epoch)) });
    // 认领后不能再用数据库里的副本重发。只有确认未写 socket 时才用原帧重新封存。
    const auto metadata = ruvia::pg_expr::json_delete(Task::column<"request">().to_expr(), "delivery");
    claim.set(Task::column<"status">().set("running"))
        .set(Task::column<"request">().set(ruvia::pg_expr::jsonb_set(metadata, { "sessionEpoch" }, epoch)))
        .set(Task::column<"updated_at">().set_now())
        .where(Task::column<"id">() == id)
        .and_where(Task::column<"node_id">() == nodeId)
        .and_where(Task::column<"status">() == "pending")
        .and_where(delivery == ruvia::db_expr::value(task->get<"delivery">()));
    if (co_await claimTask(context, claim.query())) {
        item.deliver = true;
        common::changed(context, message::live::topic::kEdge, nodeId);
    }
    co_return item;
}

ruvia::task<void> NodeCommandDispatcher::returnDurableTask(ruvia::web_worker_context& context, const gateway::ConnectionIdentity& identity, const pb::Envelope& envelope) {
    const auto& nodeId = identity.nodeId;
    const auto type = taskType(envelope);
    const auto id = taskId(envelope);
    // Only the gateway's definite pre-write failure path may restore a claim.
    // Re-sealing also imports the last pre-upgrade Redis-only frame into PG.
    const auto body = Task::column<"request">().to_expr();
    const auto request = withDelivery(ruvia::pg_expr::json_delete(body, "sessionEpoch"), common::masterSecretKey(context), nodeId, id, envelope);
    if (!request) {
        throw std::runtime_error(request.error().message);
    }
    (void)co_await infra::database::commitAndNotify(
        infra::database::onRow<Task>(context, id),
        [&](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            auto restore = transaction.repository<Task>().update_builder();
            restore.set(Task::column<"status">().set("pending"))
                .set(Task::column<"request">().set(*request))
                .set(Task::column<"updated_at">().set_now())
                .where(Task::column<"id">() == id)
                .and_where(Task::column<"node_id">() == nodeId)
                .and_where(Task::column<"task_type">() == type)
                .and_where(Task::column<"status">() == "running")
                .and_where(ruvia::pg_expr::json_text_equals(body, "sessionEpoch", std::to_string(identity.epoch)))
                .and_where(Task::column<"result">().to_expr() == ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb));
            co_return (co_await restore.execute()).affected_rows() != 0;
        },
        [&](bool restored) {
            if (restored) {
                dispatch::notifyNode(context, nodeId, Queue::Task);
                common::changed(context, message::live::topic::kEdge, nodeId);
            }
        }
    );
}

common::EdgeNodePort nodePort(const std::shared_ptr<SessionDirectory>& sessions) {
    return common::EdgeNodePort{
        .connected = [sessions](std::string_view nodeId) {
            return sessions->connected(nodeId);
        },
        .executeNodeOperation = &NodeCommandDispatcher::executeOperation,
        .stageTask = &stageTask,
        .notifyTask = [](ruvia::context& context, std::string_view nodeId) {
            dispatch::notifyNode(context, nodeId, Queue::Task);
        },
    };
}

} // namespace service::edge
