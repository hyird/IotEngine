#include "service/features/edge/control/control.processor.h"

#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/session/session.processor.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"

namespace service::edge {
namespace {

RUVIA_MODEL(IoTimeoutResult, RUVIA_REQUIRED_FIELD(message, ruvia::model_string));

} // namespace

ruvia::task<std::optional<std::chrono::milliseconds>> NodeCommandDispatcher::expirePendingIo(ruvia::web_worker_context& context) {
    using Task = service::edge_node::entities::EdgeTaskEntity;
    const auto pending = (Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() == std::string_view("pending"));
    const auto deadline = ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "startBeforeMs").cast(ruvia::db_data_type::big_int);
    // 判断过期与写 completed_at 使用同一个语句时间，避免在临界点提前记为失败。
    const auto now = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::now()) * ruvia::db_expr::value(std::int64_t{ 1000 });
    auto expired = ruvia::db(context).repository<Task>().update_builder();
    IoTimeoutResult result;
    result.set<"message">("控制发送期限已过，未执行");
    expired.set(Task::column<"status">().set("failed"))
        .set(Task::column<"result">().set(ruvia::db_expr::value(ruvia::to_json(result)).cast(ruvia::db_data_type::jsonb)))
        .set(Task::column<"updated_at">().set_now())
        .set(Task::column<"completed_at">().set_now())
        .where(pending)
        .and_where(deadline <= now)
        .returning({ Task::column<"node_id">().select() });
    auto nodes = ruvia::db(context).repository<Task>().query_builder("expired");
    nodes.with("expired", expired.query()).from_cte("expired").select({ Task::column<"node_id">("expired").select() }).distinct();
    const auto ids = co_await nodes.get_scalars<std::string>();
    if (!ids.empty()) {
        common::changed(context, message::live::topic::kEdgeIo, message::live::joinIds(ids));
    }
    auto next = ruvia::db(context).repository<Task>().query_builder();
    const auto remaining = ruvia::db_expr::call("ceil", { (ruvia::db_expr::min)(deadline)-now });
    next.select({ { "delay", remaining.cast(ruvia::db_data_type::big_int) } }).where(pending);
    const auto delay = co_await next.get_scalar<std::int64_t>();
    if (!delay) {
        co_return std::nullopt;
    }
    co_return std::chrono::milliseconds(*delay);
}

ruvia::task<void> NodeCommandDispatcher::executeOperation(ruvia::context& context, service::message::edge::NodeOperation operation, std::string_view nodeId, std::string_view requestPayload, ruvia::stop_token stop) {
    using service::message::edge::NodeOperation;
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "Edge operation cancelled", 503);
    }
    if (!ruvia::uuid::try_parse(nodeId)) {
        service::common::fail(10002, "Invalid edge control payload", 400);
    }
    if (requestPayload.empty()) {
        service::common::fail(10002, "Empty edge control request", 400);
    }

    pb::Envelope envelope = service::edge::protocol::outbound(service::infra::nextUuidV7(context.worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), context.worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
    bool parsed = false;
    switch (operation) {
        case NodeOperation::QueueNetwork: {
            pb::NetworkConfigRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_network_config_request() = std::move(request);
            }
            break;
        }
        case NodeOperation::QueueIo: {
            pb::CommandRequest command;
            parsed = command.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (!parsed || command.command_id().size() != 16 || !command.device_id().empty() || !command.external_io() || command.node_io_channel().empty() || command.values_size() != 1 || !command.values(0).has_expected()) {
                service::common::fail(10002, "Invalid node IO request", 400);
            }
            using Task = service::edge_node::entities::EdgeTaskEntity;
            const auto task = co_await ruvia::db(context).repository<Task>().find_first({ .where_ = Task::column<"id">() == service::common::uuidText(command.command_id()) && Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() == std::string_view("pending") });
            if (!task) {
                service::common::fail(17006, "Node IO task is unavailable", 409);
            }
            const auto parsedStored = ruvia::parse_json<service::message::edge::IoTaskRequest>(task->get<"request">());
            if (!parsedStored.has_value()) {
                throw std::runtime_error("invalid stored IO task request");
            }
            const auto& stored = parsedStored.value();
            const auto lease = co_await ruvia::redis(context).get(service::message::edge::sessionKey(nodeId));
            const auto session = lease ? session_state::parse(*lease) : std::nullopt;
            if (!session || *lease != stored.get<"session">().view() || stored.get<"channel">().view() != command.node_io_channel() || command.start_before_ms() != stored.get<"startBeforeMs">() || command.values(0).element_id() != command.node_io_channel() || command.values(0).expected().kind() != pb::VALUE_STRING || command.values(0).expected().string_value() != (stored.get<"value">() ? "1" : "0")) {
                service::common::fail(17006, "Node IO task or session changed", 409);
            }
            envelope.set_session_epoch(session->epoch);
            *envelope.mutable_command_request() = std::move(command);
            break;
        }
        case NodeOperation::QueueFirmware: {
            pb::FirmwareUpdateRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_firmware_update_request() = std::move(request);
            }
            break;
        }
        case NodeOperation::RequestLogs: {
            pb::LogRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_log_request() = std::move(request);
            }
            break;
        }
        case NodeOperation::ModbusGateway: {
            pb::ModbusGatewayRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_modbus_gateway_request() = std::move(request);
            }
            break;
        }
        case NodeOperation::SetLogLevel: {
            pb::LogLevelRequest request;
            parsed = request.ParseFromArray(requestPayload.data(), static_cast<int>(requestPayload.size()));
            if (parsed) {
                *envelope.mutable_log_level_request() = std::move(request);
            }
            break;
        }
    }
    if (!parsed) {
        service::common::fail(10002, "Invalid edge control request", 400);
    }
    const auto wire = protocol::encode(envelope);
    if (wire.empty()) {
        service::common::fail(10002, "Invalid edge control request", 400);
    }
    co_await dispatch::enqueue(context, nodeId, service::message::edge::egressKey(nodeId), wire);
}

common::EdgeNodePort nodePort() {
    return common::EdgeNodePort{
        .executeNodeOperation = [](ruvia::context& c, message::edge::NodeOperation op, std::string_view nodeId, std::string_view payload) {
            return NodeCommandDispatcher::executeOperation(c, op, nodeId, payload, c.stop_token());
        },
    };
}

} // namespace service::edge
