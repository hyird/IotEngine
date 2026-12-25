#include "service/modules/edge_node/io/io.service.h"

#include <algorithm>
#include <cstdint>
#include <edge.pb.h>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/infra/database/commit.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/operations/operations.service.h"

namespace service::edge_node {

namespace module_pb = ::iot::edge::v1;

namespace sql = service::common::database;

namespace {

using Type = ruvia::db_data_type;

template <typename Database>
ruvia::task<service::common::Result<IoStateDto>> loadIoState(Database& database, const common::EdgeNodePort& edge, std::string_view nodeId, const std::optional<std::string>& session, const std::optional<std::string>& storedJson) {
    using Node = service::entities::EdgeNodeEntity;
    using Binding = service::entities::ExternalIoBindingEntity;
    using Device = service::entities::DeviceEntity;
    using Task = service::entities::EdgeTaskEntity;
    using State = service::entities::IoStateEntity;
    ruvia::db_find_options nodeOptions;
    nodeOptions.where_ = Node::column<"id">() == nodeId;
    const auto node = co_await database.template repository<Node>().find_first(nodeOptions);
    if (!node) {
        co_return service::common::err(17001, "边缘节点不存在", 404);
    }
    if (node->template get<"enrollment_status">() != "approved") {
        co_return service::common::err(17002, "边缘节点尚未批准注册", 409);
    }
    const CapabilityDto capability = std::move(ruvia::parse_json<CapabilityDto>(node->template get<"capability">())).value();
    const std::optional<State> stored = storedJson ? std::optional(std::move(ruvia::parse_json<State>(std::string_view(*storedJson))).value()) : std::nullopt;
    const bool ioSupported = capability.get<"externalIo">() && capability.get<"externalIo">()->get<"supported">().value_or(false);
    const bool current = ioSupported && session && stored && stored->get<"session">().view() == std::string_view(*session);
    service::message::edge::IoSnapshot snapshot{};
    if (stored) {
        snapshot = std::move(ruvia::parse_json<service::message::edge::IoSnapshot>(stored->get<"snapshot">().view())).value();
    }
    std::map<std::string, std::vector<IoBindingDto>, std::less<>> bindings;
    auto bindingQuery = database.template repository<Binding>().query_builder("b");
    bindingQuery.select({ Binding::column<"channel">("b").select(), { "device", sql::text(Binding::column<"device_id">("b").to_expr()) }, Device::column<"name">("d").select(), { "point", sql::text(Binding::column<"point_id">("b").to_expr()) } })
        .template join<Device>(ruvia::db_join_type::inner, "d", Device::column<"id">("d") == Binding::column<"device_id">("b"))
        .where(Binding::column<"node_id">("b").to_expr() == ruvia::db_expr::value(nodeId).cast(Type::uuid))
        .and_where(Device::column<"deleted_at">("d").to_expr().is_null());
    const ruvia::entity_rows<entities::IoBindingDetails> bindingRows = co_await bindingQuery.template get_many<entities::IoBindingDetails>();
    for (const auto& row : bindingRows) {
        IoBindingDto binding{};
        binding.set<"deviceId">(row.get<"device">());
        binding.set<"deviceName">(row.get<"name">());
        binding.set<"pointId">(row.get<"point">());
        bindings[row.get<"channel">()].push_back(std::move(binding));
    }
    ruvia::db_query documents;
    documents.select({ Task::column<"id">().select(), Task::column<"status">().select(), ruvia::db_expr(ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "channel")).as("channel"), ruvia::db_expr(ruvia::pg_expr::json_get_text(Task::column<"result">().to_expr(), "message")).as("message"), ruvia::db_expr(ruvia::pg_expr::json_get_text(Task::column<"result">().to_expr(), "writeAckMissing")).as("uncertain"), Task::column<"updated_at">().select(), ruvia::db_expr((Task::column<"status">() != std::string_view("succeeded") && Task::column<"status">() != std::string_view("failed"))).as("active") })
        .from(Task::table_name())
        .where(Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType);
    auto recent = database.template repository<Task>().query_builder("task");
    const auto taskChannel = ruvia::db_expr::table_column("task", "channel");
    recent.with("documents", documents).from_cte("documents").select({ { "id", ruvia::db_expr::table_column("task", "id").cast(Type::text) }, { "status", ruvia::db_expr::table_column("task", "status") }, { "channel", taskChannel }, { "message", ruvia::db_expr::table_column("task", "message") }, { "uncertain", ruvia::db_expr::table_column("task", "uncertain") } });
    ruvia::pg_query_builder(recent).distinct_on({ taskChannel });
    recent.order_by(taskChannel)
        .add_order_by(ruvia::db_expr::table_column("task", "active"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("task", "updated_at"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("task", "id"), ruvia::order_direction::desc);
    const ruvia::entity_rows<entities::IoTaskDetails> tasks = co_await recent.template get_many<entities::IoTaskDetails>();
    ruvia::model_array<IoChannelDto> rows{};
    const ruvia::model_array<ExternalIoChannelDto> emptyChannels{};
    const auto advertisedChannels = capability.get<"externalIo">() ? &capability.get<"externalIo">()->get<"channels">() : nullptr;
    for (const auto& channel : advertisedChannels && *advertisedChannels ? **advertisedChannels : emptyChannels) {
        const auto name = channel.get<"channel">()->view();
        service::message::edge::IoChannelState value{};
        value.set<"channel">(name).set<"kind">(channel.get<"kind">()->view()).set<"available">(channel.get<"available">().value_or(false)).set<"controllable">(channel.get<"controllable">().value_or(false));
        if (stored) {
            for (const auto& item : snapshot.get<"channels">()) {
                if (item.get<"channel">().view() == name && item.get<"kind">().view() == channel.get<"kind">()->view()) {
                    value.set<"available">(channel.get<"available">().value_or(false) && item.get<"available">()).set<"controllable">(channel.get<"controllable">().value_or(false) && item.get<"controllable">());
                    if (item.get<"value">()) {
                        value.set<"value">(item.get<"value">()->view());
                    }
                    break;
                }
            }
        }
        ruvia::model_array<IoBindingDto> assigned{};
        if (const auto found = bindings.find(name); found != bindings.end()) {
            for (auto& binding : found->second) {
                assigned.push_back(std::move(binding));
            }
        }
        auto& row = rows.emplace_back();
        row.set<"state">(std::move(value)).set<"bindings">(std::move(assigned));
        for (const auto& task : tasks) {
            const auto channelId = task.is_null<"channel">() ? std::string_view{} : std::string_view(task.get<"channel">());
            if (channelId != name) {
                continue;
            }
            const auto& status = task.get<"status">();
            TaskDto taskDto{};
            taskDto.set<"id">(task.get<"id">());
            taskDto.set<"taskType">(service::message::edge::kIoTaskType);
            taskDto.set<"status">(status);
            taskDto.set<"message">(task.is_null<"message">() ? std::string_view{} : std::string_view(task.get<"message">()));
            taskDto.set<"uncertain">(!task.is_null<"uncertain">() && task.get<"uncertain">() == "true");
            if (status != "succeeded" && status != "failed") {
                row.set<"pending">(taskDto);
            }
            row.set<"lastControl">(std::move(taskDto));
            break;
        }
    }
    IoStateDto result{};
    const bool online = edge.connected(nodeId);
    result.set<"online">(online).set<"current">(online && current).set<"controlSupported">(ioSupported && capability.get<"nodeIoControl">().value_or(false)).set<"channels">(std::move(rows));
    if (stored) {
        result.set<"observedAtMs">(stored->get<"observed_at_ms">());
    }
    co_return result;
}

} // namespace

ruvia::task<service::common::Result<IoStateDto>> IoService::ioState(service::middleware::RequestContext& c, std::string_view id) {
    const auto parsedNode = ruvia::uuid::try_parse(id);
    if (!parsedNode) {
        co_return service::common::err(17001, "边缘节点不存在", 404);
    }
    const auto nodeId = parsedNode->to_string();
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "read"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto io = co_await redis(c).mget(service::message::edge::sessionKey(nodeId), service::message::edge::ioStateKey(nodeId));
    auto database = db(c);
    const auto& edge = c.worker_state<common::EdgeNodePort>();
    if (!edge) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "Edge operation port is not registered", 503);
    }
    co_return co_await loadIoState(database, edge, nodeId, io[0], io[1]);
}

ruvia::task<service::common::Result<TaskDto>> IoService::controlIo(service::middleware::RequestContext& c, std::string_view node, const IoControlBody& body) {
    using Task = service::entities::EdgeTaskEntity;
    const auto parsedNode = ruvia::uuid::try_parse(node);
    if (!parsedNode) {
        co_return service::common::err(17001, "边缘节点不存在", 404);
    }
    const auto nodeId = parsedNode->to_string();
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "control"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto id = ruvia::uuid::try_parse(body.get<"idempotencyKey">().view()).value().to_string();
    const auto channel = body.get<"channel">().view();
    const auto sessionKey = service::message::edge::sessionKey(nodeId);
    const auto preLease = co_await redis(c).get(sessionKey);
    // 同时读取会话与快照；持有事务连接时只查询数据库，命令仍绑定原会话。
    const auto io = co_await redis(c).mget(sessionKey, service::message::edge::ioStateKey(nodeId));
    TaskDto answer{};
    answer.set<"id">(id).set<"taskType">(service::message::edge::kIoTaskType);
    const auto stage = [&](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<std::optional<std::int64_t>>> {
        // 标识跨节点、跨通道唯一。重放只读原结果，不再占通道或重新下发。
        co_await ruvia::pg_transaction(transaction).advisory_lock(id, message::lock::kIoRequestSeed);
        ruvia::db_find_options existing;
        existing.where_ = Task::column<"id">() == id;
        if (const auto previous = co_await transaction.repository<Task>().find_first(existing)) {
            if (previous->get<"node_id">() != nodeId || std::string_view(previous->get<"created_by">()) != std::string_view(c.userId) || previous->get<"task_type">() != service::message::edge::kIoTaskType) {
                co_return service::common::err(17006, "该操作标识已被其他请求使用", 409);
            }
            const auto request = std::move(ruvia::parse_json<service::message::edge::IoTaskRequest>(previous->get<"request">())).value();
            if (request.get<"channel">().view() != channel || request.get<"value">() != body.get<"value">()) {
                co_return service::common::err(17006, "该操作标识已被其他请求使用", 409);
            }
            answer.set<"status">(previous->get<"status">());
            co_return std::optional<std::int64_t>{};
        }
        if (!preLease || preLease->empty()) {
            co_return service::common::err(17004, "节点离线、状态尚未就绪或固件不支持节点 IO 控制", 409);
        }
        ruvia::db_query lock;
        lock.select(ruvia::db_expr::call("iot_lock_io_output", { sql::uuid(nodeId), sql::text(channel) }));
        (void)co_await transaction.query(lock);
        const auto& edge = c.worker_state<common::EdgeNodePort>();
        if (!edge) {
            co_return service::common::err(service::common::kServiceUnavailableErrorCode, "Edge operation port is not registered", 503);
        }
        auto stateResult = co_await loadIoState(transaction, edge, nodeId, io[0], io[1]);
        if (!stateResult) {
            co_return service::common::err(std::move(stateResult.error()));
        }
        const auto& state = *stateResult;
        if (!state.get<"online">() || !state.get<"current">() || !state.get<"controlSupported">()) {
            co_return service::common::err(17004, "节点离线、状态尚未就绪或固件不支持节点 IO 控制", 409);
        }
        const auto& channels = state.get<"channels">();
        const auto target = std::ranges::find_if(channels, [&](const IoChannelDto& row) {
            return row.get<"state">().get<"channel">().view() == channel;
        });
        if (target == channels.end() || target->get<"state">().get<"kind">().view() != "DO" || !target->get<"state">().get<"available">() || !target->get<"state">().get<"controllable">()) {
            co_return service::common::err(17004, "该 IO 通道不可控制", 409);
        }
        if (!target->get<"bindings">().empty() || target->get<"pending">()) {
            co_return service::common::err(17006, "该 IO 通道已绑定设备或有未完成的控制操作", 409);
        }
        if (preLease != io[0]) {
            co_return service::common::err(17019, "节点会话已变化，请刷新后重试", 409);
        }
        ruvia::db_query clock;
        clock.select({ (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * ruvia::db_expr::value(std::int64_t{ 1000 })).cast(Type::big_int).as("now") });
        const auto times = co_await transaction.query(clock);
        const auto startBefore = times.front()[0].as<std::int64_t>().value() + 10000;
        service::message::edge::IoTaskRequest request{};
        request.set<"channel">(channel).set<"value">(body.get<"value">()).set<"session">(*preLease).set<"startBeforeMs">(startBefore);
        const auto json = ruvia::to_json(request);
        Task task;
        task.set<"id">(id).set<"node_id">(nodeId).set<"task_type">(service::message::edge::kIoTaskType).set<"created_by">(c.userId).set<"request">(std::string_view(json.data(), json.size()));
        (void)co_await transaction.repository<Task>().insert(task);
        co_return std::optional<std::int64_t>{ startBefore };
    };
    auto deadline = co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::EdgeNodeEntity>(c, nodeId), stage, [&](const auto& created) {
        if (created) {
            common::ioQueued(c);
            common::changed(c, message::live::topic::kEdgeIo, nodeId);
        }
    });
    if (!deadline) {
        co_return service::common::err(std::move(deadline.error()));
    }
    if (!*deadline) {
        co_return answer;
    }
    module_pb::CommandRequest command;
    std::uint8_t bytes[16]{};
    (void)service::common::uuidBytes(id, bytes);
    command.set_command_id(EdgeOperationService::binary(bytes, sizeof(bytes)));
    command.set_external_io(true);
    command.set_node_io_channel(std::string(channel));
    command.set_start_before_ms(**deadline);
    command.set_timeout_ms(3000);
    auto* value = command.add_values();
    value->set_element_id(std::string(channel));
    value->mutable_expected()->set_kind(module_pb::VALUE_STRING);
    value->mutable_expected()->set_string_value(body.get<"value">() ? "1" : "0");
    if (auto queued = co_await EdgeOperationService::queueControl(c, nodeId, service::message::edge::NodeOperation::QueueIo, command); !queued) {
        co_return service::common::err(std::move(queued.error()));
    }
    answer.set<"status">("pending");
    co_return answer;
}

} // namespace service::edge_node
