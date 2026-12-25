#include "service/features/command/submission/command_submitter.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <utility>

#include <ruvia/context.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/collector/protocol_task.h"
#include "service/common/command/command.message.h"
#include "service/common/database/advisory_lock.h"
#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/messaging/envelope.h"
#include "service/entities/command.entity.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/features/collector/collector.config.h"
#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/collector.types.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/command/command.entity.h"
#include "service/features/command/command_events.h"
#include "service/features/command/dispatch/command_dispatcher.h"
#include "service/features/command/result/result_projector.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/edge/edge.protocol.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::command {
namespace {

using ElementPairs = ruvia::model_array<ruvia::model_array<ruvia::model_string>>;
RUVIA_MODEL(MqttRequestPayload, RUVIA_REQUIRED_FIELD(elements, ElementPairs), RUVIA_REQUIRED_FIELD(mqttMessageId, ruvia::model_string));

struct PendingDispatch {
    message::ProtocolTask task;
    std::string listPayload;
};

struct Prepared {
    std::string queue;
    std::vector<PendingDispatch> dispatches;
    std::size_t maximum;
    std::string nodeId;
};

bool setUuid(std::string* output, std::string_view text) {
    const auto id = ruvia::uuid::try_parse(text);
    if (!id) {
        return false;
    }
    output->assign(ruvia::as_chars(id->bytes()));
    return true;
}

common::Result<ruvia::uuid> validateSubmission(const CommandSubmission& submission) {
    const auto key = ruvia::uuid::try_parse(submission.idempotencyKey);
    if (submission.actor.empty() || !key) {
        return common::err(24001, "idempotency_key 必须是 UUID", 400);
    }
    if (!ruvia::uuid::try_parse(submission.deviceId) || (!submission.mqttMessageId.empty() && !ruvia::uuid::try_parse(submission.mqttMessageId))) {
        return common::err(24001, "Invalid command submission parameters", 400);
    }
    if (submission.elements.empty() || submission.elements.size() > 256) {
        return common::err(24001, "下发要素数量必须在 1 - 256 之间", 400);
    }
    return *key;
}

common::Result<void> validatePrepared(const Prepared& prepared, const CommandSubmission& submission) {
    if (prepared.dispatches.empty() || prepared.dispatches.size() > 256) {
        return common::err(service::common::kBadGatewayErrorCode, "Invalid prepared command batch", 502);
    }
    for (const auto& dispatch : prepared.dispatches) {
        const auto& task = dispatch.task;
        if (!ruvia::uuid::try_parse(task.messageId) || task.deviceId != submission.deviceId) {
            return common::err(service::common::kBadGatewayErrorCode, "Invalid prepared command", 502);
        }
    }
    return {};
}

ruvia::task<std::vector<std::string>> appendPrepared(service::common::UuidV7State& uuidState, ruvia::db_transaction& transaction, const Prepared& prepared, std::string_view requestId, const CommandSubmission& submission, std::string_view instanceId) {
    using Type = ruvia::db_data_type;
    using Operation = service::entities::CommandOperationEntity;
    using Device = service::entities::DeviceEntity;
    using IoSource = service::entities::ExternalIoSourceEntity;
    const bool local = prepared.nodeId.empty();
    const std::string_view kind = local ? "local" : "list";
    std::vector<std::string> commandIds;
    commandIds.reserve(prepared.dispatches.size());

    ruvia::db_query operationInput;
    std::int32_t ordinal = 0;
    for (const auto& dispatch : prepared.dispatches) {
        const auto& task = dispatch.task;
        ruvia::model_array<message::command::StoredCommandElement> elements;
        elements.reserve(task.elements.size());
        for (const auto& [elementId, value] : task.elements) {
            elements.emplace_back().set<"elementId">(elementId).set<"value">(value);
        }
        std::string payload;
        if (local) {
            persistence::LocalDelivery delivery;
            delivery.set<"instanceId">(instanceId)
                .set<"connectionId">(task.connectionId)
                .set<"executionVersion">(task.executionVersion)
                .set<"sessionEpoch">(task.sessionEpoch)
                .set<"linkId">(task.linkId)
                .set<"transport">(task.transport)
                .set<"mqttMessageId">(task.mqttMessageId)
                .set<"createdAtMs">(task.createdAtMs)
                .set<"high">(true);
            payload = ruvia::to_json(delivery);
        } else {
            ruvia::model_array<ruvia::model_string> values;
            values.emplace_back(ruvia::encode_upper_hex(dispatch.listPayload));
            payload = ruvia::to_json(values);
        }

        operationInput.values({
            (ruvia::db_expr::value(task.messageId)).cast(Type::uuid),
            (ruvia::db_expr::value(ordinal++)).cast(Type::integer),
            ruvia::db_expr::value(task.deviceCode),
            ruvia::db_expr::value(task.protocol),
            ruvia::db_expr::value(ruvia::to_json(elements)).cast(Type::jsonb),
            ruvia::db_expr::value(payload).cast(Type::jsonb),
            // Collector 与任务创建时间对齐，Edge 使用数据库事务时间。
            local ? ruvia::db_expr::value(ruvia::utc_milliseconds{ std::chrono::milliseconds{ task.createdAtMs + message::kCommandLifetimeMs } }).cast(Type::timestamp_tz) : ruvia::db_expr::now() + ruvia::pg_expr::interval("1 minute"),
        });
        commandIds.push_back(task.messageId);
    }

    ruvia::db_query ioModel;
    ioModel.select({ IoSource::column<"protocol_config_id">().to_expr() })
        .from(IoSource::table_name())
        .where(IoSource::column<"device_id">() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid))
        .limit(1);
    const auto modelId = ruvia::db_expr::case_when(
        { { ruvia::db_expr::table_column("incoming", "protocol") == ruvia::db_expr::value("ExternalIO"), ruvia::db_expr::subquery(ioModel) } },
        Device::column<"protocol_config_id">("d").to_expr()
    );
    ruvia::db_query operationSource;
    operationSource
        .select({
            ruvia::db_expr::table_column("incoming", "id"),
            (ruvia::db_expr::value(requestId)).cast(Type::uuid),
            ruvia::db_expr::table_column("incoming", "ordinal"),
            (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid),
            ruvia::db_expr::table_column("incoming", "device_code"),
            ruvia::db_expr::table_column("incoming", "protocol"),
            ruvia::db_expr::value(service::message::command::commandStatusText(service::message::command::CommandStatus::Accepted)),
            // 设备行锁已经取得；不能用可能早于前一笔提交的事务开始时刻。
            ruvia::db_expr::call("statement_timestamp"),
            ruvia::db_expr::table_column("incoming", "elements"),
            modelId,
            ruvia::db_expr::value(prepared.queue),
            ruvia::db_expr::value(kind),
            ruvia::db_expr::table_column("incoming", "payload"),
            prepared.nodeId.empty() ? ruvia::db_expr::null() : ruvia::db_expr::value(prepared.nodeId).cast(Type::uuid),
            ruvia::db_expr::value(static_cast<std::int32_t>(prepared.maximum)).cast(Type::integer),
            ruvia::db_expr::table_column("incoming", "deadline"),
        })
        .from("incoming", "incoming")
        .join(ruvia::db_join_type::inner, Device::table_name(), "d", Device::column<"id">("d").to_expr() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid));
    const std::array<std::string_view, 16> operationColumns{
        Operation::column<"id">().name(),
        Operation::column<"request_id">().name(),
        Operation::column<"ordinal">().name(),
        Operation::column<"device_id">().name(),
        Operation::column<"device_code">().name(),
        Operation::column<"protocol">().name(),
        Operation::column<"status">().name(),
        Operation::column<"created_at">().name(),
        Operation::column<"elements">().name(),
        Operation::column<"model_id">().name(),
        Operation::column<"queue_key">().name(),
        Operation::column<"queue_kind">().name(),
        Operation::column<"payload">().name(),
        Operation::column<"node_id">().name(),
        Operation::column<"max_length">().name(),
        Operation::column<"deadline">().name()
    };
    const std::array<ruvia::borrowed_text, 7> operationIncomingCols{ { "id", "ordinal", "device_code", "protocol", "elements", "payload", "deadline" } };
    auto operationBuilder = transaction.repository<Operation>().insert_builder();
    operationBuilder
        .with("incoming", operationInput, { .columns_ = operationIncomingCols })
        .insert_from(operationColumns, operationSource);
    (void)co_await operationBuilder.execute();

    co_await appendAcceptedEvents(transaction, uuidState, commandIds);
    co_return commandIds;
}

auto edgeRouteQuery(ruvia::db_transaction& transaction, std::string_view deviceId) {
    // 在提交事务内读取：调用方已持有设备行锁及配置共享锁。

    using Type = ruvia::db_data_type;
    using Device = service::entities::DeviceEntity;
    using Link = service::entities::LinkEntity;
    using Model = service::entities::DeviceModelEntity;
    using Node = service::entities::EdgeNodeEntity;
    const auto parameters = Device::column<"protocol_params">("d").to_expr();
    const auto boolean = [](const ruvia::db_expr& value) {
        return ruvia::db_expr::binary(ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }) }), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("true"), ruvia::db_expr::value("t"), ruvia::db_expr::value("1"), ruvia::db_expr::value("yes"), ruvia::db_expr::value("y"), ruvia::db_expr::value("on") }));
    };
    const auto nodeConfig = ruvia::pg_expr::json_get(Node::column<"status">("n").to_expr(), "config");
    const auto version = [&](std::string_view key) {
        const auto value = ruvia::pg_expr::json_get_text(nodeConfig, key);
        return ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), (value).cast(Type::big_int) } }), ruvia::db_expr::value(0) });
    };
    const auto applied = (Link::column<"status">("l") == "enabled") &&
        (Node::column<"enrollment_status">("n") == "approved") &&
        boolean(ruvia::pg_expr::json_get_text(Node::column<"capability">("n").to_expr(), "deviceConfig")).is_true() &&
        ruvia::pg_column(Node::column<"status">("n")).json_path_text_equals({ "config", "state" }, "applied") &&
        (version("activeVersion") == version("desiredVersion"));
    auto routeQueryBuilder = transaction.repository<Device>().query_builder("d");
    routeQueryBuilder.select({ Link::column<"edge_node_id">("l").coalesce_text(), { "remote_control", ruvia::db_expr::case_when({ { ruvia::pg_expr::json_has_key(parameters, "remote_control"), boolean(ruvia::pg_expr::json_get_text(parameters, "remote_control")) } }, ruvia::db_expr::value(true)) }, { "applied", ruvia::db_expr::coalesce({ applied, ruvia::db_expr::value(false) }) } })
        .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .join<Model>(ruvia::db_join_type::inner, "p", Model::column<"device_id">("p") == Device::column<"id">("d"))
        .join<Node>(ruvia::db_join_type::left, "n", Node::column<"id">("n") == Link::column<"edge_node_id">("l"))
        .and_where(Device::column<"id">("d").to_expr() == ruvia::db_expr::value(deviceId).cast(Type::uuid))
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Device::column<"status">("d") == "enabled")
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Model::column<"deleted_at">("p").is_null())
        .and_where(Model::column<"enabled">("p").is_true());
    return routeQueryBuilder;
}

common::Result<Prepared> compileCollectorDevice(service::common::UuidV7State& uuidState, const collector::DeviceDefinition& device, std::vector<service::collector::CommandElementValue> requested, std::string_view mqttMessageId, const CommandSubmitter::PrefetchedTarget& prefetched) {
    try {
        (void)service::collector::command::resolve(device, requested, mqttMessageId);
    } catch (const std::invalid_argument& error) {
        return service::common::err(24001, error.what(), 400);
    }

    const auto& route = prefetched.collectorRoute;
    if (!route) {
        return service::common::err(24003, "设备离线或没有可用的南桥连接", 409);
    }
    const auto& definition = service::collector::protocolDefinition(device.protocol);
    const auto version = collector::executionVersion(device);
    auto tasks = service::collector::command::groupElements(definition, std::move(requested));

    std::vector<PendingDispatch> dispatches;
    dispatches.reserve(tasks.size());
    for (const auto& elements : tasks) {
        PendingDispatch dispatch;
        auto& task = dispatch.task;
        task.messageId = service::infra::nextUuidV7(uuidState);
        task.protocol = device.protocol;
        task.executionVersion = version;
        task.transport = definition.commandTransport == service::collector::CommandTransport::DeviceConfigured
            ? device.modbusMode
            : "RAW";
        task.kind = "command";
        task.mqttMessageId = mqttMessageId;
        task.linkId = device.linkId;
        task.deviceId = device.id;
        task.deviceCode = device.code;
        task.connectionId = route->connectionId;
        task.sessionEpoch = route->sessionEpoch;
        task.createdAtMs = message::utcNowMilliseconds();
        for (const auto& element : elements) {
            task.elements.emplace_back(element.elementId, element.value);
        }
        dispatches.push_back(std::move(dispatch));
    }
    return Prepared{
        .queue = std::to_string(route->workerIndex),
        .dispatches = std::move(dispatches),
        .maximum = 10000
    };
}

ruvia::task<common::Result<Prepared>> compileEdgeDevice(service::common::UuidV7State& uuidState, std::string_view platformId, const configuration::DeviceModel& model, std::vector<service::collector::CommandElementValue> requested, std::string_view nodeId, bool remoteControl, ruvia::db_transaction& transaction, const CommandSubmitter::PrefetchedTarget& prefetched) {
    if (!remoteControl) {
        co_return service::common::err(18005, "设备未开启远程控制", 403);
    }
    if (prefetched.routeError) {
        std::rethrow_exception(prefetched.routeError);
    }
    if (!prefetched.edgeOnline || prefetched.edgeNodeId != nodeId) {
        co_return service::common::err(24003, "边缘节点离线，无法下发设备命令", 409);
    }

    const auto& device = model.device;
    const auto& ioPoints = model.externalIo;
    const auto ioPoint = std::find_if(ioPoints.begin(), ioPoints.end(), [&](const auto& point) {
        return std::ranges::any_of(requested, [&](const auto& value) {
            return value.elementId == point.id;
        });
    });
    if (ioPoint != ioPoints.end()) {
        if (requested.size() != 1 || requested.front().elementId != ioPoint->id || ioPoint->kind != "DO") {
            co_return service::common::err(24001, "外部 IO 命令必须单独选择一个可写 DO 点位", 400);
        }
        auto value = requested.front().value;
        if (value == "true") {
            value = "1";
        }
        if (value == "false") {
            value = "0";
        }
        if (value != "0" && value != "1") {
            co_return service::common::err(24001, "DO 值必须为 0 或 1", 400);
        }
        using Node = service::entities::EdgeNodeEntity;
        auto capabilityBuilder = transaction.repository<Node>().query_builder();
        capabilityBuilder.select({ Node::column<"capability">().select() })
            .where((Node::column<"id">() == nodeId));
        const auto capability = co_await capabilityBuilder.get_scalar<std::string>();
        if (!capability) {
            co_return service::common::err(24001, "边缘节点不存在", 400);
        }
        const auto node = ruvia::parse_json<message::edge::ExternalIoNodeCapability>(*capability);
        const auto writable = [&](const message::edge::ExternalIoChannelCapability& channel) {
            return channel.get<"channel">().view() == ioPoint->channel && channel.get<"kind">().view() == "DO" &&
                channel.get<"available">() && channel.get<"controllable">();
        };
        if (!node || !node->get<"externalIo">().get<"supported">() ||
            std::ranges::none_of(node->get<"externalIo">().get<"channels">(), writable)) {
            co_return service::common::err(24005, "节点未声明可用的外部 IO 输出", 409);
        }
        PendingDispatch dispatch;
        auto& task = dispatch.task;
        task.messageId = service::infra::nextUuidV7(uuidState);
        task.protocol = "ExternalIO";
        task.transport = "EDGE";
        task.kind = "command";
        task.deviceId = device.id;
        task.deviceCode = device.code;
        task.createdAtMs = message::utcNowMilliseconds();
        task.elements.emplace_back(ioPoint->id, value);
        auto envelope = service::edge::protocol::outbound(service::infra::nextUuidV7(uuidState), task.createdAtMs, platformId, nodeId);
        auto* command = envelope.mutable_command_request();
        if (!setUuid(command->mutable_command_id(), task.messageId) || !setUuid(command->mutable_device_id(), task.deviceId)) {
            co_return service::common::err(24006, "边缘命令标识无效", 500);
        }
        command->set_external_io(true);
        command->set_timeout_ms(5000);
        command->set_readback_count(1);
        auto* element = command->add_values();
        element->set_element_id(ioPoint->id);
        element->mutable_expected()->set_kind(service::edge::pb::VALUE_STRING);
        element->mutable_expected()->set_string_value(value);
        dispatch.listPayload = service::edge::protocol::encode(envelope);
        if (dispatch.listPayload.empty()) {
            co_return service::common::err(24006, "边缘命令编码失败", 500);
        }
        Prepared batch{ .queue = service::message::edge::commandQueueKey(nodeId), .dispatches = {}, .maximum = 1024, .nodeId = std::string(nodeId) };
        batch.dispatches.push_back(std::move(dispatch));
        co_return batch;
    }
    service::collector::command::ResolvedCommand resolved;
    try {
        resolved = service::collector::command::resolve(device, requested);
    } catch (const std::invalid_argument& error) {
        co_return service::common::err(24001, error.what(), 400);
    }
    if (device.protocol == "SL651" && resolved.elements.size() > 8) {
        co_return service::common::err(24001, "SL651 边缘命令最多包含 8 个要素", 400);
    }

    auto tasks = service::collector::command::groupElements(
        service::collector::protocolDefinition(device.protocol),
        std::move(requested)
    );

    std::vector<PendingDispatch> dispatches;
    dispatches.reserve(tasks.size());
    for (const auto& elements : tasks) {
        PendingDispatch dispatch;
        auto& task = dispatch.task;
        task.messageId = service::infra::nextUuidV7(uuidState);
        task.protocol = device.protocol;
        task.transport = "EDGE";
        task.kind = "command";
        task.deviceId = device.id;
        task.deviceCode = device.code;
        task.createdAtMs = message::utcNowMilliseconds();
        for (const auto& element : elements) {
            task.elements.emplace_back(element.elementId, element.value);
        }

        auto envelope = service::edge::protocol::outbound(service::infra::nextUuidV7(uuidState), service::message::utcNowMilliseconds(), platformId, nodeId);
        auto* command = envelope.mutable_command_request();
        if (!setUuid(command->mutable_command_id(), task.messageId) ||
            !setUuid(command->mutable_device_id(), task.deviceId)) {
            co_return service::common::err(24006, "边缘命令标识无效", 500);
        }
        command->set_timeout_ms(5000);
        command->set_readback_count(1);
        command->set_fast_read_duration_sec(static_cast<std::uint32_t>(device.commandFastReadDuration));
        command->set_fast_read_interval_sec(static_cast<std::uint32_t>(device.commandFastReadInterval));
        for (const auto& element : elements) {
            if (element.elementId.size() > 64 || element.value.size() > 128) {
                co_return service::common::err(24001, "边缘命令要素 ID 最长 64 字符、值最长 128 字符", 400);
            }
            auto* value = command->add_values();
            value->set_element_id(element.elementId);
            auto* expected = value->mutable_expected();
            expected->set_kind(service::edge::pb::VALUE_STRING);
            expected->set_string_value(element.value);
        }
        dispatch.listPayload = service::edge::protocol::encode(envelope);
        if (dispatch.listPayload.empty()) {
            co_return service::common::err(24006, "边缘命令编码失败", 500);
        }
        dispatches.push_back(std::move(dispatch));
    }
    co_return Prepared{
        .queue = service::message::edge::commandQueueKey(nodeId),
        .dispatches = std::move(dispatches),
        .maximum = 1024,
        .nodeId = std::string(nodeId)
    };
}

std::string requestPayloadJson(const CommandSubmission& submission) {
    ElementPairs pairs;
    pairs.reserve(submission.elements.size());
    for (const auto& [elementId, value] : submission.elements) {
        auto& pair = pairs.emplace_back();
        pair.reserve(2);
        pair.emplace_back(elementId);
        pair.emplace_back(value);
    }
    if (submission.mqttMessageId.empty()) {
        return ruvia::to_json(pairs);
    }
    MqttRequestPayload payload;
    payload.set<"elements">(std::move(pairs)).set<"mqttMessageId">(submission.mqttMessageId);
    return ruvia::to_json(payload);
}

ruvia::task<common::Result<message::command::SubmitResult>> submitRequest(ruvia::context& context, const message::command::SubmitRequest& request) {
    const auto stop = context.stop_token();
    if (stop.stop_requested()) {
        co_return common::err(service::common::kServiceUnavailableErrorCode, "Command submission cancelled", 503);
    }
    CommandSubmission submission{
        .actor = std::string(request.get<"actor">().view()),
        .idempotencyKey = std::string(request.get<"idempotencyKey">().view()),
        .deviceId = std::string(request.get<"deviceId">().view()),
        .mqttMessageId = request.get<"mqttMessageId">() ? std::string(request.get<"mqttMessageId">()->view()) : std::string{},
        .elements = {},
    };
    submission.elements.reserve(request.get<"elements">().size());
    for (const auto& pair : request.get<"elements">()) {
        if (pair.size() != 2) {
            co_return common::err(24001, "Invalid command submission element", 400);
        }
        submission.elements.emplace_back(std::string(pair[0].view()), std::string(pair[1].view()));
    }
    CommandSubmitter submitter(context, stop);
    auto accepted = co_await submitter.submit(submission);
    if (!accepted) {
        co_return common::err(std::move(accepted.error()));
    }
    ruvia::model_array<ruvia::model_string> ids;
    ids.reserve(accepted->ids.size());
    for (auto& id : accepted->ids) {
        ids.emplace_back(std::move(id));
    }
    service::message::command::SubmitResult result;
    result.set<"commandIds">(std::move(ids));
    co_return result;
}

} // namespace

common::CommandDispatchPort dispatchPort() {
    return { .submit = &submitRequest, .project = &ResultProjector::project, .discard = &CommandDispatcher::discard };
}

ruvia::task<std::vector<CommandSubmitter::PrefetchedTarget>> CommandSubmitter::prefetchTargets(std::span<const std::string_view> deviceIds) const {
    using Device = service::entities::DeviceEntity;
    using Link = service::entities::LinkEntity;
    auto edgeLookup = database_.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Device>().query_builder("d");
    edgeLookup
        .select({ Device::column<"id">("d").select(), { "edge_node_id", Link::column<"edge_node_id">("l").to_expr().cast(ruvia::db_data_type::text) } })
        .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .where(Device::column<"id">("d").in(deviceIds))
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Link::column<"edge_node_id">("l").is_not_null())
        .order_by(Device::column<"id">("d").asc());
    const auto edges = co_await edgeLookup.get_raw_many();

    // 按 UUID 归并，一个节点的多个设备共用一次会话检查。
    std::vector<PrefetchedTarget> targets(deviceIds.size());
    std::map<std::string_view, std::size_t> sessions;
    std::size_t edge = 0;
    for (std::size_t i = 0; i < deviceIds.size(); ++i) {
        auto& target = targets[i];
        if (edge < edges.size() && edges[edge][0].as<ruvia::uuid>().value() == ruvia::uuid(deviceIds[i])) {
            target.edgeNodeId = edges[edge++][1].as<std::string>().value();
            sessions.try_emplace(target.edgeNodeId, 0);
        } else {
            target.collectorRoute = collector_.route(deviceIds[i]);
        }
    }
    if (!sessions.empty()) {
        auto batch = redis_.with_options({ .timeout_ = std::chrono::seconds(2), .stop_token_ = stop_ }).pipeline();
        std::size_t slot = 0;
        for (auto& [node, offset] : sessions) {
            offset = slot++;
            batch.get(message::edge::sessionKey(node));
        }
        // 会话只约束新下发。Redis 不可用时仍能命中旧请求、复查原命令及报告。
        try {
            const auto replies = co_await std::move(batch).exec();
            for (auto& target : targets) {
                if (!target.edgeNodeId.empty()) {
                    const auto& reply = replies[sessions.at(target.edgeNodeId)];
                    if (reply.is_error()) {
                        target.routeError = std::make_exception_ptr(ruvia::redis_error(ruvia::backend_error_code::command_failed, reply.error()));
                    } else {
                        target.edgeOnline = !reply.is_null() && edge_.connected(target.edgeNodeId);
                    }
                }
            }
        } catch (const std::system_error&) {
            if (stop_.stop_requested()) {
                throw;
            }
            for (auto& target : targets) {
                if (!target.edgeNodeId.empty()) {
                    target.routeError = std::current_exception();
                }
            }
        }
    }
    co_return targets;
}

void CommandSubmitter::announce(std::string_view ids, std::string_view deviceId) const {
    auto& local = commands_.local(identity_.value().index);
    const ruvia::uuid device(deviceId);
    local.dispatch.request(device);
    local.expiry.request(device);
    changes_.publish(message::live::topic::kCommand, ids);
    changes_.reports();
}

void CommandSubmitter::uncertain(std::string ids, std::string idempotencyLock) const {
    commands_.local(identity_.value().index).recheck({ std::move(ids), std::move(idempotencyLock) });
}

ruvia::task<common::Result<CommandSubmitter::Accepted>> CommandSubmitter::submit(const CommandSubmission& submission) {
    if (auto key = validateSubmission(submission); !key) {
        co_return common::err(std::move(key.error()));
    }
    const std::string_view deviceIds[]{ submission.deviceId };
    const auto prefetched = co_await prefetchTargets(deviceIds);
    Accepted accepted;
    std::optional<common::DomainError> failure;
    try {
        co_await database_.in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            accepted = {};
            failure.reset();
            auto outcome = co_await submitInTransaction(transaction, submission, prefetched.front());
            if (!outcome) {
                failure.emplace(std::move(outcome.error()));
                co_await transaction.rollback();
                co_return;
            }
            accepted = std::move(*outcome);
        });
    } catch (...) {
        if (!accepted.ids.empty() && infra::database::commitUncertain(std::current_exception())) {
            uncertain(message::live::joinIds(accepted.ids), std::move(accepted.idempotencyLock));
        }
        throw;
    }
    if (failure) {
        co_return common::err(std::move(*failure));
    }
    // 幂等命中同样复查持久待办；只有尚未认领的操作能再次进入派发。
    announce(message::live::joinIds(accepted.ids), submission.deviceId);
    co_return accepted;
}

ruvia::task<common::Result<configuration::DeviceModel>> CommandSubmitter::lockTarget(ruvia::db_transaction& transaction, std::string_view deviceId) const {
    using Device = service::entities::DeviceEntity;
    using Link = service::entities::LinkEntity;
    using Model = service::entities::DeviceModelEntity;
    // 只串行化同一设备的提交；共享链路或协议的不同设备仍可并行。
    // 先锁定设备再共享读取配置，避免两个提交互相升级 SHARE。
    auto target = transaction.repository<Device>().query_builder("target");
    target.select({ Device::column<"id">("target").select() })
        .where(Device::column<"id">("target") == deviceId)
        .and_where(Device::column<"deleted_at">("target").is_null());
    ruvia::pg_query_builder(target).lock({ .mode_ = ruvia::pg_row_lock::no_key_update });
    auto query = configuration::deviceModelsQuery(transaction);
    query.with("ordered_device", target)
        .join_cte(ruvia::db_join_type::inner, "ordered_device", "ordered_device", Device::column<"id">("d") == Device::column<"id">("ordered_device"))
        .and_where(Device::column<"id">("d") == deviceId)
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Model::column<"deleted_at">("p").is_null())
        .lock({ .mode_ = ruvia::db_row_lock::share });
    auto models = co_await configuration::loadDeviceModels(transaction, query);
    if (!models.empty() && models.front().configurationInvalid && models.front().execution == "edge") {
        co_return common::err(24001, "边缘设备 SL651 协议配置无效", 400);
    }
    if (models.empty() || !models.front().enabled) {
        co_return common::err(24003, "设备、链路或协议配置未启用", 409);
    }
    co_return std::move(models.front());
}

ruvia::task<common::Result<CommandSubmitter::Accepted>> CommandSubmitter::submitInTransaction(ruvia::db_transaction& transaction, const CommandSubmission& submission, const PrefetchedTarget& prefetched, const configuration::DeviceModel* locked) const {
    using Type = ruvia::db_data_type;
    using Request = service::entities::CommandRequestEntity;
    using Operation = service::entities::CommandOperationEntity;
    const auto keyResult = validateSubmission(submission);
    if (!keyResult) {
        co_return common::err(keyResult.error());
    }
    const auto idempotencyKey = *keyResult;
    const auto requestPayload = requestPayloadJson(submission);
    // 锁和 COMMIT 复查必须使用与 PostgreSQL UUID 唯一约束相同的身份。
    auto key = submission.actor + ":";
    idempotencyKey.append_to(key);
    co_await ruvia::pg_transaction(transaction).advisory_lock(key, service::message::lock::kCommandIdempotencySeed);

    const auto sameRequest = (Request::column<"device_id">().to_expr() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid)) && (Request::column<"payload">().to_expr() == (ruvia::db_expr::value(requestPayload)).cast(Type::jsonb));
    auto priorBuilder = transaction.repository<Request>().query_builder();
    priorBuilder.select({ { "id", (Request::column<"id">().to_expr()).cast(Type::text) }, { "same", sameRequest } })
        .where(Request::column<"actor">().to_expr() == ruvia::db_expr::value(submission.actor))
        .and_where(Request::column<"idempotency_key">().to_expr() == ruvia::db_expr::value(idempotencyKey));
    if (const auto prior = co_await priorBuilder.get_first<persistence::PriorRequest>()) {
        if (!prior->get<"same">()) {
            co_return common::err(24004, "幂等键已用于不同的指令请求", 409);
        }
        auto acceptedBuilder = transaction.repository<Operation>().query_builder();
        acceptedBuilder.select({ { "id", (Operation::column<"id">().to_expr()).cast(Type::text) } })
            .where(Operation::column<"request_id">().to_expr() == ruvia::db_expr::value(prior->get<"id">()).cast(Type::uuid))
            .order_by(Operation::column<"ordinal">().asc());
        co_return Accepted{ .ids = co_await acceptedBuilder.get_scalars<std::string>(), .idempotencyLock = std::move(key) };
    }

    std::optional<configuration::DeviceModel> loaded;
    if (!locked) {
        auto target = co_await lockTarget(transaction, submission.deviceId);
        if (!target) {
            co_return common::err(std::move(target.error()));
        }
        locked = &loaded.emplace(std::move(*target));
    }

    std::vector<service::collector::CommandElementValue> requested;
    requested.reserve(submission.elements.size());
    for (const auto& [elementId, value] : submission.elements) {
        requested.push_back({ elementId, value });
    }
    Prepared prepared;
    if (locked->execution == "edge") {
        auto routeQueryBuilder = edgeRouteQuery(transaction, submission.deviceId);
        const auto edge = co_await routeQueryBuilder.get_first<persistence::EdgeRoute>();
        if (!submission.mqttMessageId.empty()) {
            co_return service::common::err(24001, "MQTT 消息选择不适用于边缘协议", 400);
        }
        if (!edge || !edge->get<"applied">()) {
            co_return service::common::err(24003, "边缘节点设备配置尚未生效", 409);
        }
        auto compiled = co_await compileEdgeDevice(uuidState_, platformId_, *locked, std::move(requested), edge->get<"edge_node_id">(), edge->get<"remote_control">(), transaction, prefetched);
        if (!compiled) {
            co_return common::err(std::move(compiled.error()));
        }
        prepared = std::move(*compiled);
    } else {
        auto compiled = compileCollectorDevice(uuidState_, locked->device, std::move(requested), submission.mqttMessageId, prefetched);
        if (!compiled) {
            co_return common::err(std::move(compiled.error()));
        }
        prepared = std::move(*compiled);
    }
    if (auto valid = validatePrepared(prepared, submission); !valid) {
        co_return common::err(std::move(valid.error()));
    }

    const auto requestId = service::infra::nextUuidV7(uuidState_);
    const std::array<std::string_view, 5> requestColumns{ Request::column<"id">().name(), Request::column<"actor">().name(), Request::column<"idempotency_key">().name(), Request::column<"device_id">().name(), Request::column<"payload">().name() };
    ruvia::db_values_builder requestValues(requestColumns);
    requestValues.row({ (ruvia::db_expr::value(requestId)).cast(Type::uuid), ruvia::db_expr::value(submission.actor), ruvia::db_expr::value(idempotencyKey).cast(Type::uuid), (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid), (ruvia::db_expr::value(requestPayload)).cast(Type::jsonb) });
    auto requestBuilder = transaction.repository<Request>().insert_builder();
    requestBuilder.insert_from(requestColumns, requestValues.query());
    (void)co_await requestBuilder.execute();

    auto commandIds = co_await appendPrepared(uuidState_, transaction, prepared, requestId, submission, identity_.value().instanceId);
    if (stop_.stop_requested()) {
        co_return common::err(service::common::kServiceUnavailableErrorCode, "Command submission cancelled", 503);
    }
    co_return Accepted{ .ids = std::move(commandIds), .idempotencyLock = std::move(key) };
}

} // namespace service::command
