#include "service/features/command/submission/command_submitter.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <system_error>
#include <utility>

#include <ruvia/context.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/collector/collector.message.h"
#include "service/common/collector/protocol_task.h"
#include "service/common/command/command.message.h"
#include "service/common/database/advisory_lock.h"
#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/features/collector/collector.config.h"
#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/collector.types.h"
#include "service/features/command/command.entity.h"
#include "service/features/command/command_events.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/live/live.processor.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/command/command.tables.entity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/utils/hex.h"

namespace service::command {
namespace {

RUVIA_MODEL(StoredCommandElement, RUVIA_REQUIRED_FIELD(elementId, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::model_string));

using ElementPairs = ruvia::model_array<ruvia::model_array<ruvia::model_string>>;
RUVIA_MODEL(MqttRequestPayload, RUVIA_REQUIRED_FIELD(elements, ElementPairs), RUVIA_REQUIRED_FIELD(mqttMessageId, ruvia::model_string));

struct Prepared {
    std::string queue;
    PendingQueueKind kind;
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

void validateSubmission(const CommandSubmission& submission) {
    if (submission.actor.empty() || !ruvia::uuid::try_parse(submission.idempotencyKey)) {
        common::fail(24001, "idempotency_key 必须是 UUID", 400);
    }
    if (!ruvia::uuid::try_parse(submission.deviceId) || (!submission.mqttMessageId.empty() && !ruvia::uuid::try_parse(submission.mqttMessageId))) {
        common::fail(24001, "Invalid command submission parameters", 400);
    }
    if (submission.elements.empty() || submission.elements.size() > 256) {
        common::fail(24001, "下发要素数量必须在 1 - 256 之间", 400);
    }
}

// 读取设备当前 Collector 路由；设备离线、租约失效或路由字段不完整时返回空。
ruvia::task<std::optional<DeviceRoute>> deviceRoute(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::string_view deviceId) {
    const auto key = message::collector::connectionKey(deviceId);
    const auto presence = message::collector::presenceChannel(scope, {});
    const std::string_view keys[]{ key };
    const std::string_view args[]{ message::collector::kLinkOwnerPrefix, presence };
    static const ruvia::redis_script script{ persistence::kDeviceRouteReadScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        infra::redis::throwReplyError("read device collector route", reply);
    }
    if (reply.array().size() != 6) {
        co_return std::nullopt;
    }
    for (const auto& value : reply.array()) {
        if (!value.is_string() || value.string().empty()) {
            co_return std::nullopt;
        }
    }
    const auto& worker = reply.array()[0].string();
    const auto& instance = reply.array()[1].string();
    const auto& connection = reply.array()[2].string();
    const auto& epoch = reply.array()[3].string();

    DeviceRoute route;
    const auto [workerEnd, workerError] =
        std::from_chars(worker.data(), worker.data() + worker.size(), route.workerIndex);
    const auto [epochEnd, epochError] =
        std::from_chars(epoch.data(), epoch.data() + epoch.size(), route.sessionEpoch);
    if (workerError != std::errc{} || workerEnd != worker.data() + worker.size() ||
        epochError != std::errc{} || epochEnd != epoch.data() + epoch.size() ||
        route.sessionEpoch == 0) {
        co_return std::nullopt;
    }
    route.connectionId = connection;
    route.instanceId = instance;
    co_return route;
}

ruvia::task<std::vector<std::string>> appendPrepared(service::common::UuidV7State& uuidState, ruvia::db_transaction& transaction, const Prepared& prepared, std::string_view requestId, const CommandSubmission& submission) {
    using Type = ruvia::db_data_type;
    using Operation = service::command::entities::CommandOperationEntity;
    using Attempt = service::command::entities::CommandAttemptEntity;
    using Device = service::device::entities::DeviceEntity;
    using IoSource = service::device::entities::ExternalIoSourceEntity;
    if (prepared.dispatches.empty() || prepared.dispatches.size() > 256) {
        common::fail(service::common::kBadGatewayErrorCode, "Invalid prepared command batch", 502);
    }
    const std::string_view kind = prepared.kind == PendingQueueKind::List ? "list" : "stream";
    std::vector<std::string> commandIds;
    commandIds.reserve(prepared.dispatches.size());

    const std::array<std::string_view, 7> attemptColumns{ Attempt::column<"operation_id">().name(), Attempt::column<"queue_key">().name(), Attempt::column<"queue_kind">().name(), Attempt::column<"payload">().name(), Attempt::column<"submitted_by">().name(), Attempt::column<"node_id">().name(), Attempt::column<"max_length">().name() };
    ruvia::db_values_builder attemptValues(attemptColumns);
    ruvia::db_query operationInput;
    std::int32_t ordinal = 0;
    for (const auto& dispatch : prepared.dispatches) {
        const auto& task = dispatch.task;
        if (!ruvia::uuid::try_parse(task.messageId) || task.deviceId != submission.deviceId) {
            common::fail(service::common::kBadGatewayErrorCode, "Invalid prepared command", 502);
        }
        ruvia::model_array<StoredCommandElement> elements;
        elements.reserve(task.elements.size());
        for (const auto& [elementId, value] : task.elements) {
            elements.emplace_back().set<"elementId">(elementId).set<"value">(value);
        }
        ruvia::model_array<ruvia::model_string> payload;
        if (prepared.kind == PendingQueueKind::List) {
            payload.emplace_back(ruvia::encode_upper_hex(dispatch.listPayload));
        } else {
            payload.reserve(dispatch.streamFields.size() * 2);
            for (const auto& field : dispatch.streamFields) {
                payload.emplace_back(field.name);
                payload.emplace_back(field.value);
            }
        }

        operationInput.values({
            (ruvia::db_expr::value(task.messageId)).cast(Type::uuid),
            (ruvia::db_expr::value(ordinal++)).cast(Type::integer),
            ruvia::db_expr::value(task.deviceCode),
            ruvia::db_expr::value(task.protocol),
            ruvia::db_expr::value(ruvia::to_json(elements)).cast(Type::jsonb),
        });
        attemptValues.row({
            (ruvia::db_expr::value(task.messageId)).cast(Type::uuid),
            ruvia::db_expr::value(prepared.queue),
            ruvia::db_expr::value(kind),
            ruvia::db_expr::value(ruvia::to_json(payload)).cast(Type::jsonb),
            ruvia::db_expr::value(submission.actor),
            ruvia::db_expr::value(prepared.nodeId),
            ruvia::db_expr::value(static_cast<std::int32_t>(prepared.maximum)),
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
            ruvia::db_expr::value("ACCEPTED"),
            ruvia::db_expr::table_column("incoming", "elements"),
            modelId,
        })
        .from("incoming", "incoming")
        .join(ruvia::db_join_type::inner, Device::table_name(), "d", Device::column<"id">("d").to_expr() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid));
    const std::array<std::string_view, 9> operationColumns{ Operation::column<"id">().name(), Operation::column<"request_id">().name(), Operation::column<"ordinal">().name(), Operation::column<"device_id">().name(), Operation::column<"device_code">().name(), Operation::column<"protocol">().name(), Operation::column<"status">().name(), Operation::column<"elements">().name(), Operation::column<"model_id">().name() };
    const std::array<ruvia::borrowed_text, 5> operationIncomingCols{ { "id", "ordinal", "device_code", "protocol", "elements" } };
    auto operationBuilder = transaction.repository<Operation>().insert_builder();
    operationBuilder
        .with("incoming", operationInput, { .columns_ = operationIncomingCols })
        .insert_from(operationColumns, operationSource);
    (void)co_await operationBuilder.execute();

    auto attemptBuilder = transaction.repository<Attempt>().insert_builder();
    attemptBuilder.insert_from(attemptColumns, attemptValues.query());
    (void)co_await attemptBuilder.execute();

    co_await appendAcceptedEvents(transaction, uuidState, commandIds);
    co_return commandIds;
}

ruvia::db_query_builder<service::device::entities::DeviceEntity> edgeRouteQuery(ruvia::db_transaction& transaction, std::string_view deviceId) {
    // 在提交事务内读取：调用方已持有设备共享锁。

    using Type = ruvia::db_data_type;
    using Device = service::device::entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    using Model = service::device::entities::DeviceModelEntity;
    using Node = service::edge_node::entities::EdgeNodeEntity;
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

ruvia::task<Prepared> compileCollectorDevice(service::common::UuidV7State& uuidState, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, ruvia::db_transaction& transaction, std::string_view mqttMessageId, const CommandSubmitter::PrefetchedTarget& prefetched) {
    auto devices = co_await service::configuration::loadDeviceDefinitions(transaction, deviceId);
    if (devices.empty()) {
        service::common::fail(24003, "设备、链路或协议配置未启用", 409);
    }
    const auto device = devices.begin();
    try {
        (void)service::collector::command::resolve(*device, requested, mqttMessageId);
    } catch (const std::invalid_argument& error) {
        service::common::fail(24001, error.what(), 400);
    }

    const auto& route = prefetched.collectorRoute;
    if (!route) {
        service::common::fail(24003, "设备离线或没有可用的南桥连接", 409);
    }
    const auto& definition = service::collector::protocolDefinition(device->protocol);
    auto tasks = service::collector::command::groupElements(definition, std::move(requested));

    std::vector<PendingDispatch> dispatches;
    dispatches.reserve(tasks.size());
    for (const auto& elements : tasks) {
        PendingDispatch dispatch;
        auto& task = dispatch.task;
        task.messageId = service::infra::nextUuidV7(uuidState);
        task.groupKey = "device:" + device->id;
        task.protocol = device->protocol;
        task.transport = definition.commandTransport == service::collector::CommandTransport::DeviceConfigured
            ? device->modbusMode
            : "RAW";
        task.kind = "command";
        task.mqttMessageId = mqttMessageId;
        task.linkId = device->linkId;
        task.deviceId = device->id;
        task.deviceCode = device->code;
        task.responseTimeoutMs = 5000;
        task.maxAttempts = 1;
        task.connectionId = route->connectionId;
        task.sessionEpoch = route->sessionEpoch;
        task.createdAtMs = message::utcNowMilliseconds();
        for (const auto& element : elements) {
            task.elements.emplace_back(element.elementId, element.value);
        }
        dispatch.streamFields = message::protocolTaskFields(task);
        dispatches.push_back(std::move(dispatch));
    }
    co_return Prepared{
        .queue = message::commandStream(route->workerIndex, true, route->instanceId),
        .kind = PendingQueueKind::Stream,
        .dispatches = std::move(dispatches),
        .maximum = 10000
    };
}

ruvia::task<Prepared> compileEdgeDevice(service::common::UuidV7State& uuidState, std::string_view platformId, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, std::string_view nodeId, bool remoteControl, ruvia::db_transaction& transaction, const CommandSubmitter::PrefetchedTarget& prefetched) {
    if (!remoteControl) {
        service::common::fail(18005, "设备未开启远程控制", 403);
    }
    if (!prefetched.edgeOnline || prefetched.edgeNodeId != nodeId) {
        service::common::fail(24003, "边缘节点离线，无法下发设备命令", 409);
    }

    using Device = service::device::entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    auto query = service::configuration::deviceModelsQuery(transaction);
    query.and_where(Device::column<"id">("d").to_expr() == (ruvia::db_expr::value(deviceId)).cast(ruvia::db_data_type::uuid))
        .and_where(Link::column<"execution">("l") == "edge")
        .and_where(Link::column<"edge_node_id">("l").to_expr() == (ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid))
        .and_where(Link::column<"deleted_at">("l").is_null());
    auto models = co_await service::configuration::loadDeviceModels(transaction, query);
    if (models.empty()) {
        service::common::fail(24001, "边缘设备协议配置不可用", 400);
    }
    if (models.front().configurationInvalid) {
        service::common::fail(24001, "边缘设备 SL651 协议配置无效", 400);
    }
    const auto& device = models.front().device;
    const auto& ioPoints = models.front().externalIo;
    const auto ioPoint = std::find_if(ioPoints.begin(), ioPoints.end(), [&](const auto& point) {
        return std::ranges::any_of(requested, [&](const auto& value) {
            return value.elementId == point.id;
        });
    });
    if (ioPoint != ioPoints.end()) {
        if (requested.size() != 1 || requested.front().elementId != ioPoint->id || ioPoint->kind != "DO") {
            service::common::fail(24001, "外部 IO 命令必须单独选择一个可写 DO 点位", 400);
        }
        auto value = requested.front().value;
        if (value == "true") {
            value = "1";
        }
        if (value == "false") {
            value = "0";
        }
        if (value != "0" && value != "1") {
            service::common::fail(24001, "DO 值必须为 0 或 1", 400);
        }
        using Node = service::edge_node::entities::EdgeNodeEntity;
        auto capabilityBuilder = transaction.repository<Node>().query_builder();
        capabilityBuilder.select({ Node::column<"capability">().select() })
            .where((Node::column<"id">() == nodeId));
        const auto capability = co_await capabilityBuilder.get_scalar<std::string>();
        if (!capability) {
            service::common::fail(24001, "边缘节点不存在", 400);
        }
        const auto parsedRoot = ruvia::json_value::parse(*capability);
        if (!parsedRoot.has_value()) {
            throw std::runtime_error("invalid external IO capability");
        }
        const auto& root = parsedRoot.value();
        const auto io = root.get<ruvia::json_value>("externalIo").take_value();
        bool allowed = false;
        if (io && io->get<bool>("supported").take_value().value_or(false)) {
            if (const auto channels = io->get<ruvia::json_value>("channels").take_value()) {
                (void)channels->for_each_element([&](const ruvia::json_value& channel) {
                    const auto name = channel.get<ruvia::model_string>("channel").take_value();
                    const auto kind = channel.get<ruvia::model_string>("kind").take_value();
                    allowed = allowed || (name && kind && name->view() == ioPoint->channel && kind->view() == "DO" && channel.get<bool>("available").take_value().value_or(false) && channel.get<bool>("controllable").take_value().value_or(false));
                    return true;
                });
            }
        }
        if (!allowed) {
            service::common::fail(24005, "节点未声明可用的外部 IO 输出", 409);
        }
        PendingDispatch dispatch;
        auto& task = dispatch.task;
        task.messageId = service::infra::nextUuidV7(uuidState);
        task.groupKey = "device:" + device.id;
        task.protocol = "ExternalIO";
        task.transport = "EDGE";
        task.kind = "command";
        task.deviceId = device.id;
        task.deviceCode = device.code;
        task.responseTimeoutMs = 5000;
        task.maxAttempts = 1;
        task.createdAtMs = message::utcNowMilliseconds();
        task.elements.emplace_back(ioPoint->id, value);
        auto envelope = service::edge::protocol::outbound(service::infra::nextUuidV7(uuidState), task.createdAtMs, platformId, nodeId);
        auto* command = envelope.mutable_command_request();
        if (!setUuid(command->mutable_command_id(), task.messageId) || !setUuid(command->mutable_device_id(), task.deviceId)) {
            service::common::fail(24006, "边缘命令标识无效", 500);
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
            service::common::fail(24006, "边缘命令编码失败", 500);
        }
        Prepared batch{ .queue = service::message::edge::commandQueueKey(nodeId), .kind = PendingQueueKind::List, .dispatches = {}, .maximum = 1024, .nodeId = std::string(nodeId) };
        batch.dispatches.push_back(std::move(dispatch));
        co_return batch;
    }
    service::collector::command::ResolvedCommand resolved;
    try {
        resolved = service::collector::command::resolve(device, requested);
    } catch (const std::invalid_argument& error) {
        service::common::fail(24001, error.what(), 400);
    }
    if (device.protocol == "SL651" && resolved.elements.size() > 8) {
        service::common::fail(24001, "SL651 边缘命令最多包含 8 个要素", 400);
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
        task.groupKey = "device:" + device.id;
        task.protocol = device.protocol;
        task.transport = "EDGE";
        task.kind = "command";
        task.deviceId = device.id;
        task.deviceCode = device.code;
        task.responseTimeoutMs = 5000;
        task.maxAttempts = 1;
        task.createdAtMs = message::utcNowMilliseconds();
        for (const auto& element : elements) {
            task.elements.emplace_back(element.elementId, element.value);
        }

        auto envelope = service::edge::protocol::outbound(service::infra::nextUuidV7(uuidState), service::message::utcNowMilliseconds(), platformId, nodeId);
        auto* command = envelope.mutable_command_request();
        if (!setUuid(command->mutable_command_id(), task.messageId) ||
            !setUuid(command->mutable_device_id(), task.deviceId)) {
            service::common::fail(24006, "边缘命令标识无效", 500);
        }
        command->set_timeout_ms(5000);
        command->set_readback_count(1);
        command->set_fast_read_duration_sec(static_cast<std::uint32_t>(device.commandFastReadDuration));
        command->set_fast_read_interval_sec(static_cast<std::uint32_t>(device.commandFastReadInterval));
        for (const auto& element : elements) {
            if (element.elementId.size() > 64 || element.value.size() > 128) {
                service::common::fail(24001, "边缘命令要素 ID 最长 64 字符、值最长 128 字符", 400);
            }
            auto* value = command->add_values();
            value->set_element_id(element.elementId);
            auto* expected = value->mutable_expected();
            expected->set_kind(service::edge::pb::VALUE_STRING);
            expected->set_string_value(element.value);
        }
        dispatch.listPayload = service::edge::protocol::encode(envelope);
        if (dispatch.listPayload.empty()) {
            service::common::fail(24006, "边缘命令编码失败", 500);
        }
        dispatches.push_back(std::move(dispatch));
    }
    co_return Prepared{
        .queue = service::message::edge::commandQueueKey(nodeId),
        .kind = PendingQueueKind::List,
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

ruvia::task<message::command::SubmitResult> submitRequest(ruvia::context& context, const message::command::SubmitRequest& request) {
    const auto stop = context.stop_token();
    if (stop.stop_requested()) {
        common::fail(service::common::kServiceUnavailableErrorCode, "Command submission cancelled", 503);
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
            common::fail(24001, "Invalid command submission element", 400);
        }
        submission.elements.emplace_back(std::string(pair[0].view()), std::string(pair[1].view()));
    }
    CommandSubmitter submitter(context, stop);
    const auto commandIds = co_await submitter.submit(submission);
    ruvia::model_array<ruvia::model_string> ids;
    for (const auto& id : commandIds) {
        ids.emplace_back(id);
    }
    service::message::command::SubmitResult result;
    result.set<"commandIds">(std::move(ids));
    co_return result;
}

} // namespace

common::CommandDispatchPort dispatchPort() {
    return { .submit = &submitRequest };
}

ruvia::task<CommandSubmitter::PrefetchedTarget> CommandSubmitter::prefetchTarget(std::string_view deviceId) const {
    using Device = service::device::entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    using Type = ruvia::db_data_type;
    PrefetchedTarget result;
    if (!ruvia::uuid::try_parse(deviceId)) {
        co_return result;
    }
    auto edgeLookup = database_.repository<Device>().query_builder("d");
    edgeLookup
        .select({ { "edge_node_id", Link::column<"edge_node_id">("l").to_expr().cast(Type::text) } })
        .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .where(Device::column<"id">("d").to_expr() == ruvia::db_expr::value(deviceId).cast(Type::uuid))
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Link::column<"deleted_at">("l").is_null());
    if (auto nodeId = co_await edgeLookup.get_scalar<std::string>()) {
        result.edgeNodeId = std::move(*nodeId);
        result.edgeOnline = co_await redis_.get(service::message::edge::sessionKey(result.edgeNodeId)) != std::nullopt;
        co_return result;
    }
    result.collectorRoute = co_await deviceRoute(redis_, identity_.value().channels, deviceId);
    co_return result;
}

ruvia::task<std::vector<std::string>> CommandSubmitter::submit(const CommandSubmission& submission) {
    validateSubmission(submission);
    const auto prefetched = co_await prefetchTarget(submission.deviceId);
    auto commandIds = co_await database_.in_transaction([this, &submission, &prefetched](ruvia::db_transaction& transaction) {
        return submitInTransaction(transaction, submission, prefetched);
    });
    if (!commandIds.empty() && identity_) {
        co_await service::live::publishOutboxNotify(redis_, identity_->channels);
    }
    co_return commandIds;
}

ruvia::task<std::vector<std::string>> CommandSubmitter::submitInTransaction(ruvia::db_transaction& transaction, const CommandSubmission& submission, const PrefetchedTarget& prefetched) const {
    using Type = ruvia::db_data_type;
    using Request = persistence::CommandRequestEntity;
    using Operation = service::command::entities::CommandOperationEntity;
    using Device = service::device::entities::DeviceEntity;
    validateSubmission(submission);
    const auto requestPayload = requestPayloadJson(submission);
    co_await ruvia::pg_transaction(transaction).advisory_lock(submission.actor + ":" + submission.idempotencyKey, service::message::lock::kCommandIdempotencySeed);

    const auto sameRequest = (Request::column<"device_id">().to_expr() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid)) && (Request::column<"payload">().to_expr() == (ruvia::db_expr::value(requestPayload)).cast(Type::jsonb));
    auto priorBuilder = transaction.repository<Request>().query_builder();
    priorBuilder.select({ { "id", (Request::column<"id">().to_expr()).cast(Type::text) }, { "same", sameRequest } })
        .where(Request::column<"actor">().to_expr() == ruvia::db_expr::value(submission.actor))
        .and_where(Request::column<"idempotency_key">().to_expr() == (ruvia::db_expr::value(submission.idempotencyKey)).cast(Type::uuid));
    if (const auto prior = co_await priorBuilder.get_first<persistence::PriorRequest>()) {
        if (!prior->get<"same">()) {
            common::fail(24004, "幂等键已用于不同的指令请求", 409);
        }
        auto acceptedBuilder = transaction.repository<Operation>().query_builder();
        acceptedBuilder.select({ { "id", (Operation::column<"id">().to_expr()).cast(Type::text) } })
            .where(Operation::column<"request_id">().to_expr() == ruvia::db_expr::value(prior->get<"id">()).cast(Type::uuid))
            .order_by(Operation::column<"ordinal">().asc());
        co_return co_await acceptedBuilder.get_scalars<std::string>();
    }

    // 设备共享锁与编译读取同属本事务：配置写入方的排他锁会等待命令提交完成。
    auto deviceLockBuilder = transaction.repository<Device>().query_builder();
    deviceLockBuilder.select({ Device::column<"id">().select() })
        .where(Device::column<"id">().to_expr() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid))
        .lock({ .mode_ = ruvia::db_row_lock::share });
    (void)co_await deviceLockBuilder.get_scalar<ruvia::uuid>();

    std::vector<service::collector::CommandElementValue> requested;
    requested.reserve(submission.elements.size());
    for (const auto& [elementId, value] : submission.elements) {
        requested.push_back({ elementId, value });
    }
    auto routeQueryBuilder = edgeRouteQuery(transaction, submission.deviceId);
    const auto edge = co_await routeQueryBuilder.get_first<persistence::EdgeRoute>();
    const bool edgeDevice = edge && !edge->get<"edge_node_id">().empty();
    if (edgeDevice) {
        if (!submission.mqttMessageId.empty()) {
            service::common::fail(24001, "MQTT 消息选择不适用于边缘协议", 400);
        }
        if (!edge->get<"applied">()) {
            service::common::fail(24003, "边缘节点设备配置尚未生效", 409);
        }
    }
    const auto prepared = co_await (edgeDevice ? compileEdgeDevice(uuidState_, platformId_, submission.deviceId, std::move(requested), edge->get<"edge_node_id">(), edge->get<"remote_control">(), transaction, prefetched) : compileCollectorDevice(uuidState_, submission.deviceId, std::move(requested), transaction, submission.mqttMessageId, prefetched));

    const auto requestId = service::infra::nextUuidV7(uuidState_);
    const std::array<std::string_view, 5> requestColumns{ Request::column<"id">().name(), Request::column<"actor">().name(), Request::column<"idempotency_key">().name(), Request::column<"device_id">().name(), Request::column<"payload">().name() };
    ruvia::db_values_builder requestValues(requestColumns);
    requestValues.row({ (ruvia::db_expr::value(requestId)).cast(Type::uuid), ruvia::db_expr::value(submission.actor), (ruvia::db_expr::value(submission.idempotencyKey)).cast(Type::uuid), (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid), (ruvia::db_expr::value(requestPayload)).cast(Type::jsonb) });
    auto requestBuilder = transaction.repository<Request>().insert_builder();
    requestBuilder.insert_from(requestColumns, requestValues.query());
    (void)co_await requestBuilder.execute();

    auto commandIds = co_await appendPrepared(uuidState_, transaction, prepared, requestId, submission);
    if (stop_.stop_requested()) {
        common::fail(service::common::kServiceUnavailableErrorCode, "Command submission cancelled", 503);
    }
    co_return commandIds;
}

} // namespace service::command
