#include "service/features/command/command.processor.h"

#include <algorithm>
#include <memory>
#include <span>

#include <ruvia/web_worker.h>

#include "service/common/collector/protocol_task.h"
#include "service/common/edge/edge.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/features/collector/collector.config.h"
#include "service/features/collector/collector.protocol.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/edge/edge.protocol.h"
#include "service/modules/command/command.tables.entity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"
#include "service/utils/json.h"

namespace service::command {

namespace {

std::size_t actualValueCount(const message::StreamMessage& message) {
    const auto value = message.get("actual_value_count");
    std::size_t count{};
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), count);
    if (error != std::errc{} || end != value.data() + value.size()) {
        return 0;
    }
    return std::min<std::size_t>(count, 8);
}

std::string actualValueField(std::size_t index, std::string_view name) {
    return "actual_value_" + std::to_string(index) + "_" + std::string(name);
}

bool setUuid(std::string* output, std::string_view text) {
    const auto id = ruvia::uuid::try_parse(text);
    if (!id) {
        return false;
    }
    output->assign(ruvia::as_chars(id->bytes()));
    return true;
}

} // namespace

ruvia::task<std::vector<std::string>> CommandSubmitter::appendPrepared(service::common::UuidV7State& uuidState, ruvia::db_transaction& transaction, const Prepared& prepared, std::string_view requestId, const CommandSubmission& submission) {
    using Type = ruvia::db_data_type;
    using Operation = service::command::entities::CommandOperationEntity;
    using Attempt = service::command::entities::CommandAttemptEntity;
    using Device = service::device::entities::DeviceEntity;
    using IoSource = service::device::entities::ExternalIoSourceEntity;
    using Outbox = service::system::entities::OutboxEventEntity;
    if (prepared.dispatches.empty() || prepared.dispatches.size() > 256) {
        common::fail(service::common::kBadGatewayErrorCode, "Invalid prepared command batch", 502);
    }
    const std::string_view kind = prepared.kind == PendingQueueKind::List ? "list" : "stream";
    std::vector<std::string> commandIds;
    commandIds.reserve(prepared.dispatches.size());

    const std::array<std::string_view, 7> attemptColumns{ Attempt::column<"operation_id">().name(), Attempt::column<"queue_key">().name(), Attempt::column<"queue_kind">().name(), Attempt::column<"payload">().name(), Attempt::column<"submitted_by">().name(), Attempt::column<"node_id">().name(), Attempt::column<"max_length">().name() };
    ruvia::db_values_builder attemptValues(attemptColumns);
    ruvia::db_query operationInput;
    ruvia::db_query eventInput;
    std::int32_t ordinal = 0;
    for (const auto& dispatch : prepared.dispatches) {
        const auto& task = dispatch.task;
        if (!ruvia::uuid::try_parse(task.messageId) || task.deviceId != submission.deviceId) {
            common::fail(service::common::kBadGatewayErrorCode, "Invalid prepared command", 502);
        }
        std::string elements = "[";
        for (const auto& [elementId, value] : task.elements) {
            if (elements.size() > 1) {
                elements += ',';
            }
            elements += "{\"elementId\":" + service::utils::jsonQuoted(elementId) + ",\"value\":" + service::utils::jsonQuoted(value) + "}";
        }
        elements += ']';
        std::string payload = "[";
        const auto appendPayload = [&payload](std::string_view value) {
            if (payload.size() > 1) {
                payload += ',';
            }
            payload += service::utils::jsonQuoted(value);
        };
        if (prepared.kind == PendingQueueKind::List) {
            appendPayload(ruvia::encode_upper_hex(dispatch.listPayload));
        } else {
            for (const auto& field : dispatch.streamFields) {
                appendPayload(field.name);
                appendPayload(field.value);
            }
        }
        payload += ']';

        operationInput.values({
            (ruvia::db_expr::value(task.messageId)).cast(Type::uuid),
            (ruvia::db_expr::value(ordinal++)).cast(Type::integer),
            ruvia::db_expr::value(task.deviceCode),
            ruvia::db_expr::value(task.protocol),
            (ruvia::db_expr::value(elements)).cast(Type::jsonb),
        });
        attemptValues.row({
            (ruvia::db_expr::value(task.messageId)).cast(Type::uuid),
            ruvia::db_expr::value(prepared.queue),
            ruvia::db_expr::value(kind),
            (ruvia::db_expr::value(payload)).cast(Type::jsonb),
            ruvia::db_expr::value(submission.actor),
            ruvia::db_expr::value(prepared.nodeId),
            ruvia::db_expr::value(static_cast<std::int32_t>(prepared.maximum)),
        });
        const auto eventId = service::infra::nextUuidV7(uuidState);
        eventInput.values({
            (ruvia::db_expr::value(task.messageId)).cast(Type::uuid),
            (ruvia::db_expr::value(eventId)).cast(Type::uuid),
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
    auto operationBuilder = transaction.template repository<Operation>().insert_builder();
    operationBuilder
        .with("incoming", operationInput, { .columns_ = operationIncomingCols })
        .insert_from(operationColumns, operationSource);
    (void)co_await operationBuilder.execute();

    auto attemptBuilder = transaction.template repository<Attempt>().insert_builder();
    attemptBuilder.insert_from(attemptColumns, attemptValues.query());
    (void)co_await attemptBuilder.execute();

    ruvia::db_query event;
    const auto key = [](std::string_view name) {
        return (ruvia::db_expr::value(name)).cast(Type::text);
    };
    event
        .select({
            ruvia::db_expr::table_column("ev", "event_id"),
            ruvia::db_expr::value("device.command.accepted"),
            ruvia::db_expr::value("command"),
            (Operation::column<"device_id">("op").to_expr()).cast(Type::text),
            ruvia::db_expr::value("updated"),
            ruvia::db_expr::value(std::int32_t{ 2 }),
            ruvia::pg_expr::jsonb_build_object({
                key("device_code"),
                Operation::column<"device_code">("op").to_expr(),
                key("data"),
                ruvia::pg_expr::jsonb_build_object({
                    key("commandId"),
                    (Operation::column<"id">("op").to_expr()).cast(Type::text),
                    key("status"),
                    Operation::column<"status">("op").to_expr(),
                    key("reason"),
                    Operation::column<"reason">("op").to_expr(),
                    key("elements"),
                    Operation::column<"elements">("op").to_expr(),
                    key("actualValues"),
                    Operation::column<"actual_values">("op").to_expr(),
                }),
            }),
        })
        .from("ev", "ev")
        .join(ruvia::db_join_type::inner, Operation::table_name(), "op", Operation::column<"id">("op").to_expr() == ruvia::db_expr::table_column("ev", "operation_id"));
    const std::array<std::string_view, 7> eventColumns{ Outbox::column<"id">().name(), Outbox::column<"event_type">().name(), Outbox::column<"aggregate_type">().name(), Outbox::column<"aggregate_id">().name(), Outbox::column<"action">().name(), Outbox::column<"schema_version">().name(), Outbox::column<"payload">().name() };
    const std::array<ruvia::borrowed_text, 2> eventIncomingCols{ { "operation_id", "event_id" } };
    auto eventBuilder = transaction.template repository<Outbox>().insert_builder();
    eventBuilder
        .with("ev", eventInput, { .columns_ = eventIncomingCols })
        .insert_from(eventColumns, event);
    (void)co_await eventBuilder.execute();
    co_return commandIds;
}

ruvia::db_query_builder<service::device::entities::DeviceEntity> CommandSubmitter::edgeRouteQuery(ruvia::db_transaction& transaction, std::string_view deviceId) {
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
    auto routeQueryBuilder = transaction.template repository<Device>().query_builder("d");
    routeQueryBuilder.select({ Link::column<"edge_node_id">("l").coalesce_text(), { "remote_control", ruvia::db_expr::case_when({ { ruvia::pg_expr::json_has_key(parameters, "remote_control"), boolean(ruvia::pg_expr::json_get_text(parameters, "remote_control")) } }, ruvia::db_expr::value(true)) }, { "applied", ruvia::db_expr::coalesce({ applied, ruvia::db_expr::value(false) }) } })
        .template join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"device_id">("p") == Device::column<"id">("d"))
        .template join<Node>(ruvia::db_join_type::left, "n", Node::column<"id">("n") == Link::column<"edge_node_id">("l"))
        .and_where(Device::column<"id">("d").to_expr() == ruvia::db_expr::value(deviceId).cast(Type::uuid))
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Device::column<"status">("d") == "enabled")
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Model::column<"deleted_at">("p").is_null())
        .and_where(Model::column<"enabled">("p").is_true());
    return routeQueryBuilder;
}

ruvia::task<CommandSubmitter::Prepared> CommandSubmitter::compileCollectorDevice(service::common::UuidV7State& uuidState, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, ruvia::db_transaction& transaction, std::string_view mqttMessageId, const PrefetchedTarget& prefetched) {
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

ruvia::task<CommandSubmitter::Prepared> CommandSubmitter::enqueueEdgeDevice(service::common::UuidV7State& uuidState, std::string_view platformId, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, std::string_view nodeId, bool remoteControl, ruvia::db_transaction& transaction, const PrefetchedTarget& prefetched) {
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
        auto capabilityBuilder = transaction.template repository<Node>().query_builder();
        capabilityBuilder.select({ Node::column<"capability">().select() })
            .where((Node::column<"id">() == nodeId));
        const auto capability = co_await capabilityBuilder.template get_scalar<std::string>();
        if (!capability) {
            service::common::fail(24001, "边缘节点不存在", 400);
        }
        const auto parsedRoot = ruvia::json_value::parse(*capability);
        if (!parsedRoot.has_value()) {
            throw std::runtime_error("invalid external IO capability");
        }
        const auto& root = parsedRoot.value();
        const auto io = root.template get<ruvia::json_value>("externalIo").take_value();
        bool allowed = false;
        if (io && io->template get<bool>("supported").take_value().value_or(false)) {
            if (const auto channels = io->template get<ruvia::json_value>("channels").take_value()) {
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
        co_return Prepared{ .queue = service::message::edge::commandQueueKey(nodeId), .kind = PendingQueueKind::List, .dispatches = { std::move(dispatch) }, .maximum = 1024, .nodeId = std::string(nodeId) };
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

std::string CommandSubmitter::requestPayloadJson(const CommandSubmission& submission) {
    std::string pairs = "[";
    for (const auto& [elementId, value] : submission.elements) {
        if (pairs.size() > 1) {
            pairs += ',';
        }
        pairs += "[" + service::utils::jsonQuoted(elementId) + "," + service::utils::jsonQuoted(value) + "]";
    }
    pairs += ']';
    if (submission.mqttMessageId.empty()) {
        return pairs;
    }
    return "{\"elements\":" + pairs + ",\"mqttMessageId\":" + service::utils::jsonQuoted(submission.mqttMessageId) + "}";
}

std::string CommandResultProcessor::actualValuesJson(const message::StreamMessage& message) {
    std::string output{ "[" };
    for (std::size_t index = 0; index < actualValueCount(message); ++index) {
        if (index != 0) {
            output.push_back(',');
        }
        output += "{\"elementId\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "element_id"))) +
            ",\"name\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "name"))) +
            ",\"kind\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "kind"))) +
            ",\"value\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "value"))) +
            ",\"unit\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "unit"))) + "}";
    }
    output.push_back(']');
    return output;
}

std::vector<std::string_view> CommandDispatchProcessor::claimedOperationIds(const ClaimedAttempts& claimed) {
    std::vector<std::string_view> ids;
    ids.reserve(claimed.size());
    for (const auto& row : claimed) {
        ids.push_back(row.get<"operation_id">());
    }
    return ids;
}
} // namespace service::command
