#include "service/features/edge/serial_debug/serial_debug.processor.h"

#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <utility>

#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/serial_debug/serial_debug.entity.h"
#include "service/features/edge/session/session.processor.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::edge::serial_debug {
namespace {

// Lifetime of the browser binding; commands renew it.
constexpr auto kBrowserLifetime = std::chrono::seconds(60);

ruvia::task<bool> registerSession(ruvia::upgraded_context& c, const SerialTargetRecord& ticket, std::string_view id) {
    const auto parsed = session_state::parse(ticket.nodeSession);
    if (!parsed) {
        co_return false;
    }
    const SessionRecord record{ ticket.nodeSession };
    const auto currentKey = service::message::edge::sessionKey(ticket.nodeId);
    const auto ownerKey = SessionRecord::key(ticket.nodeId, id);
    const auto closedKey = BrowserBindingRecord::closedKey(id);
    const std::string_view keys[]{ currentKey, ownerKey, closedKey };
    const std::string_view args[]{ record.nodeSession };
    static const ruvia::redis_script script{ kRegisterSessionScript };
    const auto reply = co_await redis(c).eval_script(script, keys, args);
    co_return reply.kind() == ruvia::redis_value::kind_type::integer&& reply.integer() == 1;
}

ruvia::task<bool> enqueue(ruvia::upgraded_context& c, const SerialTargetRecord& ticket, std::string_view id, wire::SerialDebugRequest request) {
    const auto parsed = session_state::parse(ticket.nodeSession);
    if (!parsed) {
        co_return false;
    }
    const auto sessionId = ruvia::uuid::try_parse(id);
    if (!sessionId) {
        co_return false;
    }
    request.set_session_id(sessionId->bytes().data(), sessionId->bytes().size());
    auto envelope = protocol::outbound(service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), c.worker_state<service::edge::config::PlatformIdentity>().id, ticket.nodeId);
    envelope.set_session_epoch(parsed->epoch);
    *envelope.mutable_serial_debug_request() = std::move(request);
    const auto encoded = protocol::encode(envelope);
    const auto currentKey = service::message::edge::sessionKey(ticket.nodeId);
    const auto ownerKey = SessionRecord::key(ticket.nodeId, id);
    const auto inputKey = service::message::serial_debug::inputKey(ticket.nodeId);
    const auto closedKey = BrowserBindingRecord::closedKey(id);
    const std::string_view keys[]{ currentKey, ownerKey, inputKey, closedKey };
    const std::string_view args[]{ ticket.nodeSession, encoded, envelope.serial_debug_request().action() };
    static const ruvia::redis_script script{ kEnqueueScript };
    const auto reply = co_await redis(c).eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() != 1) {
        co_return false;
    }
    co_await dispatch::notifyNode(redis(c), c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, ticket.nodeId);
    co_return true;
}

ruvia::task<void> release(ruvia::upgraded_context& c, const SerialTargetRecord& ticket, std::string_view id) {
    const auto ownerKey = SessionRecord::key(ticket.nodeId, id);
    const auto outputKey = service::message::serial_debug::outputKey(ticket.nodeId, id);
    const std::string_view keys[]{ ownerKey, outputKey };
    const std::string_view args[]{ ticket.nodeSession };
    static const ruvia::redis_script script{ kReleaseScript };
    const auto reply = co_await redis(c).eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("release edge serial session", reply);
    }
}

} // namespace

ruvia::task<std::string> SerialDebugProcessor::executeBrowserOperation(ruvia::upgraded_context& c, std::string_view operation, const service::message::serial_debug::Request& input, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "串口操作已取消", 503);
    }

    const auto user = std::string(input.get<"userId">().view()), connection = std::string(input.get<"connectionId">().view()), node = std::string(input.get<"nodeId">().view());
    if (!ruvia::uuid::try_parse(user) || !ruvia::uuid::try_parse(connection) || !ruvia::uuid::try_parse(node)) {
        service::common::fail(17021, "串口会话身份无效", 400);
    }
    const auto id = std::string(input.get<"sessionId">().view());
    if (!ruvia::uuid::try_parse(id)) {
        service::common::fail(17021, "串口会话无效", 400);
    }
    const auto closedKey = BrowserBindingRecord::closedKey(id);
    if (operation == "serial-open") {
        const auto current = co_await ruvia::redis(c).get(service::message::edge::sessionKey(node));
        if (!current) {
            service::common::fail(17019, "节点当前离线", 409);
        }
        const auto& path = input.get<"path">();
        auto ticket = SerialTargetRecord::decode(node + "\n" + std::string(*current) + "\n" + (path ? std::string(path->view()) : std::string{}));
        if (!ticket || !co_await registerSession(c, *ticket, id)) {
            service::common::fail(17028, "节点不支持串口调试或已重新连接", 409);
        }
        const BrowserBindingRecord binding{ user, connection, *ticket };
        const ruvia::redis_set_options lifetime{ .expiration_ = ruvia::redis_set_expiration::expires_after(kBrowserLifetime) };
        auto bindingWrite = ruvia::redis(c).multi();
        bindingWrite.set(BrowserBindingRecord::key(id), binding.encode(), lifetime).set(BrowserBindingRecord::sequenceKey(id), "1", lifetime);
        (void)co_await std::move(bindingWrite).exec_as<ruvia::redis_set_result, ruvia::redis_set_result>();
        wire::SerialDebugRequest request;
        request.set_action("open");
        request.set_request_sequence(1);
        request.mutable_settings()->set_channel(ticket->path);
        if (!co_await enqueue(c, *ticket, id, std::move(request))) {
            co_await release(c, *ticket, id);
            (void)co_await ruvia::redis(c).del(BrowserBindingRecord::key(id), BrowserBindingRecord::sequenceKey(id));
            service::common::fail(17028, "串口打开指令未入队", 409);
        }
        service::message::serial_debug::OpenReply reply;
        reply.set<"id">(id);
        co_return ruvia::to_json(reply);
    }
    const auto bindingKey = BrowserBindingRecord::key(id);
    const auto stored = co_await ruvia::redis(c).get(bindingKey);
    const auto binding = stored ? BrowserBindingRecord::decode(*stored) : std::nullopt;
    if (!stored && operation == "serial-close") {
        (void)co_await ruvia::redis(c).set(closedKey, "1", { .expiration_ = ruvia::redis_set_expiration::expires_after(std::chrono::seconds(120)) });
        co_return ruvia::json_object{}.take_string();
    }
    if (!binding || binding->userId != user || binding->connectionId != connection || binding->ticket.nodeId != node) {
        service::common::fail(17028, "串口会话已结束或不属于当前连接", 409);
    }
    const auto& ticket = binding->ticket;
    if (operation == "serial-events") {
        const auto& after = input.get<"after">();
        if (!after || *after < 0) {
            service::common::fail(17021, "串口事件游标无效", 400);
        }
        const auto current = co_await ruvia::redis(c).get(service::message::edge::sessionKey(node));
        if (!current || std::string_view(*current) != ticket.nodeSession) {
            service::common::fail(17019, "节点已断开或重新连接", 409);
        }
        const auto items = co_await ruvia::redis(c).lrange(service::message::serial_debug::outputKey(node, id), 0, -1);
        ruvia::model_boxed_array<service::message::serial_debug::Event> events;
        auto cursor = *after;
        for (const auto& item : items) {
            auto parsedEvent = ruvia::parse_json<service::message::serial_debug::Event>(item);
            if (!parsedEvent.has_value()) {
                throw std::runtime_error("invalid stored serial debug event");
            }
            auto event = std::move(parsedEvent).value();
            if (event.get<"sequence">() <= cursor) {
                continue;
            }
            const auto sequence = event.get<"sequence">();
            if (sequence != cursor + 1) {
                service::common::fail(17028, "串口接收缓冲区已溢出，请重新打开调试", 409);
            }
            events.emplace_back(std::move(event));
            cursor = sequence;
        }
        service::message::serial_debug::EventsReply reply;
        reply.set<"events">(std::move(events)).set<"cursor">(cursor);
        co_return ruvia::to_json(reply);
    }
    const auto sequenceKey = BrowserBindingRecord::sequenceKey(id);
    if (operation == "serial-close") {
        (void)co_await ruvia::redis(c).set(closedKey, "1", { .expiration_ = ruvia::redis_set_expiration::expires_after(std::chrono::seconds(120)) });
        const auto next = co_await ruvia::redis(c).incr(sequenceKey);
        wire::SerialDebugRequest request;
        request.set_action("close");
        request.set_request_sequence(static_cast<std::uint64_t>(next));
        request.mutable_settings()->set_channel(ticket.path);
        if (!co_await enqueue(c, ticket, id, std::move(request))) {
            auto reads = ruvia::redis(c).pipeline();
            reads.get(service::message::edge::sessionKey(node)).get(SessionRecord::key(node, id));
            using Reply = std::optional<std::string>;
            const auto [current, owner] = co_await std::move(reads).exec_as<Reply, Reply>();
            if (current && owner && std::string_view(*current) == ticket.nodeSession && std::string_view(*owner) == ticket.nodeSession) {
                // Preserve the owner and binding so cleanup can retry after
                // backpressure subsides. A ended node connection needs no command.
                service::common::fail(17028, "串口关闭指令暂未入队，将重试清理", 409);
            }
        }
        co_await release(c, ticket, id);
        (void)co_await ruvia::redis(c).del(bindingKey, sequenceKey);
        co_return ruvia::json_object{}.take_string();
    }
    if (operation != "serial-command") {
        service::common::fail(17021, "未知串口操作", 400);
    }
    const auto& command = input.get<"command">();
    auto request = command ? decodeRequest(command->view(), ticket.path, 1) : std::nullopt;
    if (!request) {
        service::common::fail(17021, "串口指令或参数无效", 400);
    }
    const auto sequence = std::to_string(request->request_sequence());
    const auto ownerKey = SessionRecord::key(node, id);
    const std::string_view keys[]{ bindingKey, sequenceKey, ownerKey };
    const std::string_view args[]{ *stored, sequence, ticket.nodeSession };
    static const ruvia::redis_script script{ kAcceptCommandScript };
    const auto accepted = co_await ruvia::redis(c).eval_script(script, keys, args);
    if (accepted.kind() != ruvia::redis_value::kind_type::integer || accepted.integer() != 1) {
        service::common::fail(17028, "串口指令重复或会话已结束", 409);
    }
    if (!co_await enqueue(c, ticket, id, std::move(*request))) {
        service::common::fail(17028, "串口指令未入队，请检查节点连接", 409);
    }
    co_return ruvia::json_object{}.take_string();
}

ruvia::task<void> SerialDebugProcessor::saveEvent(ruvia::upgraded_context& c, std::string_view nodeId, std::string_view nodeSession, const wire::SerialDebugEvent& event) {
    if (event.session_id().size() != 16 || event.data().size() > 1024 ||
        event.sequence() == 0) {
        co_return;
    }
    const auto id = service::common::uuidText(event.session_id());
    const auto& scope = c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
    const auto ownerKey = SessionRecord::key(nodeId, id);
    const auto outputKey = service::message::serial_debug::outputKey(nodeId, id);
    const auto currentKey = service::message::edge::sessionKey(nodeId);
    const auto json = eventJson(event);
    const auto topic = service::message::serial_debug::eventTopic(scope, nodeId, id);
    const std::string_view keys[]{ ownerKey, outputKey, currentKey };
    const std::string_view args[]{ nodeSession, json, topic };
    static const ruvia::redis_script script{ kSaveSerialEventScript };
    const auto reply = co_await ruvia::redis(c).eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("save edge serial event", reply);
    }
}

common::EdgeSerialPort serialPort() {
    return common::EdgeSerialPort{
        .executeSerialOperation = [](ruvia::upgraded_context& c, std::string_view op, const message::serial_debug::Request& req) {
            return SerialDebugProcessor::executeBrowserOperation(c, op, req, c.stop_token());
        },
    };
}

} // namespace service::edge::serial_debug
