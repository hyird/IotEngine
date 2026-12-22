#include "service/features/edge/terminal/terminal.processor.h"

#include <array>
#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <terminal.pb.h>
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
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/terminal/terminal.entity.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/utils/base64.h"
#include "service/utils/json.h"

namespace service::edge::terminal_state {
namespace {

// Lifetime of browser bindings; keepalive and resize renew it.
constexpr auto kBrowserLifetime = std::chrono::seconds(120);

namespace webpb = ::iot::edge::terminal::v1;

ruvia::task<void> enqueueBrowserInput(ruvia::upgraded_context& c, const TerminalBrowserRecord& binding, std::string_view id, const pb::Envelope& envelope) {
    const auto currentKey = service::message::edge::sessionKey(binding.nodeId), ownerKey = TerminalSessionRecord::terminalSessionKey(binding.nodeId, id);
    const auto browserKey = TerminalBrowserRecord::key(id), closedKey = TerminalBrowserRecord::closedKey(id), queueKey = service::message::terminal::terminalInputKey(binding.nodeId);
    const auto sequenceKey = TerminalBrowserRecord::inputSequenceKey(id), inputAckKey = TerminalSessionRecord::terminalInputAckKey(binding.nodeId, id);
    const auto outputAckKey = TerminalBrowserRecord::outputAckKey(id), outputSequenceKey = TerminalSessionRecord::terminalOutputSequenceKey(binding.nodeId, id), readyKey = TerminalBrowserRecord::readyKey(id);
    const auto encoded = protocol::encode(envelope), owner = binding.encode();
    const auto kind = envelope.has_terminal_close() ? "close" : envelope.has_terminal_data() ? "input"
        : envelope.has_terminal_data_ack()                                                   ? "ack"
                                                                                             : "control";
    const auto sequence = std::to_string(envelope.has_terminal_data() ? envelope.terminal_data().sequence() : envelope.has_terminal_data_ack() ? envelope.terminal_data_ack().sequence()
                                                                                                                                               : 0);
    const auto outputKey = service::message::terminal::terminalOutputKey(binding.nodeId, id);
    std::string acknowledged;
    if (envelope.has_terminal_data_ack()) {
        for (const auto& item : co_await redis(c).lrange(outputKey, 0, -1)) {
            webpb::WebTerminalFrame frame;
            if (!frame.ParseFromArray(item.data(), static_cast<int>(item.size()))) {
                service::common::fail(17023, "终端输出格式无效", 502);
            }
            if (frame.has_data() && frame.data().sequence() == envelope.terminal_data_ack().sequence()) {
                acknowledged.assign(item.data(), item.size());
                break;
            }
        }
    }
    const std::string_view keys[]{ currentKey, ownerKey, browserKey, closedKey, queueKey, sequenceKey, inputAckKey, outputAckKey, outputSequenceKey, readyKey, outputKey };
    const std::string_view args[]{ binding.nodeSession, owner, encoded, kind, sequence, acknowledged };
    static const ruvia::redis_script enqueueScript{ kEnqueueBrowserInputScript };
    const auto result = co_await redis(c).eval_script(enqueueScript, keys, args);
    if (result.kind() != ruvia::redis_value::kind_type::integer || result.integer() != 1) {
        service::common::fail(17022, "终端已关闭、尚未就绪或指令队列已满", 409);
    }
    co_await dispatch::notifyNode(redis(c), c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, binding.nodeId);
}

ruvia::task<InputAckStatus> inputAckStatus(ruvia::upgraded_context& c, std::string_view nodeId, std::string_view terminalId, std::string_view nodeSession, std::uint64_t sequence) {
    const auto value = co_await redis(c).get(TerminalSessionRecord::terminalInputAckKey(nodeId, terminalId));
    if (value && std::string_view(value->data(), value->size()) == std::to_string(sequence)) {
        co_return InputAckStatus::Acknowledged;
    }
    const auto owner = co_await redis(c).get(TerminalSessionRecord::terminalSessionKey(nodeId, terminalId));
    if (!owner) {
        co_return InputAckStatus::OwnershipLost;
    }
    const TerminalSessionRecord record{ std::string(owner->data(), owner->size()) };
    if (record.nodeSession != nodeSession) {
        co_return InputAckStatus::OwnershipLost;
    }
    co_return InputAckStatus::Pending;
}

ruvia::task<std::int64_t> refreshSession(ruvia::upgraded_context& c, std::string_view nodeId, std::string_view terminalId, std::string_view nodeSession) {
    const auto nodeKey = service::message::edge::sessionKey(nodeId);
    const auto owner = TerminalSessionRecord::terminalSessionKey(nodeId, terminalId);
    const auto output = service::message::terminal::terminalOutputKey(nodeId, terminalId);
    const auto inputAck = TerminalSessionRecord::terminalInputAckKey(nodeId, terminalId);
    const auto outputSequence = TerminalSessionRecord::terminalOutputSequenceKey(nodeId, terminalId);
    const std::string_view keys[]{ nodeKey, owner, output, inputAck, outputSequence };
    const std::string_view arguments[]{ nodeSession, "120" };
    static const ruvia::redis_script script{ kRefreshScript };
    const auto result = co_await redis(c).eval_script(script, keys, arguments);
    if (result.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("refresh edge terminal state", result);
    }
    co_return result.integer();
}

ruvia::task<void> enqueueInput(ruvia::upgraded_context& c, std::string_view nodeId, const pb::Envelope& envelope) {
    const auto wire = protocol::encode(envelope);
    if (wire.empty()) {
        throw std::runtime_error("edge terminal envelope encode failed");
    }
    // Terminal input gets its own downstream key: the shared egress list is
    // head-trimmed by command dispatch, which would hand the node a terminal_data
    // whose terminal_open it never saw. Overflow here drops the newest envelope
    // instead, so whatever the node does receive stays a valid prefix.
    const auto key = service::message::terminal::terminalInputKey(nodeId);
    const std::string_view keys[]{ key };
    const std::string_view arguments[]{ wire, "4096", "120" };
    static const ruvia::redis_script script{ kEnqueueInputScript };
    const auto reply = co_await redis(c).eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("enqueue edge terminal input", reply);
    }
    if (reply.integer() == 0) {
        throw std::runtime_error("edge terminal input backlog exceeded");
    }
    co_await dispatch::notifyNode(redis(c), c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId);
}

ruvia::task<void> releaseTerminalSession(ruvia::upgraded_context& c, std::string_view nodeId, std::string_view terminalId, std::string_view nodeSession) {
    const auto ownershipKey = TerminalSessionRecord::terminalSessionKey(nodeId, terminalId);
    const auto outputKey = service::message::terminal::terminalOutputKey(nodeId, terminalId);
    const auto inputAckKey = TerminalSessionRecord::terminalInputAckKey(nodeId, terminalId);
    const auto outputSequenceKey = TerminalSessionRecord::terminalOutputSequenceKey(nodeId, terminalId);
    const std::string_view keys[]{ ownershipKey, outputKey, inputAckKey, outputSequenceKey };
    const std::string_view arguments[]{ nodeSession };
    static const ruvia::redis_script script{ kReleaseTerminalSessionScript };
    const auto reply = co_await redis(c).eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("release edge terminal session", reply);
    }
}

ruvia::task<void> failTerminal(ruvia::upgraded_context& c, const ConnectionIdentity& session, std::string_view terminalId, std::string_view reason) {
    std::array<std::uint8_t, 16> terminalBytes{};
    if (!service::common::uuidBytes(terminalId, terminalBytes)) {
        co_return;
    }
    webpb::WebTerminalFrame frame;
    frame.mutable_close()->set_reason(std::string(reason));
    std::string wire;
    if (!frame.SerializeToString(&wire)) {
        co_return;
    }
    const auto owner = TerminalSessionRecord::terminalSessionKey(session.nodeId, terminalId);
    const auto output = service::message::terminal::terminalOutputKey(session.nodeId, terminalId);
    const auto inputAck = TerminalSessionRecord::terminalInputAckKey(session.nodeId, terminalId);
    const auto outputSequence = TerminalSessionRecord::terminalOutputSequenceKey(session.nodeId, terminalId);
    const auto& identity = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto epoch = session_state::value(session.epoch, session.workerIndex, identity.instanceId);
    const auto topic = service::message::terminal::terminalEventTopic(identity.channels, session.nodeId, terminalId), ackTopic = service::message::terminal::terminalAckTopic(identity.channels, session.nodeId, terminalId);
    const std::string_view keys[]{ owner, output, inputAck, outputSequence };
    const std::string_view args[]{ epoch, wire, topic, ackTopic };
    static const ruvia::redis_script script{ kFailScript };
    const auto result = co_await redis(c).eval_script(script, keys, args);
    if (result.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("close failed terminal", result);
    }
    if (result.integer() == 1) {
        auto close = service::edge::protocol::outbound(service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), c.worker_state<service::edge::config::PlatformIdentity>().id, session.nodeId);
        close.mutable_terminal_close()->set_terminal_id(
            protocol::bytes(terminalBytes.data(), terminalBytes.size())
        );
        close.mutable_terminal_close()->set_reason(std::string(reason));
        co_await enqueueInput(c, session.nodeId, close);
    }
}

ruvia::task<void> saveTerminalFrame(ruvia::upgraded_context& c, const ConnectionIdentity& session, std::string_view terminalId, const webpb::WebTerminalFrame& frame) {
    std::string wire;
    if (!frame.SerializeToString(&wire)) {
        co_return;
    }
    const auto ownershipKey = TerminalSessionRecord::terminalSessionKey(session.nodeId, terminalId);
    const auto outputKey = service::message::terminal::terminalOutputKey(session.nodeId, terminalId);
    const auto& identity = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto epoch = session_state::value(session.epoch, session.workerIndex, identity.instanceId);
    const std::string ttl = "120";
    const auto readyKey = TerminalBrowserRecord::readyKey(terminalId), remoteClosedKey = TerminalBrowserRecord::remoteClosedKey(terminalId);
    const auto topic = service::message::terminal::terminalEventTopic(identity.channels, session.nodeId, terminalId), ackTopic = service::message::terminal::terminalAckTopic(identity.channels, session.nodeId, terminalId);
    const std::string_view keys[]{ ownershipKey, outputKey, readyKey, remoteClosedKey };
    const std::string_view arguments[]{ epoch, wire, ttl, frame.has_ready() ? "ready" : frame.has_close() ? "close"
                                                                                                          : "data",
                                        topic,
                                        ackTopic };
    static const ruvia::redis_script script{ kSaveTerminalFrameScript };
    const auto reply = co_await redis(c).eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("append edge terminal output", reply);
    }
    if (reply.integer() < 0) {
        co_await failTerminal(c, session, terminalId, "terminal output backlog exceeded");
    }
}

} // namespace

ruvia::task<std::string> TerminalProcessor::executeBrowserOperation(ruvia::upgraded_context& c, std::string_view operation, const service::message::terminal::Request& input, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(17022, "终端操作已取消", 409);
    }

    const auto node = std::string(input.get<"nodeId">().view()), id = std::string(input.get<"sessionId">().view()), user = std::string(input.get<"userId">().view()), connection = std::string(input.get<"connectionId">().view());
    if (!ruvia::uuid::try_parse(node) || !ruvia::uuid::try_parse(id) || !ruvia::uuid::try_parse(user) || !ruvia::uuid::try_parse(connection)) {
        service::common::fail(17018, "终端会话身份无效", 400);
    }
    const auto bindingKey = TerminalBrowserRecord::key(id);
    const auto closedKey = TerminalBrowserRecord::closedKey(id);
    const auto ownerKey = TerminalSessionRecord::terminalSessionKey(node, id);
    const auto nodeKey = service::message::edge::sessionKey(node);
    const auto readyKey = TerminalBrowserRecord::readyKey(id);
    const auto dimensions = [&] {
        const auto& columns = input.get<"columns">();
        const auto& rows = input.get<"rows">();
        if (!columns || !rows || *columns < 1 || *columns > 1000 || *rows < 1 || *rows > 1000) {
            service::common::fail(17018, "终端尺寸无效", 400);
        }
        return std::pair(static_cast<unsigned>(*columns), static_cast<unsigned>(*rows));
    };
    std::array<std::uint8_t, 16> bytes{};
    (void)service::common::uuidBytes(id, bytes);
    const auto terminalBytes = protocol::bytes(bytes.data(), bytes.size());
    const auto envelope = [&] {
        return protocol::outbound(service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), c.worker_state<service::edge::config::PlatformIdentity>().id, node);
    };
    if (operation == "terminal-open") {
        const auto [columns, rows] = dimensions();
        const auto current = co_await ruvia::redis(c).get(nodeKey);
        const auto state = current ? session_state::parse(*current) : std::nullopt;
        if (!state) {
            service::common::fail(17019, "节点当前离线", 409);
        }
        const TerminalBrowserRecord binding{ user, connection, node, std::string(*current) };
        const auto encoded = binding.encode();
        const std::string_view keys[]{ nodeKey, ownerKey, bindingKey, closedKey };
        const std::string_view args[]{ binding.nodeSession, encoded };
        static const ruvia::redis_script openScript{ kOpenTerminalScript };
        const auto registered = co_await ruvia::redis(c).eval_script(openScript, keys, args);
        if (registered.kind() != ruvia::redis_value::kind_type::integer || registered.integer() != 1) {
            service::common::fail(17022, "终端打开已取消或节点已重连", 409);
        }
        auto open = envelope();
        auto* message = open.mutable_terminal_open();
        message->set_terminal_id(terminalBytes);
        message->set_columns(columns);
        message->set_rows(rows);
        co_await enqueueBrowserInput(c, binding, id, open);
        service::message::terminal::OpenReply reply;
        reply.set<"id">(id);
        co_return ruvia::to_json(reply);
    }
    const auto stored = co_await ruvia::redis(c).get(bindingKey);
    if (!stored && operation == "terminal-close") {
        (void)co_await ruvia::redis(c).set(closedKey, "1", { .expiration_ = ruvia::redis_set_expiration::expires_after(std::chrono::seconds(600)) });
        co_return "{}";
    }
    const auto binding = stored ? TerminalBrowserRecord::decode(*stored) : std::nullopt;
    if (!binding || binding->userId != user || binding->connectionId != connection || binding->nodeId != node) {
        service::common::fail(17022, "终端不属于当前连接或已结束", 409);
    }
    const auto state = session_state::parse(binding->nodeSession);
    if (!state) {
        service::common::fail(17022, "终端节点状态无效", 409);
    }
    if (operation == "terminal-close") {
        (void)co_await ruvia::redis(c).set(closedKey, "1", { .expiration_ = ruvia::redis_set_expiration::expires_after(std::chrono::seconds(600)) });
        const auto current = co_await ruvia::redis(c).get(nodeKey);
        const auto owner = co_await ruvia::redis(c).get(ownerKey);
        const auto remoteClosed = co_await ruvia::redis(c).get(TerminalBrowserRecord::remoteClosedKey(id));
        if (!remoteClosed && current && owner && std::string_view(*current) == binding->nodeSession && std::string_view(*owner) == binding->nodeSession) {
            auto close = envelope();
            close.mutable_terminal_close()->set_terminal_id(terminalBytes);
            close.mutable_terminal_close()->set_reason("browser closed");
            co_await enqueueBrowserInput(c, *binding, id, close);
        }
        co_await releaseTerminalSession(c, node, id, binding->nodeSession);
        const auto inputSequence = TerminalBrowserRecord::inputSequenceKey(id), outputAck = TerminalBrowserRecord::outputAckKey(id);
        const auto remoteClosedKey = TerminalBrowserRecord::remoteClosedKey(id);
        (void)co_await ruvia::redis(c).del(bindingKey, readyKey, inputSequence, outputAck, remoteClosedKey);
        co_return "{}";
    }
    if (operation == "terminal-events") {
        ruvia::model_boxed_array<service::message::terminal::Event> events;
        const auto outputKey = service::message::terminal::terminalOutputKey(node, id);
        const auto& after = input.get<"after">();
        const auto& ready = input.get<"ready">();
        const auto& closed = input.get<"closed">();
        const auto cursor = after.value_or(0);
        if (cursor < 0) {
            service::common::fail(17018, "终端输出游标无效", 400);
        }
        bool more = false;
        const auto items = co_await ruvia::redis(c).lrange(outputKey, 0, -1);
        for (const auto& storedFrame : items) {
            const std::string_view wire(storedFrame);
            webpb::WebTerminalFrame frame;
            if (!frame.ParseFromArray(wire.data(), static_cast<int>(wire.size()))) {
                service::common::fail(17023, "终端输出格式无效", 502);
            }
            if ((frame.has_data() && frame.data().sequence() <= static_cast<std::uint64_t>(cursor)) || (frame.has_ready() && ready.value_or(false)) || (frame.has_close() && closed.value_or(false))) {
                continue;
            }
            if (events.size() == 32) {
                more = true;
                break;
            }
            auto& event = events.emplace_back();
            if (frame.has_ready()) {
                event.set<"kind">("ready");
            } else if (frame.has_close()) {
                event.set<"kind">("close").set<"reason">(frame.close().reason());
            } else if (frame.has_data()) {
                event.set<"kind">("data")
                    .set<"content">(ruvia::base64_encode(frame.data().data()))
                    .set<"sequence">(static_cast<std::int64_t>(frame.data().sequence()));
            } else {
                service::common::fail(17023, "终端输出类型无效", 502);
            }
        }
        service::message::terminal::EventsReply reply;
        reply.set<"events">(std::move(events)).set<"more">(more);
        co_return ruvia::to_json(reply);
    }
    if (operation == "terminal-input-status") {
        const auto& sequence = input.get<"sequence">();
        if (!sequence || *sequence <= 0) {
            service::common::fail(17018, "终端确认序号无效", 400);
        }
        const auto status = co_await inputAckStatus(c, node, id, binding->nodeSession, static_cast<std::uint64_t>(*sequence));
        if (status == InputAckStatus::OwnershipLost) {
            service::common::fail(17019, "终端连接已结束", 409);
        }
        if (status != InputAckStatus::Acknowledged && co_await ruvia::redis(c).get(TerminalBrowserRecord::remoteClosedKey(id))) {
            service::common::fail(17019, "节点已关闭终端", 409);
        }
        service::message::terminal::InputStatusReply reply;
        reply.set<"acknowledged">(status == InputAckStatus::Acknowledged);
        co_return ruvia::to_json(reply);
    }
    auto command = envelope();
    if (operation == "terminal-write") {
        std::string content;
        try {
            const auto& encoded = input.get<"content">();
            content = service::utils::decode_base64(encoded ? encoded->view() : std::string_view{}, 4096);
        } catch (const service::utils::base64_decode_error&) {
            service::common::fail(17018, "终端输入无效", 400);
        }
        const auto& sequence = input.get<"sequence">();
        if (!sequence || *sequence <= 0 || *sequence > 9007199254740991LL) {
            service::common::fail(17018, "终端输入无效", 400);
        }
        auto* data = command.mutable_terminal_data();
        data->set_terminal_id(terminalBytes);
        data->set_data(content);
        data->set_sequence(static_cast<std::uint64_t>(*sequence));
    } else if (operation == "terminal-output-ack") {
        const auto& sequence = input.get<"sequence">();
        if (!sequence || *sequence <= 0 || *sequence > 9007199254740991LL) {
            service::common::fail(17018, "终端确认无效", 400);
        }
        auto* ack = command.mutable_terminal_data_ack();
        ack->set_terminal_id(terminalBytes);
        ack->set_sequence(static_cast<std::uint64_t>(*sequence));
    } else if (operation == "terminal-resize" || operation == "terminal-keepalive") {
        const auto [columns, rows] = dimensions();
        if (co_await refreshSession(c, node, id, binding->nodeSession) != 1) {
            service::common::fail(17019, "终端连接已结束", 409);
        }
        const auto inputSequence = TerminalBrowserRecord::inputSequenceKey(id), outputAck = TerminalBrowserRecord::outputAckKey(id);
        const std::string_view keys[]{ bindingKey, readyKey, inputSequence, outputAck };
        const auto lifetime = std::to_string(kBrowserLifetime.count());
        const std::string_view args[]{ lifetime };
        static const ruvia::redis_script expireScript{ kExpireKeysScript };
        const auto renewed = co_await ruvia::redis(c).eval_script(expireScript, keys, args);
        if (renewed.kind() != ruvia::redis_value::kind_type::integer) {
            service::infra::redis::throwReplyError("renew edge terminal browser state", renewed);
        }
        auto* resize = command.mutable_terminal_resize();
        resize->set_terminal_id(terminalBytes);
        resize->set_columns(columns);
        resize->set_rows(rows);
    } else {
        service::common::fail(17018, "未知终端操作", 400);
    }
    co_await enqueueBrowserInput(c, *binding, id, command);
    co_return "{}";
}

ruvia::task<void> TerminalProcessor::saveTerminalData(ruvia::upgraded_context& c, const ConnectionIdentity& session, const pb::TerminalData& data) {
    if (data.terminal_id().size() != 16 || data.data().empty()) {
        co_return;
    }
    const auto id = service::common::uuidText(data.terminal_id());
    if (data.data().size() > 16384 || data.sequence() > 9007199254740991ULL) {
        co_await failTerminal(c, session, id, "terminal output exceeds limits");
        co_return;
    }
    if (data.sequence() == 0) {
        co_await failTerminal(c, session, id, "terminal output sequence missing");
        co_return;
    }
    webpb::WebTerminalFrame frame;
    frame.mutable_data()->set_data(data.data());
    frame.mutable_data()->set_sequence(data.sequence());
    std::string wire;
    if (!frame.SerializeToString(&wire)) {
        co_return;
    }
    const auto ownershipKey = TerminalSessionRecord::terminalSessionKey(session.nodeId, id);
    const auto outputKey = service::message::terminal::terminalOutputKey(session.nodeId, id);
    const auto sequenceKey = TerminalSessionRecord::terminalOutputSequenceKey(session.nodeId, id);
    const auto& identity = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto epoch = session_state::value(session.epoch, session.workerIndex, identity.instanceId);
    const auto sequence = std::to_string(data.sequence());
    const std::string ttl = "120";
    const auto topic = service::message::terminal::terminalEventTopic(identity.channels, session.nodeId, id);
    const std::string_view keys[]{ ownershipKey, outputKey, sequenceKey };
    const std::string_view arguments[]{ epoch, wire, sequence, ttl, topic };
    static const ruvia::redis_script script{ kSaveTerminalDataScript };
    const auto reply = co_await ruvia::redis(c).eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("append sequenced terminal output", reply);
    }
    if (reply.integer() < 0) {
        co_await failTerminal(c, session, id, "terminal output sequence mismatch");
    }
}

ruvia::task<void> TerminalProcessor::saveTerminalDataAck(
    ruvia::upgraded_context& c,
    const ConnectionIdentity& session,
    const pb::TerminalDataAck& ack
) {
    if (ack.terminal_id().size() != 16) {
        co_return;
    }
    const auto id = service::common::uuidText(ack.terminal_id());
    if (ack.sequence() == 0) {
        co_await failTerminal(c, session, id, "terminal input sequence missing");
        co_return;
    }
    const auto ownershipKey = TerminalSessionRecord::terminalSessionKey(session.nodeId, id);
    const auto ackKey = TerminalSessionRecord::terminalInputAckKey(session.nodeId, id);
    const auto& identity = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto epoch = session_state::value(session.epoch, session.workerIndex, identity.instanceId);
    const auto sequence = std::to_string(ack.sequence());
    const std::string ttl = "120";
    const auto topic = service::message::terminal::terminalAckTopic(identity.channels, session.nodeId, id);
    const std::string_view keys[]{ ownershipKey, ackKey };
    const std::string_view arguments[]{ epoch, sequence, ttl, topic };
    static const ruvia::redis_script script{ kSaveTerminalAckScript };
    const auto reply = co_await ruvia::redis(c).eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("advance terminal input ack", reply);
    }
    if (reply.integer() < 0) {
        co_await failTerminal(c, session, id, "terminal input acknowledgement mismatch");
    }
}

ruvia::task<void> TerminalProcessor::saveTerminalOpened(ruvia::upgraded_context& c, const ConnectionIdentity& session, const pb::TerminalOpened& opened) {
    if (opened.terminal_id().size() != 16) {
        co_return;
    }
    const auto id = service::common::uuidText(opened.terminal_id());
    webpb::WebTerminalFrame frame;
    frame.mutable_ready();
    co_await saveTerminalFrame(c, session, id, frame);
}

ruvia::task<void> TerminalProcessor::saveTerminalClose(ruvia::upgraded_context& c, const ConnectionIdentity& session, const pb::TerminalClose& close) {
    if (close.terminal_id().size() != 16) {
        co_return;
    }
    const auto id = service::common::uuidText(close.terminal_id());
    webpb::WebTerminalFrame frame;
    auto* terminalClose = frame.mutable_close();
    terminalClose->set_exit_code(close.exit_code());
    terminalClose->set_reason(close.reason());
    co_await saveTerminalFrame(c, session, id, frame);
}

common::EdgeTerminalPort terminalPort() {
    return common::EdgeTerminalPort{
        .executeTerminalOperation = [](ruvia::upgraded_context& c, std::string_view op, const message::terminal::Request& req) {
            return TerminalProcessor::executeBrowserOperation(c, op, req, c.stop_token());
        },
    };
}

} // namespace service::edge::terminal_state
