#include "service/modules/edge_node/debug/sessions/sessions.service.h"

#include <algorithm>
#include <any>
#include <chrono>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/lane_lease.h>
#include <ruvia/operation_options.h>
#include <ruvia/redis_executor.h>
#include <ruvia/worker_timer.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/common/live/live.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/wake.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.error.h"
#include "service/modules/edge_node/expression.internal.h"
#include "service/utils/base64.h"

namespace service::edge_node::debug {

class TerminalSession final : public ConnectionResource {
  public:
    TerminalSession(std::string id, std::string owner, std::string node, std::string connection, unsigned columns, unsigned rows)
        : ConnectionResource(std::move(owner), "iot:edge:terminal", std::move(node)), id(std::move(id)), connection(std::move(connection)), columns(columns), rows(rows) {}

    ruvia::task<void> close(EventContext& c) override;

    const std::string id;
    const std::string connection;
    unsigned columns;
    unsigned rows;
    std::uint64_t inputSequence{};
    bool writing{};
    std::weak_ptr<std::string> outputSubscription;
};

struct TerminalOutputCursor final {
    std::shared_ptr<std::string> subscription;
    std::int64_t sequence{};
    bool ready{};
    bool closed{};
};

class SerialSession final : public ConnectionResource {
  public:
    SerialSession(std::string id, std::string owner, std::string node, std::string connection)
        : ConnectionResource(std::move(owner), "iot:edge:terminal", std::move(node)), id(std::move(id)), connection(std::move(connection)) {}

    ruvia::task<void> close(EventContext& c) override;

    const std::string id;
    const std::string connection;
};

} // namespace service::edge_node::debug

namespace service::edge_node {

using Type = ruvia::db_data_type;

namespace {

// Only large envelopes need the indexed wire span: escapes and whitespace
// inside the command count against the limit, the surrounding session does not.
RUVIA_MODEL(SerialCommandWire, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(sessionId, ruvia::model_string), RUVIA_REQUIRED_FIELD(command, ruvia::json_object));

ruvia::task<std::string> nodeSession(debug::EventContext& c, std::string_view node) {
    auto current = co_await redis(c).get(message::edge::sessionKey(node));
    if (!current || !common::requirePort<common::EdgeNodePort>(c, "Edge operation port is not registered").connected(node)) {
        common::fail(kNodeOfflineErrorCode, "节点当前离线", 409);
    }
    co_return std::move(*current);
}

template <typename Fill = void (*)(service::message::serial_debug::Request&)>
ruvia::task<std::string> serialOperation(
    debug::EventContext& c,
    const debug::SerialSession& session,
    std::string_view operation,
    Fill fill = [](service::message::serial_debug::Request&) {
    }
) {
    service::message::serial_debug::Request request{};
    request.set<"nodeId">(session.node).set<"userId">(c.userId).set<"connectionId">(session.connection).set<"sessionId">(session.id);
    fill(request);
    co_return co_await service::common::requirePort<service::common::EdgeSerialPort>(c, "Edge operation port is not registered")
        .executeSerialOperation(c.connection, { operation, session.nodeSession, c.stop_token() }, request);
}

template <typename Fill = void (*)(service::message::terminal::Request&)>
ruvia::task<std::string> terminalOperation(
    debug::EventContext& c,
    const debug::TerminalSession& session,
    std::string_view operation,
    Fill fill = [](service::message::terminal::Request&) {
    }
) {
    service::message::terminal::Request request{};
    request.set<"nodeId">(session.node).set<"sessionId">(session.id).set<"connectionId">(session.connection).set<"userId">(c.userId);
    fill(request);
    co_return co_await service::common::requirePort<service::common::EdgeTerminalPort>(c, "Edge operation port is not registered")
        .executeTerminalOperation(c.connection, { operation, session.nodeSession, c.stop_token() }, request);
}

template <typename Body>
std::shared_ptr<debug::TerminalSession> terminalSession(debug::EventContext& c, const Body& body, bool closing = false) {
    const auto found = c.resources.find("terminal:" + std::string(body.template get<"sessionId">().view()));
    const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::TerminalSession>(found->second);
    if (!session || session->owner != c.userId || session->node != body.template get<"id">().view() || (!closing && session->lifetime.stop_requested())) {
        throw debug::EventError(kTerminalConflictErrorCode, "终端已结束或不属于当前连接");
    }
    if (!closing) {
        c.bindLifetime(session->lifetime);
    }
    return session;
}

std::shared_ptr<debug::SerialSession> serialSession(debug::EventContext& c, std::string_view node, std::string_view id, bool closing = false) {
    const auto found = c.resources.find("serial:" + std::string(id));
    const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::SerialSession>(found->second);
    if (!session || session->owner != c.userId || session->node != node || (!closing && session->lifetime.stop_requested())) {
        throw debug::EventError(kSerialConflictErrorCode, "串口会话已结束或不属于当前连接");
    }
    return session;
}

ruvia::task<void> releaseResource(debug::EventContext& c, const std::string& key, debug::ConnectionResource& resource) {
    try {
        co_await resource.close(c);
        c.resources.erase(key);
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug resource " << key << " close failed: " << error.what();
    }
}

ruvia::task<bool> terminalInputAcknowledged(debug::EventContext& c, const debug::TerminalSession& session, std::uint64_t sequence) {
    const auto reply = co_await terminalOperation(c, session, "terminal-input-status", [sequence](service::message::terminal::Request& request) {
        request.set<"sequence">(static_cast<std::int64_t>(sequence));
    });
    const auto status = ruvia::parse_json<service::message::terminal::InputStatusReply>(reply);
    if (!status) {
        service::common::fail(17023, "终端确认格式无效", 502);
    }
    co_return status->get<"acknowledged">();
}

ruvia::task<void> writeTerminalChunk(debug::EventContext& c, debug::TerminalSession& session, const std::string& content, std::uint64_t next) {
    const auto hub = c.worker_state<std::shared_ptr<service::common::LivePort>>();
    if (!hub) {
        throw std::runtime_error("edge terminal input ack watcher requires the Worker live port");
    }
    const auto topic = service::message::terminal::terminalAckTopic(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, session.node, session.id);
    const ruvia::operation_deadline deadline{ std::chrono::seconds(15) };
    service::infra::WakeLatch wake(c.worker());
    service::infra::WakeLatch confirmWake(c.worker());
    const auto watcher = hub->watch(
        std::vector<std::string>{ topic },
        [&wake](std::string_view, std::string_view) {
            wake.notify();
        },
        [&wake, &confirmWake](bool) {
            confirmWake.notify();
            wake.notify();
        }
    );
    bool sent = false;
    while (!c.stop_token().stop_requested() && !deadline.expired()) {
        while (!watcher->confirmed() && !c.stop_token().stop_requested() && !deadline.expired()) {
            const auto status = co_await confirmWake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
        if (!watcher->confirmed() || deadline.expired() || c.stop_token().stop_requested()) {
            break;
        }
        if (!sent) {
            (void)co_await terminalOperation(c, session, "terminal-write", [&content, next](service::message::terminal::Request& request) {
                request.set<"content">(content).set<"sequence">(static_cast<std::int64_t>(next));
            });
            sent = true;
        }
        while (!c.stop_token().stop_requested() && !deadline.expired() && watcher->confirmed()) {
            bool transientError = false;
            try {
                if (co_await terminalInputAcknowledged(c, session, next)) {
                    co_return;
                }
            } catch (const ruvia::redis_error& error) {
                if (error.code() != ruvia::backend_error_code::io_error &&
                    error.code() != ruvia::backend_error_code::timeout) {
                    throw;
                }
                LOG_DEBUG << "edge terminal input ack check interrupted: " << error.what();
                transientError = true;
            }
            if (transientError) {
                (void)co_await ruvia::sleep_for(c.worker(), std::chrono::milliseconds(50), c.stop_token());
                continue;
            }
            const auto status = co_await wake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status == ruvia::wait_status::cancelled) {
                service::common::fail(17022, "终端输入已取消", 409);
            }
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
    }
    if (c.stop_token().stop_requested()) {
        service::common::fail(17022, "终端输入已取消", 409);
    }
    if (sent && co_await terminalInputAcknowledged(c, session, next)) {
        co_return;
    }
    service::common::fail(17024, "终端输入确认超时", 504);
}

// Terminal input in 4 KiB chunks. Waits for the node's input
// acknowledgement of each chunk before sending the next one.
ruvia::task<void> writeTerminalInput(debug::EventContext& c, debug::TerminalSession& session, std::string_view encoded) {
    std::string bytes;
    try {
        bytes = service::utils::decode_base64(encoded, 16384);
    } catch (const service::utils::base64_decode_error&) {
        service::common::fail(17018, "终端输入编码无效", 400);
    }
    for (std::size_t offset = 0; offset < bytes.size(); offset += 4096) {
        if (c.stop_token().stop_requested()) {
            service::common::fail(17022, "终端输入已取消", 409);
        }
        const auto part = std::string_view(bytes).substr(offset, std::min<std::size_t>(4096, bytes.size() - offset));
        const auto next = ++session.inputSequence;
        if (next > 9007199254740991ULL) {
            service::common::fail(17022, "终端输入序号已耗尽", 409);
        }
        const auto content = ruvia::base64_encode(part);
        co_await writeTerminalChunk(c, session, content, next);
    }
}

} // namespace

namespace debug {

ruvia::task<void> TerminalSession::close(EventContext& c) {
    if (!nodeSession.empty()) {
        (void)co_await terminalOperation(c, *this, "terminal-close");
    }
}

ruvia::task<void> SerialSession::close(EventContext& c) {
    if (!nodeSession.empty()) {
        (void)co_await serialOperation(c, *this, "serial-close");
    }
}

} // namespace debug

ruvia::task<debug::EventResult> DebugSessionService::openSerial(debug::EventContext& c, const NodeSerialOpenInput& body) {
    if (c.resources.size() >= 8) {
        throw debug::EventError(17021, "当前连接的调试会话过多");
    }
    const auto session = std::make_shared<debug::SerialSession>(service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()), c.userId, std::string(body.get<"id">().view()), c.identity.connectionId);
    const auto key = "serial:" + session->id;
    c.resources.emplace(key, session);
    c.bindLifetime(session->lifetime);
    std::exception_ptr failure;
    try {
        co_await EdgeAccessService::requireNodeAccess(c, session->node, "control");
        co_await EdgeAccessService::requireNodeCapability(c, session->node, "serialDebug", "串口调试");
        const std::string path(body.get<"path">().view());
        if (!path.starts_with("/dev/") || path.find_first_of("\r\n") != std::string::npos) {
            service::common::fail(17021, "串口路径无效", 400);
        }
        using Resource = entities::EdgeNodeResourceEntity;
        auto portBuilder = db(c).repository<Resource>().query_builder();
        portBuilder.where(Resource::column<"node_id">() == session->node)
            .and_where(Resource::column<"kind">() == "serial")
            .and_where(Resource::column<"resource_key">() == path)
            .and_where(Resource::column<"available">().is_true());
        if (!co_await portBuilder.get_exists()) {
            service::common::fail(17008, "节点串口不存在或不可用", 409);
        }
        session->nodeSession = co_await nodeSession(c, session->node);
        const auto result = co_await serialOperation(c, *session, "serial-open", [&path](service::message::serial_debug::Request& request) {
            request.set<"path">(path);
        });
        const auto parsed = ruvia::parse_json<service::message::serial_debug::OpenReply>(result);
        if (!parsed || parsed->get<"id">().view() != session->id) {
            service::common::fail(17029, "串口会话响应无效", 502);
        }
        if (c.stop.stop_requested()) {
            throw debug::EventError(17021, "串口打开已取消");
        }
        co_return debug::EventResult{ ruvia::json_value(*parsed) };
    } catch (...) {
        failure = std::current_exception();
    }
    session->lifetime.request_stop();
    c.stop = {};
    co_await releaseResource(c, key, *session);
    std::rethrow_exception(failure);
}

ruvia::task<debug::EventResult> DebugSessionService::sendSerialCommand(debug::EventContext& c, NodeSerialCommandInput&& body) {
    constexpr std::size_t maxCommandBytes = 4096;
    if (c.request.data.view().size() > maxCommandBytes) {
        const auto wire = ruvia::from_json<SerialCommandWire>(c.request.data);
        if (!wire || wire->get<"command">().view().size() > maxCommandBytes) {
            throw debug::EventError(10001, "串口指令过大");
        }
    }
    const auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
    c.bindLifetime(session->lifetime);
    (void)co_await serialOperation(c, *session, "serial-command", [&body](service::message::serial_debug::Request& request) {
        request.set<"command">(std::move(body).take<"command">());
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> DebugSessionService::serialEvents(debug::EventContext& c, const NodeSerialSessionInput& body) {
    const auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
    c.bindLifetime(session->lifetime);
    if (!c.state.has_value()) {
        c.state.emplace<std::int64_t>(0);
    }
    auto& cursor = std::any_cast<std::int64_t&>(c.state);
    const auto after = cursor;
    auto result = ruvia::json_value::parse(co_await serialOperation(c, *session, "serial-events", [after](service::message::serial_debug::Request& request) {
        request.set<"after">(after);
    }));
    const auto parsed = result ? result->get<service::message::serial_debug::EventsReply>() : std::nullopt;
    if (!parsed || parsed->get<"cursor">() < cursor) {
        service::common::fail(17029, "串口事件响应无效", 502);
    }
    cursor = parsed->get<"cursor">();
    co_return debug::EventResult{ std::move(*result), service::message::serial_debug::eventTopic(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, session->node, session->id), false, session->lifetime.token() };
}

ruvia::task<debug::EventResult> DebugSessionService::closeSerial(debug::EventContext& c, const NodeSerialSessionInput& body) {
    const auto key = "serial:" + std::string(body.get<"sessionId">().view());
    if (!c.resources.contains(key)) {
        co_return debug::EventResult{};
    }
    const auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view(), true);
    session->lifetime.request_stop();
    co_await session->close(c);
    c.resources.erase(key);
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> DebugSessionService::openTerminal(debug::EventContext& c, const TerminalOpenInput& body) {
    if (c.resources.size() >= 8) {
        throw debug::EventError(17018, "当前连接的调试会话过多");
    }
    const auto session = std::make_shared<debug::TerminalSession>(service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()), c.userId, std::string(body.get<"id">().view()), c.identity.connectionId, static_cast<unsigned>(body.get<"columns">()), static_cast<unsigned>(body.get<"rows">()));
    const auto key = "terminal:" + session->id;
    c.resources.emplace(key, session);
    c.bindLifetime(session->lifetime);
    std::exception_ptr failure;
    try {
        co_await EdgeAccessService::requireNodeAccess(c, session->node, "control");
        auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), "terminal")) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(session->node).cast(Type::uuid));
        const auto node = co_await queryBuilder.get_first<entities::NodeCapability>();
        if (!node) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (node->get<"enrollment_status">() != "approved" || !node->get<"capability">()) {
            service::common::fail(17022, "节点未检测到 ttyd", 409);
        }
        session->nodeSession = co_await nodeSession(c, session->node);
        const auto reply = co_await terminalOperation(c, *session, "terminal-open", [&session](service::message::terminal::Request& request) {
            request.set<"columns">(session->columns).set<"rows">(session->rows);
        });
        const auto parsed = ruvia::parse_json<service::message::terminal::OpenReply>(reply);
        if (c.stop.stop_requested() || !parsed || parsed->get<"id">().view() != session->id) {
            throw debug::EventError(17018, "终端打开已取消或响应无效");
        }
        co_return debug::EventResult{ ruvia::json_value(*parsed) };
    } catch (...) {
        failure = std::current_exception();
    }
    session->lifetime.request_stop();
    c.stop = {};
    co_await releaseResource(c, key, *session);
    std::rethrow_exception(failure);
}

ruvia::task<debug::EventResult> DebugSessionService::terminalEvents(debug::EventContext& c, const TerminalSessionInput& body) {
    const auto session = terminalSession(c, body);
    if (!c.state.has_value()) {
        if (!session->outputSubscription.expired()) {
            throw debug::EventError(kTerminalConflictErrorCode, "终端已有输出订阅");
        }
        const auto subscription = std::make_shared<std::string>(c.request.id);
        session->outputSubscription = subscription;
        c.state = debug::TerminalOutputCursor{ subscription };
    }
    auto& cursor = std::any_cast<debug::TerminalOutputCursor&>(c.state);
    auto reply = ruvia::json_value::parse(co_await terminalOperation(c, *session, "terminal-events", [&cursor](service::message::terminal::Request& request) {
        request.set<"after">(cursor.sequence).set<"ready">(cursor.ready).set<"closed">(cursor.closed);
    }));
    const auto parsed = reply ? reply->get<service::message::terminal::EventsReply>() : std::nullopt;
    if (!parsed) {
        throw debug::EventError(17018, "终端输出响应无效");
    }

    for (const auto& event : parsed->get<"events">()) {
        const auto kind = event.get<"kind">().view();
        if (kind == "ready") {
            cursor.ready = true;
        } else if (kind == "close") {
            cursor.closed = true;
        } else if (kind == "data" && event.get<"sequence">()) {
            cursor.sequence = std::max(cursor.sequence, *event.get<"sequence">());
        }
    }
    co_return debug::EventResult{ std::move(*reply), service::message::terminal::terminalEventTopic(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, session->node, session->id), false, session->lifetime.token(), parsed->get<"more">(), true };
}

ruvia::task<debug::EventResult> DebugSessionService::writeTerminal(debug::EventContext& c, const TerminalWriteInput& body) {
    const auto session = terminalSession(c, body);
    std::exception_ptr failure;
    bool ended = false;
    {
        const ruvia::lane_lease writing{ session->writing };
        if (!writing) {
            throw debug::EventError(kTerminalConflictErrorCode, "上一笔终端输入尚未确认");
        }
        try {
            co_await writeTerminalInput(c, *session, body.get<"content">().view());
            co_return debug::EventResult{};
        } catch (const common::HttpError& error) {
            // The queue or ACK check may observe the new lease before Pub/Sub.
            ended = common::errorCode(error.code(), error.status().value()) == kNodeOfflineErrorCode;
            failure = std::current_exception();
        } catch (...) {
            failure = std::current_exception();
        }
    }
    if (session->sessionLost) {
        throw debug::EventError(kNodeOfflineErrorCode, "节点已断开或重新连接");
    }
    if (!session->lifetime.stop_requested()) {
        session->sessionLost = ended;
        session->lifetime.request_stop();
        c.stop = {};
        co_await releaseResource(c, "terminal:" + session->id, *session);
    }
    std::rethrow_exception(failure);
}

ruvia::task<debug::EventResult> DebugSessionService::resizeTerminal(debug::EventContext& c, const TerminalResizeInput& body) {
    const auto session = terminalSession(c, body);
    session->columns = static_cast<unsigned>(body.get<"columns">());
    session->rows = static_cast<unsigned>(body.get<"rows">());
    (void)co_await terminalOperation(c, *session, "terminal-resize", [&session](service::message::terminal::Request& request) {
        request.set<"columns">(session->columns).set<"rows">(session->rows);
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> DebugSessionService::keepTerminalAlive(debug::EventContext& c, const TerminalSessionInput& body) {
    const auto session = terminalSession(c, body);
    (void)co_await terminalOperation(c, *session, "terminal-keepalive", [&session](service::message::terminal::Request& request) {
        request.set<"columns">(session->columns).set<"rows">(session->rows);
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> DebugSessionService::acknowledgeTerminalOutput(debug::EventContext& c, const TerminalAckInput& body) {
    const auto session = terminalSession(c, body);
    (void)co_await terminalOperation(c, *session, "terminal-output-ack", [&body](service::message::terminal::Request& request) {
        request.set<"sequence">(body.get<"sequence">());
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> DebugSessionService::closeTerminal(debug::EventContext& c, const TerminalSessionInput& body) {
    const auto key = "terminal:" + std::string(body.get<"sessionId">().view());
    if (!c.resources.contains(key)) {
        co_return debug::EventResult{};
    }
    const auto session = terminalSession(c, body, true);
    session->lifetime.request_stop();
    co_await session->close(c);
    c.resources.erase(key);
    co_return debug::EventResult{};
}

} // namespace service::edge_node
