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
#include "service/entities/edge_node.entity.h"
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

    ruvia::task<service::common::Result<void>> close(EventContext& c) override;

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

    ruvia::task<service::common::Result<void>> close(EventContext& c) override;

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

ruvia::task<service::common::Result<std::string>> nodeSession(debug::EventContext& c, std::string_view node) {
    auto current = co_await redis(c).get(message::edge::sessionKey(node));
    const auto& edge = c.worker_state<common::EdgeNodePort>();
    if (!edge) {
        co_return common::err(common::kServiceUnavailableErrorCode, "Edge operation port is not registered", 503);
    }
    if (!current || !edge.connected(node)) {
        co_return common::err(kNodeOfflineErrorCode, "节点当前离线", 409);
    }
    co_return std::move(*current);
}

template <typename Fill = void (*)(service::message::serial_debug::Request&)>
ruvia::task<service::common::Result<std::string>> serialOperation(
    debug::EventContext& c,
    const debug::SerialSession& session,
    std::string_view operation,
    Fill fill = [](service::message::serial_debug::Request&) {
    }
) {
    const auto& port = c.worker_state<service::common::EdgeSerialPort>();
    if (!port) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "Edge operation port is not registered", 503);
    }
    service::message::serial_debug::Request request{};
    request.set<"nodeId">(session.node).set<"userId">(c.userId).set<"connectionId">(session.connection).set<"sessionId">(session.id);
    fill(request);
    co_return co_await port.executeSerialOperation(c.connection, { operation, session.nodeSession, c.stop_token() }, request);
}

template <typename Fill = void (*)(service::message::terminal::Request&)>
ruvia::task<service::common::Result<std::string>> terminalOperation(
    debug::EventContext& c,
    const debug::TerminalSession& session,
    std::string_view operation,
    Fill fill = [](service::message::terminal::Request&) {
    }
) {
    const auto& port = c.worker_state<service::common::EdgeTerminalPort>();
    if (!port) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "Edge operation port is not registered", 503);
    }
    service::message::terminal::Request request{};
    request.set<"nodeId">(session.node).set<"sessionId">(session.id).set<"connectionId">(session.connection).set<"userId">(c.userId);
    fill(request);
    co_return co_await port.executeTerminalOperation(c.connection, { operation, session.nodeSession, c.stop_token() }, request);
}

template <typename Body>
service::common::Result<std::shared_ptr<debug::TerminalSession>> terminalSession(debug::EventContext& c, const Body& body, bool closing = false) {
    const auto found = c.resources.find("terminal:" + std::string(body.template get<"sessionId">().view()));
    const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::TerminalSession>(found->second);
    if (!session || session->owner != c.userId || session->node != body.template get<"id">().view() || (!closing && session->lifetime.stop_requested())) {
        return service::common::err(kTerminalConflictErrorCode, "终端已结束或不属于当前连接", 409);
    }
    if (!closing) {
        c.bindLifetime(session->lifetime);
    }
    return session;
}

service::common::Result<std::shared_ptr<debug::SerialSession>> serialSession(debug::EventContext& c, std::string_view node, std::string_view id, bool closing = false) {
    const auto found = c.resources.find("serial:" + std::string(id));
    const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::SerialSession>(found->second);
    if (!session || session->owner != c.userId || session->node != node || (!closing && session->lifetime.stop_requested())) {
        return service::common::err(kSerialConflictErrorCode, "串口会话已结束或不属于当前连接", 409);
    }
    return session;
}

ruvia::task<void> releaseResource(debug::EventContext& c, const std::string& key, debug::ConnectionResource& resource) {
    try {
        if (auto closed = co_await resource.close(c); !closed) {
            LOG_WARN << "edge debug resource " << key << " close failed: " << closed.error().message;
        } else {
            c.resources.erase(key);
        }
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug resource " << key << " close failed: " << error.what();
    }
}

ruvia::task<service::common::Result<bool>> terminalInputAcknowledged(debug::EventContext& c, const debug::TerminalSession& session, std::uint64_t sequence) {
    const auto reply = co_await terminalOperation(c, session, "terminal-input-status", [sequence](service::message::terminal::Request& request) {
        request.set<"sequence">(static_cast<std::int64_t>(sequence));
    });
    if (!reply) {
        co_return service::common::err(reply.error());
    }
    const auto status = ruvia::parse_json<service::message::terminal::InputStatusReply>(*reply);
    if (!status) {
        co_return service::common::err(17023, "终端确认格式无效", 502);
    }
    co_return status->get<"acknowledged">();
}

ruvia::task<service::common::Result<void>> writeTerminalChunk(debug::EventContext& c, debug::TerminalSession& session, const std::string& content, std::uint64_t next) {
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
            if (auto written = co_await terminalOperation(c, session, "terminal-write", [&content, next](service::message::terminal::Request& request) {
                    request.set<"content">(content).set<"sequence">(static_cast<std::int64_t>(next));
                });
                !written) {
                co_return service::common::err(std::move(written.error()));
            }
            sent = true;
        }
        while (!c.stop_token().stop_requested() && !deadline.expired() && watcher->confirmed()) {
            bool transientError = false;
            try {
                auto acknowledged = co_await terminalInputAcknowledged(c, session, next);
                if (!acknowledged) {
                    co_return service::common::err(std::move(acknowledged.error()));
                }
                if (*acknowledged) {
                    co_return service::common::Result<void>{};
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
                co_return service::common::err(17022, "终端输入已取消", 409);
            }
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
    }
    if (c.stop_token().stop_requested()) {
        co_return service::common::err(17022, "终端输入已取消", 409);
    }
    if (sent) {
        auto acknowledged = co_await terminalInputAcknowledged(c, session, next);
        if (!acknowledged) {
            co_return service::common::err(std::move(acknowledged.error()));
        }
        if (*acknowledged) {
            co_return service::common::Result<void>{};
        }
    }
    co_return service::common::err(17024, "终端输入确认超时", 504);
}

// Terminal input in 4 KiB chunks. Waits for the node's input
// acknowledgement of each chunk before sending the next one.
ruvia::task<service::common::Result<void>> writeTerminalInput(debug::EventContext& c, debug::TerminalSession& session, std::string_view encoded) {
    std::string bytes;
    bool decodeFailed = false;
    try {
        bytes = service::utils::decode_base64(encoded, 16384);
    } catch (const service::utils::base64_decode_error&) {
        decodeFailed = true;
    }
    if (decodeFailed) {
        co_return service::common::err(17018, "终端输入编码无效", 400);
    }
    for (std::size_t offset = 0; offset < bytes.size(); offset += 4096) {
        if (c.stop_token().stop_requested()) {
            co_return service::common::err(17022, "终端输入已取消", 409);
        }
        const auto part = std::string_view(bytes).substr(offset, std::min<std::size_t>(4096, bytes.size() - offset));
        const auto next = ++session.inputSequence;
        if (next > 9007199254740991ULL) {
            co_return service::common::err(17022, "终端输入序号已耗尽", 409);
        }
        const auto content = ruvia::base64_encode(part);
        if (auto written = co_await writeTerminalChunk(c, session, content, next); !written) {
            co_return service::common::err(std::move(written.error()));
        }
    }
    co_return service::common::Result<void>{};
}

} // namespace

namespace debug {

ruvia::task<service::common::Result<void>> TerminalSession::close(EventContext& c) {
    if (!nodeSession.empty()) {
        if (auto closed = co_await terminalOperation(c, *this, "terminal-close"); !closed) {
            co_return service::common::err(std::move(closed.error()));
        }
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> SerialSession::close(EventContext& c) {
    if (!nodeSession.empty()) {
        if (auto closed = co_await serialOperation(c, *this, "serial-close"); !closed) {
            co_return service::common::err(std::move(closed.error()));
        }
    }
    co_return service::common::Result<void>{};
}

} // namespace debug

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::openSerial(debug::EventContext& c, const NodeSerialOpenInput& body) {
    if (c.resources.size() >= 8) {
        co_return service::common::err(17021, "当前连接的调试会话过多", 409);
    }
    const auto session = std::make_shared<debug::SerialSession>(service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()), c.userId, std::string(body.get<"id">().view()), c.identity.connectionId);
    const auto key = "serial:" + session->id;
    c.resources.emplace(key, session);
    c.bindLifetime(session->lifetime);
    std::optional<service::common::DomainError> domainFailure;
    std::exception_ptr failure;
    try {
        do {
            if (auto access = co_await EdgeAccessService::requireNodeAccess(c, session->node, "control"); !access) {
                domainFailure = std::move(access.error());
                break;
            }
            if (auto cap = co_await EdgeAccessService::requireNodeCapability(c, session->node, "serialDebug", "串口调试"); !cap) {
                domainFailure = std::move(cap.error());
                break;
            }
            const std::string path(body.get<"path">().view());
            if (!path.starts_with("/dev/") || path.find_first_of("\r\n") != std::string::npos) {
                domainFailure = service::common::DomainError::of(17021, "串口路径无效", 400);
                break;
            }
            using Resource = service::entities::EdgeNodeResourceEntity;
            auto portBuilder = db(c).repository<Resource>().query_builder();
            portBuilder.where(Resource::column<"node_id">() == session->node)
                .and_where(Resource::column<"kind">() == "serial")
                .and_where(Resource::column<"resource_key">() == path)
                .and_where(Resource::column<"available">().is_true());
            if (!co_await portBuilder.get_exists()) {
                domainFailure = service::common::DomainError::of(17008, "节点串口不存在或不可用", 409);
                break;
            }
            auto lease = co_await nodeSession(c, session->node);
            if (!lease) {
                domainFailure = std::move(lease.error());
                break;
            }
            session->nodeSession = std::move(*lease);
            const auto result = co_await serialOperation(c, *session, "serial-open", [&path](service::message::serial_debug::Request& request) {
                request.set<"path">(path);
            });
            if (!result) {
                domainFailure = result.error();
                break;
            }
            const auto parsed = ruvia::parse_json<service::message::serial_debug::OpenReply>(*result);
            if (!parsed || parsed->get<"id">().view() != session->id) {
                domainFailure = service::common::DomainError::of(17029, "串口会话响应无效", 502);
                break;
            }
            if (c.stop.stop_requested()) {
                domainFailure = service::common::DomainError::of(17021, "串口打开已取消", 409);
                break;
            }
            co_return debug::EventResult{ ruvia::json_value(*parsed) };
        } while (false);
    } catch (...) {
        failure = std::current_exception();
    }
    session->lifetime.request_stop();
    c.stop = {};
    co_await releaseResource(c, key, *session);
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return service::common::err(std::move(*domainFailure));
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::sendSerialCommand(debug::EventContext& c, NodeSerialCommandInput&& body) {
    constexpr std::size_t maxCommandBytes = 4096;
    if (c.request.data.view().size() > maxCommandBytes) {
        const auto wire = ruvia::from_json<SerialCommandWire>(c.request.data);
        if (!wire || wire->get<"command">().view().size() > maxCommandBytes) {
            co_return service::common::err(10001, "串口指令过大", 400);
        }
    }
    auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
    if (!session) {
        co_return service::common::err(std::move(session.error()));
    }
    c.bindLifetime((*session)->lifetime);
    if (auto sent = co_await serialOperation(c, **session, "serial-command", [&body](service::message::serial_debug::Request& request) {
            request.set<"command">(std::move(body).take<"command">());
        });
        !sent) {
        co_return service::common::err(std::move(sent.error()));
    }
    co_return debug::EventResult{};
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::serialEvents(debug::EventContext& c, const NodeSerialSessionInput& body) {
    auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
    if (!session) {
        co_return service::common::err(std::move(session.error()));
    }
    c.bindLifetime((*session)->lifetime);
    if (!c.state.has_value()) {
        c.state.emplace<std::int64_t>(0);
    }
    auto& cursor = std::any_cast<std::int64_t&>(c.state);
    const auto after = cursor;
    auto raw = co_await serialOperation(c, **session, "serial-events", [after](service::message::serial_debug::Request& request) {
        request.set<"after">(after);
    });
    if (!raw) {
        co_return service::common::err(std::move(raw.error()));
    }
    auto result = ruvia::json_value::parse(std::move(*raw));
    const auto parsed = result ? result->get<service::message::serial_debug::EventsReply>() : std::nullopt;
    if (!parsed || parsed->get<"cursor">() < cursor) {
        co_return service::common::err(17029, "串口事件响应无效", 502);
    }
    cursor = parsed->get<"cursor">();
    co_return debug::EventResult{ std::move(*result), service::message::serial_debug::eventTopic(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, (*session)->node, (*session)->id), false, (*session)->lifetime.token() };
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::closeSerial(debug::EventContext& c, const NodeSerialSessionInput& body) {
    const auto key = "serial:" + std::string(body.get<"sessionId">().view());
    if (!c.resources.contains(key)) {
        co_return debug::EventResult{};
    }
    auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view(), true);
    if (!session) {
        co_return service::common::err(std::move(session.error()));
    }
    (*session)->lifetime.request_stop();
    if (auto closed = co_await (*session)->close(c); !closed) {
        co_return service::common::err(std::move(closed.error()));
    }
    c.resources.erase(key);
    co_return debug::EventResult{};
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::openTerminal(debug::EventContext& c, const TerminalOpenInput& body) {
    if (c.resources.size() >= 8) {
        co_return service::common::err(17018, "当前连接的调试会话过多", 409);
    }
    const auto session = std::make_shared<debug::TerminalSession>(service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()), c.userId, std::string(body.get<"id">().view()), c.identity.connectionId, static_cast<unsigned>(body.get<"columns">()), static_cast<unsigned>(body.get<"rows">()));
    const auto key = "terminal:" + session->id;
    c.resources.emplace(key, session);
    c.bindLifetime(session->lifetime);
    std::optional<service::common::DomainError> domainFailure;
    std::exception_ptr failure;
    try {
        do {
            if (auto access = co_await EdgeAccessService::requireNodeAccess(c, session->node, "control"); !access) {
                domainFailure = std::move(access.error());
                break;
            }
            auto queryBuilder = db(c).repository<service::entities::EdgeNodeEntity>().query_builder();
            queryBuilder.select({ service::entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"capability">()), "terminal")) } }).where(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(session->node).cast(Type::uuid));
            const auto node = co_await queryBuilder.get_first<entities::NodeCapability>();
            if (!node) {
                domainFailure = service::common::DomainError::of(17001, "边缘节点不存在", 404);
                break;
            }
            if (node->get<"enrollment_status">() != "approved" || !node->get<"capability">()) {
                domainFailure = service::common::DomainError::of(17022, "节点未检测到 ttyd", 409);
                break;
            }
            auto lease = co_await nodeSession(c, session->node);
            if (!lease) {
                domainFailure = std::move(lease.error());
                break;
            }
            session->nodeSession = std::move(*lease);
            const auto reply = co_await terminalOperation(c, *session, "terminal-open", [&session](service::message::terminal::Request& request) {
                request.set<"columns">(session->columns).set<"rows">(session->rows);
            });
            if (!reply) {
                domainFailure = reply.error();
                break;
            }
            const auto parsed = ruvia::parse_json<service::message::terminal::OpenReply>(*reply);
            if (c.stop.stop_requested() || !parsed || parsed->get<"id">().view() != session->id) {
                domainFailure = service::common::DomainError::of(17018, "终端打开已取消或响应无效", 502);
                break;
            }
            co_return debug::EventResult{ ruvia::json_value(*parsed) };
        } while (false);
    } catch (...) {
        failure = std::current_exception();
    }
    session->lifetime.request_stop();
    c.stop = {};
    co_await releaseResource(c, key, *session);
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return service::common::err(std::move(*domainFailure));
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::terminalEvents(debug::EventContext& c, const TerminalSessionInput& body) {
    auto session = terminalSession(c, body);
    if (!session) {
        co_return service::common::err(std::move(session.error()));
    }
    if (!c.state.has_value()) {
        if (!(*session)->outputSubscription.expired()) {
            co_return service::common::err(kTerminalConflictErrorCode, "终端已有输出订阅", 409);
        }
        const auto subscription = std::make_shared<std::string>(c.request.id);
        (*session)->outputSubscription = subscription;
        c.state = debug::TerminalOutputCursor{ subscription };
    }
    auto& cursor = std::any_cast<debug::TerminalOutputCursor&>(c.state);
    auto raw = co_await terminalOperation(c, **session, "terminal-events", [&cursor](service::message::terminal::Request& request) {
        request.set<"after">(cursor.sequence).set<"ready">(cursor.ready).set<"closed">(cursor.closed);
    });
    if (!raw) {
        co_return service::common::err(std::move(raw.error()));
    }
    auto reply = ruvia::json_value::parse(std::move(*raw));
    const auto parsed = reply ? reply->get<service::message::terminal::EventsReply>() : std::nullopt;
    if (!parsed) {
        co_return service::common::err(17018, "终端输出响应无效", 502);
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
    co_return debug::EventResult{ std::move(*reply), service::message::terminal::terminalEventTopic(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, (*session)->node, (*session)->id), false, (*session)->lifetime.token(), parsed->get<"more">(), true };
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::writeTerminal(debug::EventContext& c, const TerminalWriteInput& body) {
    auto sessionResult = terminalSession(c, body);
    if (!sessionResult) {
        co_return service::common::err(std::move(sessionResult.error()));
    }
    const auto& session = *sessionResult;
    std::optional<service::common::DomainError> domainFailure;
    std::exception_ptr failure;
    bool ended = false;
    {
        const ruvia::lane_lease writing{ session->writing };
        if (!writing) {
            co_return service::common::err(kTerminalConflictErrorCode, "上一笔终端输入尚未确认", 409);
        }
        try {
            auto written = co_await writeTerminalInput(c, *session, body.get<"content">().view());
            if (written) {
                co_return debug::EventResult{};
            }
            ended = written.error().code == kNodeOfflineErrorCode;
            domainFailure = std::move(written.error());
        } catch (...) {
            failure = std::current_exception();
        }
    }
    if (session->sessionLost) {
        co_return service::common::err(kNodeOfflineErrorCode, "节点已断开或重新连接", 409);
    }
    if (!session->lifetime.stop_requested()) {
        session->sessionLost = ended;
        session->lifetime.request_stop();
        c.stop = {};
        co_await releaseResource(c, "terminal:" + session->id, *session);
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return service::common::err(std::move(*domainFailure));
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::resizeTerminal(debug::EventContext& c, const TerminalResizeInput& body) {
    auto session = terminalSession(c, body);
    if (!session) {
        co_return service::common::err(std::move(session.error()));
    }
    (*session)->columns = static_cast<unsigned>(body.get<"columns">());
    (*session)->rows = static_cast<unsigned>(body.get<"rows">());
    if (auto resized = co_await terminalOperation(c, **session, "terminal-resize", [&session](service::message::terminal::Request& request) {
            request.set<"columns">((*session)->columns).set<"rows">((*session)->rows);
        });
        !resized) {
        co_return service::common::err(std::move(resized.error()));
    }
    co_return debug::EventResult{};
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::keepTerminalAlive(debug::EventContext& c, const TerminalSessionInput& body) {
    auto session = terminalSession(c, body);
    if (!session) {
        co_return service::common::err(std::move(session.error()));
    }
    if (auto kept = co_await terminalOperation(c, **session, "terminal-keepalive", [&session](service::message::terminal::Request& request) {
            request.set<"columns">((*session)->columns).set<"rows">((*session)->rows);
        });
        !kept) {
        co_return service::common::err(std::move(kept.error()));
    }
    co_return debug::EventResult{};
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::acknowledgeTerminalOutput(debug::EventContext& c, const TerminalAckInput& body) {
    auto session = terminalSession(c, body);
    if (!session) {
        co_return service::common::err(std::move(session.error()));
    }
    if (auto acked = co_await terminalOperation(c, **session, "terminal-output-ack", [&body](service::message::terminal::Request& request) {
            request.set<"sequence">(body.get<"sequence">());
        });
        !acked) {
        co_return service::common::err(std::move(acked.error()));
    }
    co_return debug::EventResult{};
}

ruvia::task<service::common::Result<debug::EventResult>> DebugSessionService::closeTerminal(debug::EventContext& c, const TerminalSessionInput& body) {
    const auto key = "terminal:" + std::string(body.get<"sessionId">().view());
    if (!c.resources.contains(key)) {
        co_return debug::EventResult{};
    }
    auto session = terminalSession(c, body, true);
    if (!session) {
        co_return service::common::err(std::move(session.error()));
    }
    (*session)->lifetime.request_stop();
    if (auto closed = co_await (*session)->close(c); !closed) {
        co_return service::common::err(std::move(closed.error()));
    }
    c.resources.erase(key);
    co_return debug::EventResult{};
}

} // namespace service::edge_node
