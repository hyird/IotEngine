#include "service/modules/edge_node/debug/debug.service.h"

#include <algorithm>
#include <any>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/operation_options.h>
#include <ruvia/redis_executor.h>
#include <ruvia/worker_timer.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/wake.h"
#include "service/middleware/auth.h"
#include "service/modules/edge_node/edge_node.error.h"

namespace service::edge_node {

namespace {

RUVIA_MODEL(ErrorEnvelope, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(error, service::common::ErrorResponse));

class WriteSlot final {
  public:
    WriteSlot(ruvia::pool_lease_scheduler& scheduler, std::size_t slot) noexcept
        : scheduler_(scheduler), slot_(slot) {}

    WriteSlot(const WriteSlot&) = delete;
    WriteSlot& operator=(const WriteSlot&) = delete;

    ~WriteSlot() { scheduler_.release(slot_); }

  private:
    ruvia::pool_lease_scheduler& scheduler_;
    std::size_t slot_;
};

service::common::Result<const service::middleware::AuthPort*> debugAuth(ruvia::upgraded_context& context) {
    const auto auth = service::middleware::authPort(context);
    if (!auth) {
        return service::common::err(auth.error());
    }
    if (!(*auth)->verifyUpgradedAccessToken || !(*auth)->verifyUpgradedSession) {
        return service::common::err(service::common::kServerErrorCode, "认证能力未装配", 500);
    }
    return *auth;
}

service::common::Result<void> requireDebugPrincipal(const service::middleware::AccessTokenCheck& principal) {
    using State = service::middleware::AccessTokenState;
    if (principal.state == State::expired || (principal.expiresAt && *principal.expiresAt <= std::chrono::system_clock::now())) {
        return service::common::err(11005, "登录已过期", 401);
    }
    if (principal.state != State::valid) {
        return service::common::err(11006, "登录令牌无效", 401);
    }
    return {};
}

ruvia::task<service::common::Result<service::middleware::AccessTokenCheck>> debugPrincipal(ruvia::upgraded_context& context, service::middleware::AccessTokenCheck principal) {
    if (auto valid = requireDebugPrincipal(principal); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    auto auth = debugAuth(context);
    if (!auth) {
        co_return service::common::err(std::move(auth.error()));
    }
    if (auto verified = co_await (*auth)->verifyUpgradedSession(context, principal); !verified) {
        co_return service::common::err(std::move(verified.error()));
    }
    co_return principal;
}

} // namespace

ruvia::task<service::common::Result<debug::EventResult>> DebugService::authenticateDebugConnection(debug::EventContext& c, const DebugAuthenticationBody& body) {
    const auto revision = c.identity.revision;
    const auto token = body.get<"token">().view();
    auto auth = debugAuth(c.connection);
    if (!auth) {
        co_return service::common::err(std::move(auth.error()));
    }
    auto principal = co_await debugPrincipal(c.connection, (*auth)->verifyUpgradedAccessToken(c.connection, token));
    if (!principal) {
        co_return service::common::err(std::move(principal.error()));
    }
    if (c.stop.stop_requested() || c.identity.revision != revision) {
        co_return service::common::err(10002, "认证操作已取消或会话已变更", 409);
    }
    c.identity.principal = std::move(*principal);
    ++c.identity.revision;
    co_return debug::EventResult{ .identityChanged = true };
}

DebugConnection::DebugConnection(ruvia::upgraded_context& context, ruvia::websocket& socket, const debug::EventRegistry<debug::EventContext>& registry)
    : context_(context), socket_(socket), writes_(1, context.worker()), authWake_(context.worker()), nodeWake_(context.worker()), tasks_(context.worker()), stop_({ context.stop_token(), tasks_.token() }),
      registry_(registry),
      identity_{ service::infra::nextUuidV7(context.worker_state<service::common::UuidV7State>()) } {}

ruvia::task<void> DebugConnection::run() {
    // Confirm the static channels before any operation can bind a node lease.
    const auto hub = context_.worker_state<std::shared_ptr<service::common::LivePort>>();
    if (!hub) {
        throw std::runtime_error("edge debug authorization watcher requires the Worker live port");
    }
    const auto& scope = context_.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
    const auto revokeTopic = service::message::live::authRevokeChannel(scope);
    const auto nodeTopic = service::message::live::channel(scope, service::message::live::topic::kEdge);
    service::infra::WakeLatch authConfirm(context_.worker());
    const auto authWatcher = hub->watch(
        { service::message::live::channel(scope, service::message::live::topic::kAuth), revokeTopic, nodeTopic },
        [this, &revokeTopic, &nodeTopic](std::string_view channel, std::string_view payload) {
            if (channel == nodeTopic) {
                nodeChanged(payload);
                return;
            }
            if (channel == revokeTopic) {
                const auto event = service::message::live::decodeAuthRevoke(payload);
                auto& principal = identity_.principal;
                if (!event.matches(principal.userId, principal.sessionId)) {
                    return;
                }
                if (event.kind != "user") {
                    principal.state = service::middleware::AccessTokenState::invalid;
                }
            }
            authWake_.notify();
        },
        [this, &authConfirm](bool ready) {
            if (ready) {
                nodeChanged({});
            }
            authConfirm.notify();
            authWake_.notify();
        }
    );
    const auto stop = stop_.token();
    while (!authWatcher->confirmed()) {
        if (stop.stop_requested()) {
            co_return;
        }
        const auto status = co_await authConfirm.wait({ .stop_token_ = stop });
        if (status != ruvia::wait_status::value) {
            co_return;
        }
    }
    bool malformed = false;
    try {
        tasks_.spawn(watchResourceAuthorization(authConfirm, *authWatcher));
        tasks_.spawn(watchNodeSessions());
        while (!stop.stop_requested()) {
            auto frame = co_await socket_.read({ .stop_token_ = stop });
            if (!frame || stop.stop_requested()) {
                break;
            }
            if (!frame->is_text()) {
                malformed = true;
                break;
            }
            co_await accept(debug::Request::parse(frame->text()));
        }
    } catch (const std::exception& error) {
        if (!stop.stop_requested()) {
            LOG_DEBUG << "edge debug connection closed after invalid frame: " << error.what();
            malformed = true;
        }
    }
    co_await close({ .code_ = malformed ? ruvia::websocket_close_code(1002) : ruvia::websocket_close_status::normal_closure, .reason_ = "debug session ended" });
    try {
        co_await tasks_.join();
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug connection task failed: " << error.what();
    }
    operations_.clear();
    co_await closeResources({});
}

ruvia::task<void> DebugConnection::close(ruvia::websocket_close_options options) {
    if (std::exchange(closing_, true)) {
        co_return;
    }
    for (auto& [id, operation] : operations_) {
        operation->stop.request_stop();
    }
    tasks_.request_stop();
    try {
        // Close queues behind the active frame, never behind a cancelled reply.
        // If the Worker is stopping, run() still joins the outstanding writer.
        const auto slot = co_await writes_.acquire();
        (void)writes_.close();
        if (!slot.has_value()) {
            co_return;
        }
        const WriteSlot held(writes_, slot.value());
        // The protocol layer already sent Close for rejected frames (including 1009).
        if (socket_.termination() == ruvia::websocket_termination::none) {
            co_await socket_.close(options);
        }
    } catch (const std::exception& error) {
        LOG_DEBUG << "edge debug connection close handshake failed: " << error.what();
        socket_.abort();
    }
}

ruvia::task<void> DebugConnection::reply(std::string wire, ruvia::stop_token stop) {
    if (!stop.has_state()) {
        stop = stop_.token();
    }
    const auto slot = co_await writes_.acquire({ .stop_token_ = stop });
    if (!slot.has_value()) {
        co_return;
    }
    const WriteSlot held(writes_, slot.value());
    // A handoff may precede cancellation but resume after it. Once started,
    // the frame must finish: passing this token to text() could abort the socket.
    if (!closing_ && !stop.stop_requested()) {
        co_await socket_.text(std::move(wire));
    }
}

ruvia::task<void> DebugConnection::reject(std::string_view id, std::int64_t code, std::string_view message, ruvia::stop_token stop) {
    ErrorEnvelope response;
    response.set<"id">(id).set<"error">(service::common::error(code, message));
    return reply(ruvia::to_json(response), std::move(stop));
}

ruvia::task<void> DebugConnection::accept(debug::Request request) {
    if (seen_.size() >= 100000) {
        co_await reject(request.id, 10002, "当前会话请求数量已达上限，请重新连接");
        co_return;
    }
    if (!seen_.insert(request.id).second) {
        co_await reject(request.id, 10002, "每次请求必须使用新的 UUID");
        co_return;
    }
    if (request.event == "subscription.cancel") {
        auto cancel = ruvia::from_json<debug::CancelSubscription>(request.data);
        if (!cancel) {
            co_await reject(request.id, 10001, "订阅编号无效");
            co_return;
        }
        const auto found = operations_.find(std::move(*cancel).take<"subscriptionId">().take_string());
        if (found != operations_.end()) {
            const auto operation = found->second;
            if (!operation->request.event.ends_with(".subscribe")) {
                co_await reject(request.id, 10001, "只能取消订阅");
                co_return;
            }
            operation->stop.request_stop();
            // Acknowledge only after the subscription has released its
            // notification receiver and finished any in-flight response.
            (void)co_await operation->completion.wait({ .stop_token_ = tasks_.token() });
        }
        debug::ReplyEnvelope response;
        response.set<"id">(request.id).set<"data">(nullptr);
        co_await reply(ruvia::to_json(response));
        co_return;
    }
    if (operations_.size() >= 128) {
        co_await reject(request.id, 10002, "并发请求过多");
        co_return;
    }
    auto operation = std::make_shared<debug::Operation>(context_.worker());
    operation->request = std::move(request);
    operations_.emplace(operation->request.id, operation);
    tasks_.spawn(execute(std::move(operation)));
}

ruvia::task<void> DebugConnection::execute(std::shared_ptr<debug::Operation> operation) {
    // Handle options replace, not accumulate, tokens: keep the connection's
    // cancellation on every handle this operation derives from context_.
    const ruvia::stop_group operationStop({ operation->stop.token(), stop_.token() });
    auto stop = operationStop.token();
    // Groups outlive every subscription, event context and wait using their
    // token; a subscription keeps the lifetime its first result returned.
    std::shared_ptr<debug::ConnectionResource> subscriptionResource;
    std::optional<ruvia::stop_group> resourceStop;
    std::optional<ruvia::stop_group> resultStop;
    ruvia::stop_token resultLifetime;
    const auto& request = operation->request;
    const bool subscription = request.event.ends_with(".subscribe");
    std::int64_t code = 0;
    std::string message;
    debug::ReplyEnvelope response;
    response.set<"id">(request.id);
    try {
        std::string topic;
        if (subscription) {
            (void)registry_.policy(request.event);
            if (identity_.principal.sessionId.empty()) {
                throw debug::EventError(11004, "未登录");
            }
            const auto body = ruvia::from_json<TerminalSessionInput>(request.data);
            const auto& scope = context_.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
            const bool terminal = request.event == "edge.terminal.events.subscribe";
            if (!terminal && request.event != "edge.serial.events.subscribe") {
                throw debug::EventError(10003, "未知调试订阅");
            }
            if (!body) {
                throw debug::EventError(10001, "调试订阅参数无效");
            }
            const auto node = body->get<"id">().view();
            const auto id = body->get<"sessionId">().view();
            const auto found = resources_.find((terminal ? "terminal:" : "serial:") + std::string(id));
            if (found != resources_.end()) {
                subscriptionResource = found->second;
                resourceStop.emplace(std::initializer_list<ruvia::stop_token>{ stop, subscriptionResource->lifetime.token() });
                stop = resourceStop->token();
            }
            topic = terminal ? service::message::terminal::terminalEventTopic(scope, node, id) : service::message::serial_debug::eventTopic(scope, node, id);
        }
        service::infra::WakeLatch topicWake(context_.worker());
        service::infra::WakeLatch confirmWake(context_.worker());
        bool topicLost = false;
        std::shared_ptr<service::common::LivePort::Watcher> watcher;
        if (subscription) {
            const auto hub = context_.worker_state<std::shared_ptr<service::common::LivePort>>();
            if (!hub) {
                throw std::runtime_error("edge debug subscription requires the Worker live port");
            }
            watcher = hub->watch(
                std::vector<std::string>{ topic },
                [&topicWake](std::string_view, std::string_view) {
                    topicWake.notify();
                },
                [&topicWake, &confirmWake, &topicLost](bool ready) {
                    if (!ready) {
                        topicLost = true;
                    }
                    confirmWake.notify();
                    topicWake.notify();
                }
            );
        }
        bool reconnect = false;
        do {
            reconnect = false;
            if (subscription) {
                while (!watcher->confirmed() && !stop.stop_requested()) {
                    const auto status = co_await confirmWake.wait({ .stop_token_ = stop });
                    if (status != ruvia::wait_status::value) {
                        break;
                    }
                }
                if (stop.stop_requested()) {
                    break;
                }
                topicLost = false;
            }
            do {
                const auto revision = identity_.revision;
                debug::EventContext event(context_, identity_, request, stop, resources_, operation->state);
                const auto policy = registry_.policy(request.event);
                if (policy.authenticated) {
                    if (identity_.principal.sessionId.empty()) {
                        code = 11004;
                        message = "未登录";
                        break;
                    }
                    auto principal = co_await debugPrincipal(context_, identity_.principal);
                    if (!principal) {
                        code = principal.error().code;
                        message = std::move(principal.error().message);
                        break;
                    }
                    event.userId = std::move(principal->userId);
                    if (!policy.permission.empty()) {
                        const auto auth = service::middleware::authPort(event);
                        if (!auth) {
                            code = auth.error().code;
                            message = auth.error().message;
                            break;
                        }
                        if (auto permitted = co_await (*auth)->requirePermission(event, event.userId, policy.permission); !permitted) {
                            code = permitted.error().code;
                            message = std::move(permitted.error().message);
                            break;
                        }
                    }
                    if (stop.stop_requested() || identity_.revision != revision) {
                        break;
                    }
                    if (auto valid = requireDebugPrincipal(identity_.principal); !valid) {
                        code = valid.error().code;
                        message = std::move(valid.error().message);
                        break;
                    }
                }
                const auto previousSession = policy.authenticated ? std::string{} : identity_.principal.sessionId;
                auto invoked = co_await registry_.invoke(event);
                if (!invoked) {
                    code = invoked.error().code;
                    message = std::move(invoked.error().message);
                    break;
                }
                auto& result = *invoked;
                if (!resultStop) {
                    resultLifetime = result.lifetime;
                    resultStop.emplace(std::initializer_list<ruvia::stop_token>{ operationStop.token(), resultLifetime });
                } else if (result.lifetime != resultLifetime) {
                    throw std::logic_error("edge debug subscription lifetime changed");
                }
                stop = resultStop->token();
                if (stop.stop_requested()) {
                    break;
                }
                if (identity_.revision != revision) {
                    if (!result.identityChanged) {
                        break;
                    }
                    // A successful identity change invalidates all earlier work.
                    for (auto& [id, pending] : operations_) {
                        if (id != request.id) {
                            pending->stop.request_stop();
                        }
                    }
                    // Refresh can retain resources, a different login cannot
                    // inherit them even when the user id is unchanged.
                    const auto& principal = identity_.principal;
                    co_await closeResources(previousSession == principal.sessionId ? std::string_view(principal.userId) : std::string_view{});
                    authWake_.notify();
                }
                if (result.incremental || !debug::matchesReply(response, result.data)) {
                    if (policy.authenticated) {
                        if (auto valid = requireDebugPrincipal(identity_.principal); !valid) {
                            code = valid.error().code;
                            message = std::move(valid.error().message);
                            break;
                        }
                    }
                    response.set<"data">(std::move(result.data));
                    co_await reply(ruvia::to_json(response), stop);
                }
                if (!subscription || result.topic.empty()) {
                    break;
                }
                if (result.topic != topic) {
                    throw std::logic_error("edge debug subscription topic changed");
                }
                if (result.more) {
                    continue;
                }
                if (topicLost || !watcher->confirmed()) {
                    reconnect = true;
                    break;
                }
                const auto status = co_await topicWake.wait({ .stop_token_ = stop });
                if (status != ruvia::wait_status::value) {
                    break;
                }
                if (topicLost || !watcher->confirmed()) {
                    LOG_DEBUG << "edge debug subscription reconnecting";
                    reconnect = true;
                    break;
                }
            } while (!stop.stop_requested());
        } while (reconnect && !code && !stop.stop_requested());
    } catch (const debug::EventError& error) {
        code = error.code;
        message = error.what();
    } catch (const std::invalid_argument&) {
        code = 10001;
        message = "事件参数校验失败";
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug event " << request.event << " failed: " << error.what();
        code = 10004;
        message = "操作失败";
    }
    // Losing the node ends just this subscription. Use the browser operation's
    // token for the final error, not the resource token we just cancelled.
    if (subscriptionResource && subscriptionResource->sessionLost) {
        code = kNodeOfflineErrorCode;
        message = "节点已断开或重新连接";
        stop = operationStop.token();
    }
    if (code && !stop.stop_requested() && !closing_) {
        try {
            co_await reject(request.id, code, message, stop);
        } catch (const std::exception& error) {
            LOG_DEBUG << "edge debug rejection was not delivered: " << error.what();
        }
    }
    operations_.erase(request.id);
    operation->completion.close();
}

void DebugConnection::nodeChanged(std::string_view ids) {
    if (resources_.empty()) {
        return;
    }
    const auto changed = ids.find(',') != ids.npos ? message::live::splitIds(ids) : std::vector<std::string_view>{};
    bool affected = false;
    for (const auto& [key, resource] : resources_) {
        if (resource->nodeSession.empty() || resource->lifetime.stop_requested()) {
            continue;
        }
        if (ids.empty() || ids == resource->node || std::ranges::find(changed, resource->node) != changed.end()) {
            resource->checkSession = true;
            affected = true;
        }
    }
    if (affected) {
        nodeWake_.notify();
    }
}

ruvia::task<void> DebugConnection::watchNodeSessions() {
    using namespace std::chrono_literals;
    const auto stop = stop_.token();
    auto delay = 25ms;
    try {
        while (co_await nodeWake_.wait({ .stop_token_ = stop }) == ruvia::wait_status::value && !stop.stop_requested()) {
            // Snapshot only the affected resources before the read. An open on
            // the next lease may already have completed when MGET resumes.
            using Resource = std::pair<std::string, std::shared_ptr<debug::ConnectionResource>>;
            std::map<std::string, std::vector<Resource>> pending;
            for (const auto& [key, resource] : resources_) {
                if (std::exchange(resource->checkSession, false)) {
                    pending[message::edge::sessionKey(resource->node)].emplace_back(key, resource);
                }
            }
            if (pending.empty()) {
                continue;
            }
            std::vector<std::string_view> keys;
            keys.reserve(pending.size());
            for (const auto& [key, resources] : pending) {
                keys.push_back(key);
            }
            try {
                const auto current = co_await ruvia::redis(context_).with_options({ .stop_token_ = stop }).mget(std::span<const std::string_view>(keys));
                std::size_t index = 0;
                for (const auto& [key, resources] : pending) {
                    const auto& lease = current[index++];
                    for (const auto& [id, resource] : resources) {
                        if (!resource->lifetime.stop_requested() && (!lease || *lease != resource->nodeSession)) {
                            resource->sessionLost = true;
                            resource->lifetime.request_stop();
                        }
                    }
                }
                for (const auto& [key, resources] : pending) {
                    for (const auto& [id, resource] : resources) {
                        if (!resource->sessionLost) {
                            continue;
                        }
                        if (auto closed = co_await closeResource(id, *resource); !closed) {
                            if (closed.error().status != 409) {
                                throw std::runtime_error(closed.error().message);
                            }
                            // A replaced binding is no longer ours to close.
                            LOG_WARN << "retired edge debug resource " << id << " lost ownership: " << closed.error().message;
                            resources_.erase(id);
                        }
                    }
                }
                delay = 25ms;
                continue;
            } catch (const ruvia::redis_error& error) {
                if (stop.stop_requested()) {
                    break;
                }
                if (error.code() != ruvia::backend_error_code::io_error && error.code() != ruvia::backend_error_code::timeout) {
                    throw;
                }
                LOG_WARN << "edge debug session check interrupted: " << error.what();
                for (const auto& [key, resources] : pending) {
                    for (const auto& [id, resource] : resources) {
                        resource->checkSession = true;
                    }
                }
            }
            if (co_await ruvia::sleep_for(context_.worker(), delay, stop) != ruvia::sleep_status::elapsed) {
                break;
            }
            delay = (std::min)(delay * 2, 500ms);
            nodeWake_.notify();
        }
    } catch (const std::exception& error) {
        if (!stop.stop_requested()) {
            LOG_WARN << "edge debug session watcher failed: " << error.what();
        }
    }
    if (!stop.stop_requested()) {
        co_await close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "session watcher ended" });
    }
}

ruvia::task<service::common::Result<void>> DebugConnection::closeResource(const std::string& key, debug::ConnectionResource& resource) {
    const debug::Request request;
    std::any state;
    debug::EventContext event(context_, identity_, request, {}, resources_, state);
    event.userId = resource.owner;
    if (auto closed = co_await resource.close(event); !closed) {
        co_return service::common::err(std::move(closed.error()));
    }
    resources_.erase(key);
    co_return service::common::Result<void>{};
}

ruvia::task<void> DebugConnection::closeResources(std::string_view retainedOwner) {
    std::vector<std::pair<std::string, std::shared_ptr<debug::ConnectionResource>>> closing;
    for (const auto& [id, resource] : resources_) {
        if (resource->owner != retainedOwner || resource->lifetime.stop_requested()) {
            resource->lifetime.request_stop();
            closing.emplace_back(id, resource);
        }
    }
    for (const auto& [id, resource] : closing) {
        try {
            if (auto closed = co_await closeResource(id, *resource); !closed) {
                LOG_WARN << "edge debug resource " << id << " close failed: " << closed.error().message;
            }
        } catch (const std::exception& error) {
            // Retain the stopped identity for a later cleanup attempt.
            // Collector leases also bound resources after process failure.
            LOG_WARN << "edge debug resource " << id << " close failed: " << error.what();
        }
    }
}

ruvia::task<void> DebugConnection::watchResourceAuthorization(
    service::infra::WakeLatch& confirmWake,
    const service::common::LivePort::Watcher& watcher
) {
    const auto stop = tasks_.token();
    try {
        while (!stop.stop_requested()) {
            if (!watcher.confirmed()) {
                const ruvia::operation_deadline reconnectDeadline{ std::chrono::seconds(5) };
                while (!watcher.confirmed() && !stop.stop_requested() && !reconnectDeadline.expired()) {
                    const auto status = co_await confirmWake.wait({ .timeout_ = reconnectDeadline.timeout(), .stop_token_ = stop });
                    if (status != ruvia::wait_status::value) {
                        break;
                    }
                }
                if (!watcher.confirmed()) {
                    break;
                }
            } else {
                ruvia::operation_options options{ .stop_token_ = stop };
                auto& principal = identity_.principal;
                if (principal.state == service::middleware::AccessTokenState::valid && principal.expiresAt) {
                    options.timeout_ = ruvia::operation_timeout::try_from_value(*principal.expiresAt - std::chrono::system_clock::now());
                    if (!options.timeout_) {
                        principal.state = service::middleware::AccessTokenState::expired;
                        co_await closeResources({});
                        continue;
                    }
                }
                const auto status = co_await authWake_.wait(std::move(options));
                if (status == ruvia::wait_status::timed_out) {
                    continue;
                }
                if (status != ruvia::wait_status::value || stop.stop_requested()) {
                    break;
                }
                if (!watcher.confirmed()) {
                    continue;
                }
            }
            if (resources_.empty()) {
                continue;
            }
            const auto revision = identity_.revision;
            const debug::Request request;
            std::any state;
            debug::EventContext event(context_, identity_, request, stop_.token(), resources_, state);
            bool denied = false;
            try {
                auto principal = co_await debugPrincipal(context_, identity_.principal);
                if (!principal) {
                    LOG_DEBUG << "edge debug authorization rejected: " << principal.error().message;
                    denied = true;
                } else {
                    event.userId = std::move(principal->userId);
                    if (identity_.revision != revision || stop.stop_requested()) {
                        continue;
                    }
                    std::unordered_set<std::string> permissions;
                    for (const auto& [id, resource] : resources_) {
                        permissions.insert(resource->permission);
                    }
                    const auto auth = service::middleware::authPort(event);
                    if (!auth) {
                        LOG_DEBUG << "edge debug authorization rejected: " << auth.error().message;
                        denied = true;
                    } else {
                        for (const auto& permission : permissions) {
                            if (auto permitted = co_await (*auth)->requirePermission(event, event.userId, permission); !permitted) {
                                LOG_DEBUG << "edge debug authorization rejected: " << permitted.error().message;
                                denied = true;
                                break;
                            }
                            if (identity_.revision != revision || stop.stop_requested()) {
                                break;
                            }
                        }
                    }
                }
            } catch (const std::exception& error) {
                LOG_DEBUG << "edge debug authorization rejected: " << error.what();
                // Fail closed: an expired token, revoked permission or failed
                // check releases every resource of the connection.
                denied = true;
            }
            if (denied && identity_.revision == revision) {
                co_await closeResources({});
            } else if (identity_.revision == revision) {
                co_await closeResources(event.userId);
            }
        }
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug authorization subscription failed: " << error.what();
    }
    if (!stop.stop_requested()) {
        co_await closeResources({});
        co_await close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "authorization subscription ended" });
    }
}

} // namespace service::edge_node
