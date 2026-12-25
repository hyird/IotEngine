#pragma once

#include <any>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include <ruvia/model_json.h>
#include <ruvia/model_scalars.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>

#include "service/common/http/http.h"
#include "service/infra/worker/wake.h"

// Edge debug WebSocket protocol: request envelope, per-connection state and
// typed event dispatch. No I/O; the session loop lives in the service.
namespace service::edge_node::debug {

class EventError final : public std::runtime_error {
  public:
    EventError(std::int64_t code, std::string message)
        : std::runtime_error(std::move(message)), code(code) {}

    const std::int64_t code;
};

RUVIA_MODEL(
    RequestEnvelope,
    RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("事件编号必须是 UUID")),
    RUVIA_REQUIRED_FIELD(event, ruvia::model_string, RUVIA_MAX_BYTES(128, "事件名称过长"), RUVIA_PATTERN("^[a-z0-9._]+$", "事件名称无效")),
    RUVIA_REQUIRED_FIELD(data, ruvia::json_value, RUVIA_NULLABLE)
);

RUVIA_MODEL(ReplyEnvelope, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(data, ruvia::json_value, RUVIA_NULLABLE));
RUVIA_MODEL(CancelSubscription, RUVIA_REQUIRED_FIELD(subscriptionId, ruvia::model_string, RUVIA_UUID("订阅编号无效")));

inline bool matchesReply(const ReplyEnvelope& previous, const ruvia::json_value& data) {
    if (const auto& payload = previous.get<"data">()) {
        return *payload == data;
    }
    return previous.is_null<"data">() && data.is_null();
}

struct Request final {
    std::string id;
    std::string event;
    ruvia::json_value data;

    static Request parse(std::string_view wire) {
        auto envelope = ruvia::parse_json<RequestEnvelope>(wire, { .reject_unknown_fields_ = true });
        if (!envelope) {
            throw EventError(10002, "事件编号、名称或参数无效");
        }
        // The next socket read can overwrite the entire frame while this operation is pending.
        return {
            std::move(*envelope).take<"id">().take_string(),
            std::move(*envelope).take<"event">().take_string(),
            std::move(*envelope).take<"data">().value_or(ruvia::json_value{})
        };
    }
};

class EventContext;

// Resource implementations retain only state belonging to this connection.
// Their close operation uses the accepting Worker's business context.
class ConnectionResource {
  public:
    ConnectionResource(std::string owner, std::string permission, std::string node)
        : owner(std::move(owner)), permission(std::move(permission)), node(std::move(node)) {}

    virtual ~ConnectionResource() = default;
    virtual ruvia::task<service::common::Result<void>> close(EventContext& context) = 0;
    const std::string owner;
    const std::string permission;
    const std::string node;
    std::string nodeSession;
    ruvia::stop_source lifetime;
    bool checkSession{};
    bool sessionLost{};
};

using ConnectionResources = std::unordered_map<std::string, std::shared_ptr<ConnectionResource>>;

struct EventResult final {
    ruvia::json_value data;
    // Directed live topic that re-invokes a subscription (empty: one reply).
    std::string topic;
    bool identityChanged{};
    ruvia::stop_token lifetime;
    bool more{};
    bool incremental{};
};

struct EventPolicy final {
    bool authenticated{ true };
    std::string_view permission;
};

// One accepted request of a connection until it completes or is cancelled.
struct Operation final {
    explicit Operation(const ruvia::worker_ref& worker)
        : completion(worker) {}

    Request request;
    ruvia::stop_source stop;
    std::any state;
    service::infra::WakeLatch completion;
};

// Typed event table of one connection. `Context` is the per-invocation event
// context (service::edge_node::debug::EventContext in production); `Invoker` is the
// service adapter that decodes the body and runs the handler.
template <typename Context>
class EventRegistry final {
  public:
    using Invoker = ruvia::task<service::common::Result<EventResult>> (*)(void*, Context&);

    void add(std::string_view name, void* handlers, Invoker invoke, EventPolicy policy = {}) {
        if (sealed_) {
            throw std::logic_error("event registration is sealed");
        }
        if (name.empty()) {
            throw std::invalid_argument("empty event name");
        }
        if (!policy.authenticated && !policy.permission.empty()) {
            throw std::logic_error("anonymous event cannot require a permission");
        }
        const auto [entry, inserted] = handlers_.emplace(std::string(name), Entry{ handlers, invoke, policy });
        if (!inserted) {
            throw std::logic_error("duplicate event: " + std::string(name));
        }
    }

    void seal() noexcept { sealed_ = true; }

    EventPolicy policy(std::string_view name) const {
        const auto found = handlers_.find(std::string(name));
        if (found == handlers_.end()) {
            throw EventError(10003, "事件不存在");
        }
        return found->second.policy;
    }

    [[nodiscard]] ruvia::task<service::common::Result<EventResult>> invoke(Context& context) const {
        if (!sealed_) {
            throw std::logic_error("event registration is not sealed");
        }
        const auto found = handlers_.find(context.request.event);
        if (found == handlers_.end()) {
            co_return service::common::err(10003, "事件不存在", 404);
        }
        co_return co_await found->second.invoke(found->second.handlers, context);
    }

  private:
    struct Entry {
        void* handlers;
        Invoker invoke;
        EventPolicy policy;
    };

    std::unordered_map<std::string, Entry> handlers_;
    bool sealed_{};
};

} // namespace service::edge_node::debug
