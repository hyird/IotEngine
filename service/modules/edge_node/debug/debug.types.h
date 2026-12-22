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

#include "service/utils/worker_task.h"

// Edge debug WebSocket protocol: request envelope, per-connection state and
// typed event dispatch. No I/O; the session loop lives in the service.
namespace service::edge_node::debug {

class EventError final : public std::runtime_error {
  public:
    EventError(std::int64_t code, std::string message)
        : std::runtime_error(std::move(message)), code(code) {}

    const std::int64_t code;
};

struct Request final {
    std::string id;
    std::string event;
    std::string data;

    static Request parse(std::string_view wire) {
        if (wire.size() > 64U * 1024U) {
            throw EventError(10002, "消息过大");
        }
        const auto value = std::move(ruvia::json_value::parse(wire)).value();
        if (!value.is_object()) {
            throw EventError(10002, "消息格式无效");
        }
        unsigned fields = 0;
        const auto validFields = value.for_each_field([&](std::string_view key, const ruvia::json_value&) {
            const unsigned bit = key == "id" ? 1U : key == "event" ? 2U
                : key == "data"                                    ? 4U
                                                                   : 0U;
            if (!bit || (fields & bit)) {
                return false;
            }
            fields |= bit;
            return true;
        });
        const auto id = value.get<ruvia::model_string>("id").take_value();
        const auto event = value.get<ruvia::model_string>("event").take_value();
        const auto data = value.get<ruvia::json_value>("data").take_value();
        if (!id || !ruvia::uuid::try_parse(id->view()) || !event || event->empty() ||
            event->view().size() > 128 || !data || !validFields || fields != 7U) {
            throw EventError(10002, "事件编号、名称或参数无效");
        }
        for (const auto c : event->view()) {
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_')) {
                throw EventError(10002, "事件名称无效");
            }
        }
        return { std::string(id->view()), std::string(event->view()), std::string(data->view()) };
    }
};

class EventContext;

// Resource implementations retain only state belonging to this connection.
// Their close operation uses the accepting Worker's business context.
class ConnectionResource {
  public:
    ConnectionResource(std::string owner, std::string permission)
        : owner(std::move(owner)), permission(std::move(permission)) {}

    virtual ~ConnectionResource() = default;
    virtual ruvia::task<void> close(EventContext& context) = 0;
    const std::string owner;
    const std::string permission;
    ruvia::stop_source lifetime;
};

using ConnectionResources = std::unordered_map<std::string, std::shared_ptr<ConnectionResource>>;

struct EventResult final {
    std::string data{ "null" };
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
    service::utils::WorkerWake completion;
};

// Typed event table of one connection. `Context` is the per-invocation event
// context (service::edge_node::debug::EventContext in production); `Invoker` is the
// service adapter that decodes the body and runs the handler.
template <typename Context>
class EventRegistry final {
  public:
    using Invoker = ruvia::task<EventResult> (*)(void*, Context&);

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

    [[nodiscard]] ruvia::task<EventResult> invoke(Context& context) const {
        if (!sealed_) {
            throw std::logic_error("event registration is not sealed");
        }
        const auto found = handlers_.find(context.request.event);
        if (found == handlers_.end()) {
            throw EventError(10003, "事件不存在");
        }
        return found->second.invoke(found->second.handlers, context);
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
