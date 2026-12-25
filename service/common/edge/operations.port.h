#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/context.h>
#include <ruvia/db_transaction.h>
#include <ruvia/operation_options.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/worker/port.h"

namespace service::common {

// Only while the HTTP operation is waiting can the node Worker start a short control.
struct EdgeControlWindow final {
    EdgeControlWindow(std::string_view session, std::int64_t startedAtMs, ruvia::operation_deadline deadline, ruvia::stop_token stop)
        : session(session), startedAtMs(startedAtMs), deadline(deadline), stop(std::move(stop)) {}

    EdgeControlWindow(const EdgeControlWindow&) = delete;
    EdgeControlWindow& operator=(const EdgeControlWindow&) = delete;

    ~EdgeControlWindow() {
        if (revoke) {
            revoke();
        }
    }

    std::string_view session;
    std::int64_t startedAtMs;
    ruvia::operation_deadline deadline;
    ruvia::stop_token stop;
    std::function<void()> revoke;
};

struct EdgeTask final {
    message::edge::NodeOperation operation;
    std::string_view nodeId;
    std::string_view taskId;
    std::string_view userId;
    std::string_view metadata;
    std::string_view request;
};

struct EdgeNodePort final {
    std::function<bool(std::string_view)> connected;
    ruvia::task<Result<void>> (*executeNodeOperation)(ruvia::context&, message::edge::NodeOperation, std::string_view, std::string_view, EdgeControlWindow*){};
    ruvia::task<Result<void>> (*stageTask)(ruvia::context&, ruvia::db_transaction&, EdgeTask){};
    void (*notifyTask)(ruvia::context&, std::string_view){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return connected && executeNodeOperation && stageTask && notifyTask;
    }
};

// The browser Worker pins the same lease that the node queue checks atomically.
struct EdgeDebugOperation final {
    std::string_view name;
    std::string_view nodeSession;
    ruvia::stop_token stop;
};

struct EdgeSerialPort final {
    ruvia::task<Result<std::string>> (*executeSerialOperation)(ruvia::upgraded_context&, EdgeDebugOperation, const service::message::serial_debug::Request&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return executeSerialOperation;
    }
};

struct EdgeTerminalPort final {
    ruvia::task<Result<std::string>> (*executeTerminalOperation)(ruvia::upgraded_context&, EdgeDebugOperation, const service::message::terminal::Request&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return executeTerminalOperation;
    }
};

struct EdgeFirmwarePort final {
    std::function<void()> scheduleFirmwareCleanup;

    [[nodiscard]] explicit operator bool() const noexcept {
        return static_cast<bool>(scheduleFirmwareCleanup);
    }
};

} // namespace service::common
