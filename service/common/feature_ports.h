#pragma once

#include <concepts>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>

#include <ruvia/context.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/http.h"
#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"

namespace service::common {

template <typename Context>
[[nodiscard]] inline ruvia::context& connectionContext(Context& context) {
    if constexpr (std::is_same_v<std::remove_cvref_t<Context>, ruvia::context>) {
        return context;
    } else if constexpr (requires { { context.connection } -> std::convertible_to<ruvia::context&>; }) {
        return context.connection;
    } else {
        return context.connection();
    }
}

template <typename Port, typename Context>
[[nodiscard]] inline const Port& requirePort(Context& context, std::string_view unavailableMessage) {
    const auto& port = context.template worker_state<std::optional<Port>>();
    if (!port) {
        fail(kServiceUnavailableErrorCode, unavailableMessage, 503);
    }
    return *port;
}

struct TelemetryPort final {
    std::function<ruvia::task<void>(ruvia::context&, std::string_view, std::string_view)> initializeDevice;
    std::function<ruvia::task<void>(ruvia::context&, std::string_view)> projectDevice;
    std::function<ruvia::task<void>(ruvia::context&, std::string_view)> projectProtocol;
    std::function<ruvia::task<void>(ruvia::context&, std::string_view)> eraseDevice;
};

struct AlertControlPort final {
    std::function<ruvia::task<void>(ruvia::context&)> refresh;
};

struct SyncControlPort final {
    std::function<ruvia::task<void>(ruvia::context&)> refresh;
};

struct AccessControlPort final {
    std::function<ruvia::task<void>(ruvia::context&)> refresh;
    std::function<ruvia::task<void>(ruvia::context&, const service::message::access::AuditRequest&)> audit;
};

struct CommandDispatchPort final {
    std::function<ruvia::task<service::message::command::SubmitResult>(
        ruvia::context&,
        const service::message::command::SubmitRequest&
    )>
        submit;
};

struct EdgeControlPort final {
    std::function<ruvia::task<std::int64_t>(ruvia::context&, std::string_view, std::string_view)> queueSnapshot;
    std::function<ruvia::task<std::int64_t>(ruvia::web_worker_context&, std::string_view, std::string_view)>
        queueSnapshotFromWorker;
    std::function<ruvia::task<std::string>(ruvia::context&, std::string_view, std::string_view, std::string_view)>
        executeNodeOperation;
    std::function<ruvia::task<std::string>(ruvia::upgraded_context&, std::string_view, const service::message::serial_debug::Request&)>
        executeSerialOperation;
    std::function<ruvia::task<std::string>(ruvia::upgraded_context&, std::string_view, const service::message::terminal::Request&)>
        executeTerminalOperation;
    std::function<ruvia::task<void>(ruvia::context&)> scheduleFirmwareCleanup;
};

struct VpnControlPort final {
    std::function<ruvia::task<std::string>(ruvia::context&, std::string_view, std::string_view)> executeOperation;
    std::function<ruvia::task<std::string>(ruvia::web_worker_context&, std::string_view, std::string_view)>
        notifyFromWorker;
};

struct Gb28181ControlPort final {
    std::function<ruvia::task<std::string>(ruvia::context&, std::string_view, std::string_view)> executeOperation;
};

} // namespace service::common
