#pragma once

#include <concepts>
#include <cstdint>
#include <string>
#include <string_view>
#include <type_traits>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/http.h"
#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_gb28181.h"
#include "service/common/message_vpn.h"
#include "service/common/uuid.h"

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
    const auto& port = context.template worker_state<Port>();
    if (!port) {
        fail(kServiceUnavailableErrorCode, unavailableMessage, 503);
    }
    return port;
}

struct TelemetryPort final {
    ruvia::task<void> (*initializeDevice)(ruvia::context&, std::string_view, std::string_view){};
    ruvia::task<void> (*projectDevice)(ruvia::context&, std::string_view){};
    ruvia::task<void> (*projectProtocol)(ruvia::context&, std::string_view){};
    ruvia::task<void> (*eraseDevice)(ruvia::context&, std::string_view){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return initializeDevice != nullptr;
    }
};

struct AlertControlPort final {
    ruvia::task<void> (*refresh)(ruvia::context&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return refresh != nullptr;
    }
};

struct SyncControlPort final {
    ruvia::task<void> (*refresh)(ruvia::context&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return refresh != nullptr;
    }
};

struct AccessControlPort final {
    ruvia::task<void> (*refresh)(ruvia::context&){};
    ruvia::task<void> (*audit)(ruvia::context&, const service::message::access::AuditRequest&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return refresh != nullptr && audit != nullptr;
    }
};

struct CommandDispatchPort final {
    ruvia::task<service::message::command::SubmitResult> (*submit)(
        ruvia::context&,
        const service::message::command::SubmitRequest&
    ){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return submit != nullptr;
    }
};

inline constexpr std::string_view kEdgeSnapshotEvent = "edge.snapshot";

struct EdgeControlPort final {
    ruvia::task<std::string> (*stageSnapshot)(ruvia::db_transaction&, UuidV7State&, std::string_view, std::string_view, bool){};
    ruvia::task<std::uint64_t> (*queueSnapshot)(ruvia::context&, std::string_view){};
    ruvia::task<std::uint64_t> (*queueSnapshotFromWorker)(ruvia::web_worker_context&, std::string_view){};
    ruvia::task<void> (*executeNodeOperation)(ruvia::context&, service::message::edge::NodeOperation, std::string_view, std::string_view){};
    ruvia::task<std::string> (*executeSerialOperation)(ruvia::upgraded_context&, std::string_view, const service::message::serial_debug::Request&){};
    ruvia::task<std::string> (*executeTerminalOperation)(ruvia::upgraded_context&, std::string_view, const service::message::terminal::Request&){};
    ruvia::task<void> (*scheduleFirmwareCleanup)(ruvia::context&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return stageSnapshot && queueSnapshot && queueSnapshotFromWorker;
    }
};

// Stage in the writer's transaction; only the returned durable id crosses commit.
template <typename Context>
[[nodiscard]] inline ruvia::task<std::string> stageEdgeSnapshot(
    Context& context,
    ruvia::db_transaction& transaction,
    std::string_view nodeId,
    std::string_view userId,
    bool manual = false
) {
    const auto& port = requirePort<EdgeControlPort>(context, "Edge control port is not registered");
    return port.stageSnapshot(transaction, context.template worker_state<UuidV7State>(), nodeId, userId, manual);
}

template <typename Context>
[[nodiscard]] inline ruvia::task<std::uint64_t> queueEdgeSnapshot(Context& context, std::string_view eventId) {
    const auto& port = requirePort<EdgeControlPort>(context, "Edge control port is not registered");
    if constexpr (std::is_same_v<std::remove_cvref_t<Context>, ruvia::web_worker_context>) {
        return port.queueSnapshotFromWorker(context, eventId);
    } else {
        return port.queueSnapshot(connectionContext(context), eventId);
    }
}

struct VpnControlPort final {
    ruvia::task<void> (*queueEdgeConfig)(ruvia::context&, std::string_view, std::string_view){};
    ruvia::task<void> (*syncEdgeRoutes)(ruvia::context&, const service::message::vpn::EdgeRouteSync&){};
    ruvia::task<service::message::vpn::RuntimeStatus> (*reconcile)(ruvia::context&){};
    ruvia::task<service::message::vpn::RuntimeStatus> (*reconcileFromWorker)(ruvia::web_worker_context&){};
    ruvia::task<void> (*removePeer)(ruvia::context&, std::string_view){};
    ruvia::task<void> (*notifyEdgeCapability)(ruvia::web_worker_context&, const service::message::vpn::EdgeCapability&){};
    ruvia::task<void> (*notifyEdgeConfigResult)(ruvia::web_worker_context&, const service::message::vpn::EdgeConfigResult&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return queueEdgeConfig != nullptr;
    }
};

struct Gb28181ControlPort final {
    ruvia::task<service::message::gb28181::Health> (*health)(ruvia::context&){};
    ruvia::task<service::message::gb28181::DeviceList> (*devices)(ruvia::context&){};
    ruvia::task<service::message::gb28181::Action> (*streamResolve)(ruvia::context&, std::string_view){};
    ruvia::task<std::string> (*executeControl)(ruvia::context&, std::string_view, const service::message::gb28181::ControlRequest&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return health != nullptr;
    }
};

} // namespace service::common
