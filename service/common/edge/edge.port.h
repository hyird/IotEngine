#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/edge/edge.message.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"

namespace service::common {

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

} // namespace service::common
