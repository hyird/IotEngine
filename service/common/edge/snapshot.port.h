#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <type_traits>

#include <ruvia/context.h>
#include <ruvia/db_statement_runner.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"

namespace service::common {

inline constexpr std::string_view kEdgeSnapshotEvent = "edge.snapshot";

struct EdgeSnapshotPort final {
    ruvia::task<std::string> (*stageSnapshot)(ruvia::db_statement_runner, UuidV7State&, std::string_view, std::string_view, bool){};
    ruvia::task<std::uint64_t> (*queueSnapshot)(ruvia::context&, std::string_view){};
    ruvia::task<std::uint64_t> (*queueSnapshotFromWorker)(ruvia::web_worker_context&, std::string_view){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return stageSnapshot && queueSnapshot && queueSnapshotFromWorker;
    }
};

// Configuration writes stage in their transaction; a manual sync only inserts the request.
template <typename Context, typename Database>
[[nodiscard]] inline ruvia::task<std::string> stageEdgeSnapshot(
    Context& context,
    Database&& database,
    std::string_view nodeId,
    std::string_view userId,
    bool manual = false
) {
    const auto& port = requirePort<EdgeSnapshotPort>(context, "Edge snapshot port is not registered");
    return port.stageSnapshot(ruvia::db_statement_runner(database), context.template worker_state<UuidV7State>(), nodeId, userId, manual);
}

template <typename Context>
[[nodiscard]] inline ruvia::task<std::uint64_t> queueEdgeSnapshot(Context& context, std::string_view eventId) {
    const auto& port = requirePort<EdgeSnapshotPort>(context, "Edge snapshot port is not registered");
    if constexpr (std::is_same_v<std::remove_cvref_t<Context>, ruvia::web_worker_context>) {
        return port.queueSnapshotFromWorker(context, eventId);
    } else {
        return port.queueSnapshot(connectionContext(context), eventId);
    }
}

} // namespace service::common
