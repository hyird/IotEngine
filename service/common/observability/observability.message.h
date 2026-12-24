#pragma once

#include <cstdint>

#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

namespace service::message::worker_metrics {

RUVIA_MODEL(
    ComponentHealth,
    RUVIA_REQUIRED_FIELD(state, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(detail, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(changed_at_ms, std::int64_t)
);

RUVIA_MODEL(
    AlertHealth,
    RUVIA_REQUIRED_FIELD(active, bool),
    RUVIA_REQUIRED_FIELD(detail, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(changed_at_ms, std::int64_t)
);

RUVIA_MODEL(
    WorkerHealth,
    RUVIA_REQUIRED_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("无效的 Worker 健康状态", "ready", "degraded", "not_ready")),
    RUVIA_REQUIRED_FIELD(components, ruvia::model_map<ComponentHealth>),
    RUVIA_OPTIONAL_FIELD(alerts, ruvia::model_map<AlertHealth>)
);

} // namespace service::message::worker_metrics
