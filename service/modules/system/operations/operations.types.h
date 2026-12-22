#pragma once

#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

#include "service/common/observability/observability.message.h"

namespace service::system {

RUVIA_MODEL(OperationsLiveness, RUVIA_REQUIRED_FIELD(status, ruvia::model_string));

RUVIA_MODEL(
    OperationsReadiness,
    RUVIA_REQUIRED_FIELD(status, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(components, ruvia::model_map<service::message::worker_metrics::ComponentHealth>),
    RUVIA_REQUIRED_FIELD(alerts, ruvia::model_map<service::message::worker_metrics::AlertHealth>),
    RUVIA_REQUIRED_FIELD(workers, ruvia::model_map<service::message::worker_metrics::WorkerHealth>)
);

} // namespace service::system
