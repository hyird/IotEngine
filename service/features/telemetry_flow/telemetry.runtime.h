#pragma once

#include <memory>
#include <utility>

#include "service/features/telemetry_flow/dispatch.processor.h"
#include "service/infra/worker/task_group.h"

namespace service::telemetry {

class TelemetryIngestRuntime final {
  public:
    explicit TelemetryIngestRuntime(const access::delivery::BindingIndex& bindings) : dispatcher_(bindings) {}

    void bind(std::shared_ptr<const LiveEndpoints> endpoints) { dispatcher_.bind(std::move(endpoints)); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    Dispatcher dispatcher_;
    infra::WorkerTaskGroup<3> tasks_;
};

} // namespace service::telemetry
