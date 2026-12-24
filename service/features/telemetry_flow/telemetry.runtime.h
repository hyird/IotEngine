#pragma once

#include <cstddef>
#include <memory>
#include <utility>

#include "service/features/telemetry_flow/fanout.processor.h"
#include "service/features/telemetry_flow/owner.processor.h"
#include "service/infra/worker/task_group.h"

namespace service::telemetry {

class TelemetryRuntime final {
  public:
    TelemetryRuntime(observability::RuntimeDiagnostics& diagnostics, Policies& policies) : policies_(policies), owner_(fanout_, diagnostics, policies) {}

    void bind(std::shared_ptr<const LiveEndpoints> endpoints) { fanout_.bind(std::move(endpoints)); }

    void restore(Recovery recovery) { owner_.restore(std::move(recovery)); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    Policies& policies_;
    Fanout fanout_;
    Owner owner_;
    infra::WorkerTaskGroup<3 + Policies::kSources> tasks_;
};

} // namespace service::telemetry
