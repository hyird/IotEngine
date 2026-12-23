#pragma once

#include <memory>
#include <utility>

#include "service/features/telemetry_flow/fanout.processor.h"
#include "service/features/telemetry_flow/owner.processor.h"
#include "service/infra/worker/task_group.h"

namespace service::telemetry {

class TelemetryRuntime final {
  public:
    TelemetryRuntime(std::shared_ptr<Inbox> inbox, observability::RuntimeDiagnostics& diagnostics) : owner_(std::move(inbox), fanout_, diagnostics) {}

    void bind(std::shared_ptr<const LiveEndpoints> endpoints) { fanout_.bind(std::move(endpoints)); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    Fanout fanout_;
    Owner owner_;
    infra::WorkerTaskGroup<3> tasks_;
};

} // namespace service::telemetry
