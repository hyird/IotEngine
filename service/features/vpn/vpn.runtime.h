#pragma once

#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/common/worker/identity.h"
#include "service/features/vpn/vpn.processor.h"
#include "service/utils/log.h"
#include "service/utils/worker_task.h"

namespace service::vpn {

// The service outlives this Worker-local driver. Operations use the service
// directly, including when background synchronization is disabled.
class VpnHubRuntime final {
  public:
    explicit VpnHubRuntime(VpnHubService& service) : service_(service) {}

    VpnHubRuntime(const VpnHubRuntime&) = delete;
    VpnHubRuntime& operator=(const VpnHubRuntime&) = delete;

    ~VpnHubRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop() noexcept;

  private:
    ruvia::task<void> watch(ruvia::web_worker_context& context, service::utils::WorkerReady& startup, ruvia::stop_token stop);

    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop);

    VpnHubService& service_;
    std::optional<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
};

} // namespace service::vpn
