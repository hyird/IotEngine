#pragma once

#include <chrono>
#include <string>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/worker/identity.h"
#include "service/infra/worker/task_group.h"

namespace service::alert {

// 遥测由采集链路直接评估，离线复核由数据库截止时间唤醒；这里只消费设备配置变更。
class AlertRuntime final {
  public:
    AlertRuntime() = default;
    AlertRuntime(const AlertRuntime&) = delete;
    AlertRuntime& operator=(const AlertRuntime&) = delete;

    ~AlertRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    static constexpr std::string_view kMetadataGroup{ "iot-engine:alert-metadata" };
    static constexpr auto kFailureBackoff = std::chrono::milliseconds(250);

    ruvia::task<void> maintain(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::alert
