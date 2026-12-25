#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

#include <ruvia/event_loop_ref.h>
#include <ruvia/operation_options.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>

#include "service/common/types/uuid.h"
#include "service/features/gb28181/device/device.protocol.h"
#include "service/features/gb28181/directory.h"
#include "service/features/gb28181/gb28181.config.h"
#include "service/features/gb28181/media/media.runtime.h"
#include "service/features/gb28181/media/media.transport.h"
#include "service/features/gb28181/projection/projection_queue.h"
#include "service/features/gb28181/sip/sip.transport.h"
#include "service/infra/worker/wake.h"

namespace service::gb28181 {

// One accepting Worker owns sockets, timers, SDK callbacks and PG projections.
class CollectorRuntime final {
  public:
    CollectorRuntime(ruvia::event_loop_ref loop, common::UuidV7State& uuidState, Config config, std::size_t index, std::shared_ptr<Directory> directory, ruvia::web_worker_context& context);
    CollectorRuntime(const CollectorRuntime&) = delete;
    CollectorRuntime& operator=(const CollectorRuntime&) = delete;
    ~CollectorRuntime();

    [[nodiscard]] ruvia::task<void> initialize();
    [[nodiscard]] ruvia::task<void> shutdown();

  private:
    static constexpr std::size_t kProjectionBarrierCapacity = 1024;
    common::UuidV7State& uuidState_;
    Config config_;
    ruvia::event_loop_ref loop_;
    ruvia::worker_ref worker_;
    const std::size_t index_;
    std::shared_ptr<Directory> directory_;
    ruvia::web_worker_context& context_;
    std::shared_ptr<Controls> controls_ = std::make_shared<Controls>();
    ruvia::task_group scope_;
    ruvia::task_group projectionScope_;
    device::DeviceRegistry devices_;
    media::StreamRegistry streams_;
    std::shared_ptr<media::ZlmSdk> sdk_;
    std::shared_ptr<sip::SipServer> sip_;
    bool started_{};
    bool stopping_{};
    static constexpr std::size_t kProjectionConcurrency = 8;
    ProjectionQueue projectionQueue_{ kProjectionBarrierCapacity, kProjectionConcurrency };
    infra::WakeLatch projectionWake_{ worker_ };
    std::optional<infra::WakeLatch> drainWake_;
    std::uint64_t lastSipBarrierSequence_{};

    void enqueueBarrier(ProjectionCompletion completion, std::uint64_t after);
    [[nodiscard]] ruvia::task<bool> waitForProjection(std::uint64_t after, ruvia::operation_options options);
    [[nodiscard]] ruvia::task<void> projectionLoop();
    [[nodiscard]] ruvia::task<void> project(ProjectionQueue::Write write);
    [[nodiscard]] ruvia::task<void> controlLoop();
    [[nodiscard]] ruvia::task<void> runControl(Controls::Item item);
    [[nodiscard]] message::gb28181::ControlResult execute(Command& command, sip::SipServer::Control& control);
    void enqueueDeviceProjection(const device::Device& device, device::DeviceChange change);
    void enqueueStreamProjection(const media::StreamStatus& stream);
    void registerSdkRoute();
    void requireCurrentLoop() const;
};

} // namespace service::gb28181
