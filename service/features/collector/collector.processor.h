#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/worker_ref.h>

#include "service/features/collector/collector.types.h"
#include "service/infra/worker/wake.h"

namespace service::collector {

// 一个配置读取者发布完整版本。订阅与初读在同一临界区，不会漏掉启动中的变更。
class SnapshotStore final {
  public:
    explicit SnapshotStore(std::size_t count) : readers_(count) {}

    void setNotify(std::function<void()> notify) { notify_ = std::move(notify); }

    void publish(RuntimeSnapshot snapshot);
    [[nodiscard]] std::shared_ptr<const RuntimeSnapshot> current() const;
    using ApplySnapshot = std::function<void(const std::shared_ptr<const RuntimeSnapshot>&)>;
    [[nodiscard]] std::shared_ptr<const RuntimeSnapshot> subscribe(std::size_t index, ruvia::worker_ref worker, std::weak_ptr<infra::WakeLatch> wake, ApplySnapshot apply);
    void unsubscribe(std::size_t index);
    [[nodiscard]] std::shared_ptr<const RealtimeDeviceDefinition> realtimeDevice(std::string_view id) const;

  private:
    struct Reader {
        ruvia::worker_ref worker;
        std::weak_ptr<infra::WakeLatch> wake;
        ApplySnapshot apply;
    };

    mutable std::mutex mutex_;
    std::shared_ptr<const RuntimeSnapshot> current_;
    std::vector<Reader> readers_;
    std::function<void()> notify_;
};

} // namespace service::collector
