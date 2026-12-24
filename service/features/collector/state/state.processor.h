#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/worker_ref.h>

#include "service/common/collector/collector.port.h"
#include "service/features/collector/tcp/tcp.types.h"

namespace service::collector {

// 每个进程一份。注册和注销均在所属 Worker 上执行；端口不借用 Worker 生命周期。
class Directory final {
  public:
    using Close = std::function<void(std::string_view)>;
    using Notify = std::function<void(std::string_view, std::string_view)>;

    explicit Directory(std::size_t count);
    Directory(const Directory&) = delete;
    Directory& operator=(const Directory&) = delete;

    TcpTargetClaims targets;

    [[nodiscard]] common::CollectorPort port() const;

    void setNotify(Notify notify) { notify_ = std::move(notify); }

    void registerWorker(std::size_t index, ruvia::worker_ref worker, Close close);
    void unregisterWorker(std::size_t index);
    void update(LinkState state);
    void eraseLink(std::size_t index, std::string_view linkId);

  private:
    friend class RouteRegistry;
    [[nodiscard]] bool owns(std::string_view deviceId, std::size_t index, std::string_view connectionId, std::uint64_t epoch) const;
    bool bind(const std::string& deviceId, std::size_t index, const std::string& connectionId, std::uint64_t epoch);
    void offline(std::string_view deviceId, std::size_t index, std::string_view connectionId, std::uint64_t epoch);
    void closed(std::size_t index, std::string_view connectionId);

    struct State;
    std::shared_ptr<State> state_;
    Notify notify_;
};

} // namespace service::collector
