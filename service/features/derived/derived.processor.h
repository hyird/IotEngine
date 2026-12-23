#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/derived/derived.entity.h"
#include "service/features/derived/derived.types.h"

namespace service::derived {

// 一台设备的派生窗口，由归属 Worker 独占推进。
class Checkpoint final {
  public:
    void restore(std::string_view json);
    [[nodiscard]] std::string encode() const;

    [[nodiscard]] bool active() const noexcept { return static_cast<bool>(program_); }

    [[nodiscard]] std::optional<std::int64_t> deadline() const noexcept { return due_; }

    // 单一来源的派生值并入 input；多来源的派生值作为独立样本返回。
    [[nodiscard]] std::optional<message::ParsedDeviceMessage> advance(message::ParsedDeviceMessage& input);
    // 没有新样本但窗口已到期：推进到 deadline，有输出变化时返回派生样本。
    [[nodiscard]] std::optional<message::ParsedDeviceMessage> expire();

    [[nodiscard]] const persistence::Trigger& trigger() const { return trigger_.value(); }

  private:
    std::shared_ptr<const DeviceCalculation> program_;
    std::optional<persistence::Trigger> trigger_;
    State state_;
    std::optional<std::int64_t> due_;
};

class DerivedPointProcessor final {
  public:
    // 只投影按依赖排序的强类型定义和不透明标识，不携带协议连接配置；没有派生点时返回空。
    [[nodiscard]] static std::string project(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources = {}, std::string_view snapshotDigest = {});
    [[nodiscard]] static std::string identity(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources = {}, std::string_view snapshotDigest = {});
};
} // namespace service::derived
