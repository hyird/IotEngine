#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/derived/derived.entity.h"
#include "service/features/derived/derived.types.h"

namespace service::derived {

// Per-partition state. A speculative copy shares only the immutable program
// and trigger; failed delivery never advances the committed windows.
class Checkpoint final {
  public:
    void restore(std::string_view json);
    [[nodiscard]] std::string encode() const;

    [[nodiscard]] bool active() const noexcept { return static_cast<bool>(program_); }

    [[nodiscard]] std::optional<std::int64_t> deadline() const noexcept { return due_; }

    [[nodiscard]] std::optional<message::ParsedDeviceMessage> advance(message::ParsedDeviceMessage& input);
    [[nodiscard]] static message::ParsedDeviceMessage expiry(const persistence::Trigger& trigger, std::int64_t due);

    [[nodiscard]] const std::shared_ptr<const persistence::Trigger>& trigger() const noexcept { return trigger_; }

  private:
    std::shared_ptr<const DeviceCalculation> program_;
    std::shared_ptr<const persistence::Trigger> trigger_;
    State state_;
    std::optional<std::int64_t> due_;
};

class DerivedPointProcessor final {
  public:
    // 原文不是 JSON 或没有派生点时返回空；派生点定义错误抛出 std::invalid_argument。
    [[nodiscard]] static std::optional<DeviceCalculation> prepare(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources = {}, std::string_view snapshotDigest = {});

    // Only typed, topologically ordered definitions and an opaque identity cross the journal.
    [[nodiscard]] static std::string project(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources = {}, std::string_view snapshotDigest = {}, std::shared_ptr<const DeviceCalculation>* prepared = nullptr);
    [[nodiscard]] static std::string identity(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources = {}, std::string_view snapshotDigest = {});
    [[nodiscard]] static bool matches(const message::ParsedDeviceMessage& expiry, std::string_view identity);

    // Immutable journal inputs are ordered by event time and record ID by the caller.
    // Rebuild from an empty state, including deadlines between observations, so an
    // out-of-order input repairs all later affected expressions and windows.
    static std::vector<message::ParsedDeviceMessage> replayHistory(const DeviceCalculation& device, const std::vector<message::ParsedDeviceMessage>& inputs, State* persisted = nullptr, const message::ParsedDeviceMessage* preceding = nullptr);
};
} // namespace service::derived
