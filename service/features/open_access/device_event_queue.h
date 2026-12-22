#pragma once

#include <array>
#include <cstddef>
#include <map>
#include <span>
#include <string_view>
#include <vector>

#include "service/common/messaging/stream.h"

namespace service::access::delivery {

// 一轮每台设备至多取一条。只有结果已持久化（成功或已排期重试），才能推进该设备的队首。
class DeviceEventQueue final {
  public:
    static constexpr std::size_t kConcurrency = 4;

    void push(message::StreamMessage& event) {
        auto& lane = lanes_[event.get("device_id")];
        lane.events.push_back(&event);
        lane.needsRealtime |= event.get("event_type") == "device.data.reported";
    }

    [[nodiscard]] std::vector<std::string_view> devices(bool realtimeOnly = false) const {
        std::vector<std::string_view> result;
        result.reserve(lanes_.size());
        for (const auto& [id, lane] : lanes_) {
            if (!realtimeOnly || lane.needsRealtime) {
                result.push_back(id);
            }
        }
        return result;
    }

    [[nodiscard]] std::span<message::StreamMessage* const> heads() {
        std::size_t count = 0;
        for (auto& [id, lane] : lanes_) {
            heads_[count++] = lane.events[lane.next];
            if (count == kConcurrency) {
                break;
            }
        }
        return { heads_.data(), count };
    }

    // 未持久化时整个后缀留给 Redis 待处理恢复，其他设备不受影响。
    void finish(const message::StreamMessage& event, bool persisted) {
        const auto it = lanes_.find(event.get("device_id"));
        auto& lane = it->second;
        if (!persisted || ++lane.next == lane.events.size()) {
            lanes_.erase(it);
        }
    }

  private:
    struct Lane final {
        std::vector<message::StreamMessage*> events;
        std::size_t next{ 0 };
        bool needsRealtime{ false };
    };

    std::map<std::string_view, Lane> lanes_;
    std::array<message::StreamMessage*, kConcurrency> heads_{};
};

} // namespace service::access::delivery
