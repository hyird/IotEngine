#pragma once

#include <cstddef>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/messaging/redis_scope.h"

namespace service::message::live {

// Durable runtime-config relay only. UI business changes use topic channels;
// notifications never replace the authorized database/Redis snapshot.
inline constexpr std::string_view kChanges{ "iot:live:changes" };
inline constexpr std::string_view kChangesCapacity{ "100000" };
inline constexpr std::string_view kTopicField{ "topic" };
inline constexpr std::string_view kAuthRevoked{ "auth.revoked" };
// Larger batches are published scope-wide instead of carrying every id.
inline constexpr std::size_t kMaximumIds = 1000;

// Entity kinds published on independent Pub/Sub channels.
// device/device.state/device.realtime/device.history → device ids
// (device.realtime: latest values; device.history: persisted history rows);
// device-group → group ids;
// link → link ids; protocol → protocol config ids; edge, edge-dtu, edge-logs →
// edge node ids; edge-group → edge node group ids; alert → alert record ids;
// alert-rule → alert rule ids; command → command operation ids; packet-debug →
// device and link ids; gb28181 → GB28181 device ids; vpn → VPN network ids;
// sync → sync rule ids; delivery-target → whole scope, telemetry owners reload
// which devices are subscribed.
namespace topic {
inline constexpr std::string_view kDevice{ "device" };
inline constexpr std::string_view kDeviceGroup{ "device-group" };
inline constexpr std::string_view kDeviceState{ "device.state" };
inline constexpr std::string_view kDeviceRealtime{ "device.realtime" };
inline constexpr std::string_view kDeviceHistory{ "device.history" };
inline constexpr std::string_view kLink{ "link" };
inline constexpr std::string_view kProtocol{ "protocol" };
inline constexpr std::string_view kEdge{ "edge" };
inline constexpr std::string_view kEdgeGroup{ "edge-group" };
inline constexpr std::string_view kEdgeDtu{ "edge-dtu" };
inline constexpr std::string_view kEdgeIo{ "edge-io" };
inline constexpr std::string_view kEdgeLogs{ "edge-logs" };
inline constexpr std::string_view kAlert{ "alert" };
inline constexpr std::string_view kAlertRule{ "alert-rule" };
inline constexpr std::string_view kAccess{ "access" };
inline constexpr std::string_view kVpn{ "vpn" };
inline constexpr std::string_view kGb28181{ "gb28181" };
inline constexpr std::string_view kCommand{ "command" };
inline constexpr std::string_view kPacketDebug{ "packet-debug" };
inline constexpr std::string_view kAuth{ "auth" };
inline constexpr std::string_view kRuntimeConfig{ "runtime-config" };
inline constexpr std::string_view kSync{ "sync" };
inline constexpr std::string_view kDeliveryTarget{ "delivery-target" };
} // namespace topic

inline std::string joinIds(std::span<const std::string> ids) {
    if (ids.size() > kMaximumIds) {
        return {};
    }
    std::string joined;
    for (const auto& id : ids) {
        if (id.empty()) {
            continue;
        }
        if (!joined.empty()) {
            joined.push_back(',');
        }
        joined += id;
    }
    return joined;
}

inline std::vector<std::string_view> splitIds(std::string_view ids) {
    std::vector<std::string_view> result;
    while (!ids.empty()) {
        const auto separator = ids.find(',');
        const auto id = ids.substr(0, separator);
        if (!id.empty()) {
            result.push_back(id);
        }
        if (separator == std::string_view::npos) {
            break;
        }
        ids.remove_prefix(separator + 1);
    }
    return result;
}

inline std::string channel(const RedisChannelScope& scope, std::string_view topic) {
    return scope.name({ "live:topic:", topic });
}

// Coalesced notifications owned by one live connection, with no I/O or shared
// runtime state. An empty id list marks a whole-scope change.
struct ChangeSet final {
    using Ids = std::set<std::string, std::less<>>;
    std::map<std::string, std::optional<Ids>, std::less<>> topics;
    bool recovered = false;

    [[nodiscard]] bool empty() const noexcept { return topics.empty() && !recovered; }

    [[nodiscard]] const std::optional<Ids>* find(std::string_view topic) const {
        const auto found = topics.find(topic);
        return found == topics.end() ? nullptr : &found->second;
    }

    void add(std::string_view topic, std::string_view ids) {
        auto [entry, inserted] = topics.try_emplace(std::string(topic), Ids{});
        if (!entry->second) {
            return;
        }
        const auto split = splitIds(ids);
        if (split.empty()) {
            entry->second.reset();
            return;
        }
        for (const auto id : split) {
            entry->second->emplace(id);
        }
        if (entry->second->size() > kMaximumIds) {
            entry->second.reset();
        }
    }
};

inline std::string sessionKey(std::string_view sessionId) {
    return "iot:live:session:" + std::string(sessionId);
}

inline std::string sessionChannel(const RedisChannelScope& scope, std::string_view sessionId) {
    return scope.name({ "live:session:", sessionId });
}

inline std::string sessionChannelPattern(const RedisChannelScope& scope) {
    return scope.name({ "live:session:*" });
}

inline std::string authRevokeChannel(const RedisChannelScope& scope) {
    return scope.name({ "auth:revoke" });
}

inline std::vector<std::string> allTopicChannels(const RedisChannelScope& scope) {
    static constexpr std::array<std::string_view, 23> kTopics{
        topic::kDevice,
        topic::kDeviceGroup,
        topic::kDeviceState,
        topic::kDeviceRealtime,
        topic::kDeviceHistory,
        topic::kLink,
        topic::kProtocol,
        topic::kEdge,
        topic::kEdgeGroup,
        topic::kEdgeDtu,
        topic::kEdgeIo,
        topic::kEdgeLogs,
        topic::kAlert,
        topic::kAlertRule,
        topic::kAccess,
        topic::kVpn,
        topic::kGb28181,
        topic::kCommand,
        topic::kPacketDebug,
        topic::kAuth,
        topic::kRuntimeConfig,
        topic::kSync,
        topic::kDeliveryTarget,
    };
    std::vector<std::string> channels;
    channels.reserve(kTopics.size());
    for (const auto name : kTopics) {
        channels.push_back(channel(scope, name));
    }
    return channels;
}

struct AuthRevokeEvent final {
    std::string_view kind;
    std::string_view targetId;

    // Legacy user notifications identify candidates for a DB recheck only.
    [[nodiscard]] bool matches(std::string_view userId, std::string_view sessionId) const noexcept {
        return kind == "all" ||
            (kind == "session" && !sessionId.empty() && sessionId == targetId) ||
            (kind == "user" && !userId.empty() && userId == targetId);
    }
};

inline std::string encodeAuthRevoke(std::string_view kind, std::string_view targetId = {}) {
    if (targetId.empty()) {
        return std::string(kind);
    }
    std::string encoded;
    encoded.reserve(kind.size() + targetId.size() + 1);
    encoded.append(kind).push_back(':');
    encoded.append(targetId);
    return encoded;
}

inline AuthRevokeEvent decodeAuthRevoke(std::string_view payload) noexcept {
    const auto separator = payload.find(':');
    if (separator == std::string_view::npos) {
        return { payload, {} };
    }
    return { payload.substr(0, separator), payload.substr(separator + 1) };
}

} // namespace service::message::live
