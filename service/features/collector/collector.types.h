#pragma once
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/telemetry/parsed.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/collector/collector.entity.h"

namespace service::collector {

enum class ProtocolCapability : std::uint32_t {
    TcpServer = 1U << 0U,
    TcpClient = 1U << 1U,
    Registration = 1U << 2U,
    Heartbeat = 1U << 3U,
    Polling = 1U << 4U,
    Discovery = 1U << 5U,
    Commands = 1U << 6U,
    UnsolicitedReports = 1U << 7U,
};

class ProtocolCapabilities final {
  public:
    constexpr ProtocolCapabilities() = default;

    constexpr explicit ProtocolCapabilities(std::uint32_t bits) : bits_(bits) {}

    [[nodiscard]] constexpr bool has(ProtocolCapability capability) const noexcept {
        return (bits_ & static_cast<std::uint32_t>(capability)) != 0;
    }

    [[nodiscard]] constexpr std::uint32_t bits() const noexcept { return bits_; }

  private:
    std::uint32_t bits_ = 0;
};

[[nodiscard]] constexpr ProtocolCapabilities operator|(ProtocolCapability left, ProtocolCapability right) noexcept {
    return ProtocolCapabilities(static_cast<std::uint32_t>(left) | static_cast<std::uint32_t>(right));
}

[[nodiscard]] constexpr ProtocolCapabilities operator|(ProtocolCapabilities left, ProtocolCapability right) noexcept {
    return ProtocolCapabilities(left.bits() | static_cast<std::uint32_t>(right));
}

enum class ProtocolActionKind {
    Send,
    Close,
    BindDevice,
    ObserveParsed,
    DiscardCollection,
    FinishAcquisition,
    PublishParsed,
    CompleteCommand,
    FailCommand,
    ScheduleDeadline,
    CancelDeadline,
};

// 协议能力描述不持有连接、任务或其他可变运行状态。
enum class CommandLayout { WritableElements,
                           CompleteFunction,
                           WritableMessage };
enum class CommandTransport { Raw,
                              DeviceConfigured };
enum class ResponseTracking { EverySend,
                              CommandsOnly };
enum class PacketAttribution { Connection,
                               ParsedFrame };

struct ProtocolDefinition {
    std::string_view name;
    ProtocolCapabilities capabilities;
    CommandLayout commandLayout;
    CommandTransport commandTransport;
    ResponseTracking responseTracking;
    PacketAttribution packetAttribution;

    void validateLink(const LinkDefinition& link) const;
};

// 首次请求才消耗发送资格。预读不代表已写，回读、查询续帧只能跟在已准入的请求之后。
enum class CommandStep { Request,
                         Prepare,
                         Continuation };

struct ProtocolAction {
    ProtocolActionKind kind = ProtocolActionKind::PublishParsed;
    std::string connectionId;
    std::string deviceId;
    std::string deviceCode;
    std::string commandId;
    std::string reason;
    std::uint64_t deadlineToken = 0;
    std::chrono::milliseconds deadlineAfter{ 0 };
    // 轮询相位在协议生成动作时已确定；应答超时则从实际发送后开始。
    std::optional<std::chrono::steady_clock::time_point> pollAt;
    std::vector<std::uint8_t> bytes;
    std::uint64_t publicationToken = 0;
    message::ParsedDeviceMessage parsed;
    std::optional<bool> responseSuccess;
    std::string acquisitionId;
    std::string replyToPacketId;
    bool acquisitionSummary = false;
    CommandStep commandStep = CommandStep::Request;
};

struct ProtocolInput {
    std::string_view messageId;
    std::string_view linkId;
    std::string_view connectionId;
    std::string_view remoteAddress;
    std::int64_t receivedAtMs = 0;
    std::span<const std::uint8_t> bytes;
};

struct CommandElementValue {
    std::string elementId;
    std::string value;
};

struct ProtocolCommand {
    std::string id;
    std::string deviceId;
    std::string deviceCode;
    std::string transport;
    std::string kind;
    std::string protocol;
    std::vector<std::uint8_t> payload;
    std::vector<std::uint8_t> readbackPayload;
    std::vector<std::uint8_t> expectedReadbackData;
    std::string expectedValue;
    std::vector<CommandElementValue> elements;
    std::string mqttMessageId;
    bool highPriority = true;
    bool expectsResponse = true;
    std::chrono::milliseconds timeout{ 3000 };
};

struct EgressLogContext {
    std::string acquisitionId;
    std::string replyToPacketId;
    std::string operation;
    std::string protocol;
    std::string linkId;
    std::string deviceId;
    std::string deviceCode;
    std::string connectionId;
    std::string remoteAddress;
    std::string messageId;
    std::string causationId;
    std::vector<std::uint8_t> debugPayload;
    std::int64_t debugTime = 0;
    bool awaitResponse = false;
    std::uint64_t sessionEpoch = 0;
};

using RealtimePointDefinition = service::message::realtime::Point;
using RealtimeDeviceDefinition = service::message::realtime::Device;

namespace mqtt {
class TargetRules;
}

[[nodiscard]] std::string executionVersion(const DeviceDefinition& device);

inline bool sameEndpoint(const LinkTargetDefinition& before, const LinkTargetDefinition& after) noexcept {
    return before.ip == after.ip && before.port == after.port && before.mqttConfig == after.mqttConfig;
}

struct RuntimeSnapshot {
    struct DeviceIndex {
        std::size_t position;
        std::string executionVersion;
    };

    std::vector<LinkDefinition> links;
    std::vector<DeviceDefinition> devices;
    std::vector<RealtimeDeviceDefinition> realtimeDevices;
    std::map<std::string, std::size_t, std::less<>> linkIndexes;
    std::map<std::string, DeviceIndex, std::less<>> deviceIndexes;
    std::map<std::string, std::size_t, std::less<>> realtimeDeviceIndexes;
    using Targets = std::map<std::string, std::vector<std::size_t>, std::less<>>;
    std::map<std::string, Targets, std::less<>> devicesByLink;
    using MqttTargets = std::map<std::string, std::shared_ptr<const mqtt::TargetRules>, std::less<>>;
    std::map<std::string, MqttTargets, std::less<>> mqttTargets;
    std::map<std::string, message::CalculationPlan, std::less<>> plans;
    std::set<std::string, std::less<>> debugLinks;
    std::size_t indexedLinkCount{ 0 };
    std::size_t indexedDeviceCount{ 0 };
    std::size_t indexedRealtimeCount{ 0 };

    void buildIndexes() {
        linkIndexes.clear();
        deviceIndexes.clear();
        realtimeDeviceIndexes.clear();
        devicesByLink.clear();
        mqttTargets.clear();
        debugLinks.clear();
        for (std::size_t index = 0; index < links.size(); ++index) {
            const auto& link = links[index];
            linkIndexes.insert_or_assign(link.id, index);
            if (link.debugEnabled) {
                debugLinks.insert(link.id);
            }
        }
        for (std::size_t index = 0; index < devices.size(); ++index) {
            const auto& device = devices[index];
            deviceIndexes.insert_or_assign(device.id, DeviceIndex{ index, executionVersion(device) });
            devicesByLink[device.linkId][device.targetId].push_back(index);
            if (device.debugEnabled) {
                debugLinks.insert(device.linkId);
            }
        }
        for (std::size_t index = 0; index < realtimeDevices.size(); ++index) {
            realtimeDeviceIndexes.insert_or_assign(realtimeDevices[index].id, index);
        }
        indexedLinkCount = links.size();
        indexedDeviceCount = devices.size();
        indexedRealtimeCount = realtimeDevices.size();
    }

    // 接入、重连、刷新均只访问本目标；下标在候选快照移动后仍有效。
    template <typename Visit>
    void visitDevices(std::string_view linkId, std::string_view target, Visit visit) const {
        if (indexedDeviceCount != devices.size()) {
            for (const auto& device : devices) {
                if (device.linkId == linkId && (target.empty() || device.targetId == target)) {
                    visit(device);
                }
            }
            return;
        }
        const auto link = devicesByLink.find(linkId);
        if (link == devicesByLink.end()) {
            return;
        }
        const auto group = link->second.find(target);
        if (group != link->second.end()) {
            for (const auto index : group->second) {
                visit(devices[index]);
            }
        }
    }

    [[nodiscard]] const LinkDefinition* findLink(std::string_view linkId) const noexcept {
        if (indexedLinkCount == links.size() && (!links.empty() || linkIndexes.empty())) {
            const auto current = linkIndexes.find(linkId);
            if (current != linkIndexes.end() && current->second < links.size() && links[current->second].id == linkId) {
                return &links[current->second];
            }
            return nullptr;
        }
        for (const auto& link : links) {
            if (link.id == linkId) {
                return &link;
            }
        }
        return nullptr;
    }

    [[nodiscard]] const DeviceDefinition* findDevice(std::string_view deviceId) const noexcept {
        if (indexedDeviceCount == devices.size() && (!devices.empty() || deviceIndexes.empty())) {
            const auto current = deviceIndexes.find(deviceId);
            if (current != deviceIndexes.end() && current->second.position < devices.size() && devices[current->second.position].id == deviceId) {
                return &devices[current->second.position];
            }
            return nullptr;
        }
        for (const auto& device : devices) {
            if (device.id == deviceId) {
                return &device;
            }
        }
        return nullptr;
    }

    void bindPlan(message::ParsedDeviceMessage& sample) const {
        if (const auto plan = plans.find(sample.deviceId); plan != plans.end()) {
            sample.plan = plan->second;
        }
    }

    [[nodiscard]] const RealtimeDeviceDefinition* findRealtimeDevice(std::string_view deviceId) const noexcept {
        if (indexedRealtimeCount == realtimeDevices.size() && (!realtimeDevices.empty() || realtimeDeviceIndexes.empty())) {
            const auto current = realtimeDeviceIndexes.find(deviceId);
            if (current != realtimeDeviceIndexes.end() && current->second < realtimeDevices.size() && realtimeDevices[current->second].id == deviceId) {
                return &realtimeDevices[current->second];
            }
            return nullptr;
        }
        for (const auto& device : realtimeDevices) {
            if (device.id == deviceId) {
                return &device;
            }
        }
        return nullptr;
    }

    [[nodiscard]] bool isDebugLink(std::string_view linkId) const noexcept {
        if (indexedLinkCount == links.size() && indexedDeviceCount == devices.size()) {
            return debugLinks.contains(linkId);
        }
        for (const auto& link : links) {
            if (link.id == linkId && link.debugEnabled) {
                return true;
            }
        }
        for (const auto& device : devices) {
            if (device.linkId == linkId && device.debugEnabled) {
                return true;
            }
        }
        return false;
    }
};

[[nodiscard]] std::shared_ptr<const RuntimeSnapshot> makeRuntimeSnapshot(RuntimeSnapshot snapshot);

using ClientTargetKey = std::pair<std::string, std::string>;

struct RuntimeReconcilePlan {
    std::set<std::string, std::less<>> affectedLinks;
    std::set<std::string, std::less<>> restartLinks;
    std::set<ClientTargetKey> refreshClientSessions;
    std::set<ClientTargetKey> restartClientTargets;
};

} // namespace service::collector

namespace service::collector::command {

struct ResolvedElement {
    const ElementDefinition* definition = nullptr;
    std::string value;
};

struct ResolvedCommand {
    std::string functionCode;
    std::vector<ResolvedElement> elements;
};

} // namespace service::collector::command
