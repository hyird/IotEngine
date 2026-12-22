#pragma once

#include <cstddef>
#include <string>
#include <string_view>

#include "service/common/messaging/envelope.h"

namespace service::edge::dispatch {

inline constexpr std::string_view kGroup{ "iot-engine:edge-dispatch" };
inline constexpr std::string_view kNodeKind{ "node" };

inline std::string stream(std::size_t workerIndex, std::string_view instance) {
    return "iot:v2:edge:dispatch:" + std::string(instance) + ":" + std::to_string(workerIndex);
}

struct Event final {
    std::string kind;
    std::string nodeId;
};

inline Event eventFrom(const service::message::StreamMessage& message) {
    return {
        .kind = std::string(message.get("kind")),
        .nodeId = std::string(message.get("node_id")),
    };
}

} // namespace service::edge::dispatch

namespace service::edge::projector_stream {

inline constexpr std::string_view kIngressKind{ "ingress" };
inline constexpr std::string_view kMetadataKind{ "metadata" };
inline constexpr std::string_view kStreamPrefix{ "iot:v3:edge:projector:" };
inline constexpr std::string_view kLeasePrefix{ "iot:v3:edge:projector:lease:" };
inline constexpr std::string_view kStreamRegistry{ "iot:v3:edge:projector:streams" };
inline constexpr std::string_view kRecoveryDeadlines{ "iot:v3:edge:projector:deadlines" };

inline std::string stream(std::size_t workerIndex, std::string_view instance) {
    return std::string(kStreamPrefix) + std::string(instance) + ":" + std::to_string(workerIndex);
}

inline std::string leaseKey(std::size_t workerIndex, std::string_view instance) {
    return std::string(kLeasePrefix) + std::string(instance) + ":" +
        std::to_string(workerIndex);
}

inline std::string ownerToken(std::size_t workerIndex, std::string_view instance) {
    return std::string(instance) + ":" + std::to_string(workerIndex);
}

} // namespace service::edge::projector_stream
