#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <utility>

#include "service/common/collector/collector.port.h"
#include "service/common/http/http.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.types.h"

namespace service::link {

class LinkTargetService final {
  public:
    // Client ID 视图由请求的 targets 持有，键为规范化的 Broker 主机和端口。
    using MqttClients = std::map<std::pair<std::string, std::int64_t>, std::string_view>;

    static service::common::Result<MqttClients> validateConfiguration(
        std::string_view mode,
        std::string_view protocol,
        std::string_view ip,
        std::int64_t port,
        const ruvia::model_array<LinkTargetBody>& targets,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    );
    static LinkEndpointDto readEndpoint(const entities::LinkDetails& row, const common::CollectorLink& runtime);
    static std::string mqttPasswordAad(std::string_view linkId, std::string_view targetId);
    static std::map<std::string, std::string, std::less<>> extractStoredMqttPasswords(std::string_view endpointJson);
    static std::string serializeEndpoint(
        std::string_view mode,
        std::string_view ip,
        std::int64_t port,
        const ruvia::model_array<LinkTargetBody>& targets,
        std::string_view masterKey,
        std::string_view linkId,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    );
};

} // namespace service::link
