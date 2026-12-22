#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.types.h"

namespace service::link {

class LinkTargetService final {
  public:
    static void validateConfiguration(
        std::string_view mode,
        std::string_view protocol,
        std::string_view ip,
        std::int64_t port,
        const ruvia::model_array<LinkTargetBody>& targets,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    );
    static LinkEndpointDto readEndpoint(const entities::LinkDetails& row, const entities::LinkRuntimeRecord& runtime);
    static std::string mqttPasswordAad(std::string_view linkId, std::string_view targetId);
    static std::map<std::string, std::string, std::less<>> extractStoredMqttPasswords(std::string_view endpointJson);
    static ruvia::model_boxed_array<LinkTargetDto> loadTargetsFromJson(const ruvia::json_value& parsed, const entities::LinkRuntimeRecord& runtime);
    static std::string serializeEndpoint(
        std::string_view mode,
        std::string_view ip,
        std::int64_t port,
        const ruvia::model_array<LinkTargetBody>& targets,
        std::string_view masterKey,
        std::string_view linkId,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    );

  private:
    static void appendTargets(
        std::string& result,
        const ruvia::model_array<LinkTargetBody>& targets,
        std::string_view masterKey,
        std::string_view linkId,
        const std::map<std::string, std::string, std::less<>>* existingPasswords
    );
};

} // namespace service::link
