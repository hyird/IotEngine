#include <chrono>
#include <cstdint>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/http/http.h"
#include "service/common/security/secret_key.h"
#include "service/modules/link/target/target.service.h"

namespace {

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

void verifyMqttTargetPasswordEncryptionAndMasking() {
    using service::link::LinkTargetService;
    constexpr std::string_view masterKey = "0123456789abcdef0123456789abcdef";
    constexpr std::string_view linkId = "00000000-0000-7000-8000-000000000020";

    const auto parseTargets = [](std::string_view json) {
        auto parsed = ruvia::parse_json<ruvia::model_array<service::link::LinkTargetBody>>(json);
        require(parsed.has_value(), "failed to parse LinkTargetBody array");
        return std::move(parsed).value();
    };

    const auto createdTargets = parseTargets(
        R"([{"id":"t1","name":"broker","ip":"broker.example.test","port":1883,"status":"enabled","mqtt":{"clientId":"cid-1","username":"mqtt-user","password":"broker-secret-password","keepAliveSeconds":45}}])"
    );
    const auto createdJson = LinkTargetService::serializeEndpoint("TCP Client", "", 0, createdTargets, masterKey, linkId);
    require(createdJson.find("broker-secret-password") == std::string::npos, "plaintext MQTT password leaked into serialized endpoint");
    const auto storedPasswords = LinkTargetService::extractStoredMqttPasswords(createdJson);
    const auto storedIt = storedPasswords.find("t1");
    require(storedIt != storedPasswords.end() && storedIt->second.starts_with("v1:"), "serialized endpoint did not encrypt MQTT password");
    require(service::common::decryptPersistedSecret(masterKey, LinkTargetService::mqttPasswordAad(linkId, "t1"), storedIt->second) == "broker-secret-password", "encrypted MQTT password failed round-trip decryption");

    const auto parsedEndpoint = ruvia::json_value::parse(createdJson).value();
    const auto dtoTargets = LinkTargetService::loadTargetsFromJson(parsedEndpoint, service::link::entities::LinkRuntimeRecord{});
    require(dtoTargets.size() == 1 && dtoTargets[0].get<"mqtt">().has_value(), "masked target DTO missing MQTT config");
    require(dtoTargets[0].get<"mqtt">()->get<"hasPassword">() == std::optional<bool>(true), "masked MQTT DTO must expose hasPassword=true");
    require(ruvia::to_json(dtoTargets[0]).find("v1:") == std::string::npos, "masked target DTO exposed encrypted secret");

    const auto omittedPasswordTargets = parseTargets(
        R"([{"id":"t1","name":"broker","ip":"broker.example.test","port":1883,"status":"enabled","mqtt":{"clientId":"cid-1","username":"mqtt-user","keepAliveSeconds":45}}])"
    );
    const auto preservedJson = LinkTargetService::serializeEndpoint("TCP Client", "", 0, omittedPasswordTargets, masterKey, linkId, &storedPasswords);
    const auto preservedPasswords = LinkTargetService::extractStoredMqttPasswords(preservedJson);
    require(preservedPasswords.at("t1") == storedIt->second, "omitting password on update must preserve existing ciphertext deterministically");

    const auto clearedPasswordTargets = parseTargets(
        R"([{"id":"t1","name":"broker","ip":"broker.example.test","port":1883,"status":"enabled","mqtt":{"clientId":"cid-1","username":"mqtt-user","password":null,"keepAliveSeconds":45}}])"
    );
    const auto clearedJson = LinkTargetService::serializeEndpoint("TCP Client", "", 0, clearedPasswordTargets, masterKey, linkId, &storedPasswords);
    require(LinkTargetService::extractStoredMqttPasswords(clearedJson).empty(), "null password must clear stored MQTT secret");
    const auto clearedDtos = LinkTargetService::loadTargetsFromJson(ruvia::json_value::parse(clearedJson).value(), service::link::entities::LinkRuntimeRecord{});
    require(clearedDtos[0].get<"mqtt">()->get<"hasPassword">() == std::optional<bool>(false), "cleared MQTT DTO must report hasPassword=false");
}

} // namespace

int main() {
    try {
        verifyMqttTargetPasswordEncryptionAndMasking();
        std::cout << "link service tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "link service test failed: " << error.what() << '\n';
        return 1;
    }
}
