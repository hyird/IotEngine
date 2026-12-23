#include <chrono>
#include <cstdint>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/common/security/secret_key.h"
#include "service/modules/link/target/target.service.h"

namespace {

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

service::link::LinkEndpointDto readEndpoint(std::string endpoint, std::string_view execution = "collector") {
    service::link::entities::LinkDetails row;
    row.set<"execution">(execution).set<"endpoint">(std::move(endpoint));
    return service::link::LinkTargetService::readEndpoint(row, {});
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

    const auto created = readEndpoint(createdJson);
    const auto& dtoTargets = *created.get<"targets">();
    require(dtoTargets.size() == 1 && dtoTargets[0].get<"mqtt">().has_value(), "masked target DTO missing MQTT config");
    require(dtoTargets[0].get<"mqtt">()->get<"clientId">().view() == "cid-1", "MQTT Client ID changed while saving or loading the target");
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
    const auto cleared = readEndpoint(clearedJson);
    const auto& clearedDtos = *cleared.get<"targets">();
    require(clearedDtos[0].get<"mqtt">()->get<"hasPassword">() == std::optional<bool>(false), "cleared MQTT DTO must report hasPassword=false");

    auto longPasswordTargets = omittedPasswordTargets.clone();
    const std::string longPassword(1024, 'x');
    longPasswordTargets[0].ensure<"mqtt">().set<"password">(longPassword);
    const auto longJson = LinkTargetService::serializeEndpoint("TCP Client", "", 0, parseTargets(ruvia::to_json(longPasswordTargets)), masterKey, linkId);
    const auto passwords = LinkTargetService::extractStoredMqttPasswords(longJson);
    require(service::common::decryptPersistedSecret(masterKey, LinkTargetService::mqttPasswordAad(linkId, "t1"), passwords.at("t1")) == longPassword, "ciphertext must not be checked against the plaintext size limit");
    const auto masked = readEndpoint(longJson);
    require(masked.get<"targets">()->front().get<"mqtt">()->get<"hasPassword">() == true, "long MQTT passwords must remain visible only as presence flags");
}

void verifyTargetHosts() {
    using namespace service::link;
    ruvia::model_array<LinkTargetBody> targets;
    auto& target = targets.emplace_back();
    target.set<"id">("broker").set<"name">("broker").set<"port">(1883);
    target.ensure<"mqtt">().set<"clientId">("collector");
    const auto accepts = [&](std::string_view protocol, std::string_view host) {
        target.set<"ip">(host);
        try {
            LinkTargetService::validateConfiguration("TCP Client", protocol, "", 0, targets);
            return true;
        } catch (const service::common::HttpError& error) {
            require(error.view().status().value() == 400 && error.view().code() == "15003", "invalid host returned an unexpected error");
            return false;
        }
    };
    for (const auto host : { "localhost", "broker-1.example.", "192.0.2.1", "2001:db8::1" }) {
        require(accepts("MQTT", host), "valid MQTT host rejected");
    }
    for (const auto host : { "broker..example", "-bad.example", "host-.", "bad_name", "999.10.0.1", "[::1]", "host:1883" }) {
        require(!accepts("MQTT", host), "malformed MQTT host accepted");
    }
    require(accepts("Modbus", "192.0.2.1") && !accepts("Modbus", "host.example") && !accepts("Modbus", "::1"), "non-MQTT targets must remain IPv4 only");
}

void verifyMqttSessionIdentity() {
    using namespace service::link;
    ruvia::model_array<LinkTargetBody> targets;
    const auto add = [&](std::string_view id, std::string_view host) {
        auto& target = targets.emplace_back();
        target.set<"id">(id).set<"name">(id).set<"ip">(host).set<"port">(1883);
        target.ensure<"mqtt">().set<"clientId">("Collector");
    };
    add("first", "broker.example");
    add("second", "BROKER.Example.");
    const auto rejects = [&](int status) {
        try {
            LinkTargetService::validateConfiguration("TCP Client", "MQTT", "", 0, targets);
        } catch (const service::common::HttpError& error) {
            return error.view().status().value() == status;
        }
        return false;
    };
    require(rejects(409), "case and trailing dot must not hide a duplicate MQTT broker");
    targets[0].set<"ip">("2001:db8::1");
    targets[1].set<"ip">("2001:0DB8:0:0:0:0:0:1");
    require(rejects(409), "equivalent IPv6 MQTT targets claimed the same session");
    targets[0].set<"ip">("192.0.2.1");
    targets[1].set<"ip">("::ffff:192.0.2.1");
    require(rejects(409), "IPv4-mapped MQTT targets claimed the same session");
    targets[1].set<"port">(1884);
    targets[1].ensure<"mqtt">().set<"clientId">(std::string_view("bad\0id", 6));
    require(rejects(400), "invalid MQTT Client ID must fail before saving");
}

void verifyEndpointShapes() {
    using namespace service::link;
    const auto submitted = ruvia::parse_json<ruvia::model_array<LinkTargetBody>>(
                               R"([{"id":"a","name":"line\n\"1\"","ip":"192.0.2.1","port":502},{"id":"b","name":"line\\2","ip":"192.0.2.2","port":503,"status":"disabled"}])"
    )
                               .value();
    const auto client = readEndpoint(LinkTargetService::serializeEndpoint("TCP Client", "", 0, submitted, {}, {}));
    const auto& targets = client.get<"targets">().value();
    require(targets.size() == 2 && targets[0].get<"status">()->view() == "enabled" && targets[1].get<"status">()->view() == "disabled", "target status defaults changed");
    require(targets[0].get<"name">()->view() == "line\n\"1\"" && targets[1].get<"name">()->view() == "line\\2", "target names must round-trip escapes");
    const auto outbound = readEndpoint(R"({"transport":"tcp","mode":"TCP Client","targets":[{"id":"a","name":"line","ip":"192.0.2.1","port":502,"status":"enabled"}]})");
    require(outbound.get<"ip">()->view().empty() && outbound.get<"port">() == 0 && outbound.get<"targets">()->front().get<"port">() == 502, "client without listener fields must retain its target address");
    const auto server = readEndpoint(LinkTargetService::serializeEndpoint("TCP Server", "0.0.0.0", 502, {}, {}, {}));
    require(server.get<"targets">()->empty() && server.get<"port">() == 502 && server.get<"ip">()->view() == "0.0.0.0", "listener must include its address and an empty target array");
    const auto serial = readEndpoint(R"({"transport":"serial","interface":"ttyS1","baud_rate":115200,"rs485":true})", "edge");
    require(serial.get<"baudRate">() == 115200 && serial.get<"rs485">() == true && serial.get<"dataBits">() == 8 && serial.get<"parity">()->view() == "none", "serial settings or defaults changed");
}

} // namespace

int main() {
    try {
        verifyMqttTargetPasswordEncryptionAndMasking();
        verifyTargetHosts();
        verifyMqttSessionIdentity();
        verifyEndpointShapes();
        std::cout << "link service tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "link service test failed: " << error.what() << '\n';
        return 1;
    }
}
