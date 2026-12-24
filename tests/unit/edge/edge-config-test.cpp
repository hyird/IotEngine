#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/features/edge/config_snapshot/config_snapshot.protocol.h"
#include "service/features/edge/config_snapshot/revision.processor.h"
#include "service/features/edge/edge.protocol.h"

#include "tests/fixtures/database/database.fixture.h"

namespace {

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

void testPacketBytesRejectInvalidHex() {
    const auto bytes =
        service::edge::protocol::packetBytes("HEX", "01 0a FF", "heartbeat_payload");
    require(bytes == std::vector<std::uint8_t>{ 0x01, 0x0a, 0xff }, "edge config HEX packet changed valid bytes");

    bool rejectedBadDigit = false;
    try {
        (void)service::edge::protocol::packetBytes("HEX", "0G", "heartbeat_payload");
    } catch (const std::runtime_error& error) {
        rejectedBadDigit =
            std::string_view(error.what()).find("invalid edge config hex: heartbeat_payload") !=
            std::string_view::npos;
    }
    require(rejectedBadDigit, "edge config accepted a HEX packet with a bad digit");

    bool rejectedOddNibble = false;
    try {
        (void)service::edge::protocol::packetBytes("HEX", "ABC", "heartbeat_payload");
    } catch (const std::runtime_error& error) {
        rejectedOddNibble =
            std::string_view(error.what()).find("invalid edge config hex: heartbeat_payload") !=
            std::string_view::npos;
    }
    require(rejectedOddNibble, "edge config accepted a HEX packet with an odd nibble");
}

void testPacketBytesRejectUnknownMode() {
    bool rejected = false;
    try {
        (void)service::edge::protocol::packetBytes("BASE64", "AA==", "heartbeat_payload");
    } catch (const std::runtime_error& error) {
        rejected =
            std::string_view(error.what()).find("invalid edge config packet mode: heartbeat_payload") != std::string_view::npos;
    }
    require(rejected, "edge config accepted an unsupported packet mode");
}

void testNumberRejectsTrailingGarbage() {
    require(service::edge::protocol::number("1.25", -1.0) == 1.25, "edge config decimal parser changed valid decimal");
    require(service::edge::protocol::number("1.25x", -1.0) == -1.0, "edge config decimal parser accepted trailing garbage");
}

void testRevisionSqlGuardsCorruptNodeJson() {
    using namespace service::edge::config::detail;
    constexpr std::string_view node = "019fd9f6-4be5-7272-a194-9e571bce848d";
    const auto next = test::compileDatabaseStatement([node](auto& database) {
        return nextRevisionQuery(database, node);
    });
    const auto desired = test::compileDatabaseStatement([node](auto& database) {
        return desiredQuery(database, node);
    });
    require(next.sql.find("CASE WHEN") != std::string::npos && next.sql.find("AS BIGINT") != std::string::npos, "allocating an edge config revision does not guard numeric revisions");
    require(desired.sql.find("CASE WHEN") != std::string::npos && desired.sql.find("LEFT JOIN") != std::string::npos, "reading the desired edge config does not guard numeric revisions or a missing snapshot");
    require(next.parameterCount > 0 && desired.parameterCount > 0, "edge config queries no longer bind their input parameters");
}

void testRecoveryPlan() {
    using service::edge::config::detail::planRecovery;
    using service::edge::config::detail::Recovery;
    const std::string content(64, 'a');
    const std::string changed(64, 'b');
    const auto plan = [](std::uint64_t desired, std::uint64_t active, std::string_view state, const std::string* saved, std::string current, std::string rejection = {}) {
        service::edge::persistence::DesiredConfiguration row;
        row.set<"desired_revision">(desired).set<"active_revision">(active).set<"state">(state);
        if (saved) {
            row.set<"content_sha256">(*saved);
        } else {
            row.set_null<"content_sha256">();
        }
        service::edge::NodeConfiguration configuration;
        configuration.content = std::move(current);
        configuration.rejection = std::move(rejection);
        return planRecovery(row, configuration);
    };
    require(plan(12, 0, "applied", &content, content) == Recovery::Redeliver, "a restarted node without its saved configuration was not restored");
    require(plan(12, 11, "pending", &content, content) == Recovery::Redeliver, "a pending newer configuration was not restored");
    require(plan(12, 12, "applied", &content, content) == Recovery::None, "an unchanged configuration was replayed");
    require(plan(12, 13, "applied", &content, content) == Recovery::None, "an older server configuration replaced a newer node configuration");
    require(plan(0, 0, "idle", nullptr, content) == Recovery::None, "a node that was never configured triggered restoration");
    require(plan(12, 0, "rejected", &content, content) == Recovery::None, "a configuration rejected by the node was retried automatically");
    require(plan(12, 12, "applied", &content, changed) == Recovery::Rebuild, "an outdated snapshot was not replaced");
    require(plan(12, 0, "rejected", nullptr, content) == Recovery::Rebuild, "a capability rejection remained permanent after fresh capabilities");
    require(plan(12, 0, "rejected", nullptr, {}, "unsupported") == Recovery::None, "an unsupported configuration was rebuilt repeatedly");
}

service::configuration::DeviceModel deviceModel(std::string_view protocol, std::string_view name = "device") {
    service::configuration::DeviceModel model;
    model.device.id = "00000000-0000-4000-8000-000000000001";
    model.device.linkId = "00000000-0000-4000-8000-000000000002";
    model.device.modelId = "00000000-0000-4000-8000-000000000003";
    model.device.protocol = protocol;
    model.device.name = name;
    model.device.calculationConfig = R"({"storagePolicy":"change","storageIntervalSeconds":600})";
    model.device.storagePolicy = "change";
    model.device.onlineTimeout = 60;
    model.device.storageIntervalSeconds = 600;
    model.endpoint.transport = "ethernet";
    model.enabled = true;
    return model;
}

void testNodeConfiguration() {
    using service::edge::ConfigSnapshotCodec;
    const auto build = [](std::string_view capability, const service::configuration::DeviceModel& model, std::span<const std::string> channels = {}) {
        return ConfigSnapshotCodec::configuration(capability, channels, { model });
    };
    const auto current = build({}, deviceModel("Modbus"));
    require(current.rejection.empty() && current.content.size() == 64, "a supported node configuration was rejected");
    require(current.content == build({}, deviceModel("Modbus")).content, "equal configurations produced different content digests");
    require(current.content != build({}, deviceModel("Modbus", "renamed")).content, "a changed configuration kept its content digest");
    const auto& profile = current.devices.at("00000000-0000-4000-8000-000000000001");
    require(profile.storagePolicy == "change" && profile.storageIntervalSeconds == 600 && profile.onlineWindowMs == 60000 && profile.linkId == "00000000-0000-4000-8000-000000000002", "the device profile lost its storage policy");
    require(current.references.size() == 3 && current.references.contains("00000000-0000-4000-8000-000000000003"), "the configuration does not track every referenced object");

    const auto unsupported = build({}, deviceModel("DLT645"));
    require(unsupported.content.empty() && unsupported.items.empty() && unsupported.rejection.find("DLT645") != std::string::npos && unsupported.devices.size() == 1, "an undeclared protocol was not rejected with its reason");
    require(build(R"({"protocols":["DLT645"]})", deviceModel("DLT645")).rejection.empty(), "a declared protocol was rejected");
    const std::vector<std::string> channels{ "" };
    require(build({}, deviceModel("Modbus"), channels).rejection.find("DTU") != std::string::npos, "a node without transparent transmission accepted its channels");
    require(build(R"({"dtu":true})", deviceModel("Modbus"), channels).rejection.empty(), "a declared transparent transmission was rejected");
    std::vector<std::string> full(512);
    const auto limit = ConfigSnapshotCodec::configuration(R"({"dtu":true})", full, {});
    require(limit.rejection.empty() && limit.items.size() == 512, "the last valid DTU item was rejected");
    full.emplace_back();
    const auto overflow = ConfigSnapshotCodec::configuration(R"({"dtu":true})", full, {});
    require(overflow.rejection.find("512") != std::string::npos && overflow.content.empty() && overflow.items.empty(), "a partial snapshot was allowed past the firmware limit");
}

void testStorageInterval() {
    const auto interval = [](std::string_view document) {
        return service::edge::ConfigSnapshotCodec::storageIntervalSeconds(ruvia::json_value::parse(document).value());
    };
    require(interval(R"({"storagePolicy":"change","storageIntervalSeconds":600,"points":[]})") == 600, "storage interval lost among protocol fields");
    require(interval(R"({"storageIntervalSeconds":9223372036854775807})") == 86400, "valid large storage interval was not capped");
    for (const auto invalid : { R"({})", R"({"storageIntervalSeconds":null})", R"({"storageIntervalSeconds":-1})", R"({"storageIntervalSeconds":"600"})", R"({"storageIntervalSeconds":600.0})", R"({"storageIntervalSeconds":9223372036854775808})", R"({"storageIntervalSeconds":1,"storageIntervalSeconds":2})" }) {
        require(interval(invalid) == 0, "invalid or absent interval did not default to unlimited storage");
    }
}

} // namespace

int main() {
    try {
        testPacketBytesRejectInvalidHex();
        testPacketBytesRejectUnknownMode();
        testNumberRejectsTrailingGarbage();
        testRevisionSqlGuardsCorruptNodeJson();
        testRecoveryPlan();
        testNodeConfiguration();
        testStorageInterval();
        std::cout << "edge config tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "edge config test failed: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
