#include <array>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/db_query.h>
#include <ruvia/model_json.h>

#include "service/modules/device/device.types.h"
#include "service/modules/device/history/history.service.h"
#include "service/modules/device_access/device_access_policy.service.h"

namespace {
void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void verifyDeviceCapabilities() {
    using namespace service::device;
    constexpr std::array levels{ DeviceAccessLevel::none, DeviceAccessLevel::view, DeviceAccessLevel::operate, DeviceAccessLevel::owner };
    for (const auto level : levels) {
        for (unsigned permissions = 0; permissions != 16; ++permissions) {
            DeviceActor actor;
            actor.canEdit = (permissions & 1) != 0;
            actor.canDelete = (permissions & 2) != 0;
            actor.canShare = (permissions & 4) != 0;
            actor.canCommand = (permissions & 8) != 0;
            for (const bool remoteControl : { false, true }) {
                const auto result = DeviceAccessPolicy::capabilities(actor, level, remoteControl);
                const bool owner = level == DeviceAccessLevel::owner;
                const bool operatorAccess = owner || level == DeviceAccessLevel::operate;
                require(result.canEdit == (owner && actor.canEdit), "edit requires ownership and permission");
                require(result.canDelete == (owner && actor.canDelete), "delete requires ownership and permission");
                require(result.canShare == (owner && actor.canShare), "share requires ownership and permission");
                require(result.canCommand == (operatorAccess && remoteControl && actor.canCommand), "command requires operate access, remote control and permission");
            }
        }
    }
    require(DeviceAccessPolicy::rank("0") == DeviceAccessLevel::none, "none rank");
    require(DeviceAccessPolicy::rank("1") == DeviceAccessLevel::view, "view rank");
    require(DeviceAccessPolicy::rank("2") == DeviceAccessLevel::operate, "operate rank");
    require(DeviceAccessPolicy::rank("4") == DeviceAccessLevel::owner, "owner rank");
    for (const auto invalid : { "", "-1", "3", "1junk", "nan", "9999999999999999999999999" }) {
        require(DeviceAccessPolicy::rank(invalid) == DeviceAccessLevel::none, "invalid rank must not grant access");
    }
    DeviceActor creator;
    creator.userId = "creator";
    require(DeviceAccessPolicy::ownsGroup(creator, "creator"), "creator must own their group");
    require(!DeviceAccessPolicy::ownsGroup(creator, "other"), "unrelated users cannot own a group");
    creator.superadmin = true;
    require(DeviceAccessPolicy::ownsGroup(creator, "other"), "superadmin can manage another user's group");
}

bool packetRejected(std::string_view json) {
    try {
        auto parsed = ruvia::parse_json<service::device::DevicePacketBody>(json);
        if (!parsed.has_value()) {
            return true;
        }
        auto packet = std::move(parsed).value();
        service::device::validatePacket(std::optional<service::device::DevicePacketBody>(std::move(packet)));
    } catch (...) {
        return true;
    }
    return false;
}

void verifyPacketValidation() {
    service::device::validatePacket(std::nullopt);
    require(!packetRejected(R"({"mode":"OFF"})"), "OFF packet rejected");
    require(!packetRejected(R"({})"), "default packet mode must be OFF");
    require(!packetRejected(R"({"mode":"ASCII","content":"hello"})"), "ASCII packet rejected");
    require(!packetRejected(R"({"mode":"HEX","content":"0a 1B"})"), "spaced HEX packet rejected");
    require(packetRejected(R"({"mode":"BIN","content":"00"})"), "unknown mode accepted");
    require(packetRejected(R"({"mode":"ASCII"})"), "empty content accepted");
    require(packetRejected(R"({"mode":"HEX","content":"ABC"})"), "odd HEX accepted");
    require(packetRejected(R"({"mode":"HEX","content":"ZZ"})"), "non-hex accepted");
    require(packetRejected(std::string(R"({"mode":"ASCII","content":")") + std::string(257, 'a') + "\"}"), "oversized ASCII accepted");
    require(!packetRejected(std::string(R"({"mode":"HEX","content":")") + std::string(512, 'F') + "\"}"), "256-byte HEX rejected");
    require(packetRejected(std::string(R"({"mode":"HEX","content":")") + std::string(514, 'F') + "\"}"), "oversized HEX accepted");
}

void verifyHistoryQueryShapes() {
    using service::device::DeviceHistoryService;
    const auto historySql = [](std::optional<DeviceHistoryService::Page> page) {
        const auto query = DeviceHistoryService::query(
            "00000000-0000-7000-8000-000000000001",
            "2026-01-01T00:00:00Z",
            "2026-01-02T00:00:00Z",
            page
        );
        return query.compile(ruvia::db_driver::postgresql).take_sql();
    };
    const auto paged = historySql(DeviceHistoryService::Page{ .page = 2, .pageSize = 25 });
    for (const auto* fragment : { "device_data_acquisition", "device_data", "value_int", "value_double", "value_bool", "raw_payload_hex", "LIMIT ", "OFFSET " }) {
        require(paged.find(fragment) != std::string::npos, "paginated history SQL missing columnar structure");
    }

    const auto unpaged = historySql(std::nullopt);
    for (const auto* fragment : { "device_data_acquisition", "device_data", "value_int", "value_double", "value_bool", "raw_payload_hex" }) {
        require(unpaged.find(fragment) != std::string::npos, "range history SQL missing columnar structure");
    }
    require(unpaged.find("LIMIT ") != std::string::npos && unpaged.find("OFFSET ") == std::string::npos, "range history SQL must bound count without offset pagination");
}
} // namespace

int main() {
    try {
        verifyDeviceCapabilities();
        verifyPacketValidation();
        verifyHistoryQueryShapes();
        std::cout << "device access behavior tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "device service test failed: " << error.what() << '\n';
        return 1;
    }
}
