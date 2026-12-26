#include <array>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/model_form.h>
#include <ruvia/model_json.h>

#include "service/common/telemetry/latest.message.h"
#include "service/entities/device.entity.h"
#include "service/modules/device/device.types.h"
#include "service/modules/device/device_validation.internal.h"
#include "service/modules/device/share/share.service.h"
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

void verifyShareProjection() {
    using namespace service::device;
    const auto response = [] {
        ruvia::entity_rows<entities::DeviceShare> rows;
        entities::DeviceShare share;
        share.set<"id">("s").set<"subject_type">("user").set<"subject_id">("u").set<"subject_name">("a\"b").set<"access_level">("view").set<"source_type">("group").set<"source_group_id">("g").set<"source_group_name">("production-group-name").set<"inherited">(true);
        rows.push_back(std::move(share));
        return service::common::dataResponse(ruvia::project_as<DeviceShareItemDto>(std::move(rows)));
    }();
    require(ruvia::to_json(response) == R"({"code":0,"message":"ok","data":[{"id":"s","subject_type":"user","subject_id":"u","subject_name":"a\"b","access_level":"view","source_type":"group","source_group_id":"g","source_group_name":"production-group-name","inherited":true}]})", "inherited share details changed after returning the projection");
    const auto empty = service::common::dataResponse(ruvia::project_as<DeviceShareTargetDto>(ruvia::entity_rows<entities::DeviceShareTarget>{}));
    require(ruvia::to_json(empty) == R"({"code":0,"message":"ok","data":[]})", "no share targets must return an empty array");
}

void verifyDevicePatch() {
    using namespace service::device;
    const auto create = ruvia::parse_json<CreateDeviceBody>(R"({"name":"meter","device_code":"meter1","protocol_config_id":"00000000-0000-7000-8000-000000000001"})").value();
    service::entities::DeviceEntity device;
    ruvia::apply_model_patch(device, create);
    require(device.get<"name">() == "meter" && !device.is_set<"status">() && !device.is_set<"remark">(), "device creation must preserve database defaults");
    const auto defaults = ruvia::json_value::parse(detail::protocolParametersJson(create, false)).value();
    require(defaults.get<bool>("remote_control").take_value() == true && defaults.get<std::int64_t>("online_timeout").take_value() == 300, "device protocol defaults were not applied on creation");

    auto update = ruvia::parse_json<UpdateDeviceBody>(R"({"remark":"","externalIo":null,"remote_control":false,"parameters":{"keep":null}})").value();
    update.set<"status">("disabled");
    service::entities::DeviceEntity patch;
    ruvia::apply_model_patch(patch, update);
    require(!patch.is_set<"status">() && patch.get<"remark">().empty() && update.is_null<"externalIo">(), "device update conflated missing, empty and null fields");
    const auto params = ruvia::json_value::parse(detail::protocolParametersJson(update, false)).value();
    require(params.get<bool>("remote_control").take_value() == false && !params.get<std::int64_t>("online_timeout").take_value(), "device update reset an omitted timeout or dropped false");
    const auto values = params.get<ruvia::json_value>("parameters").take_value().value();
    require(values.get<ruvia::json_value>("keep").take_value().value().is_null(), "device parameter update lost a nested null");
}

bool packetRejected(std::string_view json) {
    auto parsed = ruvia::parse_json<service::device::DevicePacketBody>(json);
    if (!parsed.has_value()) {
        return true;
    }
    auto packet = std::move(parsed).value();
    return !service::device::validatePacket(std::optional<service::device::DevicePacketBody>(std::move(packet))).has_value();
}

void verifyPacketValidation() {
    require(service::device::validatePacket(std::nullopt).has_value(), "empty packet rejected");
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

void verifyTelemetryWindow() {
    service::message::telemetry::LiveDevice device;
    device.onlineUntilMs = 300;
    require(!device.online(200), "a device without a report must not appear online");
    device.lastReportAtMs = 100;
    require(device.online(299) && !device.online(300) && !device.online(301), "telemetry deadline boundary drifted");
}

void verifyHistoryCursorValidation() {
    const auto accepts = [](std::string_view fields) {
        std::string query = "startTime=2026-01-01T00:00:00Z&endTime=2026-01-02T00:00:00Z";
        return ruvia::parse_form<service::device::DeviceHistoryQuery>(query.append(fields)).has_value();
    };
    require(accepts(""), "unpaged history rejected");
    require(accepts("&page=2&pageSize=100"), "offset pagination rejected");
    constexpr auto cursor = "&cursorReportTime=2026-01-01T00:00:00Z&cursorId=00000000-0000-7000-8000-000000000001";
    require(!accepts(cursor), "unpaged history accepted a cursor");
    require(!accepts(std::string("&page=1&pageSize=1") + cursor), "first page accepted a cursor");
    require(accepts(std::string("&page=2&pageSize=1") + cursor), "whole-second cursor rejected");
    const std::string prefix = "&page=2&pageSize=1&cursorId=00000000-0000-7000-8000-000000000001";
    require(!accepts(prefix), "cursor without a timestamp accepted");
    require(!accepts(prefix + cursor), "duplicate cursor ID accepted");
    require(!accepts("&page=2&pageSize=1&cursorReportTime=2026-01-01T00:00:00Z"), "cursor without an ID accepted");
    require(!accepts("&page=2&pageSize=1&cursorReportTime=2026-01-01T00:00:00Z&cursorId=bad"), "invalid cursor UUID accepted");
    const auto acceptsTime = [&](std::string_view time) {
        return accepts((prefix + "&cursorReportTime=").append(time));
    };
    require(acceptsTime("2026-01-01T00:00:00.000001Z"), "microsecond cursor rejected");
    for (const auto time : { "", "now", "2026-02-29T00:00:00Z", "2026-01-01T24:00:00Z", "2026-01-01 00:00:00Z", "2026-01-01T00:00:00.001Z", "2026-01-01T00:00:00.0000001Z", "2026-01-01T00:00:00+00:00" }) {
        require(!acceptsTime(time), "invalid or imprecise history cursor accepted");
    }
}
} // namespace

int main() {
    try {
        verifyDeviceCapabilities();
        verifyShareProjection();
        verifyDevicePatch();
        verifyTelemetryWindow();
        verifyPacketValidation();
        verifyHistoryCursorValidation();
        std::cout << "device access behavior tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "device service test failed: " << error.what() << '\n';
        return 1;
    }
}
