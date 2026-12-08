#include <iostream>
#include <stdexcept>

#include "../modbus_server/modbus.config.h"

using namespace modbus_server;

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename Operation>
void requireInvalid(Operation operation, const char* message) {
    try {
        operation();
    } catch (const std::invalid_argument&) {
        return;
    } catch (const Json::exception&) {
        return;
    }
    throw std::runtime_error(message);
}

Json makePoint(std::string deviceId, std::string elementId, std::string area, int address, std::string type, bool writable = false) {
    return {
        { "deviceId", std::move(deviceId) },
        { "elementId", std::move(elementId) },
        { "mqttMessageId", "" },
        { "area", std::move(area) },
        { "type", std::move(type) },
        { "address", address },
        { "writable", writable },
    };
}

Json makeSlave(std::string name, std::string address, int port, int unit, Json points) {
    return {
        { "name", std::move(name) },
        { "address", std::move(address) },
        { "port", port },
        { "unit", unit },
        { "points", std::move(points) },
    };
}

} // namespace

int main() {
    try {
        const auto defaults = defaultSettings();
        require(parseSettings(defaults, SettingsMode::Save).slaves.empty(), "fresh settings are saveable with no slaves");

        const auto dev1 = "10000000-0000-4000-8000-000000000001";
        const auto dev2 = "10000000-0000-4000-8000-000000000002";

        // Multi-port + same-port multi-unit configuration must succeed.
        Json valid{
            { "writeTimeout", 15 },
            { "slaves", Json::array({
                            makeSlave("从站 1", "127.0.0.1", 502, 1, Json::array({ makePoint(dev1, "p1", "holding", 0, "FLOAT32", true) })),
                            makeSlave("从站 2", "127.0.0.1", 502, 2, Json::array({ makePoint(dev2, "p2", "input", 0, "INT16", false) })),
                            makeSlave("从站 3", "127.0.0.1", 503, 1, Json::array({ makePoint(dev1, "b1", "coil", 0, "BOOL", true) })),
                        }) },
        };
        const auto parsed = parseSettings(valid);
        require(parsed.writeTimeout == 15 && parsed.slaves.size() == 3, "multi-slave parse count");
        require(parsed.slaves[0].tcp.port == 502 && parsed.slaves[0].unit == 1, "slave 1 endpoint");
        require(parsed.slaves[1].tcp.port == 502 && parsed.slaves[1].unit == 2, "slave 2 endpoint");
        require(parsed.slaves[2].tcp.port == 503 && parsed.slaves[2].unit == 1, "slave 3 endpoint");

        Json oneDevice = valid;
        const auto canonicalDevice = "10000000-0000-4000-8000-00000000000a";
        auto& points = oneDevice["slaves"][0]["points"];
        points[0]["deviceId"] = "10000000-0000-4000-8000-00000000000A";
        points.push_back(makePoint(canonicalDevice, "p2", "input", 0, "INT16"));
        const auto singleDevice = parseSettings(oneDevice);
        require(singleDevice.slaves[0].deviceId == canonicalDevice && singleDevice.slaves[0].mappings.size() == 2,
                "same device UUID in either case can map across register areas");
        auto& explicitSlave = oneDevice["slaves"][0];
        explicitSlave["deviceId"] = "10000000-0000-4000-8000-00000000000A";
        require(parseSettings(oneDevice).slaves[0].deviceId == canonicalDevice, "explicit binding is canonical and matches points case-insensitively");
        explicitSlave["deviceId"] = dev2;
        requireInvalid([&] {
            (void)parseSettings(oneDevice, SettingsMode::Save);
        },
                       "points may not disagree with explicit binding");
        explicitSlave.erase("deviceId");
        points[1]["deviceId"] = dev2;
        requireInvalid([&] {
            (void)parseSettings(oneDevice);
        },
                       "one slave may not map several devices even across register areas");

        auto commandArea = valid;
        auto& commandPoints = commandArea["slaves"][0]["points"];
        auto command = makePoint(dev1, "requestId", "holding", 2, "UINT16", true);
        command["readable"] = false;
        commandPoints.push_back(command);
        const auto parsedCommandArea = parseSettings(commandArea);
        require(parsedCommandArea.slaves[0].mappings[0].readable && !parsedCommandArea.slaves[0].mappings[1].readable,
                "old maps remain readable while command-only registers may follow them");
        auto upperOperation = commandArea;
        upperOperation["slaves"][0]["points"][1]["mqttMessageId"] = "AAAAAAAA-BBBB-4CCC-8DDD-EEEEEEEEEEEE";
        const auto parsedUpperOperation = parseSettings(upperOperation);
        require(parsedUpperOperation.slaves[0].mappings[1].mqttMessageId == "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
                "mqttMessageId must normalize to lowercase UUID");
        // Verify large HTTP JSON bodies (>1 MiB, <=8 MiB) parse under MaxHttpMessageBytes while default 1 MiB rejects them.
        const std::string largeJson = "{\"blob\":\"" + std::string(1200 * 1024, 'x') + "\"}";
        bool defaultRejected = false;
        try {
            (void)iotvpn::parseJson(largeJson);
        } catch (const std::runtime_error&) {
            defaultRejected = true;
        }
        require(defaultRejected, "default parseJson must enforce 1 MiB limit");
        const auto parsedLarge = iotvpn::parseJson(largeJson, iotvpn::MaxHttpMessageBytes);
        require(parsedLarge.at("blob").get_ref<const std::string&>().size() == 1200 * 1024, "parseJson must accept up to MaxHttpMessageBytes");
        commandPoints[1]["writable"] = false;
        requireInvalid([&] { (void)parseSettings(commandArea); }, "an address cannot be both unreadable and unwritable");
        commandPoints[1] = command;
        commandPoints[0]["address"] = 3;
        requireInvalid([&] { (void)parseSettings(commandArea); }, "a command-only address cannot precede telemetry in its area");
        commandPoints[0]["address"] = 0;
        commandPoints[1]["area"] = "input";
        requireInvalid([&] { (void)parseSettings(commandArea); }, "input registers cannot contain command-only addresses");
        commandPoints[1] = command;
        commandPoints[1]["readable"] = nullptr;
        requireInvalid([&] { (void)parseSettings(commandArea); }, "an explicit null access mode is not a legacy default");

        // Wildcard 0.0.0.0 listener must succeed.
        Json wildcard{
            { "writeTimeout", 30 },
            { "slaves", Json::array({ makeSlave("全网从站", "0.0.0.0", 5020, 1, Json::array({ makePoint(dev1, "p1", "holding", 0, "UINT16") })) }) },
        };
        const auto parsedWildcard = parseSettings(wildcard);
        require(parsedWildcard.slaves[0].tcp.address == "0.0.0.0", "wildcard listen address");

        // Duplicate (address, port, unit) must fail.
        Json duplicateUnit = valid;
        duplicateUnit["slaves"][1]["unit"] = 1;
        requireInvalid([&] {
            (void)parseSettings(duplicateUnit);
        },
                       "duplicate (address, port, unit) must fail");

        // Mixing 0.0.0.0 and specific IP on the same port must fail.
        Json mixedBind = valid;
        mixedBind["slaves"][1]["address"] = "0.0.0.0";
        requireInvalid([&] {
            (void)parseSettings(mixedBind);
        },
                       "mixing 0.0.0.0 and specific IP on same port must fail");

        // Multicast & invalid IPv4 must fail.
        for (const char* badIp : { "224.0.0.1", "255.255.255.255", "0.1.2.3", "not-an-ip" }) {
            Json bad = wildcard;
            bad["slaves"][0]["address"] = badIp;
            requireInvalid([&] {
                (void)parseSettings(bad);
            },
                           "invalid listen IPv4 must fail");
        }

        requireInvalid([&] {
            (void)parseSettings(defaults);
        },
                       "empty slaves cannot start");

        auto draft = defaults;
        draft["slaves"].push_back(makeSlave("未映射从站", "127.0.0.1", 502, 1, Json::array()));
        requireInvalid([&] {
            (void)parseSettings(draft, SettingsMode::Save);
        },
                       "unbound drafts cannot be saved");
        auto& draftSlave = draft["slaves"][0];
        draftSlave["deviceId"] = "10000000-0000-4000-8000-00000000000A";
        const auto parsedDraft = parseSettings(draft, SettingsMode::Save);
        require(parsedDraft.slaves[0].deviceId == canonicalDevice && parsedDraft.slaves[0].mappings.empty(), "explicit binding survives without point mappings");
        requireInvalid([&] {
            (void)parseSettings(draft);
        },
                       "a bound slave without points cannot start");
        for (const auto& invalidDevice : { Json("not-a-uuid"), Json(nullptr), Json("") }) {
            draftSlave["deviceId"] = invalidDevice;
            requireInvalid([&] {
                (void)parseSettings(draft, SettingsMode::Save);
            },
                           "an explicit binding must be a UUID even without point mappings");
        }

        // Invalid unit or port must fail.
        Json badUnit = wildcard;
        badUnit["slaves"][0]["unit"] = 0;
        requireInvalid([&] {
            (void)parseSettings(badUnit);
        },
                       "unit 0 must fail");
        badUnit["slaves"][0]["unit"] = 248;
        requireInvalid([&] {
            (void)parseSettings(badUnit);
        },
                       "unit 248 must fail");

        // Legacy schema without slaves must fail (no historical debt).
        Json legacy{
            { "unit", 1 },
            { "writeTimeout", 30 },
            { "tcp", { { "address", "127.0.0.1" }, { "port", 502 }, { "clients", Json::array() } } },
            { "points", Json::array({ makePoint(dev1, "p1", "holding", 0, "UINT16") }) },
        };
        requireInvalid([&] {
            (void)parseSettings(legacy);
        },
                       "legacy single-slave schema must be rejected");

        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
