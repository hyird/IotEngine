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
        require(defaults.size() == 2 && defaults.at("writeTimeout") == 30 && defaults.at("slaves").size() == 1, "default settings shape");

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

        // Empty slaves or empty points must fail.
        requireInvalid([] {
            (void)parseSettings(Json{ { "writeTimeout", 30 }, { "slaves", Json::array() } });
        },
                       "empty slaves must fail");
        requireInvalid([&] {
            (void)parseSettings(defaults);
        },
                       "empty points must fail");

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
