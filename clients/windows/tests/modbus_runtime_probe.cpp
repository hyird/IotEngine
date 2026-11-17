#include <iostream>

#include "../common/platform_http.h"
#include "../modbus_server/modbus.runtime.h"

int main() {
    try {
        std::string line;
        if (!std::getline(std::cin, line)) {
            return 2;
        }
        const auto fixture = iotvpn::parseJson(line);
        auto settings = modbus_server::parseSettings(fixture.at("settings"));
        if (settings.platform.host != L"i.a-z.xin" || settings.platform.port != 443 || !settings.platform.tls) {
            throw std::runtime_error("Gateway does not use the fixed HTTPS platform");
        }
        settings.platform = { L"127.0.0.1", fixture.at("platformPort").get<unsigned short>(), false };
        auto tokens = modbus_server::login(settings.platform, "fixture", "fixture-only", {});
        const auto devices = modbus_server::platformDevices(settings.platform, tokens.access, {});
        if (devices.size() != 1 ||
            modbus_server::platformPoints(settings.platform, tokens.access, devices.at(0).at("id").get<std::string>(), {}).at(0).at("id") != "setpoint") {
            throw std::runtime_error("Gateway catalog did not return the scoped device and point");
        }
        try {
            (void)modbus_server::platformPoints(settings.platform, tokens.access, fixture.at("unsharedDevice").get<std::string>(), {});
            throw std::runtime_error("Unshared point catalog was accessible");
        } catch (const iotvpn::PlatformHttpError& error) {
            if (error.httpStatus != 404) {
                throw;
            }
        }
        modbus_server::ModbusRuntime gateway(std::move(settings), std::move(tokens), [](std::string_view) {
        });
        std::cout << "listening" << std::endl;
        while (std::getline(std::cin, line) && line != "stop") {
            std::cout << gateway.status().dump() << std::endl;
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
