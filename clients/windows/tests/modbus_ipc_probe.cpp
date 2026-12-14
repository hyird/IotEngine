#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <iostream>
#include <span>
#include <string_view>
#include <thread>
#include <vector>

#include "../common/data_protection.h"
#include "../common/text.h"
#include "../common/win32.h"
#include "../modbus_server/modbus.config.h"
#include "../modbus_server/modbus.ipc.h"
#include "../modbus_server/modbus.store.h"

using iotvpn::Json;

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

Json request(Json body) {
    return iotvpn::pipeRequest(modbus_server::kEndpoint, body, 5000);
}

void verifyRestrictedClientIsDenied() {
    HANDLE rawToken{};
    if (!OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY | TOKEN_DUPLICATE, &rawToken)) {
        iotvpn::win32Error("OpenProcessToken");
    }
    const iotvpn::Handle token(rawToken);
    std::byte sidBuffer[SECURITY_MAX_SID_SIZE]{};
    DWORD sidSize = sizeof(sidBuffer);
    if (!CreateWellKnownSid(WinRestrictedCodeSid, nullptr, sidBuffer, &sidSize)) {
        iotvpn::win32Error("CreateWellKnownSid");
    }
    SID_AND_ATTRIBUTES restrictingSid{ sidBuffer, 0 };
    HANDLE rawRestricted{};
    if (!CreateRestrictedToken(token.value, DISABLE_MAX_PRIVILEGE, 0, nullptr, 0, nullptr, 1, &restrictingSid, &rawRestricted)) {
        iotvpn::win32Error("CreateRestrictedToken");
    }
    const iotvpn::Handle restricted(rawRestricted);
    for (const auto access : { FILE_READ_DATA | SYNCHRONIZE, FILE_WRITE_DATA | SYNCHRONIZE }) {
        if (!ImpersonateLoggedOnUser(restricted.value)) {
            iotvpn::win32Error("ImpersonateLoggedOnUser");
        }
        const iotvpn::Handle pipe(CreateFileW(modbus_server::kPipeName, access, 0, nullptr, OPEN_EXISTING, 0, nullptr));
        const auto status = GetLastError();
        if (!RevertToSelf()) {
            iotvpn::win32Error("RevertToSelf");
        }
        if (pipe || status != ERROR_ACCESS_DENIED) {
            throw std::runtime_error("The restricted client was not denied by the pipe DACL");
        }
    }
}

Json configuredSettings() {
    auto settings = modbus_server::defaultSettings();
    settings["slaves"].push_back({
        { "name", "Restart fixture" },
        { "address", "127.0.0.1" },
        { "port", 15020 },
        { "unit", 1 },
        { "points", Json::array() },
    });
    auto& slave = settings.at("slaves").at(0);
    slave["points"] = Json::array({ {
        { "deviceId", "10000000-0000-4000-8000-000000000001" },
        { "elementId", "read-only" },
        { "area", "input" },
        { "address", 0 },
        { "type", "INT16" },
        { "writable", false },
    } });
    slave["points"].push_back({
        { "deviceId", "10000000-0000-4000-8000-000000000001" },
        { "elementId", "request-id" },
        { "area", "holding" },
        { "address", 0 },
        { "type", "UINT16" },
        { "writable", true },
        { "readable", false },
    });
    return settings;
}

Json mixedDeviceSettings() {
    auto settings = configuredSettings();
    auto& points = settings.at("slaves").at(0).at("points");
    auto other = points.at(0);
    other["deviceId"] = "10000000-0000-4000-8000-000000000002";
    other["address"] = 1;
    points.push_back(std::move(other));
    return settings;
}

void seedLoginForRestart() {
    auto plain = iotvpn::utf8(modbus_server::installedOwner()) + '\n' + std::string(modbus_server::kPlatformOrigin) + "\nfixture-session-not-for-network";
    const auto encrypted = iotvpn::protectData(
        std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(plain.data()), plain.size()),
        {},
        L"IotEngine Modbus"
    );
    SecureZeroMemory(plain.data(), plain.size());
    const auto result = RegSetKeyValueW(HKEY_LOCAL_MACHINE, modbus_server::kRegistryPath, L"Session", REG_BINARY, encrypted.data(), static_cast<DWORD>(encrypted.size()));
    if (result != ERROR_SUCCESS) {
        iotvpn::win32Error("Persist restart fixture", result);
    }
}

void verifySessionRestart() {
    const auto status = request({ { "command", "status" } });
    require(status.at("state").at("loggedIn").get<bool>() && !status.at("state").at("running").get<bool>() && status.at("settings") == modbus_server::defaultSettings(), "Service lost the stored login after restart before the first configuration save");
    DWORD size = 0;
    require(RegGetValueW(HKEY_LOCAL_MACHINE, modbus_server::kRegistryPath, L"Session", RRF_RT_REG_BINARY, nullptr, nullptr, &size) == ERROR_SUCCESS, "Migrated session missing");
    std::vector<std::uint8_t> bytes(size);
    require(RegGetValueW(HKEY_LOCAL_MACHINE, modbus_server::kRegistryPath, L"Session", RRF_RT_REG_BINARY, nullptr, bytes.data(), &size) == ERROR_SUCCESS, "Migrated session unreadable");
    const auto migrated = iotvpn::unprotectData(bytes, "IotEngineModbus.Session.v1");
    require(std::string_view(reinterpret_cast<const char*>(migrated.data()), migrated.size()).ends_with("\nfixture-session-not-for-network"), "Upgrade did not migrate the fixture to the current session format");
    const auto logout = request({ { "command", "logout" } });
    require(logout.at("success").get<bool>() && !logout.at("state").at("loggedIn").get<bool>(), "Logout did not clear the session");
    const auto settings = configuredSettings();
    require(request({ { "command", "save" }, { "settings", settings } }).at("success").get<bool>(), "Service rejected a valid configuration");
    require(request({ { "command", "status" } }).at("settings") == settings, "Service did not return its saved configuration");
    std::cout << "PASS session recovery before first save, logout and valid configuration save\n";
}

void verifyConfigRestart() {
    const auto status = request({ { "command", "status" } });
    const auto& state = status.at("state");
    require(status.at("settings") == configuredSettings() && !state.at("running").get<bool>() && !state.at("loggedIn").get<bool>() && state.at("error").get_ref<const std::string&>().empty(), "Restart did not preserve settings, the disabled state and logout");
    require(!request({ { "command", "start" } }).at("success").get<bool>(), "Configured service started without login");
    modbus_server::saveConfiguration({ { "settings", mixedDeviceSettings() }, { "enabled", true } });
    std::cout << "PASS service restart retained configuration and did not restore a logged-out session\n";
}

void verifyMixedRestart() {
    const auto status = request({ { "command", "status" } });
    const auto& state = status.at("state");
    require(status.at("settings") == mixedDeviceSettings() && !state.at("running").get<bool>() &&
                state.at("error").get_ref<const std::string&>().find("只能绑定一台设备") != std::string::npos,
            "An enabled legacy mixed-device configuration must remain intact and must not start");
    std::promise<Json> initial;
    std::promise<Json> changed;
    auto initialFrame = initial.get_future();
    auto changedFrame = changed.get_future();
    std::jthread statusWatch([&](std::stop_token stop) {
        bool receivedInitial = false;
        try {
            iotvpn::readPipeStream(modbus_server::kStatusEndpoint, stop, [&](const Json& state) {
                if (!receivedInitial) {
                    initial.set_value(state);
                    receivedInitial = true;
                } else {
                    changed.set_value(state);
                }
            });
        } catch (...) {
            if (!stop.stop_requested()) {
                auto& pending = receivedInitial ? changed : initial;
                try {
                    pending.set_exception(std::current_exception());
                } catch (const std::future_error&) {
                }
            }
        }
    });
    using namespace std::chrono_literals;
    require(initialFrame.wait_for(5s) == std::future_status::ready && initialFrame.get() == state, "Status subscription did not return the current gateway snapshot");
    const auto repaired = request({ { "command", "save" }, { "settings", configuredSettings() } });
    require(repaired.at("success").get<bool>() && repaired.at("state").at("error").get_ref<const std::string&>().empty(),
            "A stopped legacy configuration cannot be corrected and saved");
    require(changedFrame.wait_for(5s) == std::future_status::ready && changedFrame.get() == repaired.at("state"), "Saving over the legacy error did not push the new gateway status");
    statusWatch.request_stop();
    statusWatch.join();
    const auto result = RegDeleteKeyValueW(HKEY_LOCAL_MACHINE, modbus_server::kRegistryPath, L"Configuration");
    if (result != ERROR_SUCCESS) {
        iotvpn::win32Error("Remove test configuration", result);
    }
    std::cout << "PASS enabled legacy mixed-device settings stayed stopped, unchanged and repairable\n";
}

void verifyFreshInstall() {
    const auto status = request({ { "command", "status" } });
    const auto& state = status.at("state");
    require(status.at("success").get<bool>() && !state.at("running").get<bool>() && !state.at("loggedIn").get<bool>() && state.at("error").get_ref<const std::string&>().empty() && status.at("settings") == modbus_server::defaultSettings(), "Installation did not start in the unconfigured, disabled state");
    auto settings = configuredSettings();
    auto& slaves = settings.at("slaves");
    slaves[0]["address"] = "224.0.0.1";
    require(!request({ { "command", "save" }, { "settings", settings } }).at("success").get<bool>(), "The service allowed a multicast listener");
    slaves[0]["address"] = "127.0.0.1";
    slaves.push_back(slaves.at(0));
    require(!request({ { "command", "save" }, { "settings", settings } }).at("success").get<bool>(), "The service allowed duplicate address/port/unit slaves");
    slaves[1]["address"] = "0.0.0.0";
    slaves[1]["unit"] = 2;
    require(!request({ { "command", "save" }, { "settings", settings } }).at("success").get<bool>(), "The service allowed mixing wildcard and specific IP on the same port");
    slaves.erase(slaves.begin() + 1);
    settings["origin"] = "https://other.example.test";
    require(!request({ { "command", "save" }, { "settings", settings } }).at("success").get<bool>(), "The service allowed overriding the fixed platform");
    require(!request({ { "command", "save" }, { "settings", mixedDeviceSettings() } }).at("success").get<bool>(), "The service allowed points from different devices within one slave");
    require(!request({ { "command", "start" } }).at("success").get<bool>(), "Gateway started without configuration or authorization");
    require(request({ { "command", "status" } }).at("settings") == status.at("settings"), "The service modified settings after rejecting a request");
    verifyRestrictedClientIsDenied();
    std::cout << "PASS installed service PID verification and fail-closed configuration\n";
    std::cout << "PASS the installed IPC pipe denies both read and write to a restricted process token\n";
    seedLoginForRestart();
}

} // namespace

int main(int argc, char** argv) {
    try {
        const std::string_view stage = argc == 2 ? argv[1] : "";
        if (argc == 1) {
            verifyFreshInstall();
        } else if (stage == "--after-session-restart") {
            verifySessionRestart();
        } else if (stage == "--after-config-restart") {
            verifyConfigRestart();
        } else if (stage == "--after-mixed-restart") {
            verifyMixedRestart();
        } else {
            throw std::invalid_argument("Unknown Modbus IPC verification stage");
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
