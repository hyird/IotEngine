#include <cstddef>
#include <iostream>

#include "../common/win32.h"
#include "../modbus_server/modbus.ipc.h"

using iotvpn::Json;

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

int main() {
    try {
        const auto status = request({ { "command", "status" } });
        const auto& state = status.at("state");
        if (!status.value("success", false) || state.value("running", true) || !state.at("error").get_ref<const std::string&>().empty()) {
            throw std::runtime_error("Installation did not start in the disabled state");
        }
        auto settings = status.at("settings");
        if (settings.size() != 2 || !settings.contains("slaves") || !settings.at("slaves").is_array() || settings.at("slaves").empty()) {
            throw std::runtime_error("The service returned obsolete listener settings");
        }
        auto slave = settings.at("slaves").at(0);
        slave["points"] = Json::array({ {
            { "deviceId", "10000000-0000-4000-8000-000000000001" },
            { "elementId", "read-only" },
            { "area", "input" },
            { "address", 0 },
            { "type", "INT16" },
            { "writable", false },
        } });
        settings["slaves"] = Json::array({ slave });
        settings["slaves"][0]["address"] = "224.0.0.1";
        if (request({ { "command", "save" }, { "settings", settings } }).value("success", true)) {
            throw std::runtime_error("The service allowed a multicast listener");
        }
        settings["slaves"][0]["address"] = "127.0.0.1";
        settings["slaves"].push_back(settings["slaves"][0]);
        if (request({ { "command", "save" }, { "settings", settings } }).value("success", true)) {
            throw std::runtime_error("The service allowed duplicate address/port/unit slaves");
        }
        settings["slaves"][1]["address"] = "0.0.0.0";
        settings["slaves"][1]["unit"] = 2;
        if (request({ { "command", "save" }, { "settings", settings } }).value("success", true)) {
            throw std::runtime_error("The service allowed mixing wildcard and specific IP on the same port");
        }
        settings["slaves"].erase(settings["slaves"].begin() + 1);
        settings["origin"] = "https://other.example.test";
        if (request({ { "command", "save" }, { "settings", settings } }).value("success", true)) {
            throw std::runtime_error("The service allowed overriding the fixed platform");
        }
        if (request({ { "command", "start" } }).value("success", true)) {
            throw std::runtime_error("Gateway started without configuration or authorization");
        }
        if (request({ { "command", "status" } }).at("settings") != status.at("settings")) {
            throw std::runtime_error("The service modified settings after rejecting a request");
        }
        verifyRestrictedClientIsDenied();
        std::cout << "PASS installed service PID verification and fail-closed configuration\n";
        std::cout << "PASS the installed IPC pipe denies both read and write to a restricted process token\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
