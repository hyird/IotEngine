#include "modbus.store.h"

#include <span>

// clang-format off
#include <windows.h>
#include <wincrypt.h>
// clang-format on

#include "../common/text.h"
#include "../common/win32.h"
#include "modbus.config.h"
#include "modbus.ipc.h"

namespace modbus_server {
namespace {
using iotvpn::win32Error;
constexpr wchar_t kSettings[] = L"Configuration";
constexpr wchar_t kRefresh[] = L"Session";

struct Key {
    HKEY handle{};

    explicit Key(REGSAM access) {
        const auto error = RegOpenKeyExW(HKEY_LOCAL_MACHINE, kRegistryPath, 0, access | KEY_WOW64_64KEY, &handle);
        if (error != ERROR_SUCCESS) {
            win32Error("打开 Modbus 安装状态失败", error);
        }
    }

    ~Key() { RegCloseKey(handle); }

    Key(const Key&) = delete;
    Key& operator=(const Key&) = delete;
};

std::vector<BYTE> readValue(const wchar_t* name, DWORD flags) {
    Key key(KEY_QUERY_VALUE);
    DWORD size = 0;
    auto error = RegGetValueW(key.handle, nullptr, name, flags, nullptr, nullptr, &size);
    if (error == ERROR_FILE_NOT_FOUND) {
        return {};
    }
    if (error != ERROR_SUCCESS) {
        win32Error("读取 Modbus 状态失败", error);
    }
    if (size > iotvpn::MaxMessageBytes) {
        throw std::runtime_error("Modbus 状态超过 1 MiB");
    }
    std::vector<BYTE> bytes(size);
    error = RegGetValueW(key.handle, nullptr, name, flags, nullptr, bytes.data(), &size);
    if (error != ERROR_SUCCESS) {
        win32Error("读取 Modbus 状态失败", error);
    }
    bytes.resize(size);
    return bytes;
}

void writeValue(const wchar_t* name, std::span<const BYTE> value) {
    if (value.size() > iotvpn::MaxMessageBytes) {
        throw std::runtime_error("Modbus 状态超过 1 MiB");
    }
    Key key(KEY_SET_VALUE);
    const auto error = RegSetValueExW(key.handle, name, 0, REG_BINARY, value.data(), static_cast<DWORD>(value.size()));
    if (error != ERROR_SUCCESS) {
        win32Error("保存 Modbus 状态失败", error);
    }
}
} // namespace

std::wstring installedOwner() {
    const auto bytes = readValue(L"Owner", RRF_RT_REG_SZ);
    if (bytes.size() < sizeof(wchar_t) * 2 || bytes.size() % sizeof(wchar_t) != 0) {
        throw std::runtime_error("安装用户信息缺失");
    }
    std::wstring owner(bytes.size() / sizeof(wchar_t), L'\0');
    memcpy(owner.data(), bytes.data(), bytes.size());
    if (owner.back() != L'\0') {
        throw std::runtime_error("安装用户信息无效");
    }
    owner.pop_back();
    return owner;
}

Json loadConfiguration() {
    const auto bytes = readValue(kSettings, RRF_RT_REG_BINARY);
    if (bytes.empty()) {
        return nullptr;
    }
    auto config = iotvpn::parseJson({ reinterpret_cast<const char*>(bytes.data()), bytes.size() });
    auto& settings = config.at("settings");
    auto& tcp = settings.at("tcp");
    bool migrated = settings.erase("rtu") != 0;
    if (const auto enabled = tcp.find("enabled"); enabled != tcp.end()) {
        // A 0.1.0 installation with TCP disabled must not start listening after upgrade.
        if (!enabled->get<bool>()) {
            config.at("enabled") = false;
        }
        tcp.erase(enabled);
        migrated = true;
    }
    if (const auto origin = settings.find("origin"); origin != settings.end()) {
        if (!isPlatformOrigin(origin->get_ref<const std::string&>())) {
            // Point IDs from a different deployment must not be used on the fixed platform.
            settings.at("points") = Json::array();
            config.at("enabled") = false;
        }
        settings.erase(origin);
        migrated = true;
    }
    if (migrated) {
        saveConfiguration(config);
    }
    return config;
}

void saveConfiguration(const Json& config) {
    const auto text = config.dump();
    writeValue(kSettings, { reinterpret_cast<const BYTE*>(text.data()), text.size() });
}

std::string loadRefresh() {
    auto bytes = readValue(kRefresh, RRF_RT_REG_BINARY);
    if (bytes.empty()) {
        return {};
    }
    DATA_BLOB input{ static_cast<DWORD>(bytes.size()), bytes.data() }, plain{};
    if (!CryptUnprotectData(&input, nullptr, nullptr, nullptr, nullptr, CRYPTPROTECT_UI_FORBIDDEN, &plain)) {
        win32Error("读取 Modbus 平台登录状态失败");
    }

    struct Clear {
        DATA_BLOB buffer;

        ~Clear() {
            SecureZeroMemory(buffer.pbData, buffer.cbData);
            LocalFree(buffer.pbData);
        }
    } clear{ plain };

    const std::string_view data(reinterpret_cast<const char*>(plain.pbData), plain.cbData);
    const auto ownerEnd = data.find('\n');
    if (ownerEnd == data.npos || data.substr(0, ownerEnd) != iotvpn::utf8(installedOwner())) {
        return {};
    }
    const auto scoped = data.substr(ownerEnd + 1);
    const auto originEnd = scoped.find('\n');
    if (originEnd == scoped.npos || !isPlatformOrigin(scoped.substr(0, originEnd))) {
        return {};
    }
    return std::string(scoped.substr(originEnd + 1));
}

void saveRefresh(std::string_view refresh) {
    auto plain = iotvpn::utf8(installedOwner()) + '\n' + std::string(kPlatformOrigin) + '\n' + std::string(refresh);
    DATA_BLOB input{ static_cast<DWORD>(plain.size()), reinterpret_cast<BYTE*>(plain.data()) }, encrypted{};
    const auto success = CryptProtectData(&input, L"IotEngine Modbus", nullptr, nullptr, nullptr, CRYPTPROTECT_UI_FORBIDDEN, &encrypted);
    const auto error = GetLastError();
    SecureZeroMemory(plain.data(), plain.size());
    if (!success) {
        win32Error("保护 Modbus 平台登录状态失败", error);
    }

    struct Free {
        BYTE* value;

        ~Free() { LocalFree(value); }
    } free{ encrypted.pbData };

    writeValue(kRefresh, { encrypted.pbData, encrypted.cbData });
}

void clearRefresh() {
    Key key(KEY_SET_VALUE);
    const auto error = RegDeleteValueW(key.handle, kRefresh);
    if (error != ERROR_FILE_NOT_FOUND && error != ERROR_SUCCESS) {
        win32Error("清除 Modbus 平台登录状态失败", error);
    }
}
} // namespace modbus_server
