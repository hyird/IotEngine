#include "modbus.store.h"

#include <cstdint>
#include <span>
#include <string_view>
#include <system_error>
#include <vector>

// clang-format off
#include <windows.h>
// clang-format on

#include "../common/data_protection.h"
#include "../common/text.h"
#include "../common/win32.h"
#include "modbus.config.h"
#include "modbus.ipc.h"

namespace modbus_server {
namespace {
using iotvpn::win32Error;
constexpr wchar_t kSettings[] = L"Configuration";
constexpr wchar_t kRefresh[] = L"Session";
constexpr std::string_view kSessionEntropy = "IotEngineModbus.Session.v1";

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
    if (!config.is_object() || !config.contains("enabled") || !config.at("enabled").is_boolean() ||
        !config.contains("settings") || !config.at("settings").is_object() ||
        !config.at("settings").contains("slaves") || !config.at("settings").at("slaves").is_array()) {
        return nullptr;
    }
    for (const auto& slave : config.at("settings").at("slaves")) {
        if (!slave.is_object() || !slave.contains("points") || !slave.at("points").is_array()) {
            return nullptr;
        }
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
    // Older LocalSystem installations used user-scoped DPAPI without entropy.
    // Migrate only a valid record bound to this installation and platform.
    bool migrate = false;
    std::vector<std::uint8_t> plain;
    try {
        plain = iotvpn::unprotectData(bytes, kSessionEntropy);
    } catch (const std::system_error& error) {
        if (error.code() != std::error_code(ERROR_INVALID_DATA, std::system_category())) {
            throw;
        }
        plain = iotvpn::unprotectData(bytes);
        migrate = true;
    }

    struct Clear {
        std::vector<std::uint8_t>& buffer;

        ~Clear() {
            if (!buffer.empty()) {
                SecureZeroMemory(buffer.data(), buffer.size());
            }
        }
    } clear{ plain };

    const std::string_view data(reinterpret_cast<const char*>(plain.data()), plain.size());
    const auto ownerEnd = data.find('\n');
    if (ownerEnd == data.npos || data.substr(0, ownerEnd) != iotvpn::utf8(installedOwner())) {
        return {};
    }
    const auto scoped = data.substr(ownerEnd + 1);
    const auto originEnd = scoped.find('\n');
    if (originEnd == scoped.npos || !isPlatformOrigin(scoped.substr(0, originEnd))) {
        return {};
    }
    const auto refresh = scoped.substr(originEnd + 1);
    if (migrate && !refresh.empty()) {
        saveRefresh(refresh);
    }
    return std::string(refresh);
}

void saveRefresh(std::string_view refresh) {
    auto plain = iotvpn::utf8(installedOwner()) + '\n' + std::string(kPlatformOrigin) + '\n' + std::string(refresh);
    std::vector<std::uint8_t> encrypted;
    try {
        encrypted = iotvpn::protectData(
            std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(plain.data()), plain.size()),
            kSessionEntropy,
            L"IotEngine Modbus"
        );
    } catch (...) {
        SecureZeroMemory(plain.data(), plain.size());
        throw;
    }
    SecureZeroMemory(plain.data(), plain.size());
    writeValue(kRefresh, { encrypted.data(), encrypted.size() });
}

void clearRefresh() {
    Key key(KEY_SET_VALUE);
    const auto error = RegDeleteValueW(key.handle, kRefresh);
    if (error != ERROR_FILE_NOT_FOUND && error != ERROR_SUCCESS) {
        win32Error("清除 Modbus 平台登录状态失败", error);
    }
}
} // namespace modbus_server
