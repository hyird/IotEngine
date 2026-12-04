#pragma once
#include <Windows.h>
#include <cstdio>
#include <fstream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>

#include "../common/files.h"

namespace iotvpn::service {
// Service-owned log; never pass request bodies, configuration or credentials.
inline void writeVpnLog(std::string_view event, std::string_view detail = {}) noexcept {
    static std::mutex gate;
    try {
        std::lock_guard lock(gate);
        const auto path = productDataDirectory() / L"vpn-service.log";
        std::filesystem::create_directories(path.parent_path());
        if (std::filesystem::exists(path) && std::filesystem::file_size(path) >= 5 * 1024 * 1024) {
            auto previous = path;
            previous += L".1";
            std::filesystem::remove(previous);
            std::filesystem::rename(path, previous);
        }
        std::ofstream output(path, std::ios::app | std::ios::binary);
        SYSTEMTIME utc{};
        GetSystemTime(&utc);
        char stamp[40]{};
        sprintf_s(stamp, "%04u-%02u-%02uT%02u:%02u:%02u.%03uZ", utc.wYear, utc.wMonth, utc.wDay, utc.wHour, utc.wMinute, utc.wSecond, utc.wMilliseconds);
        output << stamp << " pid=" << GetCurrentProcessId() << " " << event;
        if (!detail.empty()) {
            output << " ";
            for (char c : detail.substr(0, 4096)) {
                output << (c == '\r' || c == '\n' ? ' ' : c);
            }
        }
        output << "\n";
        output.flush();
        if (!output) {
            throw std::runtime_error("Cannot write VPN service log");
        }
    } catch (...) {
        OutputDebugStringW(L"IotEngine: cannot write vpn-service.log\n");
    }
}
} // namespace iotvpn::service
