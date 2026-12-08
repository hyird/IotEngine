#include "modbus_log.h"

#include <cstdio>
#include <fstream>
#include <memory>
#include <mutex>
#include <shlobj.h>
#include <stdexcept>

#include "../../common/win32.h"

namespace modbus_server::gui {

std::filesystem::path clientLogPath() {
    PWSTR folder = nullptr;
    const HRESULT result = SHGetKnownFolderPath(FOLDERID_LocalAppData, 0, nullptr, &folder);
    const std::unique_ptr<wchar_t, decltype(&CoTaskMemFree)> release(folder, CoTaskMemFree);
    if (FAILED(result)) {
        throw std::runtime_error("无法定位客户端日志目录");
    }
    return std::filesystem::path(folder) / L"IotEngine" / L"Modbus Server" / L"client.log";
}

void writeClientLog(iotvpn::Json event) noexcept {
    try {
        SYSTEMTIME utc{};
        GetSystemTime(&utc);
        char stamp[32]{};
        std::snprintf(stamp, sizeof(stamp), "%04d-%02d-%02dT%02d:%02d:%02d.%03dZ", utc.wYear, utc.wMonth, utc.wDay, utc.wHour, utc.wMinute, utc.wSecond, utc.wMilliseconds);
        event["utc"] = stamp;
        event["pid"] = GetCurrentProcessId();
        auto line = event.dump();
        line.push_back('\n');

        static std::mutex gate;
        const std::scoped_lock lock(gate);
        static const auto path = clientLogPath();
        std::filesystem::create_directories(path.parent_path());
        if (std::filesystem::exists(path) && std::filesystem::file_size(path) + line.size() > 1024 * 1024) {
            auto previous = path;
            previous += L".1";
            std::filesystem::remove(previous);
            std::filesystem::rename(path, previous);
        }
        std::ofstream output(path, std::ios::app | std::ios::binary);
        if (!(output << line << std::flush)) {
            throw std::runtime_error("无法写入客户端日志");
        }
    } catch (...) {
        OutputDebugStringW(L"IotEngine Modbus Server: client log write failed\n");
    }
}

} // namespace modbus_server::gui
