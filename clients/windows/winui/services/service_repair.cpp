#include "service_repair.h"
#include "../../common/files.h"
#include "../../common/win32.h"
#include <chrono>
#include <objbase.h>
#include <shellapi.h>

namespace iotvpn {
ServiceRepairResult repairLocalService(std::stop_token stop) {
    ServiceRepairResult result;
    const auto root = productInstallRoot();
    const auto exe = root / L"Service" / L"IotVpn.ServiceControl.exe";
    if (!std::filesystem::is_regular_file(exe)) {
        result.message = "未找到服务修复程序，请重新安装客户端。";
        return result;
    }
    wchar_t tempDirectory[MAX_PATH]{};
    const auto tempLength = GetTempPathW(MAX_PATH, tempDirectory);
    if (!tempLength || tempLength >= MAX_PATH) {
        result.message = "无法创建服务修复报告。";
        return result;
    }
    GUID nonce{};
    wchar_t guidText[40]{};
    std::wstring suffix = std::to_wstring(GetCurrentProcessId()) + L"-" + std::to_wstring(GetTickCount64());
    if (SUCCEEDED(CoCreateGuid(&nonce)) && StringFromGUID2(nonce, guidText, 40) == 39) {
        suffix.assign(guidText + 1, 36);
    }
    const auto report = (std::filesystem::path(tempDirectory) / (L"iot-egine-repair-" + suffix + L".txt")).wstring();
    DeleteFileW(report.c_str());
    const auto parameters = L"--repair --report \"" + report + L"\"";
    SHELLEXECUTEINFOW info{};
    info.cbSize = sizeof(info);
    info.fMask = SEE_MASK_NOCLOSEPROCESS;
    info.lpVerb = L"runas";
    info.lpFile = exe.c_str();
    info.lpParameters = parameters.c_str();
    info.lpDirectory = root.c_str();
    info.nShow = SW_HIDE;
    if (!ShellExecuteExW(&info)) {
        if (GetLastError() == ERROR_CANCELLED) {
            result.cancelled = true;
            result.message = "已取消服务修复。";
            return result;
        }
        result.message = "无法启动服务修复程序。";
        return result;
    }
    Handle process(info.hProcess);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(120);
    for (;;) {
        const auto waitResult = WaitForSingleObject(process.value, 200);
        if (waitResult == WAIT_OBJECT_0) break;
        if (stop.stop_requested()) {
            result.cancelled = true;
            result.message = "已取消服务修复。";
            return result;
        }
        if (waitResult != WAIT_TIMEOUT || std::chrono::steady_clock::now() >= deadline) {
            result.message = "服务修复超时，请稍后重试。";
            return result;
        }
    }
    DWORD exitCode = 1;
    GetExitCodeProcess(process.value, &exitCode);
    std::string reportText;
    if (std::filesystem::is_regular_file(report)) {
        try {
            const auto bytes = readFile(report, 4096);
            reportText.assign(bytes.begin(), bytes.end());
        } catch (...) {}
        DeleteFileW(report.c_str());
    }
    while (!reportText.empty() && (reportText.back() == '\n' || reportText.back() == '\r')) reportText.pop_back();
    if (exitCode == 0) {
        result.succeeded = true;
        result.message = "本机服务已修复。";
        return result;
    }
    if (reportText.starts_with("FAIL ")) result.message = reportText.substr(5);
    else if (!reportText.empty()) result.message = reportText;
    else result.message = "服务修复失败，请稍后重试。";
    return result;
}

}
