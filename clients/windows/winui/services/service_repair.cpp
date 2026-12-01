#include "service_repair.h"
#include "../../common/files.h"
#include "../../common/win32.h"
#include <shellapi.h>

namespace iotvpn {
ServiceRepairResult repairLocalService() {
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
    const auto report = (std::filesystem::path(tempDirectory) / (L"iot-egine-repair-" + std::to_wstring(GetCurrentProcessId()) + L".txt")).wstring();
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
    if (WaitForSingleObject(process.value, 120000) == WAIT_TIMEOUT) {
        result.message = "服务修复超时，请稍后重试。";
        return result;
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
