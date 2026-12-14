#include <mutex>
#include <stop_token>

#include "../common/win32.h"
#include "modbus.ipc.h"
#include "modbus.service.h"

namespace modbus_server {
namespace {

SERVICE_STATUS_HANDLE serviceHandle{};
std::stop_source shutdown;
std::mutex statusGate;
DWORD exitStatus = ERROR_SUCCESS;

void report(DWORD state, DWORD error = ERROR_SUCCESS) {
    std::lock_guard lock(statusGate);
    SERVICE_STATUS status{};
    status.dwServiceType = SERVICE_WIN32_OWN_PROCESS;
    status.dwCurrentState = state;
    status.dwControlsAccepted = state == SERVICE_RUNNING ? SERVICE_ACCEPT_STOP | SERVICE_ACCEPT_SHUTDOWN : 0;
    status.dwWin32ExitCode = error;
    if (state == SERVICE_START_PENDING || state == SERVICE_STOP_PENDING) {
        status.dwWaitHint = 30000;
        status.dwCheckPoint = 1;
    }
    SetServiceStatus(serviceHandle, &status);
}

DWORD WINAPI control(DWORD code, DWORD, LPVOID, LPVOID) {
    if (code == SERVICE_CONTROL_STOP || code == SERVICE_CONTROL_SHUTDOWN) {
        report(SERVICE_STOP_PENDING);
        shutdown.request_stop();
        return NO_ERROR;
    }
    return code == SERVICE_CONTROL_INTERROGATE ? NO_ERROR : ERROR_CALL_NOT_IMPLEMENTED;
}

void configureServiceRecovery() {
    SC_HANDLE scm = OpenSCManagerW(nullptr, nullptr, SC_MANAGER_CONNECT);
    if (!scm) {
        return;
    }
    SC_HANDLE service = OpenServiceW(scm, kServiceName, SERVICE_CHANGE_CONFIG | SERVICE_START);
    if (service) {
        SC_ACTION actions[3]{
            { SC_ACTION_RESTART, 5000 },
            { SC_ACTION_RESTART, 15000 },
            { SC_ACTION_RESTART, 30000 },
        };
        SERVICE_FAILURE_ACTIONSW failure{};
        failure.dwResetPeriod = 86400;
        failure.cActions = 3;
        failure.lpsaActions = actions;
        (void)ChangeServiceConfig2W(service, SERVICE_CONFIG_FAILURE_ACTIONS, &failure);
        SERVICE_FAILURE_ACTIONS_FLAG flag{ TRUE };
        (void)ChangeServiceConfig2W(service, SERVICE_CONFIG_FAILURE_ACTIONS_FLAG, &flag);
        CloseServiceHandle(service);
    }
    CloseServiceHandle(scm);
}

void WINAPI serviceMain(DWORD, LPWSTR*) {
    serviceHandle = RegisterServiceCtrlHandlerExW(kServiceName, control, nullptr);
    if (!serviceHandle) {
        exitStatus = GetLastError();
        return;
    }
    report(SERVICE_START_PENDING);
    try {
        SetDefaultDllDirectories(LOAD_LIBRARY_SEARCH_APPLICATION_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32);
        configureServiceRecovery();
        const auto owner = installedOwner();
        GatewayService service(shutdown.get_token());
        const iotvpn::PipeStream status{ kStatusEndpoint, [&service](std::stop_token stop, const iotvpn::PipeFrameSink& publish) {
                                            service.watchStatus(stop, publish);
                                        } };
        report(SERVICE_RUNNING);
        iotvpn::runPipeServer(kEndpoint, owner, shutdown.get_token(), [&service](const Json& request) {
            return service.execute(request);
        },
                              &status);
    } catch (const std::exception& error) {
        OutputDebugStringA(error.what());
        exitStatus = ERROR_GEN_FAILURE;
    }
    report(SERVICE_STOPPED, exitStatus);
}

} // namespace

int runService() {
    SERVICE_TABLE_ENTRYW entries[]{ { const_cast<LPWSTR>(kServiceName), serviceMain }, { nullptr, nullptr } };
    return StartServiceCtrlDispatcherW(entries) ? static_cast<int>(exitStatus) : static_cast<int>(GetLastError());
}

} // namespace modbus_server

int wmain() {
    return modbus_server::runService();
}
