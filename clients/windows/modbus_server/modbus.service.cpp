#include <atomic>
#include <mutex>
#include <stop_token>

#include "../common/platform_http.h"
#include "../common/win32.h"
#include "modbus.ipc.h"
#include "modbus.runtime.h"
#include "modbus.store.h"

namespace modbus_server {
namespace {

class Service {
  public:
    explicit Service(std::stop_token stop) : stop_(stop) {
        try {
            const auto stored = loadConfiguration();
            if (stored.is_null()) {
                return;
            }
            configuration_ = stored.at("settings");
            tokens_.refresh = loadRefresh();
            if (stored.at("enabled").get<bool>()) {
                start(false);
            }
        } catch (const std::exception& error) {
            startupError_ = error.what();
        }
    }

    Json execute(const Json& request) {
        const auto command = request.at("command").get<std::string>();
        if (command == "status") {
            return { { "success", true }, { "settings", configuration_ }, { "state", status() } };
        }
        if (command == "save") {
            requireStopped();
            auto settings = request.at("settings");
            (void)parseSettings(settings);
            saveConfiguration({ { "settings", settings }, { "enabled", false } });
            configuration_ = std::move(settings);
            startupError_.clear();
        } else if (command == "login") {
            requireStopped();
            const auto address = platformAddress();
            auto next = login(address, request.at("username").get_ref<const std::string&>(), request.at("password").get_ref<const std::string&>(), stop_);
            auto devices = platformDevices(address, next.access, stop_);
            saveRefresh(next.refresh);
            tokens_ = std::move(next);
            startupError_.clear();
            return { { "success", true }, { "state", status() }, { "devices", std::move(devices) } };
        } else if (command == "devices" || command == "points") {
            requireStopped();
            const auto device = command == "points" ? request.at("deviceId").get<std::string>() : std::string{};
            if (command == "points" && !uuid(device)) {
                throw std::invalid_argument("设备 ID 无效");
            }
            auto entries = catalog(device);
            return { { "success", true }, { "state", status() }, { command, std::move(entries) } };
        } else if (command == "start") {
            if (!runtime_) {
                start(true);
            }
        } else if (command == "stop") {
            stop();
            if (tokens_.refresh.empty()) {
                tokens_.refresh = loadRefresh();
            }
        } else if (command == "logout") {
            stop();
            clearRefresh();
            tokens_ = {};
        } else {
            throw std::invalid_argument("未知的 Modbus 服务操作");
        }
        return { { "success", true }, { "state", status() } };
    }

  private:
    void requireStopped() const {
        if (runtime_) {
            throw std::runtime_error("请先停止网关，再修改配置或登录");
        }
    }

    Json catalog(std::string_view device) {
        const auto address = platformAddress();
        if (tokens_.refresh.empty()) {
            tokens_.refresh = loadRefresh();
        }
        if (tokens_.refresh.empty()) {
            throw std::runtime_error("请先登录平台");
        }
        const auto query = [&] {
            return device.empty() ? platformDevices(address, tokens_.access, stop_) : platformPoints(address, tokens_.access, device, stop_);
        };
        if (!tokens_.access.empty()) {
            try {
                return query();
            } catch (const iotvpn::PlatformHttpError& error) {
                if (!error.isTokenExpired()) {
                    throw;
                }
            }
        }
        auto renewed = renewSession(address, tokens_.refresh, stop_);
        saveRefresh(renewed.refresh);
        tokens_ = std::move(renewed);
        return query();
    }

    void start(bool persist) {
        auto settings = parseSettings(configuration_);
        if (tokens_.refresh.empty()) {
            tokens_.refresh = loadRefresh();
        }
        auto pending = std::make_unique<ModbusRuntime>(std::move(settings), tokens_, saveRefresh);
        if (persist) {
            saveConfiguration({ { "settings", configuration_ }, { "enabled", true } });
        }
        runtime_ = std::move(pending);
        startupError_.clear();
    }

    static bool hasConfiguredPoints(const Json& config) {
        return std::ranges::any_of(config.at("slaves"), [](const Json& slave) {
            return !slave.at("points").empty();
        });
    }

    void stop() {
        if (runtime_ || hasConfiguredPoints(configuration_)) {
            saveConfiguration({ { "settings", configuration_ }, { "enabled", false } });
        }
        if (runtime_) {
            runtime_.reset();
            tokens_ = {};
        }
        startupError_.clear();
    }

    Json status() const {
        auto value = runtime_ ? runtime_->status() : Json{ { "running", false }, { "ready", false }, { "platform", "网关已停止" } };
        value["error"] = startupError_;
        value["loggedIn"] = runtime_ || !tokens_.refresh.empty();
        return value;
    }

    std::stop_token stop_;
    Json configuration_ = defaultSettings();
    Tokens tokens_;
    std::unique_ptr<ModbusRuntime> runtime_;
    std::string startupError_;
};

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

void WINAPI serviceMain(DWORD, LPWSTR*) {
    serviceHandle = RegisterServiceCtrlHandlerExW(kServiceName, control, nullptr);
    if (!serviceHandle) {
        exitStatus = GetLastError();
        return;
    }
    report(SERVICE_START_PENDING);
    try {
        SetDefaultDllDirectories(LOAD_LIBRARY_SEARCH_APPLICATION_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32);
        const auto owner = installedOwner();
        Service service(shutdown.get_token());
        report(SERVICE_RUNNING);
        iotvpn::runPipeServer(kEndpoint, owner, shutdown.get_token(), [&service](const Json& request) {
            return service.execute(request);
        });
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
