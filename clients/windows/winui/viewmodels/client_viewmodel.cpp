#include "client_viewmodel.h"

#include "../../common/ipc.h"
#include "../../common/product.h"
#include "../../common/win32.h"
#include "../services/credentials.h"

#include <cstdio>
#include <map>
#include <utility>

namespace iotvpn::gui {

namespace {

constexpr std::size_t kMaxSelectedDevices = 64;

struct PasswordWipeGuard {
    std::string& value;
    ~PasswordWipeGuard() {
        if (!value.empty()) {
            SecureZeroMemory(value.data(), value.size());
        }
    }
};

std::string networkStateLabel(const std::string& state) {
    static const std::map<std::string, std::string> kLabels{
        {"Connected", "已连接"},
        {"Disconnected", "已断开"},
        {"Authenticated", "已登录"},
        {"Connecting", "连接中"},
        {"Retrying", "正在重试"},
        {"Revoked", "授权已撤销"},
        {"Error", "连接异常"},
    };
    if (const auto it = kLabels.find(state); it != kLabels.end()) {
        return it->second;
    }
    return state;
}

Json createDefaultFixtureState() {
    return {
        {"state", "Connected"},
        {"username", "demo"},
        {"assignedIpv4", "100.96.0.8"},
        {"vpnEnabled", true},
        {"tunnelRunning", true},
        {"edgeNodeIds", Json::array({"11111111-1111-4111-8111-111111111111"})},
    };
}

} // namespace

SavedCredentials::~SavedCredentials() {
    if (!password.empty()) {
        SecureZeroMemory(password.data(), password.size());
    }
}

std::string formatLocalTimestamp(const Json& status) {
    const auto syncText = text(status, "lastSyncAt");
    if (syncText.empty()) {
        return "尚未同步";
    }
    unsigned year{}, month{}, day{}, hour{}, minute{}, second{};
    if (sscanf_s(syncText.c_str(), "%u-%u-%uT%u:%u:%u", &year, &month, &day, &hour, &minute, &second) != 6) {
        return "时间不可用";
    }
    SYSTEMTIME utc{}, local{};
    utc.wYear = static_cast<WORD>(year);
    utc.wMonth = static_cast<WORD>(month);
    utc.wDay = static_cast<WORD>(day);
    utc.wHour = static_cast<WORD>(hour);
    utc.wMinute = static_cast<WORD>(minute);
    utc.wSecond = static_cast<WORD>(second);
    if (!SystemTimeToTzSpecificLocalTime(nullptr, &utc, &local)) {
        return "时间不可用";
    }
    char output[32]{};
    sprintf_s(output, "%04u-%02u-%02u %02u:%02u:%02u",
              local.wYear, local.wMonth, local.wDay, local.wHour, local.wMinute, local.wSecond);
    return output;
}

CredentialStore makeSystemCredentialStore() {
    return {
        .load = [](std::string& username, std::string& password) {
            return Credentials().load(username, password);
        },
        .save = [](const std::string& username, const std::string& password) {
            Credentials().save(username, password);
        },
        .clear = [] {
            Credentials().clear();
        },
    };
}

ClientDependencies makeLiveDependencies() {
    ClientDependencies dependencies;
    dependencies.transport = [](const Json& request, std::stop_token stop) {
        try {
            return iotvpn::pipeRequest({iotvpn::AgentService, iotvpn::PipeName}, request, 90000, stop);
        } catch (const iotvpn::LocalServiceError& error) {
            return Json{
                {"success", false},
                {"message", error.what()},
                {"serviceRepair", true},
            };
        }
    };
    dependencies.credentials = makeSystemCredentialStore();
    dependencies.repairServiceCancellable = [](std::stop_token stop) { return iotvpn::repairLocalService(stop); };
    dependencies.synchronous = false;
    dependencies.enableCredentials = true;
    dependencies.enableServiceRepair = true;
    return dependencies;
}

ClientDependencies makeSelfTestDependencies(std::shared_ptr<Json> sharedState) {
    auto state = sharedState ? std::move(sharedState) : std::make_shared<Json>(createDefaultFixtureState());
    if (!state->is_object() || state->empty()) {
        *state = createDefaultFixtureState();
    }
    ClientDependencies dependencies;
    dependencies.transport = [state](const Json& request, std::stop_token) {
        const auto command = request.value("command", "");
        if (command == "logout") {
            *state = {{"state", "LoggedOut"}, {"vpnEnabled", false}};
        } else if (command == "apply" || command == "connect") {
            (*state)["edgeNodeIds"] = request.at("edgeNodeIds");
            (*state)["vpnEnabled"] = command == "connect" || request.value("vpnEnabled", true);
            (*state)["tunnelRunning"] = (*state)["vpnEnabled"];
            (*state)["state"] = (*state)["vpnEnabled"].get<bool>() ? "Connected" : "Disconnected";
        } else if (command == "disconnect") {
            (*state)["state"] = "Disconnected";
            (*state)["tunnelRunning"] = false;
            (*state)["vpnEnabled"] = false;
        }
        return Json{
            {"success", true},
            {"status", *state},
            {"devices", Json::array({
                {{"id", "11111111-1111-4111-8111-111111111111"},
                 {"name", "东区泵站"},
                 {"imei", "867530900001001"},
                 {"online", true},
                 {"virtualCidrs", {"172.24.1.0/24"}},
                 {"assignedIpv4", "100.96.0.2"}},
                {{"id", "22222222-2222-4222-8222-222222222222"},
                 {"name", "西区闸门"},
                 {"imei", "867530900001002"},
                 {"online", false},
                 {"virtualCidrs", {"172.24.2.0/24"}},
                 {"assignedIpv4", "100.96.0.5"}},
            })},
        };
    };
    dependencies.synchronous = true;
    dependencies.enableCredentials = false;
    dependencies.enableServiceRepair = false;
    return dependencies;
}

ClientViewModel::ClientViewModel(ClientDependencies dependencies)
    : credentials_(std::move(dependencies.credentials)),
      repairService_(std::move(dependencies.repairService)),
      repairServiceCancellable_(std::move(dependencies.repairServiceCancellable)),
      synchronous_(dependencies.synchronous),
      enableCredentials_(dependencies.enableCredentials),
      enableServiceRepair_(dependencies.enableServiceRepair) {
    auto innerTransport = std::move(dependencies.transport);
    auto wrappedTransport = [innerTransport = std::move(innerTransport),
                             credentials = credentials_,
                             credentialGate = credentialGate_,
                             enableCredentials = enableCredentials_](const Json& request, std::stop_token stop) {
        auto result = innerTransport(request, stop);
        if (enableCredentials &&
            request.value("command", "") == "login" &&
            result.is_object() &&
            result.value("success", false)) {
            try {
                std::lock_guard lock(*credentialGate);
                if (request.value("rememberCredentials", false)) {
                    if (credentials.save) {
                        credentials.save(request.at("username").get_ref<const std::string&>(),
                                         request.at("password").get_ref<const std::string&>());
                    }
                } else if (credentials.clear) {
                    credentials.clear();
                }
            } catch (...) {
                result["message"] = "登录成功，但保存账号失败，请重试。";
            }
        }
        return result;
    };
    controller_ = std::make_unique<ConnectionController>(
        std::move(wrappedTransport),
        synchronous_,
        std::move(dependencies.clock));
}

ClientViewModel::~ClientViewModel() {
    repairWorker_.request_stop();
    if (repairWorker_.joinable()) {
        repairWorker_.join();
    }
}

bool ClientViewModel::loadSavedCredentials(SavedCredentials& credentials) {
    if (!enableCredentials_ || !credentials_.load) {
        return false;
    }
    try {
        std::lock_guard lock(*credentialGate_);
        return credentials_.load(credentials.username, credentials.password);
    } catch (...) {
        controller_->message = "无法读取已保存的账号，请重新输入。";
        return false;
    }
}

void ClientViewModel::clearSavedCredentials() {
    if (!enableCredentials_ || !credentials_.clear) {
        return;
    }
    try {
        std::lock_guard lock(*credentialGate_);
        credentials_.clear();
    } catch (...) {
        controller_->message = "无法清除已保存的账号，请重试。";
    }
}

void ClientViewModel::initialize() {
    if (!synchronous_) {
        controller_->request("status");
    }
}

bool ClientViewModel::login(std::string username, std::string password, bool rememberCredentials) {
    PasswordWipeGuard passwordGuard{password};
    if (!canInteract()) {
        return false;
    }
    if (username.empty() || password.empty()) {
        controller_->message = "请输入用户名和密码。";
        return false;
    }
    controller_->request("login", {
        {"username", std::move(username)},
        {"password", password},
        {"serverUrl", iotvpn::PlatformUrl},
        {"rememberCredentials", rememberCredentials},
    });
    return true;
}

void ClientViewModel::logout() {
    if (!canInteract()) {
        return;
    }
    controller_->request("logout");
}

void ClientViewModel::refreshDevices() {
    if (!canInteract()) {
        return;
    }
    controller_->request("devices");
}

void ClientViewModel::syncConfig() {
    if (!canInteract()) {
        return;
    }
    controller_->request("sync");
}

void ClientViewModel::applySelection() {
    if (!canInteract()) {
        return;
    }
    controller_->request("apply");
}

void ClientViewModel::setVpnEnabled(bool enabled) {
    if (!canInteract()) {
        return;
    }
    controller_->request(enabled ? "connect" : "disconnect");
}

void ClientViewModel::setDeviceSelected(const std::string& id, bool selected) {
    controller_->choose(id, selected);
}

void ClientViewModel::setSearchQuery(std::string query) {
    searchQuery_ = std::move(query);
}

void ClientViewModel::repairService() {
    if (!enableServiceRepair_ || !canInteract() || (!repairService_ && !repairServiceCancellable_)) {
        return;
    }
    repairing_ = true;
    controller_->message = "正在修复本机服务，请允许管理员权限。";
    const auto invokeRepair = [repair = repairService_, cancellable = repairServiceCancellable_](std::stop_token stop) {
        return cancellable ? cancellable(stop) : repair();
    };
    if (synchronous_) {
        iotvpn::ServiceRepairResult result;
        try {
            result = invokeRepair({});
        } catch (...) {
            result = {false, false, "服务修复失败，请稍后重试。"};
        }
        completeRepair(result);
        return;
    }
    std::promise<iotvpn::ServiceRepairResult> promise;
    pendingRepair_ = promise.get_future();
    repairWorker_ = std::jthread([invokeRepair, promise = std::move(promise)](std::stop_token stop) mutable {
        iotvpn::ServiceRepairResult result;
        try {
            result = invokeRepair(stop);
        } catch (...) {
            result = {false, false, "服务修复失败，请稍后重试。"};
        }
        promise.set_value(std::move(result));
    });
}

void ClientViewModel::setMessage(std::string message) {
    controller_->message = std::move(message);
}

void ClientViewModel::tick(bool automatic) {
    if (repairing_ && pendingRepair_.valid() &&
        pendingRepair_.wait_for(std::chrono::seconds(0)) == std::future_status::ready) {
        auto result = pendingRepair_.get();
        if (repairWorker_.joinable()) {
            repairWorker_.join();
        }
        completeRepair(result);
    }
    controller_->tick(automatic && !repairing_);
}

void ClientViewModel::completeRepair(const iotvpn::ServiceRepairResult& result) {
    repairing_ = false;
    controller_->message = result.message;
    controller_->serviceRepairNeeded = !result.succeeded;
    if (result.succeeded) {
        controller_->request("status");
    }
}

ClientViewState ClientViewModel::viewState() const {
    ClientViewState state;
    state.loggedIn = controller_->loggedIn;
    state.busy = controller_->busy;
    state.repairing = repairing_;
    state.canInteract = canInteract();
    state.showRepairService = controller_->serviceRepairNeeded;
    state.repairButtonText = repairing_ ? "正在修复…" : "修复服务";
    state.username = controller_->username;
    state.showRetrySession = controller_->restoringSession && !controller_->busy && !state.showRepairService;
    state.loginButtonText = controller_->busy ? (controller_->restoringSession ? "正在验证登录…" : "正在登录…") : "登录";
    state.message = controller_->message;
    state.hasMessage = !state.message.empty();
    state.vpnEnabled = controller_->displayedVpnEnabled();
    state.canApply = state.canInteract && controller_->selected.size() <= kMaxSelectedDevices;
    state.canToggleVpn = state.canInteract &&
                         (controller_->vpnEnabled ||
                          (!controller_->selected.empty() && controller_->selected.size() <= kMaxSelectedDevices));

    const auto statusState = text(controller_->status, "state");
    state.networkStateText = networkStateLabel(statusState);

    const auto assignedAddress = text(controller_->status, "assignedIpv4");
    state.assignedAddressText = "本机地址  " + (assignedAddress.empty() ? std::string("尚未分配") : assignedAddress);
    state.syncTimeText = "同步  " + formatLocalTimestamp(controller_->status);
    state.selectionText = "已选择 " + std::to_string(controller_->selected.size()) + " 台" +
                          (controller_->changed() ? " · 待应用" : "");
    state.hintText = !state.canInteract
                         ? "正在处理…"
                         : (controller_->vpnEnabled ? "关闭窗口后，VPN 继续运行" : "VPN 已关闭，所选设备和虚拟网段保留");

    const auto filteredDevices = controller_->filtered(searchQuery_);
    state.deviceSignature = searchQuery_;
    state.devices.reserve(filteredDevices.size());
    for (const auto& device : filteredDevices) {
        const bool isSelected = controller_->selected.contains(device.id);
        // Selection state is updated in place without rebuilding the ListView items.
        state.deviceSignature += device.id + '\x1f' + device.name + '\x1f' + device.imei + '\x1f' + device.subnet + '\x1f' + device.address +
                                 (device.online ? "1\x1e" : "0\x1e");
        state.devices.push_back({
            .id = device.id,
            .title = device.name + (device.online ? "  ·  在线" : "  ·  离线"),
            .subtitle = "IMEI " + device.imei + "    虚拟子网 " + device.subnet + "    设备地址 " + device.address,
            .selected = isSelected,
        });
    }
    state.showEmpty = state.devices.empty();
    state.emptyText = controller_->busy
                          ? "正在读取设备…"
                          : (controller_->devices.empty() ? "暂无可用设备" : "没有匹配的设备");
    return state;
}

} // namespace iotvpn::gui
