#include "../winui/viewmodels/client_viewmodel.h"
#include "../winui/services/connection_controller.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <iterator>
#include <mutex>
#include <stdexcept>
#include <thread>

using iotvpn::Json;
using iotvpn::gui::ConnectionController;
using namespace std::chrono_literals;

namespace {

void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

Json status(std::string state, std::string username, std::initializer_list<const char*> ids) {
    Json result{{"state", std::move(state)}, {"username", std::move(username)}, {"tunnelRunning", true}};
    result["edgeNodeIds"] = Json::array();
    for (const auto* id : ids) result["edgeNodeIds"].push_back(id);
    return result;
}

Json devices(std::initializer_list<const char*> ids) {
    Json result = Json::array();
    for (const auto* id : ids)
        result.push_back({{"id", id}, {"name", std::string("Device ") + id}, {"imei", "imei-" + std::string(id)},
                          {"virtualCidrs", Json::array({"100.96.0.0/24"})}, {"assignedIpv4", "100.96.0.2"}, {"online", true}});
    return result;
}

Json success(Json response = Json::object()) {
    response["success"] = true;
    return response;
}

void waitIdle(ConnectionController& controller) {
    for (int i = 0; i != 200 && controller.busy; ++i) {
        controller.tick(false);
        std::this_thread::sleep_for(1ms);
    }
    controller.tick(false);
    require(!controller.busy, "controller remained busy");
}

void testStatusRestore() {
    ConnectionController controller([](const Json& request, std::stop_token) {
        require(request["command"] == "status", "restore command mismatch");
        return success({{"status", status("Connected", "alice", {"a"})}});
    }, true);
    controller.request("status");
    require(controller.loggedIn && controller.connected, "status did not restore connection");
    require(controller.username == "alice" && controller.selected == std::set<std::string>{"a"}, "status restore state mismatch");
    require(controller.applied == controller.selected, "restored selection is not applied");
}

void testIdleRestoreAndExpiry() {
    auto now = std::chrono::steady_clock::time_point{};
    auto cached = status("Authenticated", "alice", {"a"});
    cached["tunnelRunning"] = false;
    int deviceCalls = 0;
    ConnectionController controller([&](const Json& request, std::stop_token) {
        if (request["command"] == "status") return success({{"status", cached}});
        require(request["command"] == "devices", "unexpected session operation");
        ++deviceCalls;
        return Json{{"success", false}, {"message", "Token invalid"}, {"status", status("AuthorizationRequired", "alice", {"a"})}};
    }, true, [&] { return now; });
    controller.request("status");
    controller.tick(false);
    require(!controller.loggedIn && controller.selected.empty() && deviceCalls == 0, "unverified account exposed its workspace or ignored suspended tick");
    controller.tick();
    require(!controller.loggedIn && !controller.restoringSession && controller.message.find("重新登录") != std::string::npos, "expired idle session did not prompt for re-login");
    now += 1h;
    controller.tick();
    require(deviceCalls == 1, "expired session triggered device polling");
}

void testSessionRetryAndManualRefresh() {
    auto now = std::chrono::steady_clock::time_point{};
    auto snapshot = status("Authenticated", "alice", {"a"});
    snapshot["tunnelRunning"] = false;
    int deviceCalls = 0;
    iotvpn::gui::ClientDependencies deps;
    deps.synchronous = true;
    deps.enableCredentials = false;
    deps.clock = [&] { return now; };
    deps.repairService = [] { return iotvpn::ServiceRepairResult{true, false, ""}; };
    deps.transport = [&](const Json& request, std::stop_token) {
        if (request["command"] == "status") return success({{"status", snapshot}});
        require(request["command"] == "devices", "session recovery attempted a login");
        ++deviceCalls;
        if (deviceCalls == 1) return Json{{"success", false}, {"status", snapshot}, {"message", "offline"}};
        if (deviceCalls == 2) return success({{"status", snapshot}, {"devices", devices({"a", "b"})}});
        return Json{{"success", false}, {"status", status("AuthorizationRequired", "alice", {})}, {"message", "revoked"}};
    };
    iotvpn::gui::ClientViewModel vm(std::move(deps));
    vm.repairService();
    vm.tick();
    auto failed = vm.viewState();
    require(!failed.loggedIn && failed.showRetrySession && failed.message == "offline", "temporary restore failure did not offer a manual retry");
    now += 1h;
    vm.tick();
    require(deviceCalls == 1, "temporary restore failure started a retry loop");
    vm.refreshDevices();
    vm.tick();
    auto restored = vm.viewState();
    require(restored.loggedIn && !restored.showRetrySession && restored.message.empty() && deviceCalls == 2 &&
            restored.devices.size() == 2 && restored.devices.front().selected, "manual retry failed to restore the selection exactly once");
    vm.setDeviceSelected("b", true);
    vm.refreshDevices();
    auto expired = vm.viewState();
    require(!expired.loggedIn && !expired.showRetrySession && !expired.vpnEnabled && expired.devices.empty() &&
            vm.selectedDeviceIds().empty() && expired.message.find("重新登录") != std::string::npos,
            "manual refresh left an expired account visible");
}

void testPendingRestoreCancellation() {
    std::atomic<bool> entered = false, cancelled = false;
    {
        ConnectionController controller([&](const Json& request, std::stop_token stop) {
            if (request["command"] == "status") return success({{"status", status("Authenticated", "alice", {"a"})}});
            entered = true;
            std::mutex mutex;
            std::condition_variable_any cv;
            std::unique_lock lock(mutex);
            cv.wait_for(lock, stop, 2s, [] { return false; });
            cancelled = stop.stop_requested();
            return success({{"devices", devices({"a"})}});
        });
        controller.request("status");
        waitIdle(controller);
        controller.tick();
        for (int i = 0; i != 200 && !entered; ++i) std::this_thread::sleep_for(1ms);
        require(entered && controller.busy && !controller.loggedIn && controller.devices.empty(), "pending initial load exposed the account");
    }
    require(cancelled, "closing the GUI did not cancel pending session recovery");
}

void testLoginAndDevices() {
    int calls = 0;
    ConnectionController controller([&](const Json& request, std::stop_token) {
        ++calls;
        if (request["command"] == "login") return success({{"status", status("Connected", "alice", {"a", "b"})}});
        require(request["command"] == "devices", "device load command mismatch");
        return success({{"devices", devices({"a", "b"})}});
    }, true);
    controller.request("login", {{"username", "alice"}, {"password", "secret"}});
    controller.tick(true);
    require(calls == 2 && controller.loggedIn, "login did not trigger device load");
    require(controller.devices.size() == 2 && controller.devices[0].subnet == "100.96.0.0/24", "device snapshot not loaded");
    require(controller.devices[1].online, "device online state lost");
}

void testSelectionAcrossFilterRefreshAndStatus() {
    int calls = 0;
    ConnectionController controller([&](const Json& request, std::stop_token) {
        ++calls;
        if (request["command"] == "devices") return success({{"devices", devices({"a", "b", "c"})}});
        require(request["command"] == "status", "refresh status command mismatch");
        return success({{"status", status("Connected", "alice", {"a"})}});
    }, true);
    controller.loggedIn = true;
    controller.applied = {"a"}; controller.selected = {"a"};
    controller.request("devices");
    require(controller.devices.size() == 3, "refresh did not update devices");
    controller.choose("b", true);
    require(controller.filtered("DEVICE B").size() == 1, "filter did not find selected device");
    controller.request("status");
    require(calls == 2 && controller.selected == std::set<std::string>{"a", "b"}, "status overwrote later selection");
    require(controller.applied == std::set<std::string>{"a"}, "server selection snapshot changed unexpectedly");
}

void testApplySnapshotsSelection() {
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false, release = false;
    Json received;
    ConnectionController controller([&](const Json& request, std::stop_token) {
        {
            std::lock_guard lock(mutex); received = request; entered = true;
        }
        cv.notify_one();
        std::unique_lock lock(mutex); cv.wait(lock, [&] { return release; });
        return success({{"status", status("Connected", "alice", {"a"})}});
    });
    controller.loggedIn = true; controller.applied = {"a"}; controller.selected = {"a"};
    controller.request("apply");
    { std::unique_lock lock(mutex); require(cv.wait_for(lock, 1s, [&] { return entered; }), "apply transport was not entered"); }
    controller.choose("b", true);
    { std::lock_guard lock(mutex); release = true; }
    cv.notify_one();
    waitIdle(controller);
    require(received["edgeNodeIds"] == Json::array({"a"}), "apply did not snapshot selection at request time");
    require(controller.selected == std::set<std::string>{"a", "b"}, "later selection was lost after apply");
}

void testApplyPreservesLatestEditWhenItMatchesOldApplied() {
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false, release = false;
    Json received;
    ConnectionController controller([&](const Json& request, std::stop_token stop) {
        {
            std::lock_guard lock(mutex);
            received = request;
            entered = true;
        }
        cv.notify_one();
        std::unique_lock lock(mutex);
        cv.wait_for(lock, 1500ms, [&] { return release || stop.stop_requested(); });
        if (stop.stop_requested()) return success();
        return success({{"status", status("Connected", "alice", {"a", "b"})}});
    });
    controller.loggedIn = true;
    controller.applied = {"a"};
    controller.selected = {"a", "b"};
    controller.request("apply");
    {
        std::unique_lock lock(mutex);
        require(cv.wait_for(lock, 1s, [&] { return entered; }), "revision apply transport was not entered");
    }
    controller.choose("b", false);
    require(controller.selected == std::set<std::string>{"a"}, "latest edit was not applied locally");
    {
        std::lock_guard lock(mutex);
        release = true;
    }
    cv.notify_one();
    waitIdle(controller);
    require(received["edgeNodeIds"] == Json::array({"a", "b"}), "revision apply did not snapshot initial selection");
    require(controller.applied == std::set<std::string>{"a", "b"}, "apply response did not update applied selection");
    require(controller.selected == std::set<std::string>{"a"}, "apply response overwrote latest matching edit");
}

void testLogoutAndAuthFailures() {
    int mode = 0;
    ConnectionController controller([&](const Json& request, std::stop_token) {
        if (mode == 0) { require(request["command"] == "logout", "logout command mismatch"); return success({{"message", "已退出"}}); }
        require(request["command"] == "login", "auth command mismatch");
        return Json{{"success", false}, {"message", "登录失败"}, {"status", Json{{"state", "AuthorizationRequired"}}}};
    }, true);
    controller.loggedIn = true; controller.selected = {"a"}; controller.applied = {"a"}; controller.devices = {{"a", "A", "i", "s", "ip", true}}; controller.message = "旧警告";
    controller.request("logout");
    require(!controller.loggedIn && controller.selected.empty() && controller.applied.empty() && controller.devices.empty(), "logout did not clear IPC state");
    require(controller.message == "已退出" && controller.status["state"] == "LoggedOut", "logout warning/state mismatch");
    mode = 1; controller.request("login", {{"username", "alice"}, {"password", "bad"}});
    require(!controller.loggedIn && controller.selected.empty() && controller.message == "登录失败", "auth failure did not return to login");
}

void testCrossAccountClear() {
    ConnectionController controller([](const Json& request, std::stop_token) {
        require(request["command"] == "login", "cross-account command mismatch");
        return success({{"status", status("Connected", "bob", {"b"})}});
    }, true);
    controller.loggedIn = true; controller.username = "alice"; controller.selected = {"a"}; controller.applied = {"a"}; controller.devices = {{"a", "A", "i", "s", "ip", true}};
    controller.request("login", {{"username", "bob"}, {"password", "secret"}});
    require(controller.username == "bob" && controller.selected == std::set<std::string>{"b"}, "cross-account selection leaked");
    require(controller.applied == std::set<std::string>{"b"}, "cross-account applied selection leaked");
    require(controller.devices.empty(), "cross-account devices leaked");
}

void testAsyncExceptions() {
    int calls = 0;
    ConnectionController controller([&](const Json&, std::stop_token) -> Json {
        if (++calls == 1) throw std::runtime_error("transport exploded");
        throw 7;
    });
    controller.request("status"); waitIdle(controller);
    require(controller.message == "transport exploded", "async standard exception was not surfaced");
    controller.request("status"); waitIdle(controller);
    require(controller.message == "本机服务请求未完成。", "async unknown exception was not surfaced");
}

void testDestructorCancelsBlockedTransport() {
    std::atomic<bool> entered = false, cancelled = false;
    const auto start = std::chrono::steady_clock::now();
    {
        ConnectionController controller([&](const Json&, std::stop_token stop) {
            entered = true;
            while (!stop.stop_requested()) std::this_thread::sleep_for(1ms);
            cancelled = true;
            return success();
        });
        controller.request("status");
        for (int i = 0; i != 200 && !entered; ++i) std::this_thread::sleep_for(1ms);
        require(entered, "blocked transport was not entered");
    }
    const auto elapsed = std::chrono::steady_clock::now() - start;
    require(cancelled, "destructor did not request transport cancellation");
    require(elapsed < 2s, "controller destructor exceeded two second cancellation bound");
}

void testServiceRepairNeeded() {
    ConnectionController controller([](const Json&, std::stop_token) {
        return Json{{"success",false},{"message","网络服务尚未启动，请点击修复服务。"},{"serviceRepair",true}};
    }, true);
    controller.request("status");
    require(!controller.loggedIn && controller.serviceRepairNeeded, "local service failure did not offer repair");
    require(controller.message.find("修复服务") != std::string::npos, "repair prompt missing");
    ConnectionController recovered([](const Json&, std::stop_token) {
        return success({{"status", status("LoggedOut", "", {})}});
    }, true);
    recovered.serviceRepairNeeded = true;
    recovered.request("status");
    require(!recovered.serviceRepairNeeded, "successful status did not clear repair");
}

void testDeviceRefreshOnRequest() {
    auto now=std::chrono::steady_clock::time_point{};
    int deviceCalls=0; bool online=false, fail=false;
    ConnectionController controller([&](const Json& request,std::stop_token) {
        if(request["command"]=="devices") {
            ++deviceCalls;
            if(fail) return Json{{"success",false},{"message","Temporary network failure"}};
            auto snapshot=devices({"a","b"}); snapshot[0]["online"]=online;
            return success({{"status",status("Connected","alice",{"a"})},{"devices",snapshot}});
        }
        if(request["command"]=="logout") return success();
        return success({{"status",status("Connected","alice",{"a"})}});
    },true,[&]{return now;});
    controller.request("status"); controller.tick();
    require(deviceCalls==1 && !controller.devices[0].online,"initial offline snapshot missing");
    controller.choose("b",true);
    online=true; now+=5s; controller.tick();
    require(deviceCalls==1,"device polling ran too early");
    now+=5s; controller.tick();
    require(deviceCalls==1,"idle GUI performed a periodic platform device query");
    controller.request("devices");
    require(deviceCalls==2 && controller.devices[0].online,"manual refresh did not update online state");
    require(controller.selected==std::set<std::string>{"a","b"},"manual refresh overwrote pending selection");
    require(controller.filtered("Device B").size()==1,"refresh broke active filtering");
    fail=true; controller.request("devices");
    require(deviceCalls==3 && controller.devices[0].online,"failed refresh fabricated offline devices");
    for(int i=0;i<20;++i) controller.tick();
    require(deviceCalls==3,"failed refresh caused a tight retry loop");
    fail=false; online=false; now+=10s; controller.tick();
    require(deviceCalls==3,"failed refresh caused periodic business retries");
    controller.request("devices");
    require(deviceCalls==4 && !controller.devices[0].online,"offline transition was not refreshed");
    controller.request("logout"); now+=20s; controller.tick();
    require(deviceCalls==4,"device polling continued after logout");
}

void testVpnIntentAndSavedSelection() {
    bool enabled=false, ready=false;
    auto now=std::chrono::steady_clock::time_point{};
    ConnectionController controller([&](const Json& request,std::stop_token) {
        const auto command=request.value("command","");
        if(command=="devices") return success({{"devices",devices({"a","b"})}});
        if(command=="apply") require(!request.value("vpnEnabled",true),"saving while off enabled VPN");
        if(command=="connect") enabled=true;
        auto snapshot=status(ready?"Connected":enabled?"Connecting":"Disconnected","alice",{"a"});
        snapshot["tunnelRunning"]=enabled; snapshot["vpnEnabled"]=enabled;
        if(request.contains("edgeNodeIds")) snapshot["edgeNodeIds"]=request["edgeNodeIds"];
        return success({{"status",snapshot}});
    },true,[&]{return now;});
    controller.request("status");
    controller.tick();
    require(!controller.vpnEnabled && controller.selected==std::set<std::string>{"a"},"off status lost selection");
    controller.choose("b",true); controller.request("apply");
    require(!controller.vpnEnabled && controller.applied==std::set<std::string>{"a","b"},"off apply lost selection");
    controller.request("connect");
    require(controller.vpnEnabled && !controller.connected && controller.selected==std::set<std::string>{"a","b"},"local adapter was mistaken for a ready Edge tunnel");
    ready=true; now+=1s; controller.tick();
    require(controller.connected,"GUI did not pick up local readiness during startup");
    auto retrying=status("Retrying","alice",{"a"}); retrying["error"]="平台连接已重置，服务正在自动重连。"; retrying["tunnelRunning"]=false;
    int poll=0;
    ConnectionController recovery([&](const Json&,std::stop_token) {
        return success({{"status",++poll==1?retrying:status("Connected","alice",{"a"})}});
    },true);
    recovery.request("status");
    require(recovery.message=="平台连接已重置，服务正在自动重连。","retrying error was not surfaced");
    recovery.request("status");
    require(recovery.connected && recovery.message.empty(),"connected status did not clear previous retry warning");
}

void testViewModelLoginAndCredentials() {
    using iotvpn::gui::ClientDependencies;
    using iotvpn::gui::ClientViewModel;
    using iotvpn::gui::SavedCredentials;

    std::string savedUser, savedPass;
    int clearCalls = 0;
    bool failSave = false;

    ClientDependencies deps;
    deps.synchronous = true;
    deps.enableCredentials = true;
    deps.enableServiceRepair = false;
    deps.credentials = {
        .load = [&](std::string& user, std::string& pass) {
            if (savedUser.empty()) return false;
            user = savedUser;
            pass = savedPass;
            return true;
        },
        .save = [&](const std::string& user, const std::string& pass) {
            if (failSave) throw std::runtime_error("cred write failed");
            savedUser = user;
            savedPass = pass;
        },
        .clear = [&] {
            ++clearCalls;
            savedUser.clear();
            savedPass.clear();
        },
    };
    deps.transport = [](const Json& request, std::stop_token) {
        if (request["command"] == "login") {
            require(request.contains("serverUrl") && !request["serverUrl"].get<std::string>().empty(),
                    "login payload missing serverUrl");
            return success({{"status", status("Connected", request["username"], {"a"})}});
        }
        return success({{"devices", devices({"a"})}});
    };

    ClientViewModel vm(std::move(deps));
    require(!vm.login("", "secret", true), "empty username should fail validation");
    require(vm.viewState().message == "请输入用户名和密码。", "validation error missing");

    require(vm.login("alice", "pw-123", true), "valid login should dispatch");
    require(savedUser == "alice" && savedPass == "pw-123", "remembered credentials were not saved");

    SavedCredentials loaded;
    require(vm.loadSavedCredentials(loaded) && loaded.username == "alice" && loaded.password == "pw-123",
            "saved credentials could not be reloaded");

    vm.clearSavedCredentials();
    require(clearCalls == 1 && savedUser.empty(), "clearSavedCredentials did not clear store");

    require(vm.login("bob", "pw-456", false), "unremembered login should dispatch");
    require(clearCalls == 2 && savedUser.empty(), "unremembered login did not clear stored credentials");

    failSave = true;
    require(vm.login("carol", "pw-789", true), "login with credential save failure should still dispatch");
    require(vm.viewState().message == "登录成功，但保存账号失败，请重试。", "credential save failure message missing");
}

void testViewModelStateProjectionAndRepair() {
    using iotvpn::gui::ClientDependencies;
    using iotvpn::gui::ClientViewModel;

    int statusCalls = 0;
    bool repairSuccess = false;
    ClientDependencies deps;
    deps.synchronous = true;
    deps.enableCredentials = false;
    deps.enableServiceRepair = true;
    deps.repairService = [&] {
        if (repairSuccess) return iotvpn::ServiceRepairResult{true, false, "本机服务已修复。"};
        return iotvpn::ServiceRepairResult{false, false, "服务修复失败，请稍后重试。"};
    };
    deps.transport = [&](const Json& request, std::stop_token) {
        if (request["command"] == "status") {
            ++statusCalls;
            auto snap = status("Disconnected", "alice", {});
            snap["tunnelRunning"] = false;
            snap["vpnEnabled"] = false;
            snap["assignedIpv4"] = "";
            return success({{"status", snap}});
        }
        if (request["command"] == "devices") {
            return success({{"devices", devices({"a", "b"})}});
        }
        return success();
    };

    ClientViewModel vm(std::move(deps));
    vm.setMessage("初始提示");
    require(vm.viewState().hasMessage && vm.viewState().message == "初始提示", "setMessage did not update viewState");

    vm.repairService();
    auto failedState = vm.viewState();
    require(failedState.showRepairService && !failedState.repairing, "failed repair should keep repair button visible");
    require(failedState.message == "服务修复失败，请稍后重试。", "failed repair message mismatch");

    repairSuccess = true;
    vm.repairService();
    vm.tick(true);
    auto state = vm.viewState();
    require(!state.showRepairService && statusCalls == 1, "successful repair did not trigger status refresh");
    require(state.loggedIn && state.networkStateText == "已断开", "network state label mismatch");
    require(state.assignedAddressText == "本机地址  尚未分配", "empty assigned address fallback mismatch");
    require(state.syncTimeText == "同步  尚未同步", "empty sync timestamp fallback mismatch");
    require(!state.canToggleVpn, "VPN toggle should be disabled when off and no device selected");
    require(state.devices.size() == 2 && !state.showEmpty, "devices view items missing");

    vm.setDeviceSelected("a", true);
    auto afterSelect = vm.viewState();
    require(afterSelect.canToggleVpn, "VPN toggle should be enabled after selecting a device");
    require(afterSelect.selectionText == "已选择 1 台 · 待应用", "pending selection indicator missing");
    require(afterSelect.deviceSignature == state.deviceSignature && afterSelect.devices[0].selected,
            "selection must update in place without changing list structure signature");

    vm.setSearchQuery("Device b");
    auto filtered = vm.viewState();
    require(filtered.devices.size() == 1 && filtered.devices[0].id == "b", "search query did not filter view devices");

    vm.setSearchQuery("non-existent");
    auto emptyFiltered = vm.viewState();
    require(emptyFiltered.showEmpty && emptyFiltered.emptyText == "没有匹配的设备", "filtered empty message mismatch");
    require(iotvpn::gui::formatLocalTimestamp({{"lastSyncAt", "invalid"}}) == "时间不可用",
            "invalid timestamp fallback mismatch");
}

void testExpiredStatusCancelsPendingToggle() {
    std::atomic<int> connects{0};
    ConnectionController controller([&](const Json& request, std::stop_token) {
        if (request["command"] == "connect") ++connects;
        return success({{"status", status("AuthorizationRequired", "alice", {"a"})}});
    });
    controller.loggedIn = true;
    controller.selected = controller.applied = {"a"};
    controller.request("status");
    controller.request("connect");
    require(controller.displayedVpnEnabled(), "toggle was not queued");
    waitIdle(controller);
    require(connects == 0 && !controller.loggedIn && !controller.displayedVpnEnabled() && controller.selected.empty(),
            "session expiry replayed a queued connect or left its switch on");
}

void testPendingVpnToggleAndQueuedRequestDuringStatus() {
    std::mutex mutex;
    std::condition_variable cv;
    bool statusEntered = false, releaseStatus = false, connectCalled = false;
    ConnectionController controller([&](const Json& request, std::stop_token) {
        if (request["command"] == "status") {
            {
                std::lock_guard lock(mutex);
                statusEntered = true;
            }
            cv.notify_one();
            std::unique_lock lock(mutex);
            cv.wait(lock, [&] { return releaseStatus; });
            return success({{"status", status("Disconnected", "alice", {"a"})}});
        }
        connectCalled = (request["command"] == "connect");
        return success({{"status", status("Connected", "alice", {"a"})}});
    });
    controller.loggedIn = true;
    controller.selected = {"a"};
    controller.applied = {"a"};
    controller.vpnEnabled = false;
    controller.request("status");
    {
        std::unique_lock lock(mutex);
        require(cv.wait_for(lock, 1s, [&] { return statusEntered; }), "status request did not start");
    }
    controller.request("connect");
    {
        std::lock_guard lock(mutex);
        releaseStatus = true;
    }
    cv.notify_one();
    waitIdle(controller);
    require(connectCalled && controller.vpnEnabled && controller.displayedVpnEnabled(),
            "user action during background status poll was dropped");

    // Failed status poll must discard queued user action and reset pending VPN state.
    statusEntered = false;
    releaseStatus = false;
    bool secondConnectCalled = false;
    ConnectionController failingController([&](const Json& request, std::stop_token) {
        if (request["command"] == "status") {
            {
                std::lock_guard lock(mutex);
                statusEntered = true;
            }
            cv.notify_one();
            std::unique_lock lock(mutex);
            cv.wait(lock, [&] { return releaseStatus; });
            return Json{{"success", false}, {"message", "service unavailable"}, {"serviceRepair", true}};
        }
        secondConnectCalled = true;
        return success({{"status", status("Connected", "alice", {"a"})}});
    });
    failingController.loggedIn = true;
    failingController.selected = {"a"};
    failingController.applied = {"a"};
    failingController.vpnEnabled = false;
    failingController.request("status");
    {
        std::unique_lock lock(mutex);
        require(cv.wait_for(lock, 1s, [&] { return statusEntered; }), "failing status did not start");
    }
    failingController.request("connect");
    require(failingController.displayedVpnEnabled(), "queued connect should reflect optimistic toggle");
    {
        std::lock_guard lock(mutex);
        releaseStatus = true;
    }
    cv.notify_one();
    waitIdle(failingController);
    require(!secondConnectCalled && !failingController.displayedVpnEnabled() && failingController.serviceRepairNeeded,
            "failed status poll did not clear queued request or pending VPN toggle");
}
} // namespace

int main() {
    const std::pair<const char*, void (*)()> tests[] = {
        {"status restore", testStatusRestore}, {"login and devices", testLoginAndDevices},
        {"idle session expiry", testIdleRestoreAndExpiry}, {"session retry and manual refresh", testSessionRetryAndManualRefresh},
        {"pending restore cancellation", testPendingRestoreCancellation},
        {"selection preservation", testSelectionAcrossFilterRefreshAndStatus}, {"apply snapshot", testApplySnapshotsSelection},
        {"apply selection revision", testApplyPreservesLatestEditWhenItMatchesOldApplied},
        {"logout and auth failure", testLogoutAndAuthFailures}, {"cross-account clear", testCrossAccountClear},
        {"async exceptions", testAsyncExceptions}, {"destructor cancellation", testDestructorCancelsBlockedTransport},
        {"service repair needed", testServiceRepairNeeded},
        {"device refresh on request", testDeviceRefreshOnRequest},
        {"VPN intent and saved selection", testVpnIntentAndSavedSelection},
        {"viewmodel login and credentials", testViewModelLoginAndCredentials},
        {"viewmodel state projection and repair", testViewModelStateProjectionAndRepair},
        {"expired status cancels pending toggle", testExpiredStatusCancelsPendingToggle},
        {"pending vpn toggle and queued request", testPendingVpnToggleAndQueuedRequestDuringStatus},
    };
    int passed = 0;
    for (const auto& [name, test] : tests) {
        try { test(); ++passed; std::cout << "PASS " << name << '\n'; }
        catch (const std::exception& error) { std::cerr << "FAIL " << name << ": " << error.what() << '\n'; return 1; }
    }
    std::cout << passed << "/" << std::size(tests) << " GUI controller checks passed\n";
    return 0;
}
