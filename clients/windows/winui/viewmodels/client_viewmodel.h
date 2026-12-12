#pragma once

#include "../services/connection_controller.h"
#include "../services/service_repair.h"

#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <set>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

namespace iotvpn::gui {

struct SavedCredentials {
    std::string username;
    std::string password;

    SavedCredentials() = default;
    ~SavedCredentials();
    SavedCredentials(const SavedCredentials&) = delete;
    SavedCredentials& operator=(const SavedCredentials&) = delete;
    SavedCredentials(SavedCredentials&&) noexcept = default;
    SavedCredentials& operator=(SavedCredentials&&) noexcept = default;
};

struct CredentialStore {
    std::function<bool(std::string&, std::string&)> load;
    std::function<void(const std::string&, const std::string&)> save;
    std::function<void()> clear;
};

struct DeviceItemView {
    std::string id;
    std::string title;
    std::string subtitle;
    bool selected = false;

    bool operator==(const DeviceItemView&) const = default;
};

struct ClientViewState {
    bool loggedIn = false;
    bool busy = false;
    bool repairing = false;
    bool canInteract = true;
    bool showRepairService = false;
    bool showRetrySession = false;
    std::string repairButtonText;
    std::string username;
    std::string loginButtonText;
    std::string message;
    bool hasMessage = false;
    bool vpnEnabled = false;
    bool canToggleVpn = false;
    bool canApply = false;
    std::string networkStateText;
    std::string assignedAddressText;
    std::string syncTimeText;
    std::string selectionText;
    std::string hintText;
    bool showEmpty = false;
    std::string emptyText;
    std::string deviceSignature;
    std::vector<DeviceItemView> devices;

    bool operator==(const ClientViewState&) const = default;
};

struct ClientDependencies {
    ConnectionController::Transport transport;
    CredentialStore credentials;
    std::function<iotvpn::ServiceRepairResult()> repairService;
    std::function<iotvpn::ServiceRepairResult(std::stop_token)> repairServiceCancellable;
    ConnectionController::Clock clock = [] { return std::chrono::steady_clock::now(); };
    bool synchronous = false;
    bool enableCredentials = true;
    bool enableServiceRepair = true;
};

std::string formatLocalTimestamp(const Json& status);
CredentialStore makeSystemCredentialStore();
ClientDependencies makeLiveDependencies();
ClientDependencies makeSelfTestDependencies(std::shared_ptr<Json> sharedState = nullptr);

class ClientViewModel {
public:
    explicit ClientViewModel(ClientDependencies dependencies);
    ~ClientViewModel();

    ClientViewModel(const ClientViewModel&) = delete;
    ClientViewModel& operator=(const ClientViewModel&) = delete;

    bool loadSavedCredentials(SavedCredentials& credentials);
    void clearSavedCredentials();
    void initialize();

    bool login(std::string username, std::string password, bool rememberCredentials);
    void logout();
    void refreshDevices();
    void syncConfig();
    void applySelection();
    void setVpnEnabled(bool enabled);
    void setDeviceSelected(const std::string& id, bool selected);
    void setSearchQuery(std::string query);
    void repairService();
    void setMessage(std::string message);

    void tick(bool automatic = true);
    ClientViewState viewState() const;

    bool isLoggedIn() const { return controller_->loggedIn; }
    bool isBusy() const { return controller_->busy; }
    bool isRepairing() const { return repairing_; }
    bool canInteract() const { return !controller_->busy && !repairing_; }
    bool isVpnEnabled() const { return controller_->vpnEnabled; }
    const std::set<std::string>& selectedDeviceIds() const { return controller_->selected; }
    const std::set<std::string>& appliedDeviceIds() const { return controller_->applied; }
    const std::vector<EdgeDevice>& devices() const { return controller_->devices; }

private:
    void completeRepair(const iotvpn::ServiceRepairResult& result);

    CredentialStore credentials_;
    std::shared_ptr<std::mutex> credentialGate_ = std::make_shared<std::mutex>();
    std::function<iotvpn::ServiceRepairResult()> repairService_;
    std::function<iotvpn::ServiceRepairResult(std::stop_token)> repairServiceCancellable_;
    bool synchronous_ = false;
    bool enableCredentials_ = true;
    bool enableServiceRepair_ = true;
    bool repairing_ = false;
    std::string searchQuery_;
    std::jthread repairWorker_;
    std::future<iotvpn::ServiceRepairResult> pendingRepair_;
    std::unique_ptr<ConnectionController> controller_;
};

} // namespace iotvpn::gui
