#pragma once

#include <windows.h>
#undef GetCurrentTime

#include <cstdint>
#include <memory>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <winrt/Microsoft.UI.Xaml.Controls.h>
#include <winrt/Microsoft.UI.Xaml.h>
#include <winrt/Windows.Foundation.h>

#include "../viewmodels/modbus_viewmodel.h"

namespace modbus_server::gui {

inline constexpr WORD kMainWindowXamlResourceId = 101;
inline constexpr WORD kAppStylesXamlResourceId = 102;

winrt::hstring loadXamlResource(WORD resourceId);

class MainWindow : public std::enable_shared_from_this<MainWindow> {
  public:
    explicit MainWindow(bool layoutTest);
    ~MainWindow();

    MainWindow(const MainWindow&) = delete;
    MainWindow& operator=(const MainWindow&) = delete;

    void initialize();
    void activate();
    void close();
    void runLayoutSelfTest();
    void requestInitialStatus();

    bool isClosed() const { return closed_; }

  private:
    template <typename T>
    T control(const wchar_t* name) const {
        return root_.FindName(name).as<T>();
    }

    std::string textValue(const wchar_t* field) const;
    int intValue(const wchar_t* field) const;

    void configureWindowFrame();
    void handleResize();
    void bindEvents();

    template <typename Action>
    void bindClick(const wchar_t* name, Action action);

    void showStatus(std::string message, winrt::Microsoft::UI::Xaml::Controls::InfoBarSeverity severity = winrt::Microsoft::UI::Xaml::Controls::InfoBarSeverity::Informational);
    void showDialogError(const wchar_t* name, std::string message);

    void updatePageVisibility();
    void updateRegisterPreview();
    void updateMappingHeader();
    void updateActions();
    void renderSlaveList();
    void refreshSlavePresentation();
    void renderDeviceList();
    void renderPoints(int selected = -1);

    void renderListenAddresses(const std::string& selected);
    void openSlaveDialog(bool editing);
    void closeSlaveDialog();
    void confirmSlaveDialog();

    void openPointDialog(int editIndex);
    void closePointDialog();
    void confirmPointDialog();
    void openBulkPointDialog();
    void closeBulkPointDialog();
    void renderBulkPointList();
    void confirmBulkPointDialog();
    void applyAutomaticMappings(std::optional<std::span<const int>> selection = std::nullopt);

    const Json* selectedSourcePoint() const;
    void applySourceTypeSuggestion();
    void updateOperations(const Json* mappedPoint = nullptr);
    void selectMappedPoint();
    void fillDevices(Json catalog);
    void fillPoints(std::string deviceId, Json catalog);
    void loadBoundPoints();
    void accessChanged();
    void areaChanged();
    void typeChanged();
    void handleDragReorder();
    void finishSlaveReorder();
    void submitLogin();

    void showGatewayStatus(const Json& state, std::string message, bool operationSucceeded = false);
    void applyGatewaySession(const Json& state, bool loaded);
    void startStatusWatch();
    void receiveGatewayStatus(const Json& state);
    winrt::fire_and_forget send(Json request, bool automaticMapping = false);

    bool layoutTest_ = false;
    ModbusViewModel model_;
    winrt::Microsoft::UI::Xaml::Window window_{ nullptr };
    winrt::Microsoft::UI::Xaml::Controls::Grid root_{ nullptr };
    std::vector<int> filteredDeviceIndices_;
    std::vector<std::string> listenAddresses_;
    std::string slaveDialogDeviceId_;
    bool fillingSelectors_ = false;
    bool draggingSlaves_ = false;
    bool slaveDialogEditing_ = false;
    bool slaveDialogDeviceLocked_ = false;
    int pointDialogEditIndex_ = -1;
    bool closed_ = false;
    bool busy_ = false;
    bool statusWatchDisconnected_ = false;
    std::pair<std::int64_t, std::uint64_t> displayedStatusVersion_{};
    Json pendingStatus_;
    std::stop_source closing_;
    std::jthread statusWatch_;
};

} // namespace modbus_server::gui
