#pragma once

#include <windows.h>
#undef GetCurrentTime

#include <memory>
#include <stop_token>
#include <string>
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
    void renderDeviceList();
    void renderPoints(int selected = -1);

    void renderListenAddresses(const std::string& selected);
    void openSlaveDialog(bool editing);
    void closeSlaveDialog();
    void confirmSlaveDialog();

    void openPointDialog(int editIndex);
    void closePointDialog();
    void confirmPointDialog();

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
    void submitLogin();

    winrt::fire_and_forget send(Json request);

    bool layoutTest_ = false;
    ModbusViewModel model_;
    winrt::Microsoft::UI::Xaml::Window window_{ nullptr };
    winrt::Microsoft::UI::Xaml::Controls::Grid root_{ nullptr };
    std::vector<int> filteredDeviceIndices_;
    std::vector<std::string> listenAddresses_;
    std::string slaveDialogDeviceId_;
    bool fillingSelectors_ = false;
    bool slaveDialogEditing_ = false;
    bool slaveDialogDeviceLocked_ = false;
    int pointDialogEditIndex_ = -1;
    bool closed_ = false;
    bool busy_ = false;
    std::stop_source closing_;
};

} // namespace modbus_server::gui
