#pragma once

#include "../viewmodels/client_viewmodel.h"

#include <windows.h>
#undef GetCurrentTime

#include <winrt/Microsoft.UI.Xaml.Controls.h>
#include <winrt/Microsoft.UI.Xaml.h>
#include <winrt/Windows.Foundation.h>

#include <filesystem>
#include <memory>
#include <optional>
#include <string>

namespace iotvpn::gui {

constexpr WORD kMainWindowXamlResourceId = 101;
constexpr WORD kAppStylesXamlResourceId = 102;

winrt::hstring loadXamlResource(WORD resourceId);

class MainWindow : public std::enable_shared_from_this<MainWindow> {
public:
    MainWindow(std::shared_ptr<ClientViewModel> viewModel, bool automaticTick);
    ~MainWindow();

    MainWindow(const MainWindow&) = delete;
    MainWindow& operator=(const MainWindow&) = delete;

    void initialize();
    void activate();
    void close();
    void render();

    bool isClosed() const { return closed_; }
    bool isLogoutConfirming() const { return logoutConfirming_; }

    winrt::fire_and_forget confirmLogout();
    winrt::Windows::Foundation::IAsyncAction capture(const std::filesystem::path& directory, std::wstring fileName);

    void submitLogin();
    void clickDialogButton(winrt::hstring const& label);
    void setLoginInputs(winrt::hstring const& username, winrt::hstring const& password);
    void setVpnToggle(bool enabled);
    void setFirstDeviceChecked(bool checked);
    void setSearchText(winrt::hstring const& query);
    uint32_t visibleDeviceCount();
    void resizeWindow(int width, int height);

private:
    template <class T>
    T control(const wchar_t* name) {
        return root_.FindName(name).as<T>();
    }

    void configureWindowFrame();
    void bindEvents();
    void applyResponsiveLayout();
    void loadInitialState();
    void startTimer();
    void renderDeviceList(const ClientViewState& state);

    std::shared_ptr<ClientViewModel> viewModel_;
    bool automaticTick_ = true;
    winrt::Microsoft::UI::Xaml::Window window_{nullptr};
    winrt::Microsoft::UI::Xaml::Controls::Grid root_{nullptr};
    winrt::Microsoft::UI::Xaml::DispatcherTimer timer_{nullptr};
    winrt::Microsoft::UI::Xaml::Controls::ContentDialog logoutDialog_{nullptr};
    std::string renderedDeviceSignature_;
    std::optional<ClientViewState> lastRenderedState_;
    bool updating_ = false;
    bool closed_ = false;
    bool logoutConfirming_ = false;
};

} // namespace iotvpn::gui
