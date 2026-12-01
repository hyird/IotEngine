#include "viewmodels/client_viewmodel.h"
#include "views/main_window.h"

#include <windows.h>
#undef GetCurrentTime
#include <shellapi.h>

#include <winrt/Microsoft.UI.Xaml.Controls.h>
#include <winrt/Microsoft.UI.Xaml.Markup.h>
#include <winrt/Microsoft.UI.Xaml.XamlTypeInfo.h>
#include <winrt/Microsoft.UI.Xaml.h>
#include <winrt/Windows.Foundation.Collections.h>
#include <winrt/Windows.Foundation.h>
#include <winrt/Windows.UI.Xaml.Interop.h>
#include <winrt/base.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>

using namespace winrt;
using namespace Microsoft::UI::Xaml;
using namespace Microsoft::UI::Xaml::Controls;
namespace fs = std::filesystem;

namespace {

struct StartupOptions {
    bool selfTest = false;
    fs::path report;
    fs::path preview;
};

StartupOptions gStartupOptions;
int gExitCode = 0;

struct App : ApplicationT<App, Markup::IXamlMetadataProvider> {
    XamlTypeInfo::XamlControlsXamlMetaDataProvider provider;
    Markup::IXamlType GetXamlType(hstring const& name) { return provider.GetXamlType(name); }
    Markup::IXamlType GetXamlType(Windows::UI::Xaml::Interop::TypeName const& type) { return provider.GetXamlType(type); }
    com_array<Markup::XmlnsDefinition> GetXmlnsDefinitions() { return provider.GetXmlnsDefinitions(); }

    std::shared_ptr<iotvpn::Json> fixtureState;
    std::shared_ptr<iotvpn::gui::ClientViewModel> viewModel;
    std::shared_ptr<iotvpn::gui::MainWindow> mainWindow;

    void OnLaunched(LaunchActivatedEventArgs const&) {
        try {
            Resources().MergedDictionaries().Append(XamlControlsResources());
            Resources().MergedDictionaries().Append(
                Markup::XamlReader::Load(iotvpn::gui::loadXamlResource(iotvpn::gui::kAppStylesXamlResourceId))
                    .as<ResourceDictionary>());
            if (gStartupOptions.selfTest) {
                fixtureState = std::make_shared<iotvpn::Json>();
                viewModel = std::make_shared<iotvpn::gui::ClientViewModel>(
                    iotvpn::gui::makeSelfTestDependencies(fixtureState));
            } else {
                viewModel = std::make_shared<iotvpn::gui::ClientViewModel>(
                    iotvpn::gui::makeLiveDependencies());
            }
            mainWindow = std::make_shared<iotvpn::gui::MainWindow>(viewModel, !gStartupOptions.selfTest);
            mainWindow->initialize();
            mainWindow->activate();
            if (gStartupOptions.selfTest) {
                runSelfTest();
            }
        } catch (hresult_error const& error) {
            fail(to_string(error.message()));
        } catch (std::exception const& error) {
            fail(error.what());
        }
    }

    void fail(std::string const& message) {
        gExitCode = 1;
        if (!gStartupOptions.report.empty()) {
            std::ofstream(gStartupOptions.report) << "FAIL " << message;
        }
        if (!gStartupOptions.selfTest) {
            MessageBoxW(nullptr, to_hstring(message).c_str(), L"iot-egine", MB_OK | MB_ICONERROR);
        }
        if (mainWindow && !mainWindow->isClosed()) {
            mainWindow->close();
        } else {
            Exit();
        }
    }

    fire_and_forget runSelfTest() {
        auto lifetime = get_strong();
        apartment_context ui;
        try {
            co_await resume_after(std::chrono::milliseconds(600));
            co_await ui;
            co_await mainWindow->capture(gStartupOptions.preview, L"login.png");

            mainWindow->setLoginInputs(L"demo", L"test-only");
            mainWindow->submitLogin();
            viewModel->refreshDevices();
            mainWindow->render();
            if (viewModel->devices().size() != 2) {
                throw std::runtime_error("WinUI login and device load failed");
            }
            co_await resume_after(std::chrono::milliseconds(300));
            co_await ui;
            co_await mainWindow->capture(gStartupOptions.preview, L"devices.png");

            mainWindow->setVpnToggle(false);
            if (viewModel->isVpnEnabled() || viewModel->selectedDeviceIds().size() != 1) {
                throw std::runtime_error("VPN off lost the saved selection");
            }
            viewModel->applySelection();
            mainWindow->render();
            if (viewModel->isVpnEnabled() || fixtureState->value("tunnelRunning", true)) {
                throw std::runtime_error("Saving while off started VPN");
            }
            co_await mainWindow->capture(gStartupOptions.preview, L"vpn-off.png");

            mainWindow->setVpnToggle(true);
            if (!viewModel->isVpnEnabled() || !fixtureState->value("tunnelRunning", false)) {
                throw std::runtime_error("VPN on did not connect");
            }

            mainWindow->setFirstDeviceChecked(false);
            if (!viewModel->selectedDeviceIds().empty()) {
                throw std::runtime_error("WinUI checkbox selection failed");
            }
            viewModel->applySelection();
            mainWindow->render();
            if (!viewModel->appliedDeviceIds().empty()) {
                throw std::runtime_error("WinUI apply failed");
            }

            mainWindow->setSearchText(L"西区");
            co_await resume_after(std::chrono::milliseconds(150));
            co_await ui;
            mainWindow->render();
            if (mainWindow->visibleDeviceCount() != 1) {
                throw std::runtime_error("WinUI search failed");
            }

            mainWindow->confirmLogout();
            co_await resume_after(std::chrono::milliseconds(350));
            co_await ui;
            co_await mainWindow->capture(gStartupOptions.preview, L"logout-confirm.png");
            mainWindow->clickDialogButton(L"取消");
            co_await resume_after(std::chrono::milliseconds(350));
            co_await ui;
            if (!viewModel->isLoggedIn() || mainWindow->isLogoutConfirming()) {
                throw std::runtime_error("Cancelling logout changed the session");
            }

            mainWindow->confirmLogout();
            co_await resume_after(std::chrono::milliseconds(350));
            co_await ui;
            mainWindow->clickDialogButton(L"退出登录");
            co_await resume_after(std::chrono::milliseconds(350));
            co_await ui;
            if (viewModel->isLoggedIn()) {
                throw std::runtime_error("WinUI logout failed");
            }

            mainWindow->resizeWindow(820, 640);
            co_await resume_after(std::chrono::milliseconds(300));
            co_await ui;
            co_await mainWindow->capture(gStartupOptions.preview, L"login-compact.png");

            if (!gStartupOptions.report.empty()) {
                std::ofstream(gStartupOptions.report)
                    << "PASS C++ WinUI 3 Fluent controls, login, VPN toggle with saved selection, devices, apply, search, cancelled logout and confirmed logout\n";
            }
            mainWindow->close();
        } catch (hresult_error const& error) {
            fail(to_string(error.message()));
        } catch (std::exception const& error) {
            fail(error.what());
        }
    }
};

} // namespace

int WINAPI wWinMain(HINSTANCE, HINSTANCE, PWSTR, int) {
    int argc{};
    auto argv = CommandLineToArgvW(GetCommandLineW(), &argc);
    for (int i = 1; i < argc; ++i) {
        const std::wstring arg = argv[i];
        if (arg == L"--self-test") {
            gStartupOptions.selfTest = true;
        } else if (arg == L"--report" && i + 1 < argc) {
            gStartupOptions.report = argv[++i];
        } else if (arg == L"--preview-dir" && i + 1 < argc) {
            gStartupOptions.preview = fs::absolute(argv[++i]);
        }
    }
    LocalFree(argv);
    if (!gStartupOptions.preview.empty()) {
        fs::create_directories(gStartupOptions.preview);
    }
    init_apartment(apartment_type::single_threaded);
    Application::Start([](auto&&) { make<App>(); });
    return gExitCode;
}
