#include <cstdio>
#include <memory>
#include <string_view>
#include <winrt/Microsoft.UI.Xaml.Controls.h>
#include <winrt/Microsoft.UI.Xaml.Markup.h>
#include <winrt/Microsoft.UI.Xaml.XamlTypeInfo.h>
#include <winrt/Microsoft.UI.Xaml.h>
#include <winrt/Windows.Foundation.Collections.h>
#include <winrt/Windows.UI.Xaml.Interop.h>

#include "modbus_log.h"
#include "views/main_window.h"

namespace {
using namespace winrt;
using namespace Microsoft::UI::Xaml;
using namespace Microsoft::UI::Xaml::Controls;

bool gLayoutTest = false;
int gExitCode = 0;

struct App : ApplicationT<App, Markup::IXamlMetadataProvider> {
    XamlTypeInfo::XamlControlsXamlMetaDataProvider metadata;

    Markup::IXamlType GetXamlType(const hstring& name) { return metadata.GetXamlType(name); }

    Markup::IXamlType GetXamlType(const Windows::UI::Xaml::Interop::TypeName& type) { return metadata.GetXamlType(type); }

    com_array<Markup::XmlnsDefinition> GetXmlnsDefinitions() { return metadata.GetXmlnsDefinitions(); }

    std::shared_ptr<modbus_server::gui::MainWindow> mainWindow;

    void OnLaunched(const LaunchActivatedEventArgs&) {
        try {
            modbus_server::gui::writeClientLog({ { "event", "client-start" }, { "layoutTest", gLayoutTest } });
            Resources().MergedDictionaries().Append(XamlControlsResources());
            Resources().MergedDictionaries().Append(
                Markup::XamlReader::Load(modbus_server::gui::loadXamlResource(modbus_server::gui::kAppStylesXamlResourceId))
                    .as<ResourceDictionary>()
            );
            mainWindow = std::make_shared<modbus_server::gui::MainWindow>(gLayoutTest);
            mainWindow->initialize();
            mainWindow->activate();
            if (gLayoutTest) {
                mainWindow->runLayoutSelfTest();
                return;
            }
            mainWindow->requestInitialStatus();
        } catch (const hresult_error& error) {
            modbus_server::gui::writeClientLog({ { "event", "startup-error" }, { "hresult", error.code().value } });
            startupFailed(error.message().c_str());
        } catch (const std::exception& error) {
            modbus_server::gui::writeClientLog({ { "event", "startup-error" } });
            startupFailed(to_hstring(error.what()).c_str());
        }
    }

    void startupFailed(const wchar_t* message) {
        gExitCode = 1;
        if (gLayoutTest) {
            std::fputs(to_string(hstring{ message }).c_str(), stderr);
            std::fputc('\n', stderr);
        } else {
            MessageBoxW(nullptr, message, L"IotEngine Modbus Server", MB_OK | MB_ICONERROR);
        }
        Exit();
    }
};

} // namespace

int WINAPI wWinMain(HINSTANCE, HINSTANCE, PWSTR arguments, int) {
    gLayoutTest = std::wstring_view(arguments) == L"--layout-test";
    init_apartment(apartment_type::single_threaded);
    Application::Start([](auto&&) {
        make<App>();
    });
    return gExitCode;
}
