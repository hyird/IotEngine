#include "main_window.h"

#include "../../common/files.h"
#include "../../common/win32.h"

#include <microsoft.ui.xaml.window.h>
#include <winrt/Microsoft.UI.Interop.h>
#include <winrt/Microsoft.UI.Windowing.h>
#include <winrt/Microsoft.UI.Xaml.Automation.Peers.h>
#include <winrt/Microsoft.UI.Xaml.Automation.Provider.h>
#include <winrt/Microsoft.UI.Xaml.Controls.Primitives.h>
#include <winrt/Microsoft.UI.Xaml.Input.h>
#include <winrt/Microsoft.UI.Xaml.Markup.h>
#include <winrt/Microsoft.UI.Xaml.Media.Imaging.h>
#include <winrt/Microsoft.UI.Xaml.Media.h>
#include <winrt/Microsoft.UI.h>
#include <winrt/Windows.Foundation.Collections.h>
#include <winrt/Windows.Graphics.Imaging.h>
#include <winrt/Windows.Graphics.h>
#include <winrt/Windows.Storage.Streams.h>
#include <winrt/Windows.Storage.h>
#include <winrt/Windows.System.h>
#include <winrt/Windows.UI.Text.h>
#include <winrt/base.h>

#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace iotvpn::gui {

namespace {

using namespace winrt;
using namespace Microsoft::UI::Xaml;
using namespace Microsoft::UI::Xaml::Controls;
using namespace Microsoft::UI::Xaml::Media;
using namespace Windows::Foundation;

Button findDialogButton(DependencyObject const& node, hstring const& label) {
    if (auto button = node.try_as<Button>(); button && unbox_value_or<hstring>(button.Content(), L"") == label) {
        return button;
    }
    for (int i = 0; i < VisualTreeHelper::GetChildrenCount(node); ++i) {
        if (auto found = findDialogButton(VisualTreeHelper::GetChild(node, i), label)) {
            return found;
        }
    }
    return nullptr;
}

} // namespace

hstring loadXamlResource(WORD resourceId) {
    const HMODULE module = GetModuleHandleW(nullptr);
    const HRSRC resource = FindResourceW(module, MAKEINTRESOURCEW(resourceId), RT_RCDATA);
    if (!resource) {
        throw_last_error();
    }
    const DWORD size = SizeofResource(module, resource);
    const HGLOBAL loaded = LoadResource(module, resource);
    if (!loaded || size == 0) {
        throw_last_error();
    }
    const auto* bytes = static_cast<const char*>(LockResource(loaded));
    if (!bytes) {
        throw std::runtime_error("Failed to lock embedded XAML resource");
    }
    std::string_view utf8Content(bytes, size);
    if (utf8Content.size() >= 3 &&
        static_cast<unsigned char>(utf8Content[0]) == 0xEF &&
        static_cast<unsigned char>(utf8Content[1]) == 0xBB &&
        static_cast<unsigned char>(utf8Content[2]) == 0xBF) {
        utf8Content.remove_prefix(3);
    }
    return to_hstring(utf8Content);
}

MainWindow::MainWindow(std::shared_ptr<ClientViewModel> viewModel, bool automaticTick)
    : viewModel_(std::move(viewModel)), automaticTick_(automaticTick) {}

MainWindow::~MainWindow() {
    if (timer_) {
        timer_.Stop();
    }
}

void MainWindow::initialize() {
    root_ = Markup::XamlReader::Load(loadXamlResource(kMainWindowXamlResourceId)).as<Grid>();
    const auto iconPath = (iotvpn::moduleDirectory() / L"product.svg").generic_wstring();
    control<Image>(L"ProductIcon").Source(Media::Imaging::SvgImageSource(Uri(L"file:///" + iconPath)));
    configureWindowFrame();
    bindEvents();
    loadInitialState();
    startTimer();
}

void MainWindow::activate() {
    if (window_) {
        window_.Activate();
    }
    render();
}

void MainWindow::close() {
    if (window_) {
        window_.Close();
    }
}

void MainWindow::configureWindowFrame() {
    window_ = Window();
    window_.Title(L"IotEngine");
    window_.Content(root_);
    const auto icon = LoadIconW(GetModuleHandleW(nullptr), MAKEINTRESOURCEW(1));
    if (!icon) {
        throw_last_error();
    }
    window_.AppWindow().SetIcon(Microsoft::UI::GetIconIdFromIcon(icon));
    window_.SystemBackdrop(MicaBackdrop());

    auto presenter = window_.AppWindow().Presenter().as<Microsoft::UI::Windowing::OverlappedPresenter>();
    HWND handle{};
    check_hresult(window_.as<IWindowNative>()->get_WindowHandle(&handle));
    const auto dpi = GetDpiForWindow(handle);
    const auto pixels = [dpi](int value) { return MulDiv(value, static_cast<int>(dpi), 96); };
    presenter.PreferredMinimumWidth(pixels(700));
    presenter.PreferredMinimumHeight(pixels(560));

    MONITORINFO monitor{sizeof(monitor)};
    GetMonitorInfoW(MonitorFromWindow(handle, MONITOR_DEFAULTTONEAREST), &monitor);
    const auto width = std::min(pixels(1040), static_cast<int>(monitor.rcWork.right - monitor.rcWork.left));
    const auto height = std::min(pixels(720), static_cast<int>(monitor.rcWork.bottom - monitor.rcWork.top));
    window_.AppWindow().Resize({width, height});
}

void MainWindow::bindEvents() {
    root_.SizeChanged([this](auto const&, auto const&) { applyResponsiveLayout(); });
    window_.Closed([this](auto const&, auto const&) {
        closed_ = true;
        if (timer_) {
            timer_.Stop();
        }
        viewModel_.reset();
    });
    control<Button>(L"Login").Click([this](auto const&, auto const&) { submitLogin(); });
    control<Button>(L"RepairService").Click([this](auto const&, auto const&) {
        if (viewModel_) {
            viewModel_->repairService();
            render();
        }
    });
    control<PasswordBox>(L"Password").KeyDown([this](auto const&, Input::KeyRoutedEventArgs const& event) {
        if (event.Key() == Windows::System::VirtualKey::Enter) {
            submitLogin();
            event.Handled(true);
        }
    });
    control<Button>(L"Logout").Click([this](auto const&, auto const&) { confirmLogout(); });
    for (const auto* name : {L"Refresh", L"RetrySession"}) {
        control<Button>(name).Click([this](auto const&, auto const&) {
            if (viewModel_) {
                viewModel_->refreshDevices();
                render();
            }
        });
    }
    control<Button>(L"Sync").Click([this](auto const&, auto const&) {
        if (viewModel_) {
            viewModel_->syncConfig();
            render();
        }
    });
    control<Button>(L"Apply").Click([this](auto const&, auto const&) {
        if (viewModel_) {
            viewModel_->applySelection();
            render();
        }
    });
    control<ToggleSwitch>(L"VpnEnabled").Toggled([this](auto const&, auto const&) {
        if (!updating_ && viewModel_) {
            viewModel_->setVpnEnabled(control<ToggleSwitch>(L"VpnEnabled").IsOn());
            render();
        }
    });
    control<TextBox>(L"Search").TextChanged([this](auto const&, auto const&) {
        if (viewModel_) {
            viewModel_->setSearchQuery(to_string(control<TextBox>(L"Search").Text()));
            renderedDeviceSignature_.clear();
            lastRenderedState_.reset();
            render();
        }
    });
    control<CheckBox>(L"Remember").Unchecked([this](auto const&, auto const&) {
        if (!updating_ && viewModel_) {
            viewModel_->clearSavedCredentials();
            render();
        }
    });
}

void MainWindow::applyResponsiveLayout() {
    const bool compact = root_.ActualWidth() < 760;
    control<Border>(L"LoginCard").Width(std::max(280.0, std::min(compact ? 440.0 : 760.0, root_.ActualWidth() - 64.0)));
    control<StackPanel>(L"Introduction").Visibility(compact ? Visibility::Collapsed : Visibility::Visible);
    control<Grid>(L"LoginColumns").ColumnDefinitions().GetAt(0).Width({compact ? 0.0 : 240.0, GridUnitType::Pixel});
    control<Grid>(L"LoginColumns").ColumnSpacing(compact ? 0 : 40);
}

void MainWindow::loadInitialState() {
    if (!viewModel_) {
        return;
    }
    SavedCredentials credentials;
    const bool loaded = viewModel_->loadSavedCredentials(credentials);
    if (loaded) {
        control<TextBox>(L"Username").Text(to_hstring(credentials.username));
        control<PasswordBox>(L"Password").Password(to_hstring(credentials.password));
    }
    updating_ = true;
    control<CheckBox>(L"Remember").IsChecked(loaded);
    updating_ = false;
    viewModel_->initialize();
}

void MainWindow::startTimer() {
    timer_ = DispatcherTimer();
    timer_.Interval(std::chrono::milliseconds(100));
    timer_.Tick([this](auto const&, auto const&) {
        if (viewModel_) {
            viewModel_->tick(automaticTick_ && !logoutConfirming_);
            render();
        }
    });
    timer_.Start();
}

void MainWindow::submitLogin() {
    if (!viewModel_ || !viewModel_->canInteract()) {
        return;
    }
    auto username = to_string(control<TextBox>(L"Username").Text());
    auto password = to_string(control<PasswordBox>(L"Password").Password());
    SecretStringGuard passwordGuard{password};
    const auto rememberChecked = control<CheckBox>(L"Remember").IsChecked();
    const bool remember = rememberChecked ? rememberChecked.GetBoolean() : false;
    if (viewModel_->login(std::move(username), std::move(password), remember) && !remember) {
        control<PasswordBox>(L"Password").Password(L"");
    }
    render();
}

fire_and_forget MainWindow::confirmLogout() {
    auto lifetime = shared_from_this();
    if (!viewModel_ || !viewModel_->canInteract() || logoutConfirming_) {
        co_return;
    }
    logoutConfirming_ = true;
    try {
        logoutDialog_ = ContentDialog();
        logoutDialog_.XamlRoot(root_.XamlRoot());
        logoutDialog_.Title(box_value(L"确认退出登录？"));
        logoutDialog_.Content(box_value(L"退出后会断开本机设备网络并停止配置同步。\n如果希望后台继续连接，只需关闭窗口。"));
        logoutDialog_.PrimaryButtonText(L"退出登录");
        logoutDialog_.CloseButtonText(L"取消");
        logoutDialog_.DefaultButton(ContentDialogButton::Close);
        const auto result = co_await logoutDialog_.ShowAsync();
        if (!closed_ && viewModel_ && result == ContentDialogResult::Primary) {
            viewModel_->logout();
            render();
        }
    } catch (hresult_error const&) {
        if (!closed_ && viewModel_) {
            viewModel_->setMessage("无法显示退出确认，请重试。");
            render();
        }
    }
    logoutDialog_ = nullptr;
    logoutConfirming_ = false;
}

void MainWindow::render() {
    if (updating_ || !viewModel_ || closed_) {
        return;
    }
    updating_ = true;
    struct Guard {
        bool& flag;
        ~Guard() { flag = false; }
    } guard{updating_};

    const auto state = viewModel_->viewState();
    if (lastRenderedState_ && *lastRenderedState_ == state) {
        return;
    }
    control<ScrollViewer>(L"LoginPanel").Visibility(state.loggedIn ? Visibility::Collapsed : Visibility::Visible);
    control<Grid>(L"DevicesPanel").Visibility(state.loggedIn ? Visibility::Visible : Visibility::Collapsed);
    control<StackPanel>(L"Account").Visibility(state.loggedIn ? Visibility::Visible : Visibility::Collapsed);
    control<TextBlock>(L"AccountName").Text(to_hstring(state.username));

    for (const auto* name : {L"Login", L"Logout", L"Refresh", L"Sync", L"Apply", L"RepairService", L"RetrySession"}) {
        control<Button>(name).IsEnabled(state.canInteract);
    }
    control<Button>(L"RepairService").Visibility(state.showRepairService ? Visibility::Visible : Visibility::Collapsed);
    control<Button>(L"RetrySession").Visibility(state.showRetrySession ? Visibility::Visible : Visibility::Collapsed);
    control<Button>(L"RepairService").Content(box_value(to_hstring(state.repairButtonText)));
    control<TextBox>(L"Username").IsEnabled(state.canInteract);
    control<PasswordBox>(L"Password").IsEnabled(state.canInteract);
    control<CheckBox>(L"Remember").IsEnabled(state.canInteract);
    control<Button>(L"Apply").IsEnabled(state.canApply);
    control<Button>(L"Login").Content(box_value(to_hstring(state.loginButtonText)));

    for (const auto* name : {L"LoginMessage", L"DeviceMessage"}) {
        auto bar = control<InfoBar>(name);
        bar.Message(to_hstring(state.message));
        bar.IsOpen(state.hasMessage);
    }

    auto vpnSwitch = control<ToggleSwitch>(L"VpnEnabled");
    vpnSwitch.IsEnabled(state.canToggleVpn);
    vpnSwitch.IsOn(state.vpnEnabled);

    control<TextBlock>(L"NetworkState").Text(to_hstring(state.networkStateText));
    control<TextBlock>(L"Address").Text(to_hstring(state.assignedAddressText));
    control<TextBlock>(L"SyncTime").Text(to_hstring(state.syncTimeText));
    control<TextBlock>(L"Selection").Text(to_hstring(state.selectionText));
    control<TextBlock>(L"Hint").Text(to_hstring(state.hintText));

    renderDeviceList(state);
    control<TextBlock>(L"Empty").Visibility(state.showEmpty ? Visibility::Visible : Visibility::Collapsed);
    control<TextBlock>(L"Empty").Text(to_hstring(state.emptyText));
    lastRenderedState_ = state;
}

void MainWindow::renderDeviceList(const ClientViewState& state) {
    auto list = control<ListView>(L"DeviceList");
    if (state.deviceSignature == renderedDeviceSignature_ && list.Items().Size() == state.devices.size()) {
        for (uint32_t i = 0; i < state.devices.size(); ++i) {
            if (auto row = list.Items().GetAt(i).try_as<CheckBox>()) {
                const auto current = row.IsChecked();
                if (!current || current.GetBoolean() != state.devices[i].selected) {
                    row.IsChecked(state.devices[i].selected);
                }
            }
        }
        return;
    }
    renderedDeviceSignature_ = state.deviceSignature;
    list.Items().Clear();
    for (const auto& device : state.devices) {
        CheckBox row;
        row.HorizontalAlignment(HorizontalAlignment::Stretch);
        row.HorizontalContentAlignment(HorizontalAlignment::Stretch);
        row.Padding({12, 12, 12, 12});

        StackPanel content;
        content.Spacing(5);

        TextBlock title;
        title.Text(to_hstring(device.title));
        title.FontWeight(Windows::UI::Text::FontWeights::SemiBold());
        content.Children().Append(title);

        TextBlock subtitle;
        subtitle.Text(to_hstring(device.subtitle));
        subtitle.TextWrapping(TextWrapping::Wrap);
        subtitle.Opacity(0.7);
        content.Children().Append(subtitle);

        row.Content(content);
        row.IsChecked(device.selected);
        row.Checked([this, id = device.id](auto const&, auto const&) {
            if (!updating_ && viewModel_) {
                viewModel_->setDeviceSelected(id, true);
                render();
            }
        });
        row.Unchecked([this, id = device.id](auto const&, auto const&) {
            if (!updating_ && viewModel_) {
                viewModel_->setDeviceSelected(id, false);
                render();
            }
        });
        list.Items().Append(row);
    }
}

IAsyncAction MainWindow::capture(const std::filesystem::path& directory, std::wstring fileName) {
    if (directory.empty()) {
        co_return;
    }
    Media::Imaging::RenderTargetBitmap bitmap;
    co_await bitmap.RenderAsync(root_);
    const auto buffer = co_await bitmap.GetPixelsAsync();
    auto folder = co_await Windows::Storage::StorageFolder::GetFolderFromPathAsync(directory.wstring());
    auto file = co_await folder.CreateFileAsync(fileName, Windows::Storage::CreationCollisionOption::ReplaceExisting);
    auto stream = co_await file.OpenAsync(Windows::Storage::FileAccessMode::ReadWrite);
    auto encoder = co_await Windows::Graphics::Imaging::BitmapEncoder::CreateAsync(
        Windows::Graphics::Imaging::BitmapEncoder::PngEncoderId(), stream);
    auto reader = Windows::Storage::Streams::DataReader::FromBuffer(buffer);
    std::vector<uint8_t> pixels(buffer.Length());
    reader.ReadBytes(pixels);
    encoder.SetPixelData(
        Windows::Graphics::Imaging::BitmapPixelFormat::Bgra8,
        Windows::Graphics::Imaging::BitmapAlphaMode::Premultiplied,
        bitmap.PixelWidth(),
        bitmap.PixelHeight(),
        96,
        96,
        pixels);
    co_await encoder.FlushAsync();
}

void MainWindow::clickDialogButton(hstring const& label) {
    auto button = findDialogButton(logoutDialog_, label);
    if (!button) {
        throw std::runtime_error("Logout confirmation button is missing");
    }
    Automation::Peers::ButtonAutomationPeer peer(button);
    peer.GetPattern(Automation::Peers::PatternInterface::Invoke)
        .as<Automation::Provider::IInvokeProvider>()
        .Invoke();
}

void MainWindow::setLoginInputs(hstring const& username, hstring const& password) {
    control<TextBox>(L"Username").Text(username);
    control<PasswordBox>(L"Password").Password(password);
}

void MainWindow::setVpnToggle(bool enabled) {
    control<ToggleSwitch>(L"VpnEnabled").IsOn(enabled);
}

void MainWindow::setFirstDeviceChecked(bool checked) {
    auto first = control<ListView>(L"DeviceList").Items().GetAt(0).as<CheckBox>();
    first.IsChecked(checked);
}

void MainWindow::setSearchText(hstring const& query) {
    control<TextBox>(L"Search").Text(query);
}

uint32_t MainWindow::visibleDeviceCount() {
    return control<ListView>(L"DeviceList").Items().Size();
}

void MainWindow::resizeWindow(int width, int height) {
    if (window_) {
        window_.AppWindow().Resize({width, height});
    }
}

} // namespace iotvpn::gui
