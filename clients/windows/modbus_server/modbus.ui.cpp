#include <windows.h>

#include "modbus.ipc.h"
#undef GetCurrentTime
#include <algorithm>
#include <array>
#include <cmath>
#include <sstream>
#include <stop_token>
#include <winrt/Microsoft.UI.Dispatching.h>
#include <winrt/Microsoft.UI.Windowing.h>
#include <winrt/Microsoft.UI.Xaml.Controls.Primitives.h>
#include <winrt/Microsoft.UI.Xaml.Controls.h>
#include <winrt/Microsoft.UI.Xaml.Markup.h>
#include <winrt/Microsoft.UI.Xaml.XamlTypeInfo.h>
#include <winrt/Microsoft.UI.Xaml.h>
#include <winrt/Windows.Foundation.Collections.h>
#include <winrt/Windows.Foundation.h>
#include <winrt/Windows.Graphics.h>
#include <winrt/Windows.UI.Xaml.Interop.h>

namespace {
using namespace winrt;
using namespace Microsoft::UI::Xaml;
using namespace Microsoft::UI::Xaml::Controls;
using iotvpn::Json;
bool layoutTest = false;
int exitCode = 0;
constexpr std::array<std::string_view, 4> kAreas{ "coil", "discreteInput", "holding", "input" };
constexpr std::array<std::string_view, 9> kTypes{ "BOOL", "INT16", "UINT16", "INT32", "UINT32", "FLOAT32", "INT64", "UINT64", "FLOAT64" };

const wchar_t* kLayout = LR"XAML(
<Grid xmlns="http://schemas.microsoft.com/winfx/2006/xaml/presentation" xmlns:x="http://schemas.microsoft.com/winfx/2006/xaml"
      Background="{ThemeResource ApplicationPageBackgroundThemeBrush}" RowSpacing="12" Padding="24,18">
 <Grid.RowDefinitions><RowDefinition Height="Auto"/><RowDefinition Height="Auto"/><RowDefinition Height="*"/></Grid.RowDefinitions>
 <StackPanel Spacing="8">
  <TextBlock Text="Modbus Server" Style="{StaticResource TitleTextBlockStyle}"/>
  <StackPanel Orientation="Horizontal" Spacing="8">
   <Button x:Name="Start" Content="启动网关"/><Button x:Name="Stop" Content="停止网关"/>
   <Button x:Name="Refresh" Content="刷新状态"/>
  </StackPanel>
 </StackPanel>
 <InfoBar x:Name="Status" Grid.Row="1" IsOpen="True" IsClosable="False" Message="正在读取后台服务状态…"/>
 <ScrollViewer Grid.Row="2" HorizontalScrollBarVisibility="Disabled" VerticalScrollBarVisibility="Auto">
  <StackPanel Padding="0,0,12,12" Spacing="14">
   <TextBlock Text="平台连接" Style="{StaticResource SubtitleTextBlockStyle}"/>
   <TextBlock x:Name="PlatformAddress" TextWrapping="Wrap"/>
   <Grid ColumnSpacing="10">
    <Grid.ColumnDefinitions><ColumnDefinition Width="*"/><ColumnDefinition Width="*"/></Grid.ColumnDefinitions>
    <TextBox x:Name="Username" Header="账号"/><PasswordBox x:Name="Password" Grid.Column="1" Header="密码"/>
   </Grid>
   <StackPanel Orientation="Horizontal" Spacing="8">
    <Button x:Name="Login" Content="登录"/><Button x:Name="Logout" Content="注销本机登录"/>
   </StackPanel>
   <TextBlock Text="TCP 监听设置" Style="{StaticResource SubtitleTextBlockStyle}"/>
   <Grid ColumnSpacing="10">
    <Grid.ColumnDefinitions><ColumnDefinition Width="*"/><ColumnDefinition Width="*"/></Grid.ColumnDefinitions>
    <NumberBox x:Name="Unit" Header="从站 ID" Minimum="1" Maximum="247" Value="1"/>
    <NumberBox x:Name="Timeout" Grid.Column="1" Header="写入超时（秒）" Minimum="1" Maximum="120" Value="30"/>
   </Grid>
   <Grid ColumnSpacing="10">
    <Grid.ColumnDefinitions><ColumnDefinition Width="*"/><ColumnDefinition Width="*"/></Grid.ColumnDefinitions>
    <TextBox x:Name="TcpAddress" Header="绑定 IPv4 地址" Text="127.0.0.1"/>
    <NumberBox x:Name="TcpPort" Grid.Column="1" Header="TCP 端口" Minimum="1" Maximum="65535" Value="502"/>
   </Grid>
   <TextBox x:Name="TcpClients" Header="允许访问的客户端 IPv4（用空格分隔，绑定非回环网卡时必填）"/>
   <TextBlock Text="寄存器映射" Style="{StaticResource SubtitleTextBlockStyle}"/>
   <Button x:Name="RefreshDevices" Content="刷新设备列表"/>
   <ListView x:Name="Points" Height="155" Header="选择一个点位进行编辑"/>
   <Grid ColumnSpacing="10">
    <Grid.ColumnDefinitions><ColumnDefinition Width="*"/><ColumnDefinition Width="*"/></Grid.ColumnDefinitions>
    <ComboBox x:Name="Devices" Header="设备" PlaceholderText="选择设备" HorizontalAlignment="Stretch"/>
    <ComboBox x:Name="DevicePoints" Grid.Column="1" Header="点位" PlaceholderText="选择点位" HorizontalAlignment="Stretch"/>
   </Grid>
   <ComboBox x:Name="Operations" Header="写入操作" PlaceholderText="该点位没有可用写入操作" HorizontalAlignment="Stretch"/>
   <Grid ColumnSpacing="10">
    <Grid.ColumnDefinitions><ColumnDefinition Width="*"/><ColumnDefinition Width="*"/><ColumnDefinition Width="*"/></Grid.ColumnDefinitions>
    <ComboBox x:Name="Area" Header="寄存器区" SelectedIndex="2">
     <x:String>线圈</x:String><x:String>离散输入</x:String><x:String>保持寄存器</x:String><x:String>输入寄存器</x:String>
    </ComboBox>
    <ComboBox x:Name="Type" Grid.Column="1" Header="数据类型" SelectedIndex="2">
     <x:String>BOOL</x:String><x:String>INT16</x:String><x:String>UINT16</x:String><x:String>INT32</x:String>
     <x:String>UINT32</x:String><x:String>FLOAT32</x:String><x:String>INT64</x:String><x:String>UINT64</x:String><x:String>FLOAT64</x:String>
    </ComboBox>
    <NumberBox x:Name="Address" Grid.Column="2" Header="零基地址" Minimum="0" Maximum="65535" Value="0"/>
   </Grid>
   <CheckBox x:Name="Writable" Content="允许写入设备"/>
   <StackPanel Orientation="Horizontal" Spacing="8">
    <Button x:Name="AddPoint" Content="新增点位"/><Button x:Name="EditPoint" Content="更新选中点位"/>
    <Button x:Name="RemovePoint" Content="删除选中点位"/>
   </StackPanel>
   <Button x:Name="Save" Content="保存配置" Style="{StaticResource AccentButtonStyle}"/>
  </StackPanel>
 </ScrollViewer>
</Grid>
)XAML";

struct App : ApplicationT<App, Markup::IXamlMetadataProvider> {
    XamlTypeInfo::XamlControlsXamlMetaDataProvider metadata;

    Markup::IXamlType GetXamlType(const hstring& name) { return metadata.GetXamlType(name); }

    Markup::IXamlType GetXamlType(const Windows::UI::Xaml::Interop::TypeName& type) { return metadata.GetXamlType(type); }

    com_array<Markup::XmlnsDefinition> GetXmlnsDefinitions() { return metadata.GetXmlnsDefinitions(); }

    Window window{ nullptr };
    Grid root{ nullptr };
    Json points = Json::array();
    Json devices = Json::array();
    Json devicePoints = Json::array();
    std::string pointsDevice;
    bool fillingSelectors = false;
    bool loggedIn = false;
    bool closed = false;
    bool busy = false;
    bool running = false;
    bool loaded = false;
    std::stop_source closing;

    template <typename T>
    T control(const wchar_t* name) const { return root.FindName(name).as<T>(); }

    std::string value(const wchar_t* field) const { return to_string(control<TextBox>(field).Text()); }

    bool checked(const wchar_t* field) const { return unbox_value_or<bool>(control<CheckBox>(field).IsChecked(), false); }

    int number(const wchar_t* field) const {
        const auto box = control<NumberBox>(field);
        const auto result = box.Value();
        if (!std::isfinite(result) || std::trunc(result) != result || result < box.Minimum() || result > box.Maximum()) {
            throw std::invalid_argument("请输入范围内的整数");
        }
        return static_cast<int>(result);
    }

    void show(std::string message, InfoBarSeverity severity = InfoBarSeverity::Informational) {
        const auto status = control<InfoBar>(L"Status");
        status.Message(to_hstring(message));
        status.Severity(severity);
    }

    void updateActions() {
        for (const auto* name : { L"Save", L"Login" }) {
            control<Button>(name).IsEnabled(loaded && !busy && !running);
        }
        control<Button>(L"Start").IsEnabled(loaded && !busy && !running);
        control<Button>(L"Stop").IsEnabled(loaded && !busy && running);
        control<Button>(L"Logout").IsEnabled(loaded && !busy);
        control<Button>(L"Refresh").IsEnabled(!busy);
        const bool editing = loggedIn && !running && !busy;
        control<Button>(L"RefreshDevices").IsEnabled(editing);
        control<ComboBox>(L"Devices").IsEnabled(editing && !devices.empty());
        control<ComboBox>(L"DevicePoints").IsEnabled(editing && !devicePoints.empty());
        const bool canWrite = editing && control<ComboBox>(L"Operations").Items().Size() != 0;
        control<ComboBox>(L"Operations").IsEnabled(canWrite);
        control<CheckBox>(L"Writable").IsEnabled(canWrite);
    }

    template <typename T>
    void bind(const wchar_t* name, T action) {
        control<Button>(name).Click([this, action](auto&&, auto&&) {
            if (busy) {
                return;
            }
            try {
                action();
            } catch (const std::exception& error) {
                show(error.what(), InfoBarSeverity::Error);
            } catch (const hresult_error& error) {
                show(to_string(error.message()), InfoBarSeverity::Error);
            }
        });
    }

    Json settings() const {
        Json clients = Json::array();
        std::istringstream addresses(value(L"TcpClients"));
        for (std::string address; addresses >> address;) {
            clients.push_back(std::move(address));
        }
        return {
            { "unit", number(L"Unit") },
            { "writeTimeout", number(L"Timeout") },
            { "tcp", { { "address", value(L"TcpAddress") }, { "port", number(L"TcpPort") }, { "clients", std::move(clients) } } },
            { "points", points },
        };
    }

    void renderPoints(int selected = -1) {
        auto list = control<ListView>(L"Points");
        list.Items().Clear();
        for (const auto& point : points) {
            const auto address = std::to_string(point.at("address").get<int>());
            auto label = point.at("area").get<std::string>() + " " + address + " · " +
                point.at("type").get<std::string>() + " · " + point.at("elementId").get<std::string>();
            if (point.value("writable", false)) {
                label += " · 可写";
            }
            list.Items().Append(box_value(to_hstring(label)));
        }
        list.SelectedIndex(selected);
    }

    void showPoint() {
        const auto selected = control<ListView>(L"Points").SelectedIndex();
        if (selected < 0 || static_cast<std::size_t>(selected) >= points.size()) {
            return;
        }
        const auto& point = points[selected];
        control<ComboBox>(L"Area").SelectedIndex(static_cast<int>(std::ranges::find(kAreas, point.at("area").get<std::string>()) - kAreas.begin()));
        control<ComboBox>(L"Type").SelectedIndex(static_cast<int>(std::ranges::find(kTypes, point.at("type").get<std::string>()) - kTypes.begin()));
        control<NumberBox>(L"Address").Value(point.at("address").get<double>());
        const auto target = indexOf(devices, point.at("deviceId").get_ref<const std::string&>());
        if (control<ComboBox>(L"Devices").SelectedIndex() == target) {
            selectMappedPoint();
        } else {
            control<ComboBox>(L"Devices").SelectedIndex(target);
        }
    }

    void editPoint(bool replace) {
        auto selected = control<ListView>(L"Points").SelectedIndex();
        if (replace && selected < 0) {
            throw std::invalid_argument("请先选择要更新的点位");
        }
        const auto deviceIndex = control<ComboBox>(L"Devices").SelectedIndex();
        const auto pointIndex = control<ComboBox>(L"DevicePoints").SelectedIndex();
        if (deviceIndex < 0 || pointIndex < 0 || devices[deviceIndex].at("id") != Json(pointsDevice)) {
            throw std::invalid_argument("请从平台列表选择设备和点位");
        }
        const auto& item = devicePoints.at(pointIndex);
        const auto& operations = item.at("operations");
        const auto operationIndex = control<ComboBox>(L"Operations").SelectedIndex();
        const bool writable = checked(L"Writable");
        if (writable && operationIndex < 0) {
            throw std::invalid_argument("请为可写点位选择写入操作");
        }
        auto operation = writable ? operations.at(operationIndex).at("id").get<std::string>() : std::string{};
        Json point{ { "deviceId", pointsDevice }, { "elementId", item.at("id") }, { "mqttMessageId", std::move(operation) }, { "area", kAreas.at(control<ComboBox>(L"Area").SelectedIndex()) }, { "type", kTypes.at(control<ComboBox>(L"Type").SelectedIndex()) }, { "address", number(L"Address") }, { "writable", writable } };
        if (replace) {
            points.at(selected) = std::move(point);
        } else {
            selected = static_cast<int>(points.size());
            points.push_back(std::move(point));
        }
        renderPoints(selected);
    }

    static int indexOf(const Json& entries, std::string_view id) {
        const auto found = std::ranges::find_if(entries, [id](const Json& entry) {
            return std::string_view(entry.at("id").get_ref<const std::string&>()) == id;
        });
        return found == entries.end() ? -1 : static_cast<int>(found - entries.begin());
    }

    void setWritable(bool value) {
        control<CheckBox>(L"Writable").IsChecked(box_value(value).as<Windows::Foundation::IReference<bool>>());
    }

    void updateOperations() {
        auto choices = control<ComboBox>(L"Operations");
        choices.Items().Clear();
        const auto index = control<ComboBox>(L"DevicePoints").SelectedIndex();
        if (index >= 0) {
            for (const auto& item : devicePoints.at(index).at("operations")) {
                const auto name = item.value("name", "");
                choices.Items().Append(box_value(to_hstring(name.empty() ? "设备写入" : name)));
            }
        }
        choices.SelectedIndex(choices.Items().Size() == 1 ? 0 : -1);
        setWritable(false);
        updateActions();
    }

    void selectMappedPoint() {
        const auto index = control<ListView>(L"Points").SelectedIndex();
        if (index < 0 || points[index].at("deviceId") != Json(pointsDevice)) {
            return;
        }
        const auto& point = points[index];
        const auto target = indexOf(devicePoints, point.at("elementId").get_ref<const std::string&>());
        fillingSelectors = true;
        control<ComboBox>(L"DevicePoints").SelectedIndex(target);
        fillingSelectors = false;
        updateOperations();
        if (target >= 0 && point.value("writable", false)) {
            const auto operation = indexOf(devicePoints[target].at("operations"), point.value("mqttMessageId", ""));
            control<ComboBox>(L"Operations").SelectedIndex(operation);
            setWritable(operation >= 0);
        }
    }

    void fillDevices(Json catalog) {
        fillingSelectors = true;
        devices = std::move(catalog);
        pointsDevice.clear();
        devicePoints = Json::array();
        control<ComboBox>(L"DevicePoints").Items().Clear();
        auto choices = control<ComboBox>(L"Devices");
        choices.Items().Clear();
        for (const auto& device : devices) {
            auto label = device.value("name", "");
            const auto code = device.value("device_code", "");
            if (!code.empty()) {
                label += " · " + code;
            }
            choices.Items().Append(box_value(to_hstring(label)));
        }
        fillingSelectors = false;
        updateOperations();
    }

    void fillPoints(std::string device, Json catalog) {
        pointsDevice = std::move(device);
        devicePoints = std::move(catalog);
        fillingSelectors = true;
        auto choices = control<ComboBox>(L"DevicePoints");
        choices.Items().Clear();
        for (const auto& point : devicePoints) {
            auto label = point.value("name", "");
            const auto unit = point.value("unit", "");
            if (!unit.empty()) {
                label += " (" + unit + ")";
            }
            choices.Items().Append(box_value(to_hstring(label)));
        }
        fillingSelectors = false;
        updateOperations();
        selectMappedPoint();
    }

    void deviceSelected() {
        if (fillingSelectors || busy) {
            return;
        }
        const auto index = control<ComboBox>(L"Devices").SelectedIndex();
        fillPoints({}, Json::array());
        if (index >= 0) {
            send({ { "command", "points" }, { "deviceId", devices.at(index).at("id") } });
        }
    }

    void loadSettings(const Json& payload) {
        auto stringField = [this](const Json& data, const char* key, const wchar_t* field) {
            control<TextBox>(field).Text(to_hstring(data.at(key).get<std::string>()));
        };
        auto numberField = [this](const Json& data, const char* key, const wchar_t* field) {
            control<NumberBox>(field).Value(data.at(key).get<double>());
        };
        numberField(payload, "unit", L"Unit");
        numberField(payload, "writeTimeout", L"Timeout");
        const auto& tcp = payload.at("tcp");
        stringField(tcp, "address", L"TcpAddress");
        numberField(tcp, "port", L"TcpPort");
        std::string clients;
        for (const auto& address : tcp.at("clients")) {
            if (!clients.empty()) {
                clients += ' ';
            }
            clients += address.get_ref<const std::string&>();
        }
        control<TextBox>(L"TcpClients").Text(to_hstring(clients));
        points = payload.at("points");
        renderPoints();
    }

    fire_and_forget send(Json request) {
        const auto keepAlive = get_strong();
        const apartment_context ui;
        const auto stop = closing.get_token();
        const auto command = request.at("command").get<std::string>();
        busy = true;
        updateActions();
        show("正在等待后台服务…");
        co_await resume_background();
        Json response;
        try {
            response = iotvpn::pipeRequest(modbus_server::kEndpoint, request, 60000, stop);
        } catch (const std::exception& error) {
            response = { { "success", false }, { "message", error.what() } };
        }
        if (request.contains("password")) {
            auto& secret = request["password"].get_ref<std::string&>();
            SecureZeroMemory(secret.data(), secret.size());
        }
        co_await ui;
        if (closed) {
            co_return;
        }
        busy = false;
        bool refreshSavedSession = false;
        try {
            if (!response.value("success", false)) {
                show(response.value("message", "后台服务请求失败"), InfoBarSeverity::Error);
            } else {
                const auto state = response.at("state");
                running = state.value("running", false);
                loggedIn = state.value("loggedIn", false);
                refreshSavedSession = !loaded && response.contains("settings") && loggedIn && !running;
                if (!loaded && response.contains("settings")) {
                    loadSettings(response.at("settings"));
                    loaded = true;
                }
                if (response.contains("devices")) {
                    fillDevices(std::move(response.at("devices")));
                } else if (response.contains("points")) {
                    fillPoints(request.at("deviceId").get<std::string>(), std::move(response.at("points")));
                } else if (command == "logout") {
                    fillDevices(Json::array());
                }
                auto message = state.value("platform", "");
                if (command == "devices") {
                    message = devices.empty() ? "当前账号没有可访问的设备" : "请选择设备";
                } else if (command == "points") {
                    message = devicePoints.empty() ? "该设备没有可用点位" : "请选择点位";
                }
                if (command == "login") {
                    message = "平台登录成功";
                } else if (command == "save") {
                    message = "配置已保存";
                } else if (command == "logout") {
                    message = "已清除本机登录";
                } else if (!running && state.value("loggedIn", false)) {
                    message += " · 已保存平台登录";
                }
                auto severity = state.value("ready", false) ? InfoBarSeverity::Success : InfoBarSeverity::Informational;
                for (const auto* field : { "error", "transportError", "writeError" }) {
                    const auto detail = state.value(field, "");
                    if (detail.empty()) {
                        continue;
                    }
                    message += " · " + detail;
                    severity = InfoBarSeverity::Warning;
                }
                show(message, severity);
            }
        } catch (const std::exception&) {
            show("后台服务返回的配置或状态无效", InfoBarSeverity::Error);
        } catch (const hresult_error& error) {
            show(to_string(error.message()), InfoBarSeverity::Error);
        }
        updateActions();
        if (refreshSavedSession) {
            send({ { "command", "devices" } });
        }
    }

    void OnLaunched(const LaunchActivatedEventArgs&) {
        try {
            openWindow();
        } catch (const hresult_error& error) {
            startupFailed(error.message().c_str());
        } catch (const std::exception& error) {
            startupFailed(to_hstring(error.what()).c_str());
        }
    }

    void startupFailed(const wchar_t* message) {
        exitCode = 1;
        if (!layoutTest) {
            MessageBoxW(nullptr, message, L"IotEngine Modbus Server", MB_OK | MB_ICONERROR);
        }
        Exit();
    }

    void openWindow() {
        Resources().MergedDictionaries().Append(XamlControlsResources());
        root = Markup::XamlReader::Load(kLayout).as<Grid>();
        window = Window();
        window.Title(L"IotEngine Modbus Server");
        window.Content(root);
        window.AppWindow().Resize({ 770, 790 });
        window.Closed([this](auto&&, auto&&) {
            closed = true;
            closing.request_stop();
        });
        control<TextBlock>(L"PlatformAddress").Text(to_hstring(modbus_server::kPlatformOrigin));
        control<ComboBox>(L"Devices").SelectionChanged([this](auto&&, auto&&) {
            deviceSelected();
        });
        control<ComboBox>(L"DevicePoints").SelectionChanged([this](auto&&, auto&&) {
            if (!fillingSelectors) {
                updateOperations();
            }
        });
        bind(L"RefreshDevices", [this] {
            send({ { "command", "devices" } });
        });
        control<ListView>(L"Points").SelectionChanged([this](auto&&, auto&&) {
            showPoint();
        });
        bind(L"Refresh", [this] {
            send({ { "command", "status" } });
        });
        bind(L"Start", [this] {
            send({ { "command", "start" } });
        });
        bind(L"Stop", [this] {
            send({ { "command", "stop" } });
        });
        bind(L"Logout", [this] {
            send({ { "command", "logout" } });
        });
        bind(L"Save", [this] {
            send({ { "command", "save" }, { "settings", settings() } });
        });
        bind(L"Login", [this] {
            auto password = control<PasswordBox>(L"Password");
            Json request{ { "command", "login" }, { "username", value(L"Username") }, { "password", to_string(password.Password()) } };
            password.Password(L"");
            send(std::move(request));
        });
        bind(L"AddPoint", [this] {
            editPoint(false);
        });
        bind(L"EditPoint", [this] {
            editPoint(true);
        });
        bind(L"RemovePoint", [this] {
            const auto index = control<ListView>(L"Points").SelectedIndex();
            if (index < 0) {
                throw std::invalid_argument("请先选择要删除的点位");
            }
            points.erase(points.begin() + index);
            renderPoints();
        });
        window.Activate();
        if (layoutTest) {
            const auto deviceId = "10000000-0000-4000-8000-000000000001";
            fillDevices(Json::array({ { { "id", deviceId }, { "name", "Test device" } } }));
            fillingSelectors = true;
            control<ComboBox>(L"Devices").SelectedIndex(0);
            fillingSelectors = false;
            fillPoints(deviceId, Json::array({ { { "id", "test-point" }, { "name", "Test point" }, { "operations", Json::array() } } }));
            control<ComboBox>(L"DevicePoints").SelectedIndex(0);
            editPoint(false);
            const auto snapshot = settings();
            loadSettings(snapshot);
            if (control<ListView>(L"Points").Items().Size() != 1 || settings() != snapshot) {
                throw std::runtime_error("WinUI mapping editor roundtrip failed");
            }
            window.DispatcherQueue().TryEnqueue([this] {
                window.Close();
            });
            return;
        }
        send({ { "command", "status" } });
    }
};

} // namespace

int WINAPI wWinMain(HINSTANCE, HINSTANCE, PWSTR arguments, int) {
    layoutTest = std::wstring_view(arguments) == L"--layout-test";
    init_apartment(apartment_type::single_threaded);
    Application::Start([](auto&&) {
        make<App>();
    });
    return exitCode;
}
