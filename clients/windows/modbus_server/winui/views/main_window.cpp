#include "main_window.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <mutex>
#include <ranges>
#include <stdexcept>
#include <system_error>

// Winsock address types must precede IP Helper declarations.
// clang-format off
#include <winsock2.h>
#include <ws2tcpip.h>
#include <iphlpapi.h>
// clang-format on

#include <microsoft.ui.xaml.window.h>
#include <shellapi.h>
#include <winrt/Microsoft.UI.Dispatching.h>
#include <winrt/Microsoft.UI.Interop.h>
#include <winrt/Microsoft.UI.Windowing.h>
#include <winrt/Microsoft.UI.Xaml.Automation.Peers.h>
#include <winrt/Microsoft.UI.Xaml.Automation.Provider.h>
#include <winrt/Microsoft.UI.Xaml.Controls.Primitives.h>
#include <winrt/Microsoft.UI.Xaml.Input.h>
#include <winrt/Microsoft.UI.Xaml.Markup.h>
#include <winrt/Microsoft.UI.Xaml.Media.h>
#include <winrt/Windows.Foundation.Collections.h>
#include <winrt/Windows.Graphics.h>
#include <winrt/Windows.System.h>

#include "../../../common/win32.h"
#include "../../modbus.ipc.h"
#include "../modbus_log.h"

namespace modbus_server::gui {

using namespace winrt;
using namespace Microsoft::UI::Xaml;
using namespace Microsoft::UI::Xaml::Controls;
using namespace Microsoft::UI::Xaml::Media;

namespace {

enum PointAccess { kReadOnly, kReadWrite, kWriteOnly };

std::vector<int> listOrder(const ListView& list) {
    const auto items = list.Items();
    std::vector<int> order;
    order.reserve(items.Size());
    for (std::uint32_t i = 0; i < items.Size(); ++i) {
        const auto row = items.GetAt(i).try_as<FrameworkElement>();
        if (!row || !row.Tag()) {
            return {};
        }
        order.push_back(unbox_value<int>(row.Tag()));
    }
    return order;
}

auto gatewayStatusVersion(const Json& state) {
    return std::pair{ state.value("instance", std::int64_t{}), state.value("version", std::uint64_t{}) };
}

std::string registerLocation(std::string_view area, int address, std::string_view type) {
    return areaLabel(area) + " · 地址 " + formatAddressRange(address, type);
}

std::string registerLocation(const Json& point) {
    return registerLocation(point.at("area").get_ref<const std::string&>(), point.at("address").get<int>(),
        point.at("type").get_ref<const std::string&>());
}

std::vector<std::string> localListenAddresses() {
    std::vector<std::string> addresses{ "0.0.0.0", "127.0.0.1" };
    MIB_UNICASTIPADDRESS_TABLE* table = nullptr;
    const auto result = GetUnicastIpAddressTable(AF_INET, &table);
    if (result != NO_ERROR) {
        writeClientLog({ { "event", "listen-address-enumeration-failed" }, { "win32Error", result } });
        return addresses;
    }
    const std::unique_ptr<MIB_UNICASTIPADDRESS_TABLE, decltype(&FreeMibTable)> release(table, FreeMibTable);
    for (ULONG i = 0; i < table->NumEntries; ++i) {
        const auto& row = table->Table[i];
        const auto& address = row.Address.Ipv4.sin_addr;
        const auto first = address.S_un.S_un_b.s_b1;
        if (first == 0 || first == 127 || first >= 224 ||
            (row.DadState != IpDadStatePreferred && row.DadState != IpDadStateDeprecated)) {
            continue;
        }
        char text[INET_ADDRSTRLEN]{};
        if (InetNtopA(AF_INET, &address, text, sizeof(text))) {
            addresses.emplace_back(text);
        }
    }
    std::sort(addresses.begin() + 2, addresses.end());
    addresses.erase(std::unique(addresses.begin() + 2, addresses.end()), addresses.end());
    return addresses;
}

} // namespace

hstring loadXamlResource(WORD resourceId) {
    const HRSRC resource = FindResourceW(nullptr, MAKEINTRESOURCEW(resourceId), RT_RCDATA);
    if (!resource) {
        throw std::runtime_error("找不到内置 XAML 界面资源");
    }
    const HGLOBAL loaded = LoadResource(nullptr, resource);
    const DWORD size = SizeofResource(nullptr, resource);
    const auto* data = loaded ? static_cast<const char*>(LockResource(loaded)) : nullptr;
    if (!data || size == 0) {
        throw std::runtime_error("加载内置 XAML 界面资源失败");
    }
    std::string_view utf8(data, size);
    if (utf8.size() >= 3 && static_cast<unsigned char>(utf8[0]) == 0xEF &&
        static_cast<unsigned char>(utf8[1]) == 0xBB && static_cast<unsigned char>(utf8[2]) == 0xBF) {
        utf8.remove_prefix(3);
    }
    return to_hstring(utf8);
}

MainWindow::MainWindow(bool layoutTest) : layoutTest_(layoutTest) {}

MainWindow::~MainWindow() {
    closing_.request_stop();
}

void MainWindow::initialize() {
    root_ = Markup::XamlReader::Load(loadXamlResource(kMainWindowXamlResourceId)).as<Grid>();
    window_ = Window();
    window_.Title(L"IotEngine Modbus Server");
    window_.Content(root_);
    configureWindowFrame();

    bindEvents();
    renderPoints();
}

void MainWindow::activate() {
    window_.Activate();
}

void MainWindow::close() {
    if (window_ && !closed_) {
        window_.Close();
    }
}

void MainWindow::requestInitialStatus() {
    send({ { "command", "status" } });
}

std::string MainWindow::textValue(const wchar_t* field) const {
    return to_string(control<TextBox>(field).Text());
}

int MainWindow::intValue(const wchar_t* field) const {
    const auto box = control<NumberBox>(field);
    const auto result = box.Value();
    if (!std::isfinite(result) || std::trunc(result) != result || result < box.Minimum() || result > box.Maximum()) {
        throw std::invalid_argument("请输入范围内的整数");
    }
    return static_cast<int>(result);
}

void MainWindow::configureWindowFrame() {
    const auto icon = LoadIconW(GetModuleHandleW(nullptr), MAKEINTRESOURCEW(1));
    if (!icon) {
        throw_last_error();
    }
    window_.AppWindow().SetIcon(Microsoft::UI::GetIconIdFromIcon(icon));
    try {
        window_.SystemBackdrop(MicaBackdrop());
    } catch (...) {
    }
    HWND handle{};
    check_hresult(window_.as<IWindowNative>()->get_WindowHandle(&handle));
    const auto dpi = GetDpiForWindow(handle);
    const auto pixels = [dpi](int value) {
        return MulDiv(value, static_cast<int>(dpi), 96);
    };
    if (auto presenter = window_.AppWindow().Presenter().try_as<Microsoft::UI::Windowing::OverlappedPresenter>()) {
        presenter.PreferredMinimumWidth(pixels(880));
        presenter.PreferredMinimumHeight(pixels(600));
    }
    MONITORINFO monitor{ sizeof(monitor) };
    if (GetMonitorInfoW(MonitorFromWindow(handle, MONITOR_DEFAULTTONEAREST), &monitor)) {
        const int width = std::min(pixels(1140), static_cast<int>(monitor.rcWork.right - monitor.rcWork.left));
        const int height = std::min(pixels(740), static_cast<int>(monitor.rcWork.bottom - monitor.rcWork.top));
        window_.AppWindow().Resize({ width, height });
    } else {
        window_.AppWindow().Resize({ pixels(1140), pixels(740) });
    }
}

void MainWindow::handleResize() {
    const auto width = root_.ActualWidth();
    const bool compactLogin = width < 760;
    control<Border>(L"LoginCard").Width(std::max(320.0, std::min(compactLogin ? 460.0 : 780.0, width - 48.0)));
    control<StackPanel>(L"Introduction").Visibility(compactLogin ? Visibility::Collapsed : Visibility::Visible);
    control<Grid>(L"LoginColumns").ColumnDefinitions().GetAt(0).Width({ compactLogin ? 0.0 : 260.0, GridUnitType::Pixel });
    control<Grid>(L"LoginColumns").ColumnSpacing(compactLogin ? 0 : 40);
}

template <typename Action>
void MainWindow::bindClick(const wchar_t* name, Action action) {
    control<Button>(name).Click([this, name, action](auto&&, auto&&) {
        if (busy_) {
            return;
        }
        try {
            action();
        } catch (const std::exception& error) {
            writeClientLog({ { "event", "ui-error" }, { "action", to_string(name) } });
            showStatus(error.what(), InfoBarSeverity::Error);
        } catch (const hresult_error& error) {
            writeClientLog({ { "event", "ui-error" }, { "action", to_string(name) }, { "hresult", error.code().value } });
            showStatus(to_string(error.message()), InfoBarSeverity::Error);
        }
    });
}

void MainWindow::showStatus(std::string message, InfoBarSeverity severity) {
    const bool loggedIn = model_.loggedIn();
    const auto status = control<InfoBar>(loggedIn ? L"WorkspaceStatus" : L"LoginStatus");
    status.Message(to_hstring(message));
    status.Severity(severity);
    if (loggedIn) {
        status.IsOpen(severity == InfoBarSeverity::Warning || severity == InfoBarSeverity::Error);
    }
}

void MainWindow::showDialogError(const wchar_t* name, std::string message) {
    auto bar = control<InfoBar>(name);
    bar.Message(to_hstring(message));
    bar.IsOpen(!message.empty());
}

void MainWindow::updatePageVisibility() {
    const bool loggedIn = model_.loggedIn();
    control<ScrollViewer>(L"LoginPanel").Visibility(loggedIn ? Visibility::Collapsed : Visibility::Visible);
    control<Grid>(L"WorkspacePanel").Visibility(loggedIn ? Visibility::Visible : Visibility::Collapsed);
    control<TextBlock>(L"GatewayState").Visibility(loggedIn ? Visibility::Visible : Visibility::Collapsed);
    control<StackPanel>(L"HeaderActions").Visibility(loggedIn ? Visibility::Visible : Visibility::Collapsed);
    control<Button>(L"RetryStatus").Visibility(!loggedIn && !model_.loaded() ? Visibility::Visible : Visibility::Collapsed);
}

void MainWindow::updateRegisterPreview() {
    const auto areaIndex = control<ComboBox>(L"Area").SelectedIndex();
    const auto typeIndex = control<ComboBox>(L"Type").SelectedIndex();
    if (areaIndex < 0 || typeIndex < 0) {
        control<TextBlock>(L"RegisterPreview").Text(L"");
        return;
    }
    const auto area = kAreas.at(static_cast<std::size_t>(areaIndex));
    const auto type = kTypes.at(static_cast<std::size_t>(typeIndex));
    const bool readable = control<ComboBox>(L"Access").SelectedIndex() != kWriteOnly;
    const int nextAddr = model_.nextAutoAddress(area, readable, pointDialogEditIndex_);
    if (nextAddr + typeWidth(type) > 65536) {
        control<TextBlock>(L"RegisterPreview").Text(L"寄存器地址超出 0~65535 范围，无法继续添加");
        return;
    }
    auto preview = (pointDialogEditIndex_ >= 0 ? "确认后：" : "新增后：") + registerLocation(area, nextAddr, type);
    if (!readable) {
        preview += " · 只写命令区";
    }
    if (pointDialogEditIndex_ >= 0) {
        preview += "（原 " + registerLocation(model_.activePoints().at(static_cast<std::size_t>(pointDialogEditIndex_))) +
            "）。其他映射地址也可能重排。";
    }
    control<TextBlock>(L"RegisterPreview").Text(to_hstring(preview));
}

void MainWindow::updateMappingHeader() {
    if (model_.activeSlaveIndex() < 0) {
        control<TextBlock>(L"MappingTitle").Text(L"寄存器映射表");
        control<TextBlock>(L"MappingSubtitle").Text(model_.dirty() ? L"有未保存修改" : L"");
        return;
    }
    const auto& slave = model_.activeSlave();
    const auto presentation = model_.describeSlave(slave);
    const auto title = presentation.name + " · " + slave.value("address", "127.0.0.1") + ":" +
        std::to_string(slave.value("port", 502)) + " · 站号 " + std::to_string(slave.value("unit", 1));
    const auto binding = model_.activeDeviceBinding();
    auto subtitle = "共 " + std::to_string(model_.activePoints().size()) + " 项映射";
    if (binding.mixed) {
        subtitle += " · 映射了多台设备，请保留一台设备的映射，其余设备另建从站";
    } else {
        if (!presentation.status.empty()) {
            subtitle += " · " + presentation.status;
        }
        subtitle += " · 拖动行调整顺序，只写命令排在同区可读地址之后";
    }
    if (model_.dirty()) {
        subtitle += " · 有未保存修改";
    }
    control<TextBlock>(L"MappingTitle").Text(to_hstring(title));
    const auto detail = control<TextBlock>(L"MappingSubtitle");
    detail.TextWrapping(binding.mixed ? TextWrapping::Wrap : TextWrapping::NoWrap);
    detail.Text(to_hstring(subtitle));
}

void MainWindow::renderSlaveList() {
    fillingSelectors_ = true;
    auto list = control<ListView>(L"SlaveList");
    list.Items().Clear();
    for (std::size_t i = 0; i < model_.slaves().size(); ++i) {
        StackPanel row;
        row.Tag(box_value(static_cast<int>(i)));
        row.Padding({ 4, 6, 4, 6 });
        row.Spacing(2);
        TextBlock title;
        title.TextTrimming(TextTrimming::CharacterEllipsis);
        TextBlock detail;
        detail.FontSize(12);
        detail.Opacity(0.72);
        detail.TextTrimming(TextTrimming::CharacterEllipsis);
        row.Children().Append(title);
        row.Children().Append(detail);
        list.Items().Append(row);
    }
    list.SelectedIndex(model_.activeSlaveIndex());
    fillingSelectors_ = false;
    refreshSlavePresentation();
}

void MainWindow::refreshSlavePresentation() {
    const auto rows = control<ListView>(L"SlaveList").Items();
    const auto& slaves = model_.slaves();
    for (std::uint32_t i = 0; i < rows.Size(); ++i) {
        const auto row = rows.GetAt(i).as<StackPanel>();
        const auto index = static_cast<std::size_t>(unbox_value<int>(row.Tag()));
        if (index >= slaves.size()) {
            continue;
        }
        const auto& slave = slaves[index];
        const auto presentation = model_.describeSlave(slave);
        const auto children = row.Children();
        children.GetAt(0).as<TextBlock>().Text(to_hstring(presentation.name));
        auto detail = presentation.status.empty() ? std::string{} : presentation.status + " · ";
        detail += slave.value("address", "127.0.0.1") + ":" +
            std::to_string(slave.value("port", 502)) + " · 站号 " + std::to_string(slave.value("unit", 1));
        children.GetAt(1).as<TextBlock>().Text(to_hstring(detail));
    }
}

void MainWindow::renderDeviceList() {
    fillingSelectors_ = true;
    filteredDeviceIndices_ = model_.filterDevices(textValue(L"DeviceSearch"));
    const auto selectedId = toLowerAscii(slaveDialogDeviceId_);
    auto list = control<ListView>(L"DeviceList");
    list.Items().Clear();
    int selectedFilteredIndex = -1;
    const auto& devices = model_.devices();
    for (std::size_t pos = 0; pos < filteredDeviceIndices_.size(); ++pos) {
        const auto& device = devices[static_cast<std::size_t>(filteredDeviceIndices_[pos])];
        const auto& id = device.at("id").get_ref<const std::string&>();
        const auto name = device.value("name", "");
        const auto code = device.value("device_code", "");
        auto label = name.empty() ? id : name;
        if (!code.empty()) {
            label += " · " + code;
        }
        TextBlock item;
        item.Text(to_hstring(label));
        item.Padding({ 4, 4, 4, 4 });
        item.TextTrimming(TextTrimming::CharacterEllipsis);
        list.Items().Append(item);
        if (!selectedId.empty() && toLowerAscii(id) == selectedId) {
            selectedFilteredIndex = static_cast<int>(pos);
        }
    }
    list.SelectedIndex(selectedFilteredIndex);
    fillingSelectors_ = false;
}

void MainWindow::renderPoints(int selected) {
    auto list = control<ListView>(L"Points");
    list.Items().Clear();
    const auto* points = model_.activeSlaveIndex() < 0 ? nullptr : &model_.activePoints();
    for (std::size_t i = 0; points && i < points->size(); ++i) {
        const auto& point = (*points)[i];
        const auto& area = point.at("area").get_ref<const std::string&>();
        const auto& type = point.at("type").get_ref<const std::string&>();
        const auto& deviceId = point.at("deviceId").get_ref<const std::string&>();
        const auto& elementId = point.at("elementId").get_ref<const std::string&>();
        const int address = point.at("address").get<int>();
        const bool writable = point.value("writable", false);
        const bool readable = point.value("readable", true);

        Grid row;
        row.Tag(box_value(static_cast<int>(i)));
        row.Padding({ 0, 6, 0, 6 });
        row.ColumnSpacing(10);
        for (const auto width : { 24.0, 125.0, 86.0, 82.0, -1.0, 76.0 }) {
            ColumnDefinition col;
            col.Width(width < 0 ? GridLength{ 1.0, GridUnitType::Star } : GridLength{ width, GridUnitType::Pixel });
            row.ColumnDefinitions().Append(col);
        }

        FontIcon grip;
        grip.Glyph(L"\xE76F");
        grip.FontSize(14);
        grip.Opacity(0.5);
        grip.VerticalAlignment(VerticalAlignment::Center);
        Grid::SetColumn(grip, 0);
        row.Children().Append(grip);

        auto addCell = [&](int col, const std::string& text, double opacity = 1.0) {
            TextBlock cell;
            cell.Text(to_hstring(text));
            cell.Opacity(opacity);
            cell.VerticalAlignment(VerticalAlignment::Center);
            cell.TextTrimming(TextTrimming::CharacterEllipsis);
            Grid::SetColumn(cell, col);
            row.Children().Append(cell);
        };
        addCell(1, areaLabel(area));
        addCell(2, formatAddressRange(address, type));
        addCell(3, type);
        addCell(4, model_.displayDeviceName(deviceId) + " / " + model_.displayPointName(deviceId, elementId));
        addCell(5, !readable ? "只写命令" : (writable ? "读写" : "只读"), writable ? 1.0 : 0.72);
        list.Items().Append(row);
    }
    list.SelectedIndex(selected);
    renderSlaveList();
    updateActions();
}

void MainWindow::updateActions() {
    updatePageVisibility();
    updateMappingHeader();

    const bool loaded = model_.loaded();
    const bool loggedIn = model_.loggedIn();
    const bool running = model_.running();
    const bool editing = loggedIn && !running && !busy_;
    const bool bulkPointOpen = control<Grid>(L"BulkPointOverlay").Visibility() == Visibility::Visible;
    const bool pointDialogOpen = control<Grid>(L"PointDialogOverlay").Visibility() == Visibility::Visible;
    const bool slaveDialogOpen = control<Grid>(L"SlaveDialogOverlay").Visibility() == Visibility::Visible;
    const bool removeDialogOpen = control<Grid>(L"RemoveSlaveOverlay").Visibility() == Visibility::Visible;
    const bool dialogOpen = bulkPointOpen || pointDialogOpen || slaveDialogOpen || removeDialogOpen;
    const bool editingWorkspace = editing && !dialogOpen;
    const bool choosingPoint = editing && pointDialogOpen;
    const bool hasSlave = model_.activeSlaveIndex() >= 0;
    const auto binding = model_.activeDeviceBinding();

    control<Button>(L"OpenLogs").IsEnabled(!busy_);
    control<Button>(L"Login").IsEnabled(!busy_ && loaded);
    control<Button>(L"RetryStatus").IsEnabled(!busy_);
    control<Button>(L"Start").IsEnabled(editingWorkspace && loaded && hasSlave);
    control<Button>(L"Stop").IsEnabled(loaded && loggedIn && !busy_ && running && !dialogOpen);
    control<Button>(L"Refresh").IsEnabled(!busy_ && !dialogOpen);
    control<Button>(L"Logout").IsEnabled(loaded && !busy_ && !dialogOpen);
    control<Button>(L"Save").IsEnabled(editingWorkspace && loaded && model_.dirty());

    control<Button>(L"AddSlave").IsEnabled(editingWorkspace && model_.slaves().size() < 64);
    control<Button>(L"EditSlave").IsEnabled(editingWorkspace && hasSlave);
    control<Button>(L"RemoveSlave").IsEnabled(editingWorkspace && hasSlave);

    const auto selectedMapping = control<ListView>(L"Points").SelectedIndex();
    const auto mappingSize = hasSlave ? static_cast<int>(model_.activePoints().size()) : 0;
    const auto slaveList = control<ListView>(L"SlaveList");
    slaveList.IsEnabled(!dialogOpen && !busy_);
    const bool reorderSlaves = editingWorkspace && model_.slaves().size() > 1;
    slaveList.CanDragItems(reorderSlaves);
    slaveList.CanReorderItems(reorderSlaves);
    slaveList.AllowDrop(reorderSlaves);
    control<Button>(L"AutoMapPoints").IsEnabled(editingWorkspace && binding.deviceId);
    control<Button>(L"OpenAddPoint").IsEnabled(editingWorkspace && binding.deviceId);
    control<Button>(L"OpenEditPoint").IsEnabled(editingWorkspace && binding.deviceId && selectedMapping >= 0);
    control<Button>(L"RemovePoint").IsEnabled(editingWorkspace && selectedMapping >= 0);
    control<Button>(L"MoveUp").IsEnabled(editingWorkspace && selectedMapping > 0);
    control<Button>(L"MoveDown").IsEnabled(editingWorkspace && selectedMapping >= 0 && selectedMapping + 1 < mappingSize);
    const auto mappingList = control<ListView>(L"Points");
    mappingList.CanDragItems(editingWorkspace && hasSlave);
    mappingList.CanReorderItems(editingWorkspace && hasSlave);
    mappingList.AllowDrop(editingWorkspace && hasSlave);

    const bool choosingDevice = editing && slaveDialogOpen && !slaveDialogDeviceLocked_;
    control<Button>(L"RefreshDevices").IsEnabled(choosingDevice);
    control<TextBox>(L"DeviceSearch").IsEnabled(choosingDevice);
    control<ListView>(L"DeviceList").IsEnabled(choosingDevice);
    control<Button>(L"SlaveDialogConfirm").IsEnabled(editing && slaveDialogOpen && (slaveDialogDeviceLocked_ || !slaveDialogDeviceId_.empty()));
    control<Button>(L"SlaveDialogCancel").IsEnabled(!busy_);
    auto deviceEmpty = control<TextBlock>(L"DeviceEmpty");
    deviceEmpty.Visibility(filteredDeviceIndices_.empty() ? Visibility::Visible : Visibility::Collapsed);
    if (filteredDeviceIndices_.empty()) {
        deviceEmpty.Text(busy_ ? L"正在加载设备列表…" : model_.devices().empty() ? L"当前账号没有可访问的设备"
                                                                                 : L"没有匹配的设备");
    }
    const bool showBoundDevice = slaveDialogOpen && slaveDialogDeviceLocked_;
    const auto boundDevice = control<TextBlock>(L"SlaveBoundDevice");
    boundDevice.Visibility(showBoundDevice ? Visibility::Visible : Visibility::Collapsed);
    if (showBoundDevice) {
        boundDevice.Text(slaveDialogDeviceId_.empty() ? L"请移除其他设备的映射，保留一台设备" :
            to_hstring("已绑定（有映射时不可更换）：" + model_.displayDeviceName(slaveDialogDeviceId_)));
    }

    const bool hasPointCatalog = binding.allows(model_.pointsDevice());
    if (bulkPointOpen) {
        const bool choosingPoints = editing && hasPointCatalog;
        const auto list = control<ListView>(L"BulkPointList");
        const auto selected = list.SelectedItems().Size();
        list.IsEnabled(choosingPoints);
        control<Button>(L"ManualAddPoint").IsEnabled(choosingPoints && selected <= 1);
        control<Button>(L"BulkPointConfirm").IsEnabled(choosingPoints && selected != 0);
        control<Button>(L"BulkPointConfirm").Content(box_value(selected == 0 ? hstring{ L"添加所选" } :
            to_hstring("添加所选（" + std::to_string(selected) + "）")));
        control<Button>(L"RetryBulkPoints").Visibility(editing && !hasPointCatalog ? Visibility::Visible : Visibility::Collapsed);
        auto empty = control<TextBlock>(L"BulkPointEmpty");
        empty.Visibility(list.Items().Size() == 0 ? Visibility::Visible : Visibility::Collapsed);
        empty.Text(busy_ ? L"正在加载设备点位…" : hasPointCatalog ? L"没有未映射的点位" : L"设备点位未加载");
    }
    auto pointChoices = control<ComboBox>(L"DevicePoints");
    pointChoices.IsEnabled(choosingPoint && hasPointCatalog && !model_.devicePoints().empty());
    if (pointDialogOpen) {
        pointChoices.PlaceholderText(!hasPointCatalog ? (busy_ ? L"正在加载设备点位…" : L"设备点位未加载") : model_.devicePoints().empty() ? L"该设备没有可见点位"
                                                                                                                                           : L"请选择设备点位");
    }
    control<Button>(L"RetryPoints").Visibility(pointDialogOpen && !busy_ && !hasPointCatalog ? Visibility::Visible : Visibility::Collapsed);
    control<Button>(L"PointDialogCancel").IsEnabled(!busy_);
    const auto area = control<ComboBox>(L"Area");
    const auto type = control<ComboBox>(L"Type");
    const auto access = control<ComboBox>(L"Access");
    const auto operations = control<ComboBox>(L"Operations");
    const auto* source = choosingPoint && hasPointCatalog ? selectedSourcePoint() : nullptr;
    const bool hasOperations = source && !source->at("operations").empty();
    const bool forcedWriteOnly = source && !source->value("readable", true);
    const int mode = access.SelectedIndex();
    const int areaIndex = area.SelectedIndex();
    const bool writableArea = isWritableArea(areaIndex);
    const bool allowInputAreas = !forcedWriteOnly && mode != kWriteOnly;
    area.IsEnabled(choosingPoint);
    area.Items().GetAt(1).as<ComboBoxItem>().IsEnabled(allowInputAreas);
    area.Items().GetAt(3).as<ComboBoxItem>().IsEnabled(allowInputAreas);
    type.IsEnabled(choosingPoint);
    access.IsEnabled(source && !forcedWriteOnly && (hasOperations || mode > kReadOnly));
    access.Items().GetAt(kReadWrite).as<ComboBoxItem>().IsEnabled(hasOperations && writableArea);
    access.Items().GetAt(kWriteOnly).as<ComboBoxItem>().IsEnabled(hasOperations || forcedWriteOnly);
    const bool writeAccess = mode == kWriteOnly || (mode == kReadWrite && !forcedWriteOnly);
    const bool choosingOperation = hasOperations && writableArea && writeAccess;
    operations.IsEnabled(choosingOperation);
    const bool validAccess = (mode == kReadOnly && !forcedWriteOnly) ||
        (choosingOperation && operations.SelectedIndex() >= 0);
    const int typeIndex = type.SelectedIndex();
    bool validType = false;
    if (pointDialogOpen) {
        for (int i = 0; i < static_cast<int>(kTypes.size()); ++i) {
            const bool compatible = source && (writeAccess ? isLosslessWritableRegisterType(*source, i) : isLosslessRegisterType(*source, i));
            type.Items().GetAt(static_cast<std::uint32_t>(i)).as<ComboBoxItem>().IsEnabled(compatible);
            if (i == typeIndex) {
                validType = compatible;
            }
        }
    }
    control<TextBlock>(L"TypeWarning").Visibility(source && !validType ? Visibility::Visible : Visibility::Collapsed);
    control<Button>(L"PointDialogConfirm").IsEnabled(validType && validAccess && areaIndex >= 0);
    if (pointDialogOpen && hasSlave) {
        updateRegisterPreview();
    }
    auto mappingEmpty = control<TextBlock>(L"MappingEmpty");
    mappingEmpty.Text(!hasSlave ? L"暂无从站，点击「新建」选择平台设备" : !binding.deviceId ? L"请先编辑从站并绑定平台设备"
                                                                                            : L"当前从站尚未添加寄存器映射");
    mappingEmpty.Visibility(mappingSize == 0 ? Visibility::Visible : Visibility::Collapsed);
}

void MainWindow::renderListenAddresses(const std::string& selected) {
    listenAddresses_ = localListenAddresses();
    auto address = control<ComboBox>(L"TcpAddress");
    address.Items().Clear();
    const auto found = std::ranges::find(listenAddresses_, selected);
    const bool missingAddress = found == listenAddresses_.end();
    int selection = missingAddress ? 1 : static_cast<int>(found - listenAddresses_.begin());
    if (missingAddress && slaveDialogEditing_) {
        selection = static_cast<int>(listenAddresses_.size());
        listenAddresses_.push_back(selected);
    }
    for (std::size_t i = 0; i < listenAddresses_.size(); ++i) {
        const auto suffix = i == 0 ? "（所有网卡）" : i == 1             ? "（仅本机）"
            : missingAddress && i == static_cast<std::size_t>(selection) ? "（当前不可用）"
                                                                         : "";
        address.Items().Append(box_value(to_hstring(listenAddresses_[i] + suffix)));
    }
    address.SelectedIndex(selection);
}

void MainWindow::openSlaveDialog(bool editing) {
    slaveDialogEditing_ = editing;
    slaveDialogDeviceLocked_ = editing && !model_.activePoints().empty();
    slaveDialogDeviceId_.clear();
    if (editing) {
        const auto binding = model_.activeDeviceBinding();
        if (binding.deviceId) {
            slaveDialogDeviceId_ = *binding.deviceId;
        }
    }
    showDialogError(L"SlaveDialogError", "");
    control<TextBlock>(L"SlaveDialogTitle").Text(editing ? L"编辑 Modbus 从站" : L"新建 Modbus 从站");
    if (editing) {
        const auto& slave = model_.activeSlave();
        renderListenAddresses(slave.value("address", "127.0.0.1"));
        control<NumberBox>(L"TcpPort").Value(static_cast<double>(slave.value("port", 502)));
        control<NumberBox>(L"Unit").Value(static_cast<double>(slave.value("unit", 1)));
    } else {
        const auto draft = model_.suggestNewSlave();
        renderListenAddresses(draft.address);
        control<NumberBox>(L"TcpPort").Value(static_cast<double>(draft.port));
        control<NumberBox>(L"Unit").Value(static_cast<double>(draft.unit));
    }
    control<Grid>(L"SlaveDialogOverlay").Visibility(Visibility::Visible);
    control<StackPanel>(L"DevicePicker").Visibility(slaveDialogDeviceLocked_ ? Visibility::Collapsed : Visibility::Visible);
    fillingSelectors_ = true;
    control<TextBox>(L"DeviceSearch").Text(L"");
    fillingSelectors_ = false;
    if (!slaveDialogDeviceLocked_) {
        renderDeviceList();
    }
    updateActions();
}

void MainWindow::closeSlaveDialog() {
    control<Grid>(L"SlaveDialogOverlay").Visibility(Visibility::Collapsed);
    showDialogError(L"SlaveDialogError", "");
    updateActions();
}

void MainWindow::confirmSlaveDialog() {
    try {
        const int ip = control<ComboBox>(L"TcpAddress").SelectedIndex();
        model_.saveSlave(slaveDialogEditing_, {
                                                  .address = listenAddresses_.at(static_cast<std::size_t>(ip)),
                                                  .port = intValue(L"TcpPort"),
                                                  .unit = intValue(L"Unit"),
                                                  .deviceId = slaveDialogDeviceId_,
                                              });
        writeClientLog({ { "event", "slave-edited" }, { "new", !slaveDialogEditing_ }, { "slaves", model_.slaves().size() }, { "dirty", model_.dirty() } });
        closeSlaveDialog();
        renderPoints();
        showStatus(slaveDialogEditing_ ? "已更新从站配置（记得点击「保存配置」）" : "已新建从站，点击「添加映射」配置寄存器");
    } catch (const std::exception& error) {
        writeClientLog({ { "event", "slave-edit-rejected" }, { "new", !slaveDialogEditing_ } });
        showDialogError(L"SlaveDialogError", error.what());
    }
}

void MainWindow::openPointDialog(int editIndex) {
    const auto binding = model_.activeDeviceBinding();
    if (!binding.deviceId) {
        return;
    }
    control<TextBlock>(L"PointDevice").Text(to_hstring("已绑定设备：" + model_.displayDeviceName(*binding.deviceId)));
    pointDialogEditIndex_ = editIndex;
    showDialogError(L"PointDialogError", "");
    control<TextBlock>(L"PointDialogTitle").Text(editIndex >= 0 ? L"编辑寄存器映射" : L"添加寄存器映射");
    control<Button>(L"PointDialogConfirm").Content(box_value(editIndex >= 0 ? L"保存修改" : L"添加到寄存器表"));
    if (!binding.allows(model_.pointsDevice())) {
        fillPoints({}, Json::array());
    }

    if (editIndex >= 0 && static_cast<std::size_t>(editIndex) < model_.activePoints().size()) {
        const auto& point = model_.activePoints()[static_cast<std::size_t>(editIndex)];
        fillingSelectors_ = true;
        const int areaIdx = areaIndexOf(point.at("area").get_ref<const std::string&>());
        control<ComboBox>(L"Area").SelectedIndex(areaIdx >= 0 ? areaIdx : 2);
        const auto foundType = std::ranges::find(kTypes, point.at("type").get<std::string>());
        const int typeIdx = foundType != kTypes.end() ? static_cast<int>(foundType - kTypes.begin()) : (areaIdx == 0 || areaIdx == 1 ? 0 : 2);
        control<ComboBox>(L"Type").SelectedIndex(typeIdx);
        fillingSelectors_ = false;
    } else {
        fillingSelectors_ = true;
        control<ComboBox>(L"Area").SelectedIndex(2);
        control<ComboBox>(L"Type").SelectedIndex(2);
        fillingSelectors_ = false;
    }
    control<Grid>(L"PointDialogOverlay").Visibility(Visibility::Visible);
    loadBoundPoints();
}

void MainWindow::closePointDialog() {
    control<Grid>(L"PointDialogOverlay").Visibility(Visibility::Collapsed);
    showDialogError(L"PointDialogError", "");
    pointDialogEditIndex_ = -1;
    updateActions();
}

void MainWindow::confirmPointDialog() {
    try {
        const bool replace = pointDialogEditIndex_ >= 0;
        const int mode = control<ComboBox>(L"Access").SelectedIndex();
        if (mode < 0) {
            throw std::invalid_argument("请选择访问方式");
        }
        const int selected = model_.savePoint(
            pointDialogEditIndex_,
            control<ComboBox>(L"DevicePoints").SelectedIndex(),
            control<ComboBox>(L"Area").SelectedIndex(),
            control<ComboBox>(L"Type").SelectedIndex(),
            mode != kWriteOnly, mode != kReadOnly,
            control<ComboBox>(L"Operations").SelectedIndex()
        );
        closePointDialog();
        renderPoints(selected);
        const auto& saved = model_.activePoints().at(static_cast<std::size_t>(selected));
        writeClientLog({ { "event", "mapping-edited" }, { "new", !replace }, { "index", selected }, { "area", saved.at("area") }, { "type", saved.at("type") }, { "address", saved.at("address") }, { "mode", mode } });
        showStatus((replace ? "已更新映射并重排地址：" : "已添加映射：") +
            registerLocation(saved) + (mode == kWriteOnly ? " · 只写命令区" : "") + "（记得点击「保存配置」）");
    } catch (const std::exception& error) {
        writeClientLog({ { "event", "mapping-edit-rejected" }, { "registerTypeIndex", control<ComboBox>(L"Type").SelectedIndex() } });
        showDialogError(L"PointDialogError", error.what());
    }
}

void MainWindow::openBulkPointDialog() {
    const auto binding = model_.activeDeviceBinding();
    if (!binding.deviceId) {
        return;
    }
    const auto deviceId = toLowerAscii(*binding.deviceId);
    control<Grid>(L"BulkPointOverlay").Visibility(Visibility::Visible);
    showDialogError(L"BulkPointError", "");
    if (layoutTest_) {
        renderBulkPointList();
        updateActions();
        return;
    }
    fillPoints({}, Json::array());
    send({ { "command", "points" }, { "deviceId", deviceId } });
}

void MainWindow::closeBulkPointDialog() {
    control<Grid>(L"BulkPointOverlay").Visibility(Visibility::Collapsed);
    control<ListView>(L"BulkPointList").Items().Clear();
    showDialogError(L"BulkPointError", "");
    updateActions();
}

void MainWindow::renderBulkPointList() {
    const auto items = control<ListView>(L"BulkPointList").Items();
    fillingSelectors_ = true;
    items.Clear();
    for (const int index : model_.unmappedPointIndices()) {
        const auto& point = model_.devicePoints().at(static_cast<std::size_t>(index));
        const auto id = point.at("id").get<std::string>();
        const auto name = point.value("name", id);
        Grid row;
        row.Tag(box_value(index));
        row.ColumnSpacing(12);
        for (const auto& width : { GridLength{ 2, GridUnitType::Star }, GridLength{ 1, GridUnitType::Star }, GridLength{ 120, GridUnitType::Pixel } }) {
            ColumnDefinition column;
            column.Width(width);
            row.ColumnDefinitions().Append(column);
        }
        int column = 0;
        for (const auto& value : { name.empty() ? id : name, id, point.value("dataType", point.value("data_type", "")) }) {
            TextBlock cell;
            cell.Text(to_hstring(value));
            cell.TextTrimming(TextTrimming::CharacterEllipsis);
            Grid::SetColumn(cell, column++);
            row.Children().Append(cell);
        }
        items.Append(row);
    }
    fillingSelectors_ = false;
}

void MainWindow::confirmBulkPointDialog() {
    std::vector<int> selection;
    for (const auto& item : control<ListView>(L"BulkPointList").SelectedItems()) {
        selection.push_back(unbox_value<int>(item.as<Grid>().Tag()));
    }
    if (!selection.empty()) {
        applyAutomaticMappings(std::span<const int>{ selection });
    }
}

void MainWindow::applyAutomaticMappings(std::optional<std::span<const int>> selection) {
    try {
        const auto result = model_.autoMapPoints(selection);
        if (selection) {
            if (result.added == 0) {
                showDialogError(L"BulkPointError", "所选点位无法按默认规则添加，可尝试手动添加单条");
                return;
            }
            closeBulkPointDialog();
        }
        if (result.added != 0) {
            renderPoints();
            writeClientLog({ { "event", "mappings-automatically-added" }, { "added", result.added }, { "skipped", result.skipped } });
        }
        auto message = result.added ? "已自动添加 " + std::to_string(result.added) + " 项映射，请保存配置" : "没有可自动添加的新映射";
        if (result.skipped != 0) {
            message += " · " + std::to_string(result.skipped) + " 个点位需手动核对";
        }
        showStatus(std::move(message), result.skipped ? InfoBarSeverity::Warning : InfoBarSeverity::Informational);
    } catch (const std::exception& error) {
        if (selection) {
            showDialogError(L"BulkPointError", error.what());
        } else {
            showStatus(error.what(), InfoBarSeverity::Error);
        }
    }
}

const Json* MainWindow::selectedSourcePoint() const {
    const auto index = static_cast<std::size_t>(control<ComboBox>(L"DevicePoints").SelectedIndex());
    return index < model_.devicePoints().size() ? &model_.devicePoints()[index] : nullptr;
}

void MainWindow::applySourceTypeSuggestion() {
    const auto* point = selectedSourcePoint();
    if (!point) {
        return;
    }
    const auto sourceType = point->value("dataType", point->value("data_type", ""));
    const bool preferWritableArea = !point->value("readable", true) || !point->at("operations").empty();
    if (const auto matched = matchRegisterForSourceType(sourceType, preferWritableArea)) {
        fillingSelectors_ = true;
        control<ComboBox>(L"Area").SelectedIndex(matched->first);
        control<ComboBox>(L"Type").SelectedIndex(matched->second);
        fillingSelectors_ = false;
    }
}

void MainWindow::updateOperations(const Json* mappedPoint) {
    const auto* source = selectedSourcePoint();
    auto choices = control<ComboBox>(L"Operations");
    fillingSelectors_ = true;
    choices.Items().Clear();
    int operation = -1;
    const bool restoringOperation = mappedPoint && mappedPoint->value("writable", false);
    if (source) {
        const auto& operations = source->at("operations");
        for (const auto& item : operations) {
            const auto name = item.value("name", "");
            choices.Items().Append(box_value(to_hstring(name.empty() ? "设备写入" : name)));
        }
        if (restoringOperation) {
            operation = ModbusViewModel::indexOf(operations, mappedPoint->value("mqttMessageId", ""));
        }
    }
    choices.PlaceholderText(choices.Items().Size() ? L"请选择写入操作" : L"无可用写入操作");
    choices.SelectedIndex(!restoringOperation && choices.Items().Size() == 1 ? 0 : operation);
    const bool writeOnly = (source && !source->value("readable", true)) ||
        (mappedPoint && !mappedPoint->value("readable", true));
    control<ComboBox>(L"Access").SelectedIndex(writeOnly ? kWriteOnly :
        (mappedPoint && mappedPoint->value("writable", false) ? kReadWrite : kReadOnly));
    fillingSelectors_ = false;
    accessChanged();
}

void MainWindow::selectMappedPoint() {
    const auto& pts = model_.activePoints();
    if (pointDialogEditIndex_ < 0 || static_cast<std::size_t>(pointDialogEditIndex_) >= pts.size() ||
        !model_.activeDeviceBinding().allows(model_.pointsDevice())) {
        return;
    }
    const auto& point = pts[static_cast<std::size_t>(pointDialogEditIndex_)];
    const auto target = ModbusViewModel::indexOf(model_.devicePoints(), point.at("elementId").get_ref<const std::string&>());
    fillingSelectors_ = true;
    control<ComboBox>(L"DevicePoints").SelectedIndex(target);
    fillingSelectors_ = false;
    updateOperations(&point);
}

void MainWindow::fillDevices(Json catalog) {
    model_.setDevices(std::move(catalog));
    if (control<Grid>(L"SlaveDialogOverlay").Visibility() == Visibility::Visible && !slaveDialogDeviceLocked_) {
        renderDeviceList();
    }
    fillingSelectors_ = true;
    control<ComboBox>(L"DevicePoints").Items().Clear();
    fillingSelectors_ = false;
    renderPoints(control<ListView>(L"Points").SelectedIndex());
}

void MainWindow::fillPoints(std::string deviceId, Json catalog) {
    if (!deviceId.empty() && !model_.activeDeviceBinding().allows(deviceId)) {
        deviceId.clear();
        catalog = Json::array();
    }
    const bool loadedDevice = !deviceId.empty();
    model_.setDevicePoints(std::move(deviceId), std::move(catalog));
    fillingSelectors_ = true;
    auto choices = control<ComboBox>(L"DevicePoints");
    choices.Items().Clear();
    for (const auto& point : model_.devicePoints()) {
        const auto id = point.at("id").get<std::string>();
        const auto name = point.value("name", "");
        auto label = name.empty() ? id : name;
        const auto unit = point.value("unit", "");
        if (!unit.empty()) {
            label += " (" + unit + ")";
        }
        const auto dataType = point.value("dataType", point.value("data_type", ""));
        if (!dataType.empty()) {
            label += " · " + dataType;
        }
        if (!point.value("readable", true)) {
            label += " · 只写";
        } else if (!point.at("operations").empty()) {
            label += " · 可写";
        }
        choices.Items().Append(box_value(to_hstring(label)));
    }
    if (choices.Items().Size() > 0) {
        choices.SelectedIndex(0);
    }
    fillingSelectors_ = false;
    const bool restoring = pointDialogEditIndex_ >= 0 &&
        static_cast<std::size_t>(pointDialogEditIndex_) < model_.activePoints().size() &&
        model_.activeDeviceBinding().allows(model_.pointsDevice());
    if (restoring) {
        selectMappedPoint();
    } else {
        applySourceTypeSuggestion();
        updateOperations();
    }
    if (control<Grid>(L"BulkPointOverlay").Visibility() == Visibility::Visible) {
        renderBulkPointList();
        updateActions();
    }
    if (loadedDevice) {
        renderPoints(control<ListView>(L"Points").SelectedIndex());
    }
}

void MainWindow::loadBoundPoints() {
    showDialogError(L"PointDialogError", "");
    const auto binding = model_.activeDeviceBinding();
    if (binding.allows(model_.pointsDevice())) {
        if (pointDialogEditIndex_ >= 0) {
            selectMappedPoint();
        } else {
            auto points = control<ComboBox>(L"DevicePoints");
            fillingSelectors_ = true;
            points.SelectedIndex(model_.devicePoints().empty() ? -1 : 0);
            fillingSelectors_ = false;
            applySourceTypeSuggestion();
            updateOperations();
        }
    } else if (!layoutTest_) {
        send({ { "command", "points" }, { "deviceId", toLowerAscii(*binding.deviceId) } });
    }
    updateActions();
}

void MainWindow::accessChanged() {
    if (fillingSelectors_) {
        return;
    }
    auto area = control<ComboBox>(L"Area");
    if (control<ComboBox>(L"Access").SelectedIndex() == kWriteOnly && !isWritableArea(area.SelectedIndex())) {
        fillingSelectors_ = true;
        area.SelectedIndex(control<ComboBox>(L"Type").SelectedIndex() == 0 ? 0 : 2);
        fillingSelectors_ = false;
    }
    updateActions();
}

void MainWindow::areaChanged() {
    if (fillingSelectors_) {
        return;
    }
    const auto areaIndex = control<ComboBox>(L"Area").SelectedIndex();
    auto typeBox = control<ComboBox>(L"Type");
    fillingSelectors_ = true;
    if (isBitArea(areaIndex)) {
        typeBox.SelectedIndex(0);
    } else if (typeBox.SelectedIndex() == 0) {
        typeBox.SelectedIndex(2);
    }
    const auto access = control<ComboBox>(L"Access");
    if (!isWritableArea(areaIndex) && access.SelectedIndex() == kReadWrite) {
        access.SelectedIndex(kReadOnly);
    }
    fillingSelectors_ = false;
    updateActions();
}

void MainWindow::typeChanged() {
    if (fillingSelectors_) {
        return;
    }
    const auto typeIndex = control<ComboBox>(L"Type").SelectedIndex();
    auto areaBox = control<ComboBox>(L"Area");
    fillingSelectors_ = true;
    if (typeIndex == 0 && !isBitArea(areaBox.SelectedIndex())) {
        areaBox.SelectedIndex(0);
    } else if (typeIndex > 0 && isBitArea(areaBox.SelectedIndex())) {
        areaBox.SelectedIndex(2);
    }
    fillingSelectors_ = false;
    updateActions();
}

void MainWindow::handleDragReorder() {
    if (model_.running() || busy_ || model_.activeSlaveIndex() < 0) {
        return;
    }
    try {
        auto list = control<ListView>(L"Points");
        const auto count = list.Items().Size();
        if (count != model_.activePoints().size()) {
            return;
        }
        const int selectedNow = list.SelectedIndex();
        model_.reorderPoints(listOrder(list));
        renderPoints(selectedNow);
        writeClientLog({ { "event", "addresses-reordered" }, { "method", "drag" }, { "mappings", count } });
        if (model_.dirty()) {
            showStatus("已拖动调整顺序并自动重排寄存器地址");
        }
    } catch (const std::exception& error) {
        renderPoints();
        showStatus(error.what(), InfoBarSeverity::Error);
    }
}

void MainWindow::finishSlaveReorder() {
    draggingSlaves_ = false;
    if (!model_.loggedIn() || model_.running() || busy_) {
        renderSlaveList();
        return;
    }
    const auto selectedMapping = control<ListView>(L"Points").SelectedIndex();
    if (model_.reorderSlaves(listOrder(control<ListView>(L"SlaveList")))) {
        renderPoints(selectedMapping);
        writeClientLog({ { "event", "slaves-reordered" }, { "slaves", model_.slaves().size() } });
        showStatus("已调整从站顺序，请保存配置");
    } else {
        renderSlaveList();
    }
}

void MainWindow::submitLogin() {
    const auto user = textValue(L"Username");
    auto passwordBox = control<PasswordBox>(L"Password");
    auto pass = to_string(passwordBox.Password());
    iotvpn::SecretStringGuard passwordGuard{ pass };
    if (user.empty() || pass.empty()) {
        showStatus("请输入平台账号和密码", InfoBarSeverity::Warning);
        return;
    }
    passwordBox.Password(L"");
    send({ { "command", "login" }, { "username", user }, { "password", std::move(pass) } });
}

void MainWindow::showGatewayStatus(const Json& state, std::string message, bool operationSucceeded) {
    auto severity = state.value("ready", false) || operationSucceeded ? InfoBarSeverity::Success : InfoBarSeverity::Informational;
    if (state.value("sessionExpired", false)) {
        severity = InfoBarSeverity::Warning;
    }
    for (const auto* field : { "error", "transportError", "writeError" }) {
        const auto detail = state.value(field, "");
        if (!detail.empty()) {
            message += " · " + detail;
            severity = InfoBarSeverity::Warning;
        }
    }
    control<TextBlock>(L"GatewayState").Text(to_hstring(message));
    showStatus(std::move(message), severity);
}

void MainWindow::applyGatewaySession(const Json& state, bool loaded) {
    const bool wasLoggedIn = model_.loggedIn();
    const bool nextLoggedIn = state.value("loggedIn", false);
    model_.setSessionState(loaded, nextLoggedIn, state.value("running", false));
    const bool deviceStatesChanged = model_.setDeviceStates(state);
    if (wasLoggedIn && !nextLoggedIn) {
        closeSlaveDialog();
        closePointDialog();
        closeBulkPointDialog();
        fillDevices(Json::array());
    } else if (deviceStatesChanged) {
        refreshSlavePresentation();
    }
}

void MainWindow::startStatusWatch() {
    const auto dispatcher = window_.DispatcherQueue();
    const auto window = weak_from_this();
    statusWatch_ = std::jthread([dispatcher, window](std::stop_token stop) {
        using namespace std::chrono_literals;
        auto delay = 500ms;
        bool disconnected = false;
        std::mutex mutex;
        std::condition_variable_any wake;
        while (!stop.stop_requested()) {
            try {
                iotvpn::readPipeStream(modbus_server::kStatusEndpoint, stop, [&](const Json& state) {
                    delay = 500ms;
                    disconnected = false;
                    dispatcher.TryEnqueue([window, state] {
                        if (const auto self = window.lock(); self && !self->closed_) {
                            self->receiveGatewayStatus(state);
                        }
                    });
                });
            } catch (const std::exception& error) {
                if (!stop.stop_requested() && !disconnected) {
                    disconnected = true;
                    OutputDebugStringA(error.what());
                    writeClientLog({ { "event", "status-watch-disconnected" } });
                    dispatcher.TryEnqueue([window] {
                        if (const auto self = window.lock(); self && !self->closed_) {
                            self->statusWatchDisconnected_ = true;
                            if (!self->busy_) {
                                self->showStatus("后台状态连接已断开，正在重连", InfoBarSeverity::Warning);
                            }
                        }
                    });
                }
            }
            std::unique_lock lock(mutex);
            wake.wait_for(lock, stop, delay, [] {
                return false;
            });
            delay = std::min(delay * 2, 8000ms);
        }
    });
}

void MainWindow::receiveGatewayStatus(const Json& state) {
    try {
        const auto version = gatewayStatusVersion(state);
        if (version < displayedStatusVersion_ || (version == displayedStatusVersion_ && !statusWatchDisconnected_)) {
            return;
        }
        if (busy_) {
            pendingStatus_ = state;
            return;
        }
        const bool wasRunning = model_.running();
        applyGatewaySession(state, model_.loaded());
        updatePageVisibility();
        updateActions();
        displayedStatusVersion_ = version;
        statusWatchDisconnected_ = false;
        writeClientLog({ { "event", "gateway-status" }, { "running", model_.running() }, { "ready", state.value("ready", false) }, { "loggedIn", model_.loggedIn() }, { "sessionExpired", state.value("sessionExpired", false) }, { "startupError", !state.value("error", "").empty() }, { "transportError", !state.value("transportError", "").empty() }, { "writeError", !state.value("writeError", "").empty() } });
        const auto message = state.value("sessionExpired", false) ? "平台会话已过期，请重新登录" : model_.loggedIn() ? state.value("platform", "")
                                                                                                                     : "请输入平台账号登录";
        showGatewayStatus(state, message);
        if (wasRunning && !model_.running() && model_.loggedIn() && model_.devices().empty()) {
            send({ { "command", "devices" } });
        }
    } catch (const std::exception& error) {
        showStatus(error.what(), InfoBarSeverity::Error);
    } catch (const hresult_error& error) {
        showStatus(to_string(error.message()), InfoBarSeverity::Error);
    }
}

fire_and_forget MainWindow::send(Json request, bool automaticMapping) {
    if (busy_ || closed_) {
        co_return;
    }
    const auto keepAlive = shared_from_this();
    const apartment_context ui;
    const auto stop = closing_.get_token();
    const auto command = request.at("command").get<std::string>();
    busy_ = true;
    updateActions();
    showStatus(command == "login" ? "正在登录平台…" : "正在等待后台服务…");
    co_await resume_background();
    writeClientLog({ { "event", "ipc-request" }, { "operation", command } });
    const auto started = std::chrono::steady_clock::now();
    const auto elapsedMs = [started] {
        return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started).count();
    };
    std::string_view transportError;
    int win32Error = 0;
    Json response;
    try {
        response = iotvpn::pipeRequest(modbus_server::kEndpoint, request, 60000, stop);
    } catch (const std::system_error& error) {
        transportError = "system-error";
        win32Error = error.code().value();
        response = { { "success", false }, { "message", error.what() } };
    } catch (const iotvpn::LocalServiceError& error) {
        transportError = "local-service-verification";
        response = { { "success", false }, { "message", error.what() } };
    } catch (const std::exception& error) {
        transportError = "pipe-request-failed";
        response = { { "success", false }, { "message", error.what() } };
    }
    if (request.contains("password")) {
        auto& secret = request["password"].get_ref<std::string&>();
        SecureZeroMemory(secret.data(), secret.size());
    }
    if (stop.stop_requested()) {
        writeClientLog({ { "event", "ipc-cancelled" }, { "operation", command }, { "elapsedMs", elapsedMs() } });
        co_return;
    }
    const auto duration = elapsedMs();
    try {
        co_await ui;
    } catch (...) {
        co_return;
    }
    if (closed_) {
        co_return;
    }
    busy_ = false;
    bool autoLoadDevices = false;
    const auto* dialogError = command == "points" && !automaticMapping
        ? (control<Grid>(L"BulkPointOverlay").Visibility() == Visibility::Visible ? L"BulkPointError" : L"PointDialogError")
        : command == "devices" && control<Grid>(L"SlaveDialogOverlay").Visibility() == Visibility::Visible ? L"SlaveDialogError" : nullptr;
    try {
        if (!response.value("success", false)) {
            writeClientLog({ { "event", "ipc-failed" }, { "operation", command }, { "elapsedMs", duration }, { "reason", transportError.empty() ? "service-rejected" : transportError }, { "win32Error", win32Error } });
            auto message = response.value("message", "后台服务请求失败");
            if (dialogError) {
                showDialogError(dialogError, message);
            }
            showStatus(std::move(message), InfoBarSeverity::Error);
        } else {
            const auto& state = response.at("state");
            const bool wasLoaded = model_.loaded();
            const bool sessionExpired = state.value("sessionExpired", false);
            const bool nextLoaded = wasLoaded || response.contains("settings");
            writeClientLog({ { "event", "ipc-completed" }, { "operation", command }, { "elapsedMs", duration }, { "loggedIn", state.value("loggedIn", false) }, { "running", state.value("running", false) }, { "sessionExpired", sessionExpired }, { "devices", response.contains("devices") ? response.at("devices").size() : 0 }, { "points", response.contains("points") ? response.at("points").size() : 0 }, { "ready", state.value("ready", false) }, { "startupError", !state.value("error", "").empty() }, { "transportError", !state.value("transportError", "").empty() }, { "writeError", !state.value("writeError", "").empty() } });
            applyGatewaySession(state, nextLoaded);
            displayedStatusVersion_ = gatewayStatusVersion(state);
            if (state.contains("version") && !statusWatch_.joinable()) {
                startStatusWatch();
            }
            if (response.contains("settings") && (!wasLoaded || !model_.dirty() || command == "logout")) {
                const int previousSlave = model_.activeSlaveIndex();
                model_.loadSettings(response.at("settings"));
                if (wasLoaded && command != "logout" && previousSlave > 0) {
                    (void)model_.switchSlave(previousSlave);
                }
                renderPoints();
            }
            if (command == "save") {
                model_.markSaved();
            }
            if (response.contains("devices")) {
                fillDevices(std::move(response.at("devices")));
            } else if (response.contains("points")) {
                fillPoints(request.at("deviceId").get<std::string>(), std::move(response.at("points")));
                if (dialogError) {
                    showDialogError(dialogError, "");
                }
            }
            if (model_.loggedIn() && !model_.running() && model_.devices().empty() && (command == "status" || command == "stop")) {
                autoLoadDevices = true;
            }

            auto message = state.value("platform", "");
            if (!model_.loggedIn()) {
                if (sessionExpired) {
                    message = "平台会话已过期，请重新登录";
                } else {
                    message = command == "logout" ? "已退出平台登录" : "请输入平台账号登录";
                }
            } else if (!model_.running()) {
                message = message.empty() ? "网关已停止" : message;
            }

            updatePageVisibility();
            showGatewayStatus(state, std::move(message), command == "save" || command == "login");
            if (automaticMapping && response.contains("points")) {
                applyAutomaticMappings();
            }
        }
    } catch (const std::exception&) {
        writeClientLog({ { "event", "ipc-invalid-response" }, { "operation", command }, { "elapsedMs", duration } });
        showStatus("后台服务返回的配置或状态无效", InfoBarSeverity::Error);
    } catch (const hresult_error& error) {
        writeClientLog({ { "event", "ipc-ui-error" }, { "operation", command }, { "hresult", error.code().value } });
        showStatus(to_string(error.message()), InfoBarSeverity::Error);
    }
    updateActions();
    if (!pendingStatus_.is_null()) {
        const auto pending = std::exchange(pendingStatus_, Json{});
        receiveGatewayStatus(pending);
    }
    if (autoLoadDevices) {
        send({ { "command", "devices" } });
    }
}

void MainWindow::bindEvents() {
    root_.SizeChanged([this](auto&&, auto&&) {
        handleResize();
    });
    window_.Closed([this](auto&&, auto&&) {
        writeClientLog({ { "event", "client-close" } });
        closed_ = true;
        closing_.request_stop();
        statusWatch_.request_stop();
        if (statusWatch_.joinable()) {
            statusWatch_.join();
        }
    });
    control<PasswordBox>(L"Password").KeyDown([this](auto&&, Input::KeyRoutedEventArgs const& args) {
        if (args.Key() == Windows::System::VirtualKey::Enter && !busy_ && model_.loaded()) {
            submitLogin();
            args.Handled(true);
        }
    });

    bindClick(L"OpenLogs", [] {
        const auto folder = clientLogPath().parent_path();
        std::filesystem::create_directories(folder);
        const auto result = reinterpret_cast<INT_PTR>(ShellExecuteW(nullptr, L"open", folder.c_str(), nullptr, nullptr, SW_SHOWNORMAL));
        if (result <= 32) {
            throw std::runtime_error("无法打开客户端日志目录");
        }
    });
    bindClick(L"Login", [this] {
        submitLogin();
    });
    bindClick(L"RetryStatus", [this] {
        send({ { "command", "status" } });
    });
    bindClick(L"Refresh", [this] {
        send({ { "command", "status" } });
    });
    bindClick(L"Start", [this] {
        if (model_.dirty()) {
            showStatus("配置已修改，请先点击「保存配置」再启动网关", InfoBarSeverity::Warning);
            return;
        }
        send({ { "command", "start" } });
    });
    bindClick(L"Stop", [this] {
        send({ { "command", "stop" } });
    });
    bindClick(L"Logout", [this] {
        send({ { "command", "logout" } });
    });
    bindClick(L"Save", [this] {
        send({ { "command", "save" }, { "settings", model_.settings() } });
    });

    const auto slaveList = control<ListView>(L"SlaveList");
    slaveList.SelectionChanged([this](auto&&, auto&&) {
        if (!fillingSelectors_ && !draggingSlaves_ && model_.switchSlave(control<ListView>(L"SlaveList").SelectedIndex())) {
            renderPoints();
        }
    });
    slaveList.DragItemsStarting([this](auto&&, const DragItemsStartingEventArgs&) {
        draggingSlaves_ = true;
    });
    slaveList.DragItemsCompleted([this](auto&&, const DragItemsCompletedEventArgs&) {
        finishSlaveReorder();
    });
    bindClick(L"AddSlave", [this] {
        openSlaveDialog(false);
    });
    bindClick(L"EditSlave", [this] {
        openSlaveDialog(true);
    });
    bindClick(L"RemoveSlave", [this] {
        const auto& slave = model_.activeSlave();
        control<TextBlock>(L"RemoveSlaveMessage").Text(to_hstring("删除「" + model_.describeSlave(slave).name + "」及其 " + std::to_string(model_.activePoints().size()) + " 项寄存器映射？"));
        control<Grid>(L"RemoveSlaveOverlay").Visibility(Visibility::Visible);
        updateActions();
        control<Button>(L"RemoveSlaveCancel").Focus(FocusState::Programmatic);
    });
    bindClick(L"RemoveSlaveCancel", [this] {
        control<Grid>(L"RemoveSlaveOverlay").Visibility(Visibility::Collapsed);
        updateActions();
    });
    bindClick(L"RemoveSlaveConfirm", [this] {
        model_.removeActiveSlave();
        writeClientLog({ { "event", "slave-deleted" }, { "slaves", model_.slaves().size() } });
        control<Grid>(L"RemoveSlaveOverlay").Visibility(Visibility::Collapsed);
        renderPoints();
        showStatus("已删除从站（记得点击「保存配置」）");
    });
    bindClick(L"SlaveDialogCancel", [this] {
        closeSlaveDialog();
    });
    bindClick(L"SlaveDialogConfirm", [this] {
        confirmSlaveDialog();
    });

    bindClick(L"AutoMapPoints", [this] {
        const auto binding = model_.activeDeviceBinding();
        if (layoutTest_) {
            applyAutomaticMappings();
        } else if (binding.deviceId) {
            send({ { "command", "points" }, { "deviceId", toLowerAscii(*binding.deviceId) } }, true);
        }
    });
    bindClick(L"OpenAddPoint", [this] {
        openBulkPointDialog();
    });
    bindClick(L"RetryBulkPoints", [this] {
        openBulkPointDialog();
    });
    bindClick(L"BulkPointCancel", [this] {
        closeBulkPointDialog();
    });
    bindClick(L"BulkPointConfirm", [this] {
        confirmBulkPointDialog();
    });
    bindClick(L"ManualAddPoint", [this] {
        const auto selected = control<ListView>(L"BulkPointList").SelectedItems();
        const int index = selected.Size() == 1 ? unbox_value<int>(selected.GetAt(0).as<Grid>().Tag()) : -1;
        closeBulkPointDialog();
        openPointDialog(-1);
        if (index >= 0) {
            control<ComboBox>(L"DevicePoints").SelectedIndex(index);
        }
    });
    control<ListView>(L"BulkPointList").SelectionChanged([this](auto&&, auto&&) {
        if (!fillingSelectors_) {
            updateActions();
        }
    });
    bindClick(L"OpenEditPoint", [this] {
        const auto selected = control<ListView>(L"Points").SelectedIndex();
        if (selected < 0) {
            throw std::invalid_argument("请先选择要编辑的映射");
        }
        openPointDialog(selected);
    });
    bindClick(L"PointDialogCancel", [this] {
        closePointDialog();
    });
    bindClick(L"PointDialogConfirm", [this] {
        confirmPointDialog();
    });

    bindClick(L"RetryPoints", [this] {
        loadBoundPoints();
    });
    bindClick(L"RefreshDevices", [this] {
        showDialogError(L"SlaveDialogError", "");
        send({ { "command", "devices" } });
    });
    control<TextBox>(L"DeviceSearch").TextChanged([this](auto&&, auto&&) {
        if (fillingSelectors_ || control<Grid>(L"SlaveDialogOverlay").Visibility() != Visibility::Visible ||
            slaveDialogDeviceLocked_) {
            return;
        }
        renderDeviceList();
        updateActions();
    });
    control<ListView>(L"DeviceList").SelectionChanged([this](auto&&, auto&&) {
        const auto index = static_cast<std::size_t>(control<ListView>(L"DeviceList").SelectedIndex());
        if (!fillingSelectors_ && index < filteredDeviceIndices_.size()) {
            slaveDialogDeviceId_ = model_.devices().at(static_cast<std::size_t>(filteredDeviceIndices_[index])).at("id").get<std::string>();
            updateActions();
        }
    });
    control<ComboBox>(L"DevicePoints").SelectionChanged([this](auto&&, auto&&) {
        if (!fillingSelectors_) {
            applySourceTypeSuggestion();
            updateOperations();
        }
    });
    control<ComboBox>(L"Area").SelectionChanged([this](auto&&, auto&&) {
        areaChanged();
    });
    control<ComboBox>(L"Type").SelectionChanged([this](auto&&, auto&&) {
        typeChanged();
    });
    control<ComboBox>(L"Access").SelectionChanged([this](auto&&, auto&&) {
        accessChanged();
    });
    control<ComboBox>(L"Operations").SelectionChanged([this](auto&&, auto&&) {
        if (!fillingSelectors_) {
            updateActions();
        }
    });
    control<ListView>(L"Points").SelectionChanged([this](auto&&, auto&&) {
        updateActions();
    });
    control<ListView>(L"Points").DoubleTapped([this](auto&&, auto&&) {
        if (control<Button>(L"OpenEditPoint").IsEnabled()) {
            openPointDialog(control<ListView>(L"Points").SelectedIndex());
        }
    });
    control<ListView>(L"Points").DragItemsCompleted([this](auto&&, DragItemsCompletedEventArgs const&) {
        handleDragReorder();
    });

    bindClick(L"MoveUp", [this] {
        const int target = model_.movePoint(control<ListView>(L"Points").SelectedIndex(), -1);
        writeClientLog({ { "event", "addresses-reordered" }, { "method", "up" }, { "index", target } });
        renderPoints(target);
        showStatus("已调整顺序并自动重排寄存器地址");
    });
    bindClick(L"MoveDown", [this] {
        const int target = model_.movePoint(control<ListView>(L"Points").SelectedIndex(), 1);
        writeClientLog({ { "event", "addresses-reordered" }, { "method", "down" }, { "index", target } });
        renderPoints(target);
        showStatus("已调整顺序并自动重排寄存器地址");
    });
    bindClick(L"RemovePoint", [this] {
        model_.removePoint(control<ListView>(L"Points").SelectedIndex());
        writeClientLog({ { "event", "mapping-deleted" }, { "mappings", model_.activePoints().size() } });
        renderPoints();
        showStatus("已删除选中映射并自动重排地址（记得点击「保存配置」）");
    });
}

void MainWindow::runLayoutSelfTest() {
    const auto click = [this](const wchar_t* name) {
        const auto button = control<Button>(name);
        if (!button.IsEnabled()) {
            throw std::runtime_error("Expected an enabled layout test action: " + to_string(name));
        }
        Automation::Peers::ButtonAutomationPeer peer(button);
        peer.GetPattern(Automation::Peers::PatternInterface::Invoke)
            .as<Automation::Provider::IInvokeProvider>()
            .Invoke();
    };
    if (control<ScrollViewer>(L"LoginPanel").Visibility() != Visibility::Visible ||
        control<Grid>(L"WorkspacePanel").Visibility() != Visibility::Collapsed) {
        throw std::runtime_error("Initial view must show the login page");
    }
    model_.setSessionState(true, true, false);
    renderPoints();
    if (control<ScrollViewer>(L"LoginPanel").Visibility() != Visibility::Collapsed ||
        control<Grid>(L"WorkspacePanel").Visibility() != Visibility::Visible) {
        throw std::runtime_error("Authenticated view must show the workspace");
    }
    const auto deviceId = "10000000-0000-4000-8000-00000000000a";
    const auto otherDeviceId = "20000000-0000-4000-8000-000000000002";
    fillDevices(Json::array({
        { { "id", deviceId }, { "name", "测试泵站" }, { "device_code", "PUMP-01" } },
        { { "id", otherDeviceId }, { "name", "测试温度站" }, { "device_code", "TEMP-02" } },
    }));
    const auto deviceCatalog = Json::array({
        { { "id", "pressure" }, { "name", "出口压力" }, { "unit", "kPa" }, { "dataType", "FLOAT32" }, { "operations", Json::array() } },
        { { "id", "status" }, { "name", "运行状态" }, { "unit", "" }, { "dataType", "BOOL" }, { "operations", Json::array() } },
        { { "id", "valve" }, { "name", "阀门开关" }, { "unit", "" }, { "dataType", "BOOL" }, { "operations", Json::array({ { { "id", "" }, { "name", "控制" } } }) } },
        { { "id", "target" }, { "name", "压力设定" }, { "unit", "kPa" }, { "dataType", "UINT16" }, { "operations", Json::array({ { { "id", "" }, { "name", "写入" } } }) } },
    });
    const auto otherCatalog = Json::array({
        { { "id", "temperature" }, { "name", "温度" }, { "dataType", "INT16" }, { "operations", Json::array() } },
    });
    const auto pointDialog = control<Grid>(L"PointDialogOverlay");
    const auto deviceList = control<ListView>(L"DeviceList");
    const auto pointChoices = control<ComboBox>(L"DevicePoints");
    const auto confirmPoint = control<Button>(L"PointDialogConfirm");
    const auto save = control<Button>(L"Save");
    const auto address = control<ComboBox>(L"TcpAddress");
    if (save.IsEnabled()) {
        throw std::runtime_error("A clean configuration must not enable Save");
    }
    click(L"AddSlave");
    if (address.IsEditable() || address.SelectedIndex() != 1 ||
        !std::wstring_view(unbox_value<hstring>(address.Items().GetAt(0))).starts_with(L"0.0.0.0") ||
        !std::wstring_view(unbox_value<hstring>(address.Items().GetAt(1))).starts_with(L"127.0.0.1") ||
        control<Button>(L"SlaveDialogConfirm").IsEnabled()) {
        throw std::runtime_error("New slave requires a device and offers wildcard/loopback listener choices");
    }
    deviceList.SelectedIndex(0);
    click(L"SlaveDialogConfirm");
    if (model_.activeSlave().at("deviceId") != deviceId || !model_.activePoints().empty() || !save.IsEnabled()) {
        throw std::runtime_error("New slave did not bind a device before adding mappings");
    }
    click(L"EditSlave");
    const auto choices = address.Items().Size();
    const auto verifyAddress = [&](int index, std::string_view stored) {
        address.SelectedIndex(index);
        click(L"SlaveDialogConfirm");
        if (model_.activeSlave().at("address").get_ref<const std::string&>() != stored) {
            throw std::runtime_error("The selected listener did not persist its IPv4 address");
        }
        click(L"EditSlave");
    };
    verifyAddress(0, "0.0.0.0");
    if (choices > 2) {
        const auto networkIp = to_string(unbox_value<hstring>(address.Items().GetAt(2)));
        verifyAddress(2, networkIp);
    }
    verifyAddress(1, "127.0.0.1");
    click(L"SlaveDialogCancel");
    openPointDialog(-1);
    if (pointDialog.Visibility() != Visibility::Visible) {
        throw std::runtime_error("Point dialog did not open");
    }
    fillPoints(deviceId, Json::array({
        { { "id", "signed-reading" }, { "dataType", "BCD_SIGNED" }, { "operations", Json::array() } },
        { { "id", "signed-target" }, { "dataType", "BCD_SIGNED" }, { "operations", Json::array({ { { "id", "" }, { "name", "写入" } } }) } },
    }));
    if (confirmPoint.IsEnabled()) {
        throw std::runtime_error("A decimal point cannot be mapped to a binary register without proof of precision");
    }
    pointChoices.SelectedIndex(1);
    if (confirmPoint.IsEnabled()) {
        throw std::runtime_error("A writable decimal point cannot be mapped to a binary register");
    }
    fillPoints(deviceId, deviceCatalog);
    if (control<ComboBox>(L"Area").SelectedIndex() != 3 || control<ComboBox>(L"Type").SelectedIndex() != 5) {
        throw std::runtime_error("Read-only FLOAT32 point did not auto-match input FLOAT32");
    }
    control<ComboBox>(L"DevicePoints").SelectedIndex(1);
    if (control<ComboBox>(L"Area").SelectedIndex() != 1 || control<ComboBox>(L"Type").SelectedIndex() != 0) {
        throw std::runtime_error("Read-only BOOL point did not auto-match discreteInput BOOL");
    }
    control<ComboBox>(L"DevicePoints").SelectedIndex(2);
    if (control<ComboBox>(L"Area").SelectedIndex() != 0 || control<ComboBox>(L"Type").SelectedIndex() != 0) {
        throw std::runtime_error("Writable BOOL point did not auto-match coil BOOL");
    }
    control<ComboBox>(L"DevicePoints").SelectedIndex(3);
    if (control<ComboBox>(L"Area").SelectedIndex() != 2 || control<ComboBox>(L"Type").SelectedIndex() != 2) {
        throw std::runtime_error("Writable UINT16 point did not auto-match holding UINT16");
    }
    control<ComboBox>(L"DevicePoints").SelectedIndex(0);
    const auto type = control<ComboBox>(L"Type");
    if (type.Items().GetAt(2).as<ComboBoxItem>().IsEnabled()) {
        throw std::runtime_error("FLOAT32 source unexpectedly allowed UINT16 registration");
    }
    type.SelectedIndex(2);
    if (confirmPoint.IsEnabled()) {
        throw std::runtime_error("Selecting an incompatible register type unexpectedly enabled confirm");
    }
    type.SelectedIndex(5);
    control<ComboBox>(L"Area").SelectedIndex(2); // Put FLOAT32 in holding registers at address 0.
    click(L"PointDialogConfirm");
    if (pointDialog.Visibility() != Visibility::Collapsed) {
        throw std::runtime_error("Point dialog did not close on confirm");
    }
    const auto mappingList = control<ListView>(L"Points");
    const auto expectPumpOnly = [&] {
        if (control<Grid>(L"SlaveDialogOverlay").Visibility() != Visibility::Collapsed ||
            control<TextBlock>(L"PointDevice").Text() != L"已绑定设备：测试泵站") {
            throw std::runtime_error("A bound slave must only offer its own platform device");
        }
    };
    const auto rejectOtherDevice = [&](const wchar_t* action) {
        if (std::wstring_view{ action } == L"OpenAddPoint") {
            openPointDialog(-1);
        } else {
            click(action);
        }
        expectPumpOnly();
        const auto before = model_.settings();
        fillPoints(otherDeviceId, otherCatalog); // Simulate a point catalog that does not match the device selection.
        if (pointChoices.IsEnabled() || confirmPoint.IsEnabled()) {
            throw std::runtime_error("A stale point catalog must not be selectable or confirmable");
        }
        confirmPointDialog(); // Even bypassing the disabled control must not change the binding.
        if (!control<InfoBar>(L"PointDialogError").IsOpen() || model_.settings() != before) {
            throw std::runtime_error("Add/edit changed the binding to another device");
        }
        click(L"PointDialogCancel");
    };
    rejectOtherDevice(L"OpenAddPoint");
    mappingList.SelectedIndex(0);
    rejectOtherDevice(L"OpenEditPoint");
    click(L"OpenEditPoint");
    fillPoints(deviceId, deviceCatalog);
    if (pointChoices.SelectedIndex() != 0 || !confirmPoint.IsEnabled() ||
        control<ComboBox>(L"Area").SelectedIndex() != 2) {
        throw std::runtime_error("Editing a mapping on its bound device must restore its saved point and register area");
    }
    click(L"PointDialogConfirm");
    openPointDialog(-1);
    expectPumpOnly();
    fillPoints(deviceId, deviceCatalog);
    control<ComboBox>(L"DevicePoints").SelectedIndex(3); // Holding UINT16 follows at address 2.
    click(L"PointDialogConfirm");
    if (model_.activePoints().size() != 2 || model_.activePoints()[0].at("address") != 0 || model_.activePoints()[1].at("address") != 2) {
        throw std::runtime_error("Auto address allocation failed");
    }
    mappingList.SelectedIndex(1);
    click(L"MoveUp");
    if (model_.activePoints()[0].at("address") != 0 || model_.activePoints()[1].at("address") != 1) {
        throw std::runtime_error("Auto address recalculation after reorder failed");
    }
    click(L"AddSlave");
    const auto newSlaveDialog = control<Grid>(L"SlaveDialogOverlay");
    const auto newSlaveConfirm = control<Button>(L"SlaveDialogConfirm");
    if (newSlaveDialog.Visibility() != Visibility::Visible || newSlaveConfirm.IsEnabled() ||
        control<TextBlock>(L"SlaveBoundDevice").Visibility() != Visibility::Collapsed) {
        throw std::runtime_error("The create dialog must wait for a device selection without duplicating the field label");
    }
    for (const auto size : { Windows::Foundation::Size{ 1140, 710 }, Windows::Foundation::Size{ 880, 560 } }) {
        newSlaveDialog.Measure(size);
        newSlaveDialog.Arrange({ 0, 0, size.Width, size.Height });
        const auto confirmPosition = newSlaveConfirm.TransformToVisual(newSlaveDialog).TransformPoint({ 0, 0 });
        if (control<ListView>(L"DeviceList").ActualHeight() < 200 || newSlaveConfirm.ActualHeight() <= 0 ||
            confirmPosition.Y + newSlaveConfirm.ActualHeight() > size.Height) {
            throw std::runtime_error("The device list must stay tall without pushing the dialog actions outside the window");
        }
    }
    const auto selectTemperature = [&] {
        control<TextBox>(L"DeviceSearch").Text(L"TEMP-02");
        renderDeviceList(); // TextChanged can be dispatched after the layout test callback.
        if (deviceList.Items().Size() != 1 ||
            deviceList.Items().GetAt(0).as<TextBlock>().Text() != L"测试温度站 · TEMP-02") {
            throw std::runtime_error("Device picker must filter by platform device code");
        }
        deviceList.SelectedIndex(0);
    };
    selectTemperature();
    click(L"SlaveDialogConfirm");
    if (model_.slaves().size() != 2 || model_.activeSlaveIndex() != 1 || model_.activeSlave().at("unit") != 2 ||
        control<Grid>(L"SlaveDialogOverlay").Visibility() != Visibility::Collapsed) {
        throw std::runtime_error("Multi-slave modal creation failed");
    }
    const auto slaveList = control<ListView>(L"SlaveList");
    const auto firstSlaveBefore = model_.slaves()[0];
    const auto chooseTemperature = [&] {
        openPointDialog(-1);
        if (control<TextBlock>(L"PointDevice").Text() != L"已绑定设备：测试温度站" || confirmPoint.IsEnabled()) {
            throw std::runtime_error("Opening a mapping for the second slave must not offer the first slave's point catalog");
        }
        fillPoints(otherDeviceId, otherCatalog);
        click(L"PointDialogConfirm");
        if (model_.activePoints().size() != 1 || model_.activePoints()[0].at("deviceId") != otherDeviceId) {
            throw std::runtime_error("An empty slave must be able to bind the second device");
        }
    };
    chooseTemperature();
    if (model_.slaves()[0] != firstSlaveBefore) {
        throw std::runtime_error("Binding another slave must not alter the first slave");
    }
    slaveList.SelectedIndex(0);
    if (mappingList.Items().Size() != 2) {
        throw std::runtime_error("Selecting the first slave did not restore its mapping list");
    }
    openPointDialog(-1);
    expectPumpOnly();
    if (pointChoices.Items().Size() != 0 || confirmPoint.IsEnabled()) {
        throw std::runtime_error("Switching back to a bound slave must clear the other slave's point catalog");
    }
    click(L"PointDialogCancel");
    auto snapshot = model_.settings();
    auto spelling = snapshot;
    spelling.at("slaves")[0].at("points")[0]["deviceId"] = "10000000-0000-4000-8000-00000000000A";
    model_.loadSettings(spelling);
    renderPoints();
    openPointDialog(-1);
    expectPumpOnly();
    click(L"PointDialogCancel");
    if (model_.settings() != spelling) {
        throw std::runtime_error("Opening an existing UUID with another letter case changed the saved mapping");
    }
    model_.loadSettings(snapshot);
    renderPoints();
    if (mappingList.Items().Size() != 2 || model_.settings() != snapshot) {
        throw std::runtime_error("WinUI multi-slave roundtrip failed");
    }

    const auto slaveDialog = control<Grid>(L"SlaveDialogOverlay");
    const auto slaveError = control<InfoBar>(L"SlaveDialogError");
    const auto port = control<NumberBox>(L"TcpPort");
    const auto unit = control<NumberBox>(L"Unit");
    click(L"EditSlave");
    if (slaveDialog.Visibility() != Visibility::Visible || root_.FindName(L"SlaveName") ||
        address.SelectedIndex() != 1 || port.Value() != 502 || unit.Value() != 1) {
        throw std::runtime_error("Edit dialog did not show the selected slave's configuration");
    }
    click(L"SlaveDialogConfirm");
    if (save.IsEnabled()) {
        throw std::runtime_error("Confirming an unchanged slave must not enable Save");
    }
    click(L"EditSlave");
    unit.Value(2); // Already assigned to the other slave on this listener.
    click(L"SlaveDialogConfirm");
    if (slaveDialog.Visibility() != Visibility::Visible || !slaveError.IsOpen() ||
        slaveError.Message().empty() || model_.dirty() || model_.settings() != snapshot) {
        throw std::runtime_error("Duplicate unit edit must show an error and preserve the original configuration");
    }

    port.Value(1502);
    unit.Value(7);
    click(L"SlaveDialogConfirm");
    auto expected = snapshot;
    auto& editedSlave = expected.at("slaves")[0];
    editedSlave["port"] = 1502;
    editedSlave["unit"] = 7;
    if (slaveDialog.Visibility() != Visibility::Collapsed || slaveError.IsOpen() ||
        !model_.dirty() || model_.settings() != expected || slaveList.SelectedIndex() != 0 ||
        control<TextBlock>(L"MappingTitle").Text() != to_hstring(model_.displayDeviceName(deviceId) + " · 127.0.0.1:1502 · 站号 7")) {
        throw std::runtime_error("Valid slave edit did not update the selected slave and preserve its mappings");
    }

    mappingList.SelectedIndex(0);
    Json gatewayState{ { "instance", 1 }, { "version", 1 }, { "running", true }, { "loggedIn", true }, { "ready", false }, { "platform", "正在连接平台" } };
    receiveGatewayStatus(gatewayState);
    const auto workspaceStatus = control<InfoBar>(L"WorkspaceStatus");
    if (workspaceStatus.Message() != L"正在连接平台") {
        throw std::runtime_error("The gateway did not display its initial connection state");
    }
    const auto connectingState = gatewayState;
    gatewayState["version"] = 2;
    gatewayState["ready"] = true;
    gatewayState["platform"] = "平台数据已同步";
    gatewayState["deviceStates"] = { { deviceId, { { "name", "平台泵站" }, { "online", false } } } };
    receiveGatewayStatus(gatewayState);
    receiveGatewayStatus(connectingState);
    const auto slaveRow = slaveList.Items().GetAt(0).as<StackPanel>();
    const auto slaveTitle = slaveRow.Children().GetAt(0).as<TextBlock>();
    const auto slaveDetail = slaveRow.Children().GetAt(1).as<TextBlock>();
    if (slaveTitle.Text() != L"平台泵站" || !to_string(slaveDetail.Text()).starts_with("离线") ||
        to_string(control<TextBlock>(L"MappingSubtitle").Text()).find("离线") == std::string::npos) {
        throw std::runtime_error("The selected slave did not show its platform device name and offline status");
    }
    gatewayState["version"] = 3;
    gatewayState["deviceStates"][deviceId]["online"] = true;
    receiveGatewayStatus(gatewayState);
    if (!to_string(slaveDetail.Text()).starts_with("在线") || slaveList.SelectedIndex() != 0 ||
        slaveList.Items().GetAt(0).as<StackPanel>() != slaveRow) {
        throw std::runtime_error("The device state event did not update the existing row in place");
    }
    gatewayState["version"] = 4;
    gatewayState["ready"] = false;
    gatewayState["deviceStates"] = Json::object();
    gatewayState["platform"] = "正在连接平台";
    receiveGatewayStatus(gatewayState);
    if (!to_string(slaveDetail.Text()).starts_with("状态未知")) {
        throw std::runtime_error("The last online status survived the loss of the platform connection");
    }
    gatewayState["version"] = 5;
    gatewayState["ready"] = true;
    gatewayState["platform"] = "平台数据已同步";
    gatewayState["deviceStates"] = { { deviceId, { { "name", "平台泵站" }, { "online", true } } } };
    receiveGatewayStatus(gatewayState);
    if (workspaceStatus.Message() != L"平台数据已同步" || workspaceStatus.Severity() != InfoBarSeverity::Success ||
        control<TextBlock>(L"GatewayState").Text() != L"平台数据已同步" || model_.settings() != expected || !model_.dirty()) {
        throw std::runtime_error("The gateway status notification did not update the UI or preserve the draft configuration");
    }
    for (const auto* name : { L"Save", L"AddSlave", L"EditSlave", L"RemoveSlave",
                              L"AutoMapPoints", L"OpenAddPoint", L"OpenEditPoint", L"MoveDown", L"RemovePoint" }) {
        if (control<Button>(name).IsEnabled()) {
            throw std::runtime_error("Editing action remained enabled while running: " + to_string(name));
        }
    }
    const auto slaveRows = control<ListView>(L"SlaveList");
    if (mappingList.CanDragItems() || mappingList.CanReorderItems() || mappingList.AllowDrop() ||
        slaveRows.CanDragItems() || slaveRows.CanReorderItems() || slaveRows.AllowDrop() || !control<Button>(L"Stop").IsEnabled()) {
        throw std::runtime_error("Running workspace must block drag reorder and allow stopping");
    }
    model_.setSessionState(true, true, false);
    model_.setDeviceStates(Json::object());
    updateActions();

    click(L"RemovePoint");
    auto& expectedPoints = editedSlave.at("points");
    expectedPoints.erase(expectedPoints.begin());
    expectedPoints[0]["address"] = 0;
    if (mappingList.Items().Size() != 1 || model_.settings() != expected) {
        throw std::runtime_error("Removing the first mapping did not readdress the remaining mapping");
    }
    const auto mappingRow = mappingList.Items().GetAt(0).as<Grid>();
    if (mappingRow.Children().GetAt(2).as<TextBlock>().Text() != L"0~1") {
        throw std::runtime_error("The surviving FLOAT32 row did not display its new address range");
    }

    slaveList.SelectedIndex(1);
    click(L"RemoveSlave");
    click(L"RemoveSlaveCancel");
    if (model_.settings() != expected) {
        throw std::runtime_error("Cancelling slave removal changed the configuration");
    }
    click(L"RemoveSlave");
    click(L"RemoveSlaveConfirm");
    expected.at("slaves").erase(1);
    if (slaveList.Items().Size() != 1 || slaveList.SelectedIndex() != 0 ||
        mappingList.Items().Size() != 1 || model_.settings() != expected) {
        throw std::runtime_error("Deleting a slave must preserve the remaining slave");
    }

    mappingList.SelectedIndex(0);
    click(L"RemovePoint");
    click(L"EditSlave");
    selectTemperature();
    click(L"SlaveDialogConfirm");
    chooseTemperature();
    if (model_.activePoints()[0].at("address") != 0 ||
        model_.activeSlave().at("unit") != 7 || model_.activeSlave().at("address") != "127.0.0.1") {
        throw std::runtime_error("Deleting the last mapping must permit rebinding without changing the slave endpoint");
    }
    click(L"RemoveSlave");
    click(L"RemoveSlaveConfirm");
    if (slaveList.Items().Size() != 0 || mappingList.Items().Size() != 0 || !save.IsEnabled() ||
        control<Button>(L"Start").IsEnabled() || control<Button>(L"RemoveSlave").IsEnabled()) {
        throw std::runtime_error("Deleting the last saved slave must leave an empty workspace that can be saved");
    }

    auto legacy = snapshot;
    legacy.at("slaves")[0].erase("deviceId");
    auto& legacyPoints = legacy.at("slaves")[0].at("points");
    legacyPoints[0]["deviceId"] = otherDeviceId;
    legacyPoints[0]["elementId"] = "temperature";
    model_.loadSettings(legacy);
    renderPoints();
    mappingList.SelectedIndex(0);
    if (mappingList.Items().Size() != 2 || model_.settings() != legacy ||
        mappingList.Items().GetAt(0).as<Grid>().Children().GetAt(4).as<TextBlock>().Text() != L"测试温度站 / 温度" ||
        control<Button>(L"OpenAddPoint").IsEnabled() || control<Button>(L"OpenEditPoint").IsEnabled()) {
        throw std::runtime_error("Legacy mixed mappings must remain visible and unchanged until explicitly repaired");
    }
    click(L"RemovePoint");
    legacyPoints.erase(legacyPoints.begin());
    legacyPoints[0]["address"] = 0;
    if (mappingList.Items().Size() != 1 || model_.settings() != legacy) {
        throw std::runtime_error("Removing a conflicting row must repair the legacy slave without moving it");
    }
    openPointDialog(-1);
    expectPumpOnly();
    click(L"PointDialogCancel");

    auto& slaves = snapshot.at("slaves");
    slaves[0]["port"] = 65535;
    slaves[0]["unit"] = 247;
    slaves[1]["port"] = 65535;
    slaves[1]["unit"] = 1;
    model_.loadSettings(snapshot);
    renderPoints();
    click(L"AddSlave");
    deviceList.SelectedIndex(0);
    click(L"SlaveDialogConfirm");
    if (model_.slaves().size() != 3 || model_.activeSlave().at("port") != 65535 ||
        model_.activeSlave().at("unit") != 2 ||
        control<Grid>(L"SlaveDialogOverlay").Visibility() != Visibility::Collapsed) {
        throw std::runtime_error("New slave did not wrap to the next free unit on the same listener");
    }

    auto commandCatalog = deviceCatalog;
    const auto cycle = "30000000-0000-4000-8000-000000000003";
    const auto otherOperation = "40000000-0000-4000-8000-000000000004";
    commandCatalog.push_back({
        { "id", "speed" }, { "dataType", "UINT32" }, { "readable", false },
        { "operations", Json::array({ { { "id", otherOperation }, { "name", "调试" } }, { { "id", cycle }, { "name", "启泵" } } }) },
    });
    commandCatalog.push_back({
        { "id", "duration" }, { "dataType", "UINT16" }, { "readable", true },
        { "operations", Json::array({ { { "id", cycle }, { "name", "启泵" } } }) },
    });
    commandCatalog.push_back({
        { "id", "reset" }, { "dataType", "UINT16" }, { "readable", false },
        { "operations", Json::array({ { { "id", otherOperation }, { "name", "重置" } } }) },
    });
    commandCatalog.push_back({
        { "id", "pulse" }, { "dataType", "BOOL" }, { "readable", false },
        { "operations", Json::array({ { { "id", otherOperation }, { "name", "点动" } } }) },
    });
    commandCatalog.push_back({
        { "id", "unavailable" }, { "dataType", "UINT16" }, { "readable", false }, { "operations", Json::array() },
    });
    commandCatalog.push_back({
        { "id", "observed" }, { "dataType", "UINT16" }, { "readable", true }, { "operations", Json::array() },
    });
    const auto beginAdd = [&](int point) {
        openPointDialog(-1);
        expectPumpOnly();
        fillPoints(deviceId, commandCatalog);
        pointChoices.SelectedIndex(point);
    };
    const auto area = control<ComboBox>(L"Area");
    const auto access = control<ComboBox>(L"Access");
    const auto operations = control<ComboBox>(L"Operations");
    const auto preview = control<TextBlock>(L"RegisterPreview");
    const auto pointError = control<InfoBar>(L"PointDialogError");

    model_.loadSettings(snapshot);
    renderPoints();
    beginAdd(2); // A readable coil at zero from a legacy catalog without metadata.
    click(L"PointDialogConfirm");
    const auto beforeCommands = model_.settings();

    beginAdd(4);
    if (access.SelectedIndex() != kWriteOnly || access.IsEnabled() ||
        area.Items().GetAt(1).as<ComboBoxItem>().IsEnabled() || area.Items().GetAt(3).as<ComboBoxItem>().IsEnabled() ||
        area.SelectedIndex() != 2 || !operations.IsEnabled() || confirmPoint.IsEnabled()) {
        throw std::runtime_error("A platform command must force write-only access, block input areas and require an operation");
    }
    confirmPointDialog();
    if (!pointError.IsOpen() || model_.settings() != beforeCommands) {
        throw std::runtime_error("Confirming a command without an operation modified the mapping table");
    }
    const auto rejectsBypass = [&](int areaIndex, bool readable, bool writable) {
        try {
            model_.savePoint(-1, 4, areaIndex, 4, readable, writable, 1);
        } catch (const std::invalid_argument&) {
            return model_.settings() == beforeCommands;
        }
        return false;
    };
    if (!rejectsBypass(2, true, false) || !rejectsBypass(2, false, false) || !rejectsBypass(3, false, true)) {
        throw std::runtime_error("Bypassing the command dialog allowed an invalid access mode or area");
    }
    operations.SelectedIndex(1);
    if (to_string(preview.Text()).find("地址 3~4 · 只写命令区") == std::string::npos) {
        throw std::runtime_error("Forced command address preview did not identify the command area");
    }
    click(L"PointDialogConfirm");

    beginAdd(8);
    if (access.SelectedIndex() != kWriteOnly || access.IsEnabled() || operations.IsEnabled() || confirmPoint.IsEnabled()) {
        throw std::runtime_error("A platform command with no available operation was configurable");
    }
    click(L"PointDialogCancel");
    beginAdd(6); // An unrelated holding command initially separates the pair.
    click(L"PointDialogConfirm");
    beginAdd(5);
    if (access.SelectedIndex() != kReadOnly || !access.IsEnabled()) {
        throw std::runtime_error("A readable point with an operation must allow opting in to write-only access");
    }
    area.SelectedIndex(3);
    access.SelectedIndex(kWriteOnly);
    if (area.SelectedIndex() != 2 || !operations.IsEnabled() || operations.SelectedIndex() != 0) {
        throw std::runtime_error("Opting in to write-only access must select a writable area and offer the available operation");
    }
    click(L"PointDialogConfirm");
    beginAdd(7);
    click(L"PointDialogConfirm");
    const auto& points = model_.activePoints();
    const auto& originalReads = beforeCommands.at("slaves")[0].at("points");
    const auto isCommand = [&](int index, const char* element, const char* operation, int address) {
        const auto& point = points.at(static_cast<std::size_t>(index));
        return point.at("elementId") == element && point.at("mqttMessageId") == operation &&
            point.at("readable") == false && point.at("writable") == true && point.at("address") == address;
    };
    if (!std::ranges::equal(originalReads, points | std::views::take(3)) ||
        !isCommand(3, "speed", cycle, 3) || !isCommand(5, "duration", cycle, 6) ||
        !isCommand(6, "pulse", otherOperation, 1) ||
        mappingList.Items().GetAt(5).as<Grid>().Children().GetAt(5).as<TextBlock>().Text() != L"只写命令") {
        throw std::runtime_error("Command additions must preserve existing readable mappings and save as writable-only");
    }
    const auto durationRow = mappingList.Items().GetAt(5);
    mappingList.Items().RemoveAt(5);
    mappingList.Items().InsertAt(4, durationRow);
    handleDragReorder();
    if (!std::ranges::equal(originalReads, points | std::views::take(3)) ||
        !isCommand(3, "speed", cycle, 3) || !isCommand(4, "duration", cycle, 5) ||
        !isCommand(5, "reset", otherOperation, 6)) {
        throw std::runtime_error("Dragging multi-field command parameters must make their word ranges adjacent without moving readable addresses");
    }
    beginAdd(9);
    area.SelectedIndex(2);
    if (access.IsEnabled()) {
        throw std::runtime_error("A readable point with no operations offered write access");
    }
    click(L"PointDialogConfirm");
    if (points.at(7).at("address") != 3 || !isCommand(3, "speed", cycle, 4) || !isCommand(4, "duration", cycle, 6)) {
        throw std::runtime_error("New readable addresses must remain ahead of commands even when added later");
    }
    mappingList.SelectedIndex(4);
    click(L"OpenEditPoint");
    control<ComboBox>(L"Type").SelectedIndex(4);
    const auto editPreview = to_string(preview.Text());
    if (access.SelectedIndex() != kWriteOnly || operations.SelectedIndex() != 0 ||
        editPreview.find("地址 6~7 · 只写命令区") == std::string::npos || editPreview.find("原 4x 保持寄存器 · 地址 6") == std::string::npos) {
        throw std::runtime_error("Editing a command did not restore its access or preview the address range change");
    }
    if (confirmPoint.IsEnabled()) {
        throw std::runtime_error("A widened write register admits values outside the source domain");
    }
    click(L"PointDialogCancel");

    auto sparseLegacy = beforeCommands;
    auto& sparseReads = sparseLegacy.at("slaves")[0].at("points");
    sparseReads[1]["address"] = 9;
    model_.loadSettings(sparseLegacy);
    renderPoints();
    beginAdd(4);
    operations.SelectedIndex(1);
    click(L"PointDialogConfirm");
    if (!std::ranges::equal(sparseReads, model_.activePoints() | std::views::take(3)) ||
        model_.activePoints().at(3).at("address") != 11) {
        throw std::runtime_error("Loading a legacy gap and appending a command must not migrate readable addresses");
    }
    auto autoMappingSettings = sparseLegacy;
    auto& autoMappingSlaves = autoMappingSettings.at("slaves");
    autoMappingSlaves.at(0)["points"] = Json::array();
    model_.loadSettings(autoMappingSettings);
    renderPoints();
    fillPoints(deviceId, deviceCatalog);
    click(L"OpenAddPoint");
    const auto bulk = control<ListView>(L"BulkPointList");
    if (control<Grid>(L"BulkPointOverlay").Visibility() != Visibility::Visible ||
        bulk.SelectionMode() != ListViewSelectionMode::Multiple || bulk.Items().Size() != 4 ||
        control<Button>(L"BulkPointConfirm").IsEnabled()) {
        throw std::runtime_error("Adding mappings must open a selectable table and wait for a selection");
    }
    bulk.SelectedItems().Append(bulk.Items().GetAt(0));
    bulk.SelectedItems().Append(bulk.Items().GetAt(1));
    click(L"BulkPointConfirm");
    if (control<Grid>(L"BulkPointOverlay").Visibility() != Visibility::Collapsed ||
        !save.IsEnabled() || mappingList.Items().Size() != 2 ||
        model_.activePoints().at(0).at("elementId") != "pressure" ||
        model_.activePoints().at(1).at("elementId") != "status") {
        throw std::runtime_error("Bulk add must save only the selected points");
    }
    click(L"OpenAddPoint");
    if (bulk.Items().Size() != 2 || bulk.SelectedItems().Size() != 0) {
        throw std::runtime_error("Reopening bulk add must exclude existing mappings and reset selection");
    }
    bulk.SelectedItems().Append(bulk.Items().GetAt(1));
    click(L"ManualAddPoint");
    if (pointDialog.Visibility() != Visibility::Visible || pointChoices.SelectedIndex() != 3) {
        throw std::runtime_error("Manual add must preselect the chosen point from the table");
    }
    click(L"PointDialogCancel");
    click(L"AutoMapPoints");
    if (!save.IsEnabled() || mappingList.Items().Size() != 4 ||
        model_.activePoints().at(0).at("area") != "input" ||
        model_.activePoints().at(1).at("area") != "discreteInput" ||
        model_.activePoints().at(2).at("area") != "coil" ||
        model_.activePoints().at(3).at("area") != "holding") {
        throw std::runtime_error("Automatic mapping button did not render the matching register areas");
    }
    const auto beforeSlaveDrag = model_.slaves();
    if (!slaveRows.CanDragItems() || !slaveRows.CanReorderItems() || !slaveRows.AllowDrop() ||
        slaveRows.Items().Size() != 2 || slaveRows.SelectedIndex() != 0) {
        throw std::runtime_error("The stopped workspace must allow dragging multiple slaves");
    }
    draggingSlaves_ = true;
    const auto movedSlave = slaveRows.Items().GetAt(0);
    slaveRows.Items().RemoveAt(0);
    slaveRows.Items().Append(movedSlave);
    finishSlaveReorder();
    if (model_.slaves().at(0) != beforeSlaveDrag.at(1) || model_.slaves().at(1) != beforeSlaveDrag.at(0) ||
        slaveRows.SelectedIndex() != 1 || mappingList.Items().Size() != 4 || !save.IsEnabled()) {
        throw std::runtime_error("Dragging slaves must retain the selected slave and its mappings");
    }
    window_.DispatcherQueue().TryEnqueue([this] {
        close();
    });
}

} // namespace modbus_server::gui
