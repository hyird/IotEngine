#include "main_window.h"

#include <algorithm>
#include <cmath>
#include <microsoft.ui.xaml.window.h>
#include <ranges>
#include <stdexcept>
#include <winrt/Microsoft.UI.Dispatching.h>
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

namespace modbus_server::gui {

using namespace winrt;
using namespace Microsoft::UI::Xaml;
using namespace Microsoft::UI::Xaml::Controls;
using namespace Microsoft::UI::Xaml::Media;

namespace {

enum PointAccess { kReadOnly, kReadWrite, kWriteOnly };

std::string registerLocation(std::string_view area, int address, std::string_view type) {
    return areaLabel(area) + " · 地址 " + formatAddressRange(address, type);
}

std::string registerLocation(const Json& point) {
    return registerLocation(point.at("area").get_ref<const std::string&>(), point.at("address").get<int>(),
        point.at("type").get_ref<const std::string&>());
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

    control<TextBlock>(L"PlatformAddress").Text(to_hstring("平台：" + std::string(modbus_server::kPlatformOrigin)));
    control<TextBlock>(L"LoginOriginHint").Text(to_hstring("连接平台：" + std::string(modbus_server::kPlatformOrigin)));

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
    control<Button>(name).Click([this, action](auto&&, auto&&) {
        if (busy_) {
            return;
        }
        try {
            action();
        } catch (const std::exception& error) {
            showStatus(error.what(), InfoBarSeverity::Error);
        } catch (const hresult_error& error) {
            showStatus(to_string(error.message()), InfoBarSeverity::Error);
        }
    });
}

void MainWindow::showStatus(std::string message, InfoBarSeverity severity) {
    const auto status = control<InfoBar>(model_.loggedIn() ? L"WorkspaceStatus" : L"LoginStatus");
    status.Message(to_hstring(message));
    status.Severity(severity);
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
    const auto& slave = model_.activeSlave();
    auto name = slave.value("name", "");
    if (name.empty()) {
        name = "从站 " + std::to_string(model_.activeSlaveIndex() + 1);
    }
    const auto title = name + " · " + slave.value("address", "127.0.0.1") + ":" +
        std::to_string(slave.value("port", 502)) + " · 站号 " + std::to_string(slave.value("unit", 1));
    const auto binding = model_.activeDeviceBinding();
    auto subtitle = "共 " + std::to_string(model_.activePoints().size()) + " 项映射";
    if (binding.mixed) {
        subtitle += " · 映射了多台设备，请保留一台设备的映射，其余设备另建从站";
    } else {
        if (binding.deviceId) {
            subtitle += " · 已绑定 " + model_.displayDeviceName(*binding.deviceId);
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
    const auto& slaves = model_.slaves();
    for (std::size_t i = 0; i < slaves.size(); ++i) {
        const auto& slave = slaves[i];
        auto name = slave.value("name", "");
        if (name.empty()) {
            name = "从站 " + std::to_string(i + 1);
        }
        const auto detailText = slave.value("address", "127.0.0.1") + ":" +
            std::to_string(slave.value("port", 502)) + " · 站号 " +
            std::to_string(slave.value("unit", 1)) + " · " +
            std::to_string(slave.at("points").size()) + " 项";
        StackPanel row;
        row.Padding({ 4, 6, 4, 6 });
        row.Spacing(2);
        TextBlock title;
        title.Text(to_hstring(name));
        title.TextTrimming(TextTrimming::CharacterEllipsis);
        TextBlock detail;
        detail.Text(to_hstring(detailText));
        detail.FontSize(12);
        detail.Opacity(0.72);
        detail.TextTrimming(TextTrimming::CharacterEllipsis);
        row.Children().Append(title);
        row.Children().Append(detail);
        list.Items().Append(row);
    }
    list.SelectedIndex(model_.activeSlaveIndex());
    fillingSelectors_ = false;
}

void MainWindow::renderDeviceList() {
    fillingSelectors_ = true;
    const auto binding = model_.activeDeviceBinding();
    filteredDeviceIndices_ = model_.filterDevices(binding.deviceId ? std::string{} : textValue(L"DeviceSearch"));
    auto list = control<ListView>(L"DeviceList");
    list.Items().Clear();
    int selectedFilteredIndex = -1;
    const auto& devices = model_.devices();
    for (std::size_t pos = 0; pos < filteredDeviceIndices_.size(); ++pos) {
        const auto& device = devices[static_cast<std::size_t>(filteredDeviceIndices_[pos])];
        const auto id = device.at("id").get<std::string>();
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
        if (binding.deviceId ? binding.allows(id) : id == model_.pointsDevice()) {
            selectedFilteredIndex = static_cast<int>(pos);
        }
    }
    list.SelectedIndex(selectedFilteredIndex);
    fillingSelectors_ = false;
}

void MainWindow::renderPoints(int selected) {
    auto list = control<ListView>(L"Points");
    list.Items().Clear();
    const auto& pts = model_.activePoints();
    for (std::size_t i = 0; i < pts.size(); ++i) {
        const auto& point = pts[i];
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
    const bool pointDialogOpen = control<Grid>(L"PointDialogOverlay").Visibility() == Visibility::Visible;
    const bool slaveDialogOpen = control<Grid>(L"SlaveDialogOverlay").Visibility() == Visibility::Visible;
    const bool dialogOpen = pointDialogOpen || slaveDialogOpen;
    const bool editingWorkspace = editing && !dialogOpen;
    const bool choosingPoint = editing && pointDialogOpen;
    const auto binding = model_.activeDeviceBinding();

    control<Button>(L"Login").IsEnabled(!busy_ && loaded);
    control<Button>(L"RetryStatus").IsEnabled(!busy_);
    control<Button>(L"Start").IsEnabled(loaded && loggedIn && !busy_ && !running && !dialogOpen);
    control<Button>(L"Stop").IsEnabled(loaded && loggedIn && !busy_ && running && !dialogOpen);
    control<Button>(L"Refresh").IsEnabled(!busy_ && !dialogOpen);
    control<Button>(L"Logout").IsEnabled(loaded && !busy_ && !dialogOpen);
    control<Button>(L"Save").IsEnabled(loaded && loggedIn && !busy_ && !running && !dialogOpen);

    control<Button>(L"AddSlave").IsEnabled(editingWorkspace && model_.slaves().size() < 64);
    control<Button>(L"EditSlave").IsEnabled(editingWorkspace);
    control<Button>(L"RemoveSlave").IsEnabled(editingWorkspace && model_.slaves().size() > 1);

    const auto selectedMapping = control<ListView>(L"Points").SelectedIndex();
    const auto mappingSize = static_cast<int>(model_.activePoints().size());
    control<ListView>(L"SlaveList").IsEnabled(!dialogOpen);
    control<Button>(L"OpenAddPoint").IsEnabled(editingWorkspace && !binding.mixed);
    control<Button>(L"OpenEditPoint").IsEnabled(editingWorkspace && !binding.mixed && selectedMapping >= 0);
    control<Button>(L"RemovePoint").IsEnabled(editingWorkspace && selectedMapping >= 0);
    control<Button>(L"MoveUp").IsEnabled(editingWorkspace && selectedMapping > 0);
    control<Button>(L"MoveDown").IsEnabled(editingWorkspace && selectedMapping >= 0 && selectedMapping + 1 < mappingSize);
    control<ListView>(L"Points").CanReorderItems(editingWorkspace);
    control<ListView>(L"Points").AllowDrop(editingWorkspace);

    const auto deviceList = control<ListView>(L"DeviceList");
    const auto deviceIndex = static_cast<std::size_t>(deviceList.SelectedIndex());
    const bool hasPointCatalog = choosingPoint && deviceIndex < filteredDeviceIndices_.size() &&
        binding.allows(model_.pointsDevice()) &&
        model_.devices()[static_cast<std::size_t>(filteredDeviceIndices_[deviceIndex])].at("id").get_ref<const std::string&>() ==
            model_.pointsDevice();
    control<Button>(L"RefreshDevices").IsEnabled(choosingPoint);
    const auto search = control<TextBox>(L"DeviceSearch");
    search.Header(box_value(binding.deviceId ? L"已绑定平台设备" : L"选择平台设备"));
    search.IsEnabled(choosingPoint && !binding.deviceId);
    deviceList.IsEnabled(choosingPoint && !filteredDeviceIndices_.empty());
    control<ComboBox>(L"DevicePoints").IsEnabled(hasPointCatalog && !model_.devicePoints().empty());
    const auto area = control<ComboBox>(L"Area");
    const auto type = control<ComboBox>(L"Type");
    const auto access = control<ComboBox>(L"Access");
    const auto operations = control<ComboBox>(L"Operations");
    const auto* source = hasPointCatalog ? selectedSourcePoint() : nullptr;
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
    control<Button>(L"PointDialogConfirm").IsEnabled(source && validAccess && areaIndex >= 0 && type.SelectedIndex() >= 0);
    if (pointDialogOpen) {
        updateRegisterPreview();
    }
    control<Button>(L"SlaveDialogConfirm").IsEnabled(editing);

    auto deviceEmpty = control<TextBlock>(L"DeviceEmpty");
    deviceEmpty.Visibility(filteredDeviceIndices_.empty() ? Visibility::Visible : Visibility::Collapsed);
    if (filteredDeviceIndices_.empty()) {
        if (busy_) {
            deviceEmpty.Text(L"正在加载设备列表…");
        } else if (binding.deviceId) {
            deviceEmpty.Text(to_hstring("当前账号无法访问已绑定设备：" + model_.displayDeviceName(*binding.deviceId)));
        } else {
            deviceEmpty.Text(model_.devices().empty() ? L"当前账号没有可访问的设备" : L"没有匹配的设备");
        }
    }

    control<TextBlock>(L"MappingEmpty").Visibility(model_.activePoints().empty() ? Visibility::Visible : Visibility::Collapsed);
}

void MainWindow::openSlaveDialog(bool editing) {
    slaveDialogEditing_ = editing;
    showDialogError(L"SlaveDialogError", "");
    control<TextBlock>(L"SlaveDialogTitle").Text(editing ? L"编辑 Modbus 从站" : L"新建 Modbus 从站");
    if (editing) {
        const auto& slave = model_.activeSlave();
        control<TextBox>(L"SlaveName").Text(to_hstring(slave.value("name", "")));
        control<TextBox>(L"TcpAddress").Text(to_hstring(slave.value("address", "127.0.0.1")));
        control<NumberBox>(L"TcpPort").Value(static_cast<double>(slave.value("port", 502)));
        control<NumberBox>(L"Unit").Value(static_cast<double>(slave.value("unit", 1)));
    } else {
        const auto draft = model_.suggestNewSlave();
        control<TextBox>(L"SlaveName").Text(to_hstring(draft.name));
        control<TextBox>(L"TcpAddress").Text(to_hstring(draft.address));
        control<NumberBox>(L"TcpPort").Value(static_cast<double>(draft.port));
        control<NumberBox>(L"Unit").Value(static_cast<double>(draft.unit));
    }
    control<Grid>(L"SlaveDialogOverlay").Visibility(Visibility::Visible);
    updateActions();
}

void MainWindow::closeSlaveDialog() {
    control<Grid>(L"SlaveDialogOverlay").Visibility(Visibility::Collapsed);
    showDialogError(L"SlaveDialogError", "");
    updateActions();
}

void MainWindow::confirmSlaveDialog() {
    try {
        model_.saveSlave(slaveDialogEditing_, {
                                                  textValue(L"SlaveName"),
                                                  textValue(L"TcpAddress"),
                                                  intValue(L"TcpPort"),
                                                  intValue(L"Unit"),
                                              });
        closeSlaveDialog();
        renderPoints();
        showStatus(slaveDialogEditing_ ? "已更新从站配置（记得点击「保存配置」）" : "已新建从站，点击「添加映射」配置寄存器");
    } catch (const std::exception& error) {
        showDialogError(L"SlaveDialogError", error.what());
    }
}

void MainWindow::openPointDialog(int editIndex) {
    const auto binding = model_.activeDeviceBinding();
    if (binding.mixed) {
        return;
    }
    pointDialogEditIndex_ = editIndex;
    showDialogError(L"PointDialogError", "");
    control<TextBlock>(L"PointDialogTitle").Text(editIndex >= 0 ? L"编辑寄存器映射" : L"添加寄存器映射");
    control<Button>(L"PointDialogConfirm").Content(box_value(editIndex >= 0 ? L"保存修改" : L"添加到寄存器表"));
    if (!binding.deviceId && !model_.pointsDevice().empty()) {
        fillPoints({}, Json::array());
    }
    fillingSelectors_ = true;
    control<TextBox>(L"DeviceSearch").Text(L"");
    fillingSelectors_ = false;
    renderDeviceList();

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
    deviceSelected();
    updateActions();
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
        showStatus((replace ? "已更新映射并重排地址：" : "已添加映射：") +
            registerLocation(saved) + (mode == kWriteOnly ? " · 只写命令区" : "") + "（记得点击「保存配置」）");
    } catch (const std::exception& error) {
        showDialogError(L"PointDialogError", error.what());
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
    renderDeviceList();
    control<ComboBox>(L"DevicePoints").Items().Clear();
    renderPoints(control<ListView>(L"Points").SelectedIndex());
    updateOperations();
}

void MainWindow::fillPoints(std::string deviceId, Json catalog) {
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
    if (loadedDevice) {
        renderPoints(control<ListView>(L"Points").SelectedIndex());
    }
}

void MainWindow::deviceSelected() {
    if (fillingSelectors_ || busy_ || !model_.loggedIn() || model_.running() ||
        control<Grid>(L"PointDialogOverlay").Visibility() != Visibility::Visible) {
        return;
    }
    const auto listIndex = control<ListView>(L"DeviceList").SelectedIndex();
    if (listIndex < 0 || static_cast<std::size_t>(listIndex) >= filteredDeviceIndices_.size()) {
        if (!model_.pointsDevice().empty()) {
            fillPoints({}, Json::array());
        }
        return;
    }
    const auto deviceIndex = filteredDeviceIndices_.at(static_cast<std::size_t>(listIndex));
    const auto& deviceId = model_.devices().at(static_cast<std::size_t>(deviceIndex)).at("id").get_ref<const std::string&>();
    if (deviceId == model_.pointsDevice()) {
        if (pointDialogEditIndex_ >= 0) {
            selectMappedPoint();
        } else {
            applySourceTypeSuggestion();
            updateOperations();
        }
        return;
    }
    if (!model_.pointsDevice().empty()) {
        fillPoints({}, Json::array());
    }
    if (!layoutTest_) {
        send({ { "command", "points" }, { "deviceId", deviceId } });
    }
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
    if (model_.running() || busy_) {
        return;
    }
    try {
        auto list = control<ListView>(L"Points");
        const auto count = list.Items().Size();
        if (count != model_.activePoints().size()) {
            return;
        }
        std::vector<int> order;
        order.reserve(count);
        const int selectedNow = list.SelectedIndex();
        for (std::uint32_t i = 0; i < count; ++i) {
            const auto element = list.Items().GetAt(i).try_as<FrameworkElement>();
            if (!element || !element.Tag()) {
                return;
            }
            order.push_back(unbox_value<int>(element.Tag()));
        }
        model_.reorderPoints(order);
        renderPoints(selectedNow);
        if (model_.dirty()) {
            showStatus("已拖动调整顺序并自动重排寄存器地址");
        }
    } catch (const std::exception& error) {
        renderPoints();
        showStatus(error.what(), InfoBarSeverity::Error);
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

fire_and_forget MainWindow::send(Json request) {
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
    if (stop.stop_requested()) {
        co_return;
    }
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
    bool refreshPointSelection = false;
    try {
        if (!response.value("success", false)) {
            showStatus(response.value("message", "后台服务请求失败"), InfoBarSeverity::Error);
        } else {
            const auto state = response.at("state");
            const bool wasLoaded = model_.loaded();
            const bool wasLoggedIn = model_.loggedIn();
            const bool nextRunning = state.value("running", false);
            const bool nextLoggedIn = state.value("loggedIn", false);
            const bool sessionExpired = state.value("sessionExpired", false);
            const bool nextLoaded = wasLoaded || response.contains("settings");
            model_.setSessionState(nextLoaded, nextLoggedIn, nextRunning);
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
                refreshPointSelection = true;
            } else if (response.contains("points")) {
                fillPoints(request.at("deviceId").get<std::string>(), std::move(response.at("points")));
            } else if (command == "logout" || (wasLoggedIn && !nextLoggedIn)) {
                closeSlaveDialog();
                closePointDialog();
                model_.clearCatalog();
                fillingSelectors_ = true;
                control<TextBox>(L"DeviceSearch").Text(L"");
                fillingSelectors_ = false;
                fillDevices(Json::array());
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
            } else if (command == "devices") {
                message = model_.devices().empty() ? "当前账号没有可访问的设备" : "已加载平台设备，可点击「添加映射」配置寄存器";
            } else if (command == "points") {
                message = model_.devicePoints().empty() ? "该设备没有可见点位" : "请选择点位并确认添加到寄存器表";
            } else if (command == "login") {
                message = model_.devices().empty() ? "平台登录成功，但当前账号没有可访问的设备" : "平台登录成功，可管理从站并添加寄存器映射";
            } else if (command == "save") {
                message = "配置已保存，点击右上角「启动网关」即可监听全部已配置端口";
            } else if (!model_.running()) {
                message = message.empty() ? "网关已停止" : message;
            }

            auto severity = state.value("ready", false) ? InfoBarSeverity::Success : InfoBarSeverity::Informational;
            if (sessionExpired) {
                severity = InfoBarSeverity::Warning;
            } else if (command == "save" || command == "login") {
                severity = InfoBarSeverity::Success;
            }
            for (const auto* field : { "error", "transportError", "writeError" }) {
                const auto detail = state.value(field, "");
                if (detail.empty()) {
                    continue;
                }
                message += " · " + detail;
                severity = InfoBarSeverity::Warning;
            }
            updatePageVisibility();
            showStatus(message, severity);
        }
    } catch (const std::exception&) {
        showStatus("后台服务返回的配置或状态无效", InfoBarSeverity::Error);
    } catch (const hresult_error& error) {
        showStatus(to_string(error.message()), InfoBarSeverity::Error);
    }
    updateActions();
    if (autoLoadDevices) {
        send({ { "command", "devices" } });
    } else if (refreshPointSelection) {
        deviceSelected();
    }
}

void MainWindow::bindEvents() {
    root_.SizeChanged([this](auto&&, auto&&) {
        handleResize();
    });
    window_.Closed([this](auto&&, auto&&) {
        closed_ = true;
        closing_.request_stop();
    });
    control<PasswordBox>(L"Password").KeyDown([this](auto&&, Input::KeyRoutedEventArgs const& args) {
        if (args.Key() == Windows::System::VirtualKey::Enter && !busy_ && model_.loaded()) {
            submitLogin();
            args.Handled(true);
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

    control<ListView>(L"SlaveList").SelectionChanged([this](auto&&, auto&&) {
        if (!fillingSelectors_ && model_.switchSlave(control<ListView>(L"SlaveList").SelectedIndex())) {
            renderPoints();
        }
    });
    bindClick(L"AddSlave", [this] {
        openSlaveDialog(false);
    });
    bindClick(L"EditSlave", [this] {
        openSlaveDialog(true);
    });
    bindClick(L"RemoveSlave", [this] {
        model_.removeActiveSlave();
        renderPoints();
        showStatus("已删除从站（记得点击「保存配置」）");
    });
    bindClick(L"SlaveDialogCancel", [this] {
        closeSlaveDialog();
    });
    bindClick(L"SlaveDialogConfirm", [this] {
        confirmSlaveDialog();
    });

    bindClick(L"OpenAddPoint", [this] {
        openPointDialog(-1);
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

    bindClick(L"RefreshDevices", [this] {
        send({ { "command", "devices" } });
    });
    control<TextBox>(L"DeviceSearch").TextChanged([this](auto&&, auto&&) {
        if (fillingSelectors_) {
            return;
        }
        renderDeviceList();
        updateActions();
    });
    control<ListView>(L"DeviceList").SelectionChanged([this](auto&&, auto&&) {
        deviceSelected();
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
        renderPoints(target);
        showStatus("已调整顺序并自动重排寄存器地址");
    });
    bindClick(L"MoveDown", [this] {
        const int target = model_.movePoint(control<ListView>(L"Points").SelectedIndex(), 1);
        renderPoints(target);
        showStatus("已调整顺序并自动重排寄存器地址");
    });
    bindClick(L"RemovePoint", [this] {
        model_.removePoint(control<ListView>(L"Points").SelectedIndex());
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
    click(L"OpenAddPoint");
    if (pointDialog.Visibility() != Visibility::Visible) {
        throw std::runtime_error("Point dialog did not open");
    }
    deviceList.SelectedIndex(0);
    fillPoints(deviceId, Json::array({
        { { "id", "signed-reading" }, { "dataType", "BCD_SIGNED" }, { "operations", Json::array() } },
        { { "id", "signed-target" }, { "dataType", "BCD_SIGNED" }, { "operations", Json::array({ { { "id", "" }, { "name", "写入" } } }) } },
    }));
    if (control<ComboBox>(L"Area").SelectedIndex() != 3 || control<ComboBox>(L"Type").SelectedIndex() != 8) {
        throw std::runtime_error("Read-only BCD_SIGNED point did not auto-match input FLOAT64");
    }
    pointChoices.SelectedIndex(1);
    if (control<ComboBox>(L"Area").SelectedIndex() != 2 || control<ComboBox>(L"Type").SelectedIndex() != 8) {
        throw std::runtime_error("Writable BCD_SIGNED point did not auto-match holding FLOAT64");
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
    control<ComboBox>(L"Area").SelectedIndex(2); // Put FLOAT32 in holding registers at address 0.
    click(L"PointDialogConfirm");
    if (pointDialog.Visibility() != Visibility::Collapsed) {
        throw std::runtime_error("Point dialog did not close on confirm");
    }
    const auto mappingList = control<ListView>(L"Points");
    const auto expectPumpOnly = [&] {
        if (deviceList.Items().Size() != 1 || deviceList.SelectedIndex() != 0 ||
            deviceList.Items().GetAt(0).as<TextBlock>().Text() != L"测试泵站 · PUMP-01" ||
            control<TextBox>(L"DeviceSearch").IsEnabled()) {
            throw std::runtime_error("A bound slave must only offer its own platform device");
        }
    };
    const auto rejectOtherDevice = [&](const wchar_t* action) {
        click(action);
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
    click(L"OpenAddPoint");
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
    if (control<Grid>(L"SlaveDialogOverlay").Visibility() != Visibility::Visible) {
        throw std::runtime_error("Slave dialog did not open");
    }
    click(L"SlaveDialogConfirm");
    if (model_.slaves().size() != 2 || model_.activeSlaveIndex() != 1 || model_.activeSlave().at("unit") != 2 ||
        control<Grid>(L"SlaveDialogOverlay").Visibility() != Visibility::Collapsed) {
        throw std::runtime_error("Multi-slave modal creation failed");
    }
    const auto slaveList = control<ListView>(L"SlaveList");
    const auto firstSlaveBefore = model_.slaves()[0];
    const auto chooseTemperature = [&] {
        click(L"OpenAddPoint");
        if (deviceList.Items().Size() != 2 || deviceList.SelectedIndex() != -1 ||
            !control<TextBox>(L"DeviceSearch").IsEnabled() || confirmPoint.IsEnabled()) {
            throw std::runtime_error("An unbound slave must start with both devices available and neither selected");
        }
        control<TextBox>(L"DeviceSearch").Text(L"TEMP-02");
        // The text control dispatches TextChanged after the current layout callback.
        renderDeviceList();
        if (deviceList.Items().Size() != 1 ||
            deviceList.Items().GetAt(0).as<TextBlock>().Text() != L"测试温度站 · TEMP-02") {
            throw std::runtime_error("An unbound slave must support filtering for another device");
        }
        deviceList.SelectedIndex(0);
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
    click(L"OpenAddPoint");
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
    click(L"OpenAddPoint");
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
    const auto slaveName = control<TextBox>(L"SlaveName");
    const auto address = control<TextBox>(L"TcpAddress");
    const auto port = control<NumberBox>(L"TcpPort");
    const auto unit = control<NumberBox>(L"Unit");
    click(L"EditSlave");
    if (slaveDialog.Visibility() != Visibility::Visible || slaveName.Text() != L"从站 1" ||
        address.Text() != L"127.0.0.1" || port.Value() != 502 || unit.Value() != 1) {
        throw std::runtime_error("Edit dialog did not show the selected slave's configuration");
    }
    slaveName.Text(L"测试泵站从站");
    unit.Value(2); // Already assigned to the other slave on this listener.
    click(L"SlaveDialogConfirm");
    if (slaveDialog.Visibility() != Visibility::Visible || !slaveError.IsOpen() ||
        slaveError.Message().empty() || model_.dirty() || model_.settings() != snapshot) {
        throw std::runtime_error("Duplicate unit edit must show an error and preserve the original configuration");
    }

    address.Text(L"127.0.0.2");
    port.Value(1502);
    unit.Value(7);
    click(L"SlaveDialogConfirm");
    auto expected = snapshot;
    auto& editedSlave = expected.at("slaves")[0];
    editedSlave["name"] = "测试泵站从站";
    editedSlave["address"] = "127.0.0.2";
    editedSlave["port"] = 1502;
    editedSlave["unit"] = 7;
    if (slaveDialog.Visibility() != Visibility::Collapsed || slaveError.IsOpen() ||
        !model_.dirty() || model_.settings() != expected || slaveList.SelectedIndex() != 0 ||
        control<TextBlock>(L"MappingTitle").Text() != L"测试泵站从站 · 127.0.0.2:1502 · 站号 7") {
        throw std::runtime_error("Valid slave edit did not update the selected slave and preserve its mappings");
    }

    mappingList.SelectedIndex(0);
    model_.setSessionState(true, true, true);
    updateActions();
    for (const auto* name : { L"Save", L"AddSlave", L"EditSlave", L"RemoveSlave",
                              L"OpenAddPoint", L"OpenEditPoint", L"MoveDown", L"RemovePoint" }) {
        if (control<Button>(name).IsEnabled()) {
            throw std::runtime_error("Editing action remained enabled while running: " + to_string(name));
        }
    }
    if (mappingList.CanReorderItems() || mappingList.AllowDrop() || !control<Button>(L"Stop").IsEnabled()) {
        throw std::runtime_error("Running workspace must block mapping drag reorder and allow stopping");
    }
    model_.setSessionState(true, true, false);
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
    expected.at("slaves").erase(1);
    if (slaveList.Items().Size() != 1 || slaveList.SelectedIndex() != 0 ||
        mappingList.Items().Size() != 1 || model_.settings() != expected ||
        control<Button>(L"RemoveSlave").IsEnabled()) {
        throw std::runtime_error("Deleting a slave must preserve the remaining slave and block its deletion");
    }

    mappingList.SelectedIndex(0);
    click(L"RemovePoint");
    chooseTemperature();
    if (model_.activePoints()[0].at("address") != 0 ||
        model_.activeSlave().at("unit") != 7 || model_.activeSlave().at("address") != "127.0.0.2") {
        throw std::runtime_error("Deleting the last mapping must permit rebinding without changing the slave endpoint");
    }

    auto legacy = snapshot;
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
    click(L"OpenAddPoint");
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
        click(L"OpenAddPoint");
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
    click(L"PointDialogConfirm");
    if (!isCommand(4, "duration", cycle, 6) || points.at(4).at("type") != "UINT32" ||
        !isCommand(5, "reset", otherOperation, 8)) {
        throw std::runtime_error("Confirming a wider command did not update the following command address");
    }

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
    window_.DispatcherQueue().TryEnqueue([this] {
        close();
    });
}

} // namespace modbus_server::gui
