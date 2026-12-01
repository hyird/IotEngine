#include "main_window.h"

#include <algorithm>
#include <cmath>
#include <microsoft.ui.xaml.window.h>
#include <stdexcept>
#include <winrt/Microsoft.UI.Dispatching.h>
#include <winrt/Microsoft.UI.Windowing.h>
#include <winrt/Microsoft.UI.Xaml.Controls.Primitives.h>
#include <winrt/Microsoft.UI.Xaml.Input.h>
#include <winrt/Microsoft.UI.Xaml.Markup.h>
#include <winrt/Microsoft.UI.Xaml.Media.h>
#include <winrt/Windows.Foundation.Collections.h>
#include <winrt/Windows.Graphics.h>
#include <winrt/Windows.System.h>

#include "../../modbus.ipc.h"

namespace modbus_server::gui {

using namespace winrt;
using namespace Microsoft::UI::Xaml;
using namespace Microsoft::UI::Xaml::Controls;
using namespace Microsoft::UI::Xaml::Media;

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

bool MainWindow::isChecked(const wchar_t* field) const {
    return unbox_value_or<bool>(control<CheckBox>(field).IsChecked(), false);
}

int MainWindow::intValue(const wchar_t* field) const {
    const auto box = control<NumberBox>(field);
    const auto result = box.Value();
    if (!std::isfinite(result) || std::trunc(result) != result || result < box.Minimum() || result > box.Maximum()) {
        throw std::invalid_argument("请输入范围内的整数");
    }
    return static_cast<int>(result);
}

void MainWindow::setWritable(bool checked) {
    control<CheckBox>(L"Writable").IsChecked(box_value(checked).as<Windows::Foundation::IReference<bool>>());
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
    const int nextAddr = model_.nextAutoAddress(area, pointDialogEditIndex_);
    const int width = typeWidth(type);
    const auto unitName = isBitArea(areaIndex) ? "位" : "字";
    const auto preview = (pointDialogEditIndex_ >= 0 ? "保存后自动重排：" : "新增后自动排址：") +
        std::string(kAreaLabels.at(static_cast<std::size_t>(areaIndex))) +
        " · 地址 " + formatAddressRange(nextAddr, type) +
        "（占 " + std::to_string(width) + " " + unitName + "）";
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
    auto subtitle = "共 " + std::to_string(model_.activePoints().size()) + " 项映射 · 拖动行调整顺序，零基地址自动连续重排";
    if (model_.dirty()) {
        subtitle += " · 有未保存修改";
    }
    control<TextBlock>(L"MappingTitle").Text(to_hstring(title));
    control<TextBlock>(L"MappingSubtitle").Text(to_hstring(subtitle));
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
    updateMappingHeader();
}

void MainWindow::renderDeviceList() {
    fillingSelectors_ = true;
    filteredDeviceIndices_ = model_.filterDevices(textValue(L"DeviceSearch"));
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
        if (id == model_.pointsDevice()) {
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

        Grid row;
        row.Tag(box_value(static_cast<int>(i)));
        row.Padding({ 0, 6, 0, 6 });
        row.ColumnSpacing(10);
        for (const auto width : { 24.0, 125.0, 86.0, 82.0, -1.0, 56.0 }) {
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
        addCell(5, writable ? "可写" : "只读", writable ? 1.0 : 0.72);
        list.Items().Append(row);
    }
    list.SelectedIndex(selected);
    renderSlaveList();
    updateActions();
}

void MainWindow::updateActions() {
    updatePageVisibility();
    updateRegisterPreview();
    updateMappingHeader();

    const bool loaded = model_.loaded();
    const bool loggedIn = model_.loggedIn();
    const bool running = model_.running();
    const bool editing = loggedIn && !running && !busy_;

    control<Button>(L"Login").IsEnabled(!busy_ && loaded);
    control<Button>(L"RetryStatus").IsEnabled(!busy_);
    control<Button>(L"Start").IsEnabled(loaded && loggedIn && !busy_ && !running);
    control<Button>(L"Stop").IsEnabled(loaded && loggedIn && !busy_ && running);
    control<Button>(L"Refresh").IsEnabled(!busy_);
    control<Button>(L"Logout").IsEnabled(loaded && !busy_);
    control<Button>(L"Save").IsEnabled(loaded && loggedIn && !busy_ && !running);

    control<Button>(L"AddSlave").IsEnabled(editing && model_.slaves().size() < 64);
    control<Button>(L"EditSlave").IsEnabled(editing);
    control<Button>(L"RemoveSlave").IsEnabled(editing && model_.slaves().size() > 1);

    const auto selectedMapping = control<ListView>(L"Points").SelectedIndex();
    const auto mappingSize = static_cast<int>(model_.activePoints().size());
    control<Button>(L"OpenAddPoint").IsEnabled(editing);
    control<Button>(L"OpenEditPoint").IsEnabled(editing && selectedMapping >= 0);
    control<Button>(L"RemovePoint").IsEnabled(editing && selectedMapping >= 0);
    control<Button>(L"MoveUp").IsEnabled(editing && selectedMapping > 0);
    control<Button>(L"MoveDown").IsEnabled(editing && selectedMapping >= 0 && selectedMapping + 1 < mappingSize);
    control<ListView>(L"Points").CanReorderItems(editing);
    control<ListView>(L"Points").AllowDrop(editing);

    control<Button>(L"RefreshDevices").IsEnabled(editing);
    control<TextBox>(L"DeviceSearch").IsEnabled(editing);
    control<ListView>(L"DeviceList").IsEnabled(editing && !filteredDeviceIndices_.empty());
    control<ComboBox>(L"DevicePoints").IsEnabled(editing && !model_.devicePoints().empty());
    control<ComboBox>(L"Area").IsEnabled(editing);
    control<ComboBox>(L"Type").IsEnabled(editing);

    const auto areaIndex = control<ComboBox>(L"Area").SelectedIndex();
    const bool hasOps = control<ComboBox>(L"Operations").Items().Size() != 0;
    const bool canWrite = editing && hasOps && isWritableArea(areaIndex);
    control<ComboBox>(L"Operations").IsEnabled(canWrite);
    control<CheckBox>(L"Writable").IsEnabled(canWrite);
    if (!canWrite && isChecked(L"Writable")) {
        setWritable(false);
    }

    const bool hasPointChoice = editing && !model_.pointsDevice().empty() && control<ComboBox>(L"DevicePoints").SelectedIndex() >= 0;
    control<Button>(L"PointDialogConfirm").IsEnabled(hasPointChoice);
    control<Button>(L"SlaveDialogConfirm").IsEnabled(editing);

    auto deviceEmpty = control<TextBlock>(L"DeviceEmpty");
    if (model_.devices().empty()) {
        deviceEmpty.Text(busy_ ? L"正在加载设备列表…" : L"当前账号没有可访问的设备");
        deviceEmpty.Visibility(Visibility::Visible);
    } else if (filteredDeviceIndices_.empty()) {
        deviceEmpty.Text(L"没有匹配的设备");
        deviceEmpty.Visibility(Visibility::Visible);
    } else {
        deviceEmpty.Visibility(Visibility::Collapsed);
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
    pointDialogEditIndex_ = editIndex;
    showDialogError(L"PointDialogError", "");
    control<TextBlock>(L"PointDialogTitle").Text(editIndex >= 0 ? L"编辑寄存器映射" : L"添加寄存器映射");
    control<Button>(L"PointDialogConfirm").Content(box_value(editIndex >= 0 ? L"保存修改" : L"添加到寄存器表"));
    control<TextBox>(L"DeviceSearch").Text(L"");
    renderDeviceList();

    if (editIndex >= 0 && static_cast<std::size_t>(editIndex) < model_.activePoints().size()) {
        const auto& point = model_.activePoints()[static_cast<std::size_t>(editIndex)];
        fillingSelectors_ = true;
        control<ComboBox>(L"Area").SelectedIndex(areaIndexOf(point.at("area").get_ref<const std::string&>()));
        control<ComboBox>(L"Type").SelectedIndex(static_cast<int>(std::ranges::find(kTypes, point.at("type").get<std::string>()) - kTypes.begin()));
        fillingSelectors_ = false;
        const auto& deviceId = point.at("deviceId").get_ref<const std::string&>();
        if (deviceId == model_.pointsDevice()) {
            selectMappedPoint();
        } else {
            const auto target = ModbusViewModel::indexOf(model_.devices(), deviceId);
            if (target >= 0) {
                const auto filteredPos = std::ranges::find(filteredDeviceIndices_, target);
                if (filteredPos != filteredDeviceIndices_.end()) {
                    control<ListView>(L"DeviceList").SelectedIndex(static_cast<int>(filteredPos - filteredDeviceIndices_.begin()));
                } else if (!model_.running() && !busy_) {
                    send({ { "command", "points" }, { "deviceId", deviceId } });
                }
            }
        }
    } else if (model_.pointsDevice().empty() && !filteredDeviceIndices_.empty() && !busy_ && !layoutTest_) {
        control<ListView>(L"DeviceList").SelectedIndex(0);
    } else if (!model_.pointsDevice().empty() && !model_.devicePoints().empty()) {
        applySourceTypeSuggestion();
        updateOperations();
    }
    control<Grid>(L"PointDialogOverlay").Visibility(Visibility::Visible);
    updateActions();
}

void MainWindow::closePointDialog() {
    control<Grid>(L"PointDialogOverlay").Visibility(Visibility::Collapsed);
    showDialogError(L"PointDialogError", "");
    pointDialogEditIndex_ = -1;
}

void MainWindow::confirmPointDialog() {
    try {
        const bool replace = pointDialogEditIndex_ >= 0;
        const int selected = model_.savePoint(
            pointDialogEditIndex_,
            control<ComboBox>(L"DevicePoints").SelectedIndex(),
            control<ComboBox>(L"Area").SelectedIndex(),
            control<ComboBox>(L"Type").SelectedIndex(),
            isChecked(L"Writable"),
            control<ComboBox>(L"Operations").SelectedIndex()
        );
        closePointDialog();
        renderPoints(selected);
        showStatus(replace ? "已更新映射并自动重排地址（记得点击「保存配置」）" : "已添加映射并自动分配地址（记得点击「保存配置」）");
    } catch (const std::exception& error) {
        showDialogError(L"PointDialogError", error.what());
    }
}

void MainWindow::applySourceTypeSuggestion() {
    const auto index = control<ComboBox>(L"DevicePoints").SelectedIndex();
    if (index < 0 || static_cast<std::size_t>(index) >= model_.devicePoints().size()) {
        return;
    }
    const auto& point = model_.devicePoints().at(static_cast<std::size_t>(index));
    const auto sourceType = point.value("dataType", point.value("data_type", ""));
    const bool hasOperations = !point.at("operations").empty();
    if (const auto matched = matchRegisterForSourceType(sourceType, hasOperations)) {
        fillingSelectors_ = true;
        control<ComboBox>(L"Area").SelectedIndex(matched->first);
        control<ComboBox>(L"Type").SelectedIndex(matched->second);
        fillingSelectors_ = false;
    }
}

void MainWindow::updateOperations() {
    auto choices = control<ComboBox>(L"Operations");
    choices.Items().Clear();
    const auto index = control<ComboBox>(L"DevicePoints").SelectedIndex();
    if (index >= 0 && static_cast<std::size_t>(index) < model_.devicePoints().size()) {
        for (const auto& item : model_.devicePoints().at(static_cast<std::size_t>(index)).at("operations")) {
            const auto name = item.value("name", "");
            choices.Items().Append(box_value(to_hstring(name.empty() ? "设备写入" : name)));
        }
    }
    choices.SelectedIndex(choices.Items().Size() == 1 ? 0 : -1);
    setWritable(false);
    updateActions();
}

void MainWindow::selectMappedPoint() {
    const auto& pts = model_.activePoints();
    if (pointDialogEditIndex_ < 0 || static_cast<std::size_t>(pointDialogEditIndex_) >= pts.size() ||
        pts[static_cast<std::size_t>(pointDialogEditIndex_)].at("deviceId") != Json(model_.pointsDevice())) {
        return;
    }
    const auto& point = pts[static_cast<std::size_t>(pointDialogEditIndex_)];
    const auto target = ModbusViewModel::indexOf(model_.devicePoints(), point.at("elementId").get_ref<const std::string&>());
    fillingSelectors_ = true;
    control<ComboBox>(L"DevicePoints").SelectedIndex(target);
    fillingSelectors_ = false;
    updateOperations();
    if (target >= 0 && point.value("writable", false)) {
        const auto operation = ModbusViewModel::indexOf(
            model_.devicePoints()[static_cast<std::size_t>(target)].at("operations"),
            point.value("mqttMessageId", "")
        );
        control<ComboBox>(L"Operations").SelectedIndex(operation);
        setWritable(operation >= 0);
    }
}

void MainWindow::fillDevices(Json catalog) {
    model_.setDevices(std::move(catalog));
    control<ComboBox>(L"DevicePoints").Items().Clear();
    renderDeviceList();
    renderPoints(control<ListView>(L"Points").SelectedIndex());
    updateOperations();
}

void MainWindow::fillPoints(std::string deviceId, Json catalog) {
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
        if (!point.at("operations").empty()) {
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
        model_.activePoints()[static_cast<std::size_t>(pointDialogEditIndex_)].at("deviceId") == Json(model_.pointsDevice());
    if (!restoring) {
        applySourceTypeSuggestion();
    }
    updateOperations();
    selectMappedPoint();
    renderPoints(control<ListView>(L"Points").SelectedIndex());
}

void MainWindow::deviceSelected() {
    if (fillingSelectors_ || busy_ || model_.running()) {
        return;
    }
    const auto listIndex = control<ListView>(L"DeviceList").SelectedIndex();
    if (listIndex < 0 || static_cast<std::size_t>(listIndex) >= filteredDeviceIndices_.size()) {
        fillPoints({}, Json::array());
        return;
    }
    const auto deviceIndex = filteredDeviceIndices_.at(static_cast<std::size_t>(listIndex));
    const auto deviceId = model_.devices().at(static_cast<std::size_t>(deviceIndex)).at("id").get<std::string>();
    if (deviceId == model_.pointsDevice() && !model_.devicePoints().empty()) {
        return;
    }
    fillPoints({}, Json::array());
    send({ { "command", "points" }, { "deviceId", deviceId } });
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
    showStatus("已拖动调整顺序并自动重排寄存器地址");
}

void MainWindow::submitLogin() {
    const auto user = textValue(L"Username");
    auto passwordBox = control<PasswordBox>(L"Password");
    auto pass = to_string(passwordBox.Password());
    if (user.empty() || pass.empty()) {
        showStatus("请输入平台账号和密码", InfoBarSeverity::Warning);
        return;
    }
    passwordBox.Password(L"");
    send({ { "command", "login" }, { "username", user }, { "password", std::move(pass) } });
}

fire_and_forget MainWindow::send(Json request) {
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
    co_await ui;
    if (closed_) {
        co_return;
    }
    busy_ = false;
    bool autoLoadDevices = false;
    try {
        if (!response.value("success", false)) {
            showStatus(response.value("message", "后台服务请求失败"), InfoBarSeverity::Error);
        } else {
            const auto state = response.at("state");
            const bool wasLoaded = model_.loaded();
            const bool nextRunning = state.value("running", false);
            const bool nextLoggedIn = state.value("loggedIn", false);
            const bool nextLoaded = wasLoaded || response.contains("settings");
            model_.setSessionState(nextLoaded, nextLoggedIn, nextRunning);
            if (!wasLoaded && response.contains("settings")) {
                model_.loadSettings(response.at("settings"));
                renderPoints();
            }
            if (command == "save") {
                model_.markSaved();
            }
            if (response.contains("devices")) {
                fillDevices(std::move(response.at("devices")));
            } else if (response.contains("points")) {
                fillPoints(request.at("deviceId").get<std::string>(), std::move(response.at("points")));
            } else if (command == "logout") {
                closeSlaveDialog();
                closePointDialog();
                model_.clearCatalog();
                control<TextBox>(L"DeviceSearch").Text(L"");
                fillDevices(Json::array());
            }
            if (model_.loggedIn() && !model_.running() && model_.devices().empty() && (command == "status" || command == "stop")) {
                autoLoadDevices = true;
            }

            auto message = state.value("platform", "");
            if (!model_.loggedIn()) {
                message = command == "logout" ? "已退出平台登录" : "请输入平台账号登录";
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
            if (command == "save" || command == "login") {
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
    control<ListView>(L"Points").SelectionChanged([this](auto&&, auto&&) {
        updateActions();
    });
    control<ListView>(L"Points").DoubleTapped([this](auto&&, auto&&) {
        if (!busy_ && !model_.running() && model_.loggedIn()) {
            const auto selected = control<ListView>(L"Points").SelectedIndex();
            if (selected >= 0) {
                openPointDialog(selected);
            }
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
    const auto deviceId = "10000000-0000-4000-8000-000000000001";
    fillDevices(Json::array({ { { "id", deviceId }, { "name", "测试泵站" }, { "device_code", "PUMP-01" } } }));
    openPointDialog(-1);
    if (control<Grid>(L"PointDialogOverlay").Visibility() != Visibility::Visible) {
        throw std::runtime_error("Point dialog did not open");
    }
    fillingSelectors_ = true;
    control<ListView>(L"DeviceList").SelectedIndex(0);
    fillingSelectors_ = false;
    fillPoints(deviceId, Json::array({
                             { { "id", "pressure" }, { "name", "出口压力" }, { "unit", "kPa" }, { "dataType", "FLOAT32" }, { "operations", Json::array() } },
                             { { "id", "status" }, { "name", "运行状态" }, { "unit", "" }, { "dataType", "BOOL" }, { "operations", Json::array() } },
                             { { "id", "valve" }, { "name", "阀门开关" }, { "unit", "" }, { "dataType", "BOOL" }, { "operations", Json::array({ { { "id", "" }, { "name", "控制" } } }) } },
                             { { "id", "target" }, { "name", "压力设定" }, { "unit", "kPa" }, { "dataType", "UINT16" }, { "operations", Json::array({ { { "id", "" }, { "name", "写入" } } }) } },
                         }));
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
    fillingSelectors_ = true;
    control<ComboBox>(L"DevicePoints").SelectedIndex(0);
    control<ComboBox>(L"Area").SelectedIndex(2);
    control<ComboBox>(L"Type").SelectedIndex(5); // FLOAT32 -> address 0
    fillingSelectors_ = false;
    confirmPointDialog();
    if (control<Grid>(L"PointDialogOverlay").Visibility() != Visibility::Collapsed) {
        throw std::runtime_error("Point dialog did not close on confirm");
    }
    openPointDialog(-1);
    fillingSelectors_ = true;
    control<ComboBox>(L"DevicePoints").SelectedIndex(3);
    control<ComboBox>(L"Area").SelectedIndex(2);
    control<ComboBox>(L"Type").SelectedIndex(2); // UINT16 -> address 2
    fillingSelectors_ = false;
    confirmPointDialog();
    if (model_.activePoints().size() != 2 || model_.activePoints()[0].at("address") != 0 || model_.activePoints()[1].at("address") != 2) {
        throw std::runtime_error("Auto address allocation failed");
    }
    const int moved = model_.movePoint(1, -1);
    renderPoints(moved);
    if (model_.activePoints()[0].at("address") != 0 || model_.activePoints()[1].at("address") != 1) {
        throw std::runtime_error("Auto address recalculation after reorder failed");
    }
    openSlaveDialog(false);
    if (control<Grid>(L"SlaveDialogOverlay").Visibility() != Visibility::Visible) {
        throw std::runtime_error("Slave dialog did not open");
    }
    confirmSlaveDialog();
    if (model_.slaves().size() != 2 || model_.activeSlaveIndex() != 1 || model_.activeSlave().at("unit") != 2 ||
        control<Grid>(L"SlaveDialogOverlay").Visibility() != Visibility::Collapsed) {
        throw std::runtime_error("Multi-slave modal creation failed");
    }
    model_.switchSlave(0);
    renderPoints();
    const auto snapshot = model_.settings();
    model_.loadSettings(snapshot);
    renderPoints();
    if (control<ListView>(L"Points").Items().Size() != 2 || model_.settings() != snapshot) {
        throw std::runtime_error("WinUI multi-slave roundtrip failed");
    }
    window_.DispatcherQueue().TryEnqueue([this] {
        close();
    });
}

} // namespace modbus_server::gui
