#include "modbus_viewmodel.h"

#include <algorithm>
#include <cctype>
#include <set>
#include <stdexcept>
#include <tuple>

namespace modbus_server::gui {
namespace {

std::string toUpperAscii(std::string_view text) {
    while (!text.empty() && std::isspace(static_cast<unsigned char>(text.front()))) {
        text.remove_prefix(1);
    }
    while (!text.empty() && std::isspace(static_cast<unsigned char>(text.back()))) {
        text.remove_suffix(1);
    }
    std::string result(text);
    for (char& ch : result) {
        ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    }
    return result;
}

} // namespace

int typeWidth(std::string_view type) {
    if (type == "INT32" || type == "UINT32" || type == "FLOAT32") {
        return 2;
    }
    if (type == "INT64" || type == "UINT64" || type == "FLOAT64") {
        return 4;
    }
    return 1;
}

bool isBitArea(int areaIndex) {
    return areaIndex == 0 || areaIndex == 1;
}

bool isWritableArea(int areaIndex) {
    return areaIndex == 0 || areaIndex == 2;
}

int areaIndexOf(std::string_view area) {
    const auto found = std::ranges::find(kAreas, area);
    return found == kAreas.end() ? -1 : static_cast<int>(found - kAreas.begin());
}

std::string areaLabel(std::string_view area) {
    const int index = areaIndexOf(area);
    return index < 0 ? std::string(area) : std::string(kAreaLabels[static_cast<std::size_t>(index)]);
}

std::string formatAddressRange(int address, std::string_view type) {
    const int width = typeWidth(type);
    if (width <= 1) {
        return std::to_string(address);
    }
    return std::to_string(address) + "~" + std::to_string(address + width - 1);
}

std::string toLowerAscii(std::string_view text) {
    std::string result(text);
    for (char& ch : result) {
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    }
    return result;
}

std::optional<std::pair<int, int>> matchRegisterForSourceType(std::string_view rawType, bool hasOperations) {
    const auto normalized = toUpperAscii(rawType);
    if (normalized.empty()) {
        return std::nullopt;
    }
    const int bitArea = hasOperations ? 0 : 1;
    const int wordArea = hasOperations ? 2 : 3;
    if (normalized == "BOOL" || normalized == "BOOLEAN" || normalized == "BIT" || normalized == "COIL" || normalized == "DISCRETE") {
        return std::pair{ bitArea, 0 };
    }
    if (normalized == "INT8" || normalized == "SBYTE" || normalized == "SINT" || normalized == "INT16" || normalized == "SHORT" || normalized == "INT") {
        return std::pair{ wordArea, 1 };
    }
    if (normalized == "UINT8" || normalized == "BYTE" || normalized == "USINT" || normalized == "UINT16" || normalized == "USHORT" || normalized == "WORD" || normalized == "UINT") {
        return std::pair{ wordArea, 2 };
    }
    if (normalized == "INT32" || normalized == "DINT" || normalized == "LONG") {
        return std::pair{ wordArea, 3 };
    }
    if (normalized == "UINT32" || normalized == "UDINT" || normalized == "DWORD" || normalized == "ULONG") {
        return std::pair{ wordArea, 4 };
    }
    if (normalized == "FLOAT" || normalized == "FLOAT32" || normalized == "REAL" || normalized == "SINGLE") {
        return std::pair{ wordArea, 5 };
    }
    if (normalized == "INT64" || normalized == "LINT") {
        return std::pair{ wordArea, 6 };
    }
    if (normalized == "UINT64" || normalized == "ULINT" || normalized == "LWORD") {
        return std::pair{ wordArea, 7 };
    }
    if (normalized == "DOUBLE" || normalized == "FLOAT64" || normalized == "LREAL" || normalized == "NUMBER" || normalized == "DECIMAL" || normalized == "BCD" || normalized == "BCD16" || normalized == "BCD32") {
        return std::pair{ wordArea, 8 };
    }
    return std::nullopt;
}

void recalculateAddresses(Json& slavePoints) {
    std::array<int, 4> cursors{ 0, 0, 0, 0 };
    for (auto& point : slavePoints) {
        const int areaIdx = areaIndexOf(point.at("area").get_ref<const std::string&>());
        if (areaIdx < 0) {
            throw std::invalid_argument("寄存器区无效");
        }
        const int width = typeWidth(point.at("type").get_ref<const std::string&>());
        if (cursors[static_cast<std::size_t>(areaIdx)] + width > 65536) {
            throw std::invalid_argument("寄存器地址超出 0~65535 范围");
        }
        point["address"] = cursors[static_cast<std::size_t>(areaIdx)];
        cursors[static_cast<std::size_t>(areaIdx)] += width;
    }
}

Json makeDefaultSlave(int index, std::string address, int port, int unit) {
    return {
        { "name", "从站 " + std::to_string(index) },
        { "address", std::move(address) },
        { "port", port },
        { "unit", unit },
        { "points", Json::array() },
    };
}

ModbusViewModel::ModbusViewModel() : slaves_(Json::array({ makeDefaultSlave(1) })) {}

void ModbusViewModel::setSessionState(bool loaded, bool loggedIn, bool running) {
    loaded_ = loaded;
    loggedIn_ = loggedIn;
    running_ = running;
}

Json ModbusViewModel::settings() const {
    return {
        { "writeTimeout", writeTimeout_ },
        { "slaves", slaves_ },
    };
}

void ModbusViewModel::loadSettings(const Json& payload) {
    writeTimeout_ = payload.value("writeTimeout", 30);
    slaves_ = payload.at("slaves");
    if (slaves_.empty()) {
        slaves_.push_back(makeDefaultSlave(1));
    }
    activeSlave_ = 0;
    dirty_ = false;
}

void ModbusViewModel::setDevices(Json catalog) {
    devices_ = std::move(catalog);
    for (const auto& device : devices_) {
        const auto id = device.at("id").get<std::string>();
        const auto name = device.value("name", "");
        if (!name.empty()) {
            deviceNames_[id] = name;
        }
    }
    pointsDevice_.clear();
    devicePoints_ = Json::array();
}

void ModbusViewModel::setDevicePoints(std::string deviceId, Json catalog) {
    pointsDevice_ = std::move(deviceId);
    devicePoints_ = std::move(catalog);
    for (const auto& point : devicePoints_) {
        const auto id = point.at("id").get<std::string>();
        const auto name = point.value("name", "");
        if (!name.empty()) {
            pointNames_[pointsDevice_ + '\n' + id] = name;
        }
    }
}

void ModbusViewModel::clearCatalog() {
    deviceNames_.clear();
    pointNames_.clear();
    devices_ = Json::array();
    devicePoints_ = Json::array();
    pointsDevice_.clear();
}

std::string ModbusViewModel::displayDeviceName(const std::string& deviceId) const {
    if (const auto it = deviceNames_.find(deviceId); it != deviceNames_.end() && !it->second.empty()) {
        return it->second;
    }
    return deviceId.size() > 8 ? deviceId.substr(0, 8) + "…" : deviceId;
}

std::string ModbusViewModel::displayPointName(const std::string& deviceId, const std::string& elementId) const {
    const auto key = deviceId + '\n' + elementId;
    if (const auto it = pointNames_.find(key); it != pointNames_.end() && !it->second.empty()) {
        return it->second;
    }
    return elementId;
}

std::vector<int> ModbusViewModel::filterDevices(std::string_view keyword) const {
    const auto lower = toLowerAscii(keyword);
    std::vector<int> indices;
    for (std::size_t i = 0; i < devices_.size(); ++i) {
        const auto& device = devices_[i];
        if (!lower.empty()) {
            const auto haystack = toLowerAscii(device.value("name", "") + " " + device.value("device_code", "") + " " + device.at("id").get<std::string>());
            if (haystack.find(lower) == std::string::npos) {
                continue;
            }
        }
        indices.push_back(static_cast<int>(i));
    }
    return indices;
}

int ModbusViewModel::indexOf(const Json& entries, std::string_view id) {
    const auto found = std::ranges::find_if(entries, [id](const Json& entry) {
        return std::string_view(entry.at("id").get_ref<const std::string&>()) == id;
    });
    return found == entries.end() ? -1 : static_cast<int>(found - entries.begin());
}

SlaveDraft ModbusViewModel::suggestNewSlave() const {
    std::set<std::tuple<std::string, int, int>> used;
    for (const auto& item : slaves_) {
        used.emplace(item.value("address", "127.0.0.1"), item.value("port", 502), item.value("unit", 1));
    }
    const auto baseAddress = activeSlave().value("address", "127.0.0.1");
    int port = activeSlave().value("port", 502);
    int unit = activeSlave().value("unit", 1) + 1;
    while (unit <= 247 && used.contains({ baseAddress, port, unit })) {
        ++unit;
    }
    if (unit > 247) {
        unit = 1;
        ++port;
        while (port <= 65535 && used.contains({ baseAddress, port, unit })) {
            ++port;
        }
    }
    return { "从站 " + std::to_string(slaves_.size() + 1), baseAddress, std::min(port, 65535), unit };
}

void ModbusViewModel::saveSlave(bool editing, SlaveDraft draft) {
    if (draft.name.empty()) {
        draft.name = "从站 " + std::to_string(editing ? activeSlave_ + 1 : slaves_.size() + 1);
    }
    if (draft.address.empty()) {
        throw std::invalid_argument("请输入监听 IPv4 地址");
    }
    const int ignoreIndex = editing ? activeSlave_ : -1;
    for (std::size_t i = 0; i < slaves_.size(); ++i) {
        if (static_cast<int>(i) == ignoreIndex) {
            continue;
        }
        const auto& other = slaves_[i];
        const auto otherAddr = other.value("address", "127.0.0.1");
        const int otherPort = other.value("port", 502);
        const int otherUnit = other.value("unit", 1);
        if (otherAddr == draft.address && otherPort == draft.port && otherUnit == draft.unit) {
            throw std::invalid_argument("同一监听地址和端口下的站号不可重复");
        }
        if (otherPort == draft.port && ((draft.address == "0.0.0.0" && otherAddr != "0.0.0.0") || (draft.address != "0.0.0.0" && otherAddr == "0.0.0.0"))) {
            throw std::invalid_argument("同一端口不能同时监听 0.0.0.0 和指定 IP");
        }
    }
    if (editing) {
        auto& slave = slaves_.at(static_cast<std::size_t>(activeSlave_));
        slave["name"] = std::move(draft.name);
        slave["address"] = std::move(draft.address);
        slave["port"] = draft.port;
        slave["unit"] = draft.unit;
    } else {
        if (slaves_.size() >= 64) {
            throw std::invalid_argument("最多配置 64 个 Modbus 从站");
        }
        auto created = makeDefaultSlave(static_cast<int>(slaves_.size()) + 1, std::move(draft.address), draft.port, draft.unit);
        created["name"] = std::move(draft.name);
        slaves_.push_back(std::move(created));
        activeSlave_ = static_cast<int>(slaves_.size()) - 1;
    }
    dirty_ = true;
}

void ModbusViewModel::removeActiveSlave() {
    if (slaves_.size() <= 1) {
        throw std::invalid_argument("至少需要保留 1 个 Modbus 从站");
    }
    slaves_.erase(slaves_.begin() + activeSlave_);
    activeSlave_ = std::max(0, activeSlave_ - 1);
    dirty_ = true;
}

bool ModbusViewModel::switchSlave(int index) {
    if (index < 0 || static_cast<std::size_t>(index) >= slaves_.size() || index == activeSlave_) {
        return false;
    }
    activeSlave_ = index;
    return true;
}

int ModbusViewModel::nextAutoAddress(std::string_view area, int ignoreIndex) const {
    int cursor = 0;
    const auto& pts = activePoints();
    for (std::size_t i = 0; i < pts.size(); ++i) {
        if (static_cast<int>(i) == ignoreIndex) {
            continue;
        }
        if (std::string_view(pts[i].at("area").get_ref<const std::string&>()) == area) {
            cursor += typeWidth(pts[i].at("type").get_ref<const std::string&>());
        }
    }
    return cursor;
}

int ModbusViewModel::savePoint(int editIndex, int pointIndex, int areaIndex, int typeIndex, bool writable, int operationIndex) {
    if (pointsDevice_.empty() || pointIndex < 0 || static_cast<std::size_t>(pointIndex) >= devicePoints_.size()) {
        throw std::invalid_argument("请先选择设备和点位");
    }
    const auto& item = devicePoints_.at(static_cast<std::size_t>(pointIndex));
    const auto& operations = item.at("operations");
    if (writable && (operationIndex < 0 || static_cast<std::size_t>(operationIndex) >= operations.size())) {
        throw std::invalid_argument("请为可写点位选择写入操作");
    }
    if (areaIndex < 0 || static_cast<std::size_t>(areaIndex) >= kAreas.size() ||
        typeIndex < 0 || static_cast<std::size_t>(typeIndex) >= kTypes.size()) {
        throw std::invalid_argument("请选择寄存器区和数据类型");
    }
    const bool bits = isBitArea(areaIndex);
    if (bits != (typeIndex == 0)) {
        throw std::invalid_argument(bits ? "线圈和离散输入只能使用 BOOL" : "保持寄存器和输入寄存器不能使用 BOOL");
    }
    if (writable && !isWritableArea(areaIndex)) {
        throw std::invalid_argument("仅线圈和保持寄存器允许配置写入");
    }
    auto operation = writable ? operations.at(static_cast<std::size_t>(operationIndex)).at("id").get<std::string>() : std::string{};
    Json candidate{
        { "deviceId", pointsDevice_ },
        { "elementId", item.at("id") },
        { "mqttMessageId", std::move(operation) },
        { "area", kAreas.at(static_cast<std::size_t>(areaIndex)) },
        { "type", kTypes.at(static_cast<std::size_t>(typeIndex)) },
        { "address", 0 },
        { "writable", writable },
    };
    auto& pts = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    Json next = pts;
    int selected = editIndex;
    if (editIndex >= 0) {
        next.at(static_cast<std::size_t>(editIndex)) = std::move(candidate);
    } else {
        selected = static_cast<int>(next.size());
        next.push_back(std::move(candidate));
    }
    recalculateAddresses(next);
    pts = std::move(next);
    dirty_ = true;
    return selected;
}

void ModbusViewModel::removePoint(int index) {
    auto& pts = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    if (index < 0 || static_cast<std::size_t>(index) >= pts.size()) {
        throw std::invalid_argument("请先选择要删除的映射");
    }
    pts.erase(pts.begin() + index);
    recalculateAddresses(pts);
    dirty_ = true;
}

int ModbusViewModel::movePoint(int selectedIndex, int delta) {
    auto& pts = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    const int target = selectedIndex + delta;
    if (selectedIndex < 0 || target < 0 || static_cast<std::size_t>(target) >= pts.size()) {
        return selectedIndex;
    }
    std::swap(pts.at(static_cast<std::size_t>(selectedIndex)), pts.at(static_cast<std::size_t>(target)));
    recalculateAddresses(pts);
    dirty_ = true;
    return target;
}

void ModbusViewModel::reorderPoints(const std::vector<int>& order) {
    auto& pts = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    if (order.size() != pts.size()) {
        return;
    }
    Json reordered = Json::array();
    std::vector<bool> seen(pts.size(), false);
    for (const int oldIndex : order) {
        if (oldIndex < 0 || static_cast<std::size_t>(oldIndex) >= pts.size() || seen[static_cast<std::size_t>(oldIndex)]) {
            return;
        }
        seen[static_cast<std::size_t>(oldIndex)] = true;
        reordered.push_back(pts.at(static_cast<std::size_t>(oldIndex)));
    }
    recalculateAddresses(reordered);
    pts = std::move(reordered);
    dirty_ = true;
}

} // namespace modbus_server::gui
