#include "modbus_viewmodel.h"

#include <algorithm>
#include <bitset>
#include <cctype>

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
    if (normalized == "DOUBLE" || normalized == "FLOAT64" || normalized == "LREAL" || normalized == "NUMBER" || normalized == "DECIMAL" ||
        normalized == "BCD" || normalized == "BCD16" || normalized == "BCD32" || normalized == "BCD_SIGNED") {
        return std::pair{ wordArea, 8 };
    }
    return std::nullopt;
}

namespace {

void validateListenIpv4(std::string_view text) {
    if (text.empty() || text.size() > 15) {
        throw std::invalid_argument("请输入有效的 IPv4 地址");
    }
    std::array<unsigned, 4> octets{};
    std::size_t pos = 0;
    for (int part = 0; part < 4; ++part) {
        if (pos >= text.size()) {
            throw std::invalid_argument("请输入有效的 IPv4 地址");
        }
        const std::size_t start = pos;
        unsigned value = 0;
        while (pos < text.size() && text[pos] != '.') {
            const char ch = text[pos];
            if (ch < '0' || ch > '9') {
                throw std::invalid_argument("请输入有效的 IPv4 地址");
            }
            value = value * 10U + static_cast<unsigned>(ch - '0');
            if (value > 255U) {
                throw std::invalid_argument("请输入有效的 IPv4 地址");
            }
            ++pos;
        }
        const std::size_t digits = pos - start;
        if (digits == 0 || (digits > 1 && text[start] == '0')) {
            throw std::invalid_argument("请输入有效的 IPv4 地址");
        }
        octets[static_cast<std::size_t>(part)] = value;
        if (part < 3) {
            if (pos >= text.size() || text[pos] != '.') {
                throw std::invalid_argument("请输入有效的 IPv4 地址");
            }
            ++pos;
        }
    }
    if (pos != text.size()) {
        throw std::invalid_argument("请输入有效的 IPv4 地址");
    }
    const bool wildcard = octets[0] == 0 && octets[1] == 0 && octets[2] == 0 && octets[3] == 0;
    if (!wildcard && (octets[0] == 0 || octets[0] >= 224)) {
        throw std::invalid_argument("只允许指定单播 IPv4 地址或 0.0.0.0");
    }
}

void recalculateAddresses(Json& slavePoints, std::uint8_t areaMask = 0x0F) {
    std::array<int, 4> cursors{ 0, 0, 0, 0 };
    for (const bool readable : { true, false }) {
        for (auto& point : slavePoints) {
            if (point.value("readable", true) != readable) {
                continue;
            }
            const int areaIdx = areaIndexOf(point.at("area").get_ref<const std::string&>());
            if (areaIdx < 0) {
                throw std::invalid_argument("寄存器区无效");
            }
            if ((areaMask & (1U << static_cast<unsigned>(areaIdx))) == 0) {
                continue;
            }
            auto& cursor = cursors[static_cast<std::size_t>(areaIdx)];
            const int width = typeWidth(point.at("type").get_ref<const std::string&>());
            if (cursor + width > 65536) {
                throw std::invalid_argument("寄存器地址超出 0~65535 范围");
            }
            point["address"] = cursor;
            cursor += width;
        }
    }
}

} // namespace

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

bool SlaveDeviceBinding::allows(std::string_view id) const {
    return !mixed && (!deviceId || std::ranges::equal(*deviceId, id, [](unsigned char left, unsigned char right) {
        return std::tolower(left) == std::tolower(right);
    }));
}

SlaveDeviceBinding ModbusViewModel::activeDeviceBinding() const {
    const auto& points = activePoints();
    if (points.empty()) {
        return {};
    }
    const auto& id = points.front().at("deviceId").get_ref<const std::string&>();
    const SlaveDeviceBinding binding{ &id };
    const bool mixed = std::ranges::any_of(points, [&binding](const Json& point) {
        return !binding.allows(point.at("deviceId").get_ref<const std::string&>());
    });
    return mixed ? SlaveDeviceBinding{ nullptr, true } : binding;
}

void ModbusViewModel::setDevices(Json catalog) {
    deviceNames_.clear();
    pointNames_.clear();
    devices_ = std::move(catalog);
    for (const auto& device : devices_) {
        const auto id = toLowerAscii(device.at("id").get<std::string>());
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
    const auto canonicalDevice = toLowerAscii(pointsDevice_);
    devicePoints_ = std::move(catalog);
    for (const auto& point : devicePoints_) {
        const auto id = point.at("id").get<std::string>();
        const auto name = point.value("name", "");
        if (!name.empty()) {
            pointNames_[canonicalDevice + '\n' + id] = name;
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
    if (const auto it = deviceNames_.find(toLowerAscii(deviceId)); it != deviceNames_.end() && !it->second.empty()) {
        return it->second;
    }
    return deviceId.size() > 8 ? deviceId.substr(0, 8) + "…" : deviceId;
}

std::string ModbusViewModel::displayPointName(const std::string& deviceId, const std::string& elementId) const {
    const auto key = toLowerAscii(deviceId) + '\n' + elementId;
    if (const auto it = pointNames_.find(key); it != pointNames_.end() && !it->second.empty()) {
        return it->second;
    }
    return elementId;
}

std::vector<int> ModbusViewModel::filterDevices(std::string_view keyword) const {
    const auto binding = activeDeviceBinding();
    if (binding.mixed) {
        return {};
    }
    const auto lower = toLowerAscii(keyword);
    std::vector<int> indices;
    for (std::size_t i = 0; i < devices_.size(); ++i) {
        const auto& device = devices_[i];
        const auto& id = device.at("id").get_ref<const std::string&>();
        if (!binding.allows(id)) {
            continue;
        }
        if (!lower.empty()) {
            const auto haystack = toLowerAscii(device.value("name", "") + " " + device.value("device_code", "") + " " + id);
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
    constexpr int maxUnit = 247;
    const auto& active = activeSlave();
    auto address = active.at("address").get<std::string>();
    const int port = active.at("port").get<int>();
    std::bitset<maxUnit + 1> used;
    for (const auto& item : slaves_) {
        if (item.at("port") == port && item.at("address") == address) {
            const int candidate = item.at("unit").get<int>();
            if (candidate >= 1 && candidate <= maxUnit) {
                used.set(static_cast<std::size_t>(candidate));
            }
        }
    }
    const int activeUnit = active.at("unit").get<int>();
    int unit = (activeUnit >= 1 && activeUnit <= maxUnit) ? activeUnit : 0;
    for (int step = 0; step < maxUnit; ++step) {
        unit = unit % maxUnit + 1;
        if (!used[static_cast<std::size_t>(unit)]) {
            return { "从站 " + std::to_string(slaves_.size() + 1), std::move(address), port, unit };
        }
    }
    throw std::invalid_argument("当前监听地址与端口的 1~247 站号已全部占用");
}

void ModbusViewModel::saveSlave(bool editing, SlaveDraft draft) {
    if (draft.name.empty()) {
        draft.name = "从站 " + std::to_string(editing ? activeSlave_ + 1 : slaves_.size() + 1);
    }
    if (draft.name.size() > 64) {
        throw std::invalid_argument("从站名称长度不能超过 64 字节");
    }
    if (draft.address.empty()) {
        throw std::invalid_argument("请输入监听 IPv4 地址");
    }
    validateListenIpv4(draft.address);
    if (draft.port < 1 || draft.port > 65535) {
        throw std::invalid_argument("TCP 监听端口必须在 1~65535 之间");
    }
    if (draft.unit < 1 || draft.unit > 247) {
        throw std::invalid_argument("Modbus 站号必须在 1~247 之间");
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

int ModbusViewModel::nextAutoAddress(std::string_view area, bool readable, int editIndex) const {
    int cursor = 0;
    const auto& pts = activePoints();
    for (std::size_t i = 0; i < pts.size(); ++i) {
        const auto& point = pts[i];
        if (static_cast<int>(i) == editIndex || point.at("area").get_ref<const std::string&>() != area) {
            continue;
        }
        const int width = typeWidth(point.at("type").get_ref<const std::string&>());
        if (editIndex < 0 && !readable) {
            // Adding a command must not move any existing address, including legacy gaps.
            cursor = std::max(cursor, point.at("address").get<int>() + width);
            continue;
        }
        const bool existingReadable = point.value("readable", true);
        if ((existingReadable && !readable) ||
            (existingReadable == readable && (editIndex < 0 || static_cast<int>(i) < editIndex))) {
            cursor += width;
        }
    }
    return cursor;
}

int ModbusViewModel::savePoint(int editIndex, int pointIndex, int areaIndex, int typeIndex, bool readable, bool writable, int operationIndex) {
    const auto binding = activeDeviceBinding();
    if (binding.mixed) {
        throw std::invalid_argument("此从站映射了多台平台设备，请先移除其他设备的映射，并为它们另建从站");
    }
    if (pointsDevice_.empty() || pointIndex < 0 || static_cast<std::size_t>(pointIndex) >= devicePoints_.size()) {
        throw std::invalid_argument("请先选择设备和点位");
    }
    if (!binding.allows(pointsDevice_)) {
        throw std::invalid_argument("此从站已绑定其他平台设备，请为该设备另建从站");
    }
    const auto& item = devicePoints_.at(static_cast<std::size_t>(pointIndex));
    if (readable && !item.value("readable", true)) {
        throw std::invalid_argument("平台只写点位必须配置为只写");
    }
    if (!readable && !writable) {
        throw std::invalid_argument("只写命令必须允许写入");
    }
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
    if (editIndex < 0) {
        if (pts.size() >= 2048) {
            throw std::invalid_argument("单个从站最多配置 2048 个点位映射");
        }
        std::size_t totalPoints = 0;
        for (const auto& slave : slaves_) {
            totalPoints += slave.at("points").size();
        }
        if (totalPoints >= 4096) {
            throw std::invalid_argument("所有从站合计最多映射 4096 个点位");
        }
    }
    if (!readable) {
        candidate["readable"] = false;
        if (editIndex < 0) {
            const int address = nextAutoAddress(kAreas[static_cast<std::size_t>(areaIndex)], false);
            if (address + typeWidth(kTypes[static_cast<std::size_t>(typeIndex)]) > 65536) {
                throw std::invalid_argument("寄存器地址超出 0~65535 范围");
            }
            candidate["address"] = address;
            const int selected = static_cast<int>(pts.size());
            pts.push_back(std::move(candidate));
            dirty_ = true;
            return selected;
        }
    }
    std::uint8_t affectedMask = static_cast<std::uint8_t>(1U << static_cast<unsigned>(areaIndex));
    Json next = pts;
    int selected = editIndex;
    if (editIndex >= 0) {
        const int previousArea = areaIndexOf(next.at(static_cast<std::size_t>(editIndex)).at("area").get_ref<const std::string&>());
        if (previousArea >= 0) {
            affectedMask |= static_cast<std::uint8_t>(1U << static_cast<unsigned>(previousArea));
        }
        next.at(static_cast<std::size_t>(editIndex)) = std::move(candidate);
    } else {
        selected = static_cast<int>(next.size());
        next.push_back(std::move(candidate));
    }
    recalculateAddresses(next, affectedMask);
    pts = std::move(next);
    dirty_ = true;
    return selected;
}

void ModbusViewModel::removePoint(int index) {
    auto& pts = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    if (index < 0 || static_cast<std::size_t>(index) >= pts.size()) {
        throw std::invalid_argument("请先选择要删除的映射");
    }
    const int removedArea = areaIndexOf(pts.at(static_cast<std::size_t>(index)).at("area").get_ref<const std::string&>());
    const std::uint8_t mask = removedArea >= 0 ? static_cast<std::uint8_t>(1U << static_cast<unsigned>(removedArea)) : 0x0F;
    Json next = pts;
    next.erase(next.begin() + index);
    recalculateAddresses(next, mask);
    pts = std::move(next);
    dirty_ = true;
}

int ModbusViewModel::movePoint(int selectedIndex, int delta) {
    auto& pts = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    const int target = selectedIndex + delta;
    if (selectedIndex < 0 || target < 0 || static_cast<std::size_t>(target) >= pts.size()) {
        return selectedIndex;
    }
    const auto& first = pts.at(static_cast<std::size_t>(selectedIndex));
    const auto& second = pts.at(static_cast<std::size_t>(target));
    const int areaA = areaIndexOf(first.at("area").get_ref<const std::string&>());
    const int areaB = areaIndexOf(second.at("area").get_ref<const std::string&>());
    const bool sameSection = areaA >= 0 && areaA == areaB && first.value("readable", true) == second.value("readable", true);
    Json next = pts;
    std::swap(next.at(static_cast<std::size_t>(selectedIndex)), next.at(static_cast<std::size_t>(target)));
    if (sameSection) {
        recalculateAddresses(next, static_cast<std::uint8_t>(1U << static_cast<unsigned>(areaA)));
    }
    pts = std::move(next);
    dirty_ = true;
    return target;
}

void ModbusViewModel::reorderPoints(const std::vector<int>& order) {
    auto& pts = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    if (order.size() != pts.size()) {
        return;
    }
    bool identical = true;
    for (std::size_t i = 0; i < order.size(); ++i) {
        if (order[i] != static_cast<int>(i)) {
            identical = false;
            break;
        }
    }
    if (identical) {
        return;
    }
    Json reordered = Json::array();
    std::vector<bool> seen(pts.size(), false);
    std::array<std::vector<int>, 4> beforeOrder;
    std::array<std::vector<int>, 4> afterOrder;
    for (std::size_t i = 0; i < pts.size(); ++i) {
        const int areaIdx = areaIndexOf(pts[i].at("area").get_ref<const std::string&>());
        if (areaIdx >= 0) {
            beforeOrder[static_cast<std::size_t>(areaIdx)].push_back(static_cast<int>(i));
        }
    }
    for (const int oldIndex : order) {
        if (oldIndex < 0 || static_cast<std::size_t>(oldIndex) >= pts.size() || seen[static_cast<std::size_t>(oldIndex)]) {
            return;
        }
        seen[static_cast<std::size_t>(oldIndex)] = true;
        const auto& point = pts.at(static_cast<std::size_t>(oldIndex));
        const int areaIdx = areaIndexOf(point.at("area").get_ref<const std::string&>());
        if (areaIdx >= 0) {
            afterOrder[static_cast<std::size_t>(areaIdx)].push_back(oldIndex);
        }
        reordered.push_back(point);
    }
    std::uint8_t changedMask = 0;
    for (std::size_t area = 0; area < 4; ++area) {
        if (beforeOrder[area] != afterOrder[area]) {
            changedMask |= static_cast<std::uint8_t>(1U << area);
        }
    }
    if (changedMask != 0) {
        recalculateAddresses(reordered, changedMask);
    }
    pts = std::move(reordered);
    dirty_ = true;
}

} // namespace modbus_server::gui
