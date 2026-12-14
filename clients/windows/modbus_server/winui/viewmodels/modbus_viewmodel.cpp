#include "modbus_viewmodel.h"

#include <algorithm>
#include <bitset>
#include <cctype>
#include <numeric>
#include <set>

namespace modbus_server::gui {
namespace {

constexpr std::size_t kMaxMappingsPerSlave = 2048;
constexpr std::size_t kMaxTotalMappings = 4096;
constexpr int kRegisterAddressLimit = 65536;

bool equalAsciiIgnoringCase(std::string_view left, std::string_view right) {
    return std::ranges::equal(left, right, [](unsigned char a, unsigned char b) {
        return std::tolower(a) == std::tolower(b);
    });
}

std::string_view trimAscii(std::string_view text) {
    while (!text.empty() && std::isspace(static_cast<unsigned char>(text.front()))) {
        text.remove_prefix(1);
    }
    while (!text.empty() && std::isspace(static_cast<unsigned char>(text.back()))) {
        text.remove_suffix(1);
    }
    return text;
}

enum class TypeKind { unknown,
                      boolean,
                      signedInteger,
                      unsignedInteger,
                      floating };

struct NumericType {
    TypeKind kind;
    int bits;
    int preferredIndex;
};

// Integer sizes are storage widths; floating sizes count significant binary digits.
constexpr std::array<NumericType, kTypes.size()> registerTypes{ {
    { TypeKind::boolean, 1, 0 },
    { TypeKind::signedInteger, 16, 1 },
    { TypeKind::unsignedInteger, 16, 2 },
    { TypeKind::signedInteger, 32, 3 },
    { TypeKind::unsignedInteger, 32, 4 },
    { TypeKind::floating, 24, 5 },
    { TypeKind::signedInteger, 64, 6 },
    { TypeKind::unsignedInteger, 64, 7 },
    { TypeKind::floating, 53, 8 },
} };

NumericType classifySourceType(std::string_view rawType) {
    const auto type = trimAscii(rawType);
    const auto is = [type](std::string_view name) {
        return equalAsciiIgnoringCase(type, name);
    };
    for (std::size_t i = 0; i < kTypes.size(); ++i) {
        if (is(kTypes[i])) {
            return registerTypes[i];
        }
    }
    if (is("BOOLEAN") || is("BIT") || is("COIL") || is("DISCRETE")) {
        return registerTypes[0];
    }
    if (is("INT8") || is("SBYTE") || is("SINT")) {
        return { TypeKind::signedInteger, 8, 1 };
    }
    if (is("UINT8") || is("BYTE") || is("USINT")) {
        return { TypeKind::unsignedInteger, 8, 2 };
    }
    if (is("SHORT") || is("INT")) {
        return registerTypes[1];
    }
    if (is("USHORT") || is("WORD") || is("UINT")) {
        return registerTypes[2];
    }
    if (is("DINT") || is("LONG")) {
        return registerTypes[3];
    }
    if (is("UDINT") || is("DWORD") || is("ULONG")) {
        return registerTypes[4];
    }
    if (is("FLOAT") || is("REAL") || is("SINGLE")) {
        return registerTypes[5];
    }
    if (is("LINT")) {
        return registerTypes[6];
    }
    if (is("ULINT") || is("LWORD")) {
        return registerTypes[7];
    }
    if (is("DOUBLE") || is("LREAL")) {
        return registerTypes[8];
    }
    // Native DL/T645 yields exact decimal text, not binary floating point.
    // Generic numeric tags likewise do not specify a representable value domain.
    return { TypeKind::unknown, 0, -1 };
}

NumericType classifyPointType(const Json& source) {
    const auto type = source.find("dataType");
    return type != source.end() && type->is_string()
        ? classifySourceType(type->get_ref<const std::string&>())
        : NumericType{ TypeKind::unknown, 0, -1 };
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
    const auto source = classifySourceType(rawType);
    if (source.kind == TypeKind::unknown) {
        return std::nullopt;
    }
    const int area = source.kind == TypeKind::boolean ? 0 : 2;
    return std::pair{ area + !hasOperations, source.preferredIndex };
}

bool isLosslessRegisterType(const Json& source, int typeIndex) {
    const auto from = classifyPointType(source);
    const auto to = registerTypes[static_cast<std::size_t>(typeIndex)];
    switch (from.kind) {
        case TypeKind::boolean:
            return to.kind == TypeKind::boolean;
        case TypeKind::floating:
            return to.kind == TypeKind::floating && to.bits >= from.bits;
        case TypeKind::signedInteger:
            // The negative endpoint is a power of two; the positive one needs bits - 1 significant digits.
            return (to.kind == TypeKind::signedInteger && to.bits >= from.bits) ||
                (to.kind == TypeKind::floating && to.bits >= from.bits - 1);
        case TypeKind::unsignedInteger:
            return (to.kind == TypeKind::signedInteger && to.bits > from.bits) ||
                ((to.kind == TypeKind::unsignedInteger || to.kind == TypeKind::floating) && to.bits >= from.bits);
        case TypeKind::unknown:
            return false;
    }
    return false;
}

bool isLosslessWritableRegisterType(const Json& source, int typeIndex) {
    const auto from = classifyPointType(source);
    const auto to = registerTypes[static_cast<std::size_t>(typeIndex)];
    return from.kind == to.kind && from.bits == to.bits;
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

struct PointMappingChoice {
    int area;
    int type;
    bool readable;
    bool writable;
    std::string_view operation;
};

Json mappingEntry(std::string_view device, std::string_view element, const PointMappingChoice& choice, int address) {
    Json result{ { "deviceId", device }, { "elementId", element }, { "mqttMessageId", choice.operation },
                 { "area", kAreas[static_cast<std::size_t>(choice.area)] }, { "type", kTypes[static_cast<std::size_t>(choice.type)] },
                 { "address", address }, { "writable", choice.writable } };
    if (!choice.readable) {
        result["readable"] = false;
    }
    return result;
}

std::optional<Json> reorderedRows(const Json& rows, const std::vector<int>& order) {
    if (order.size() != rows.size()) {
        return std::nullopt;
    }
    bool changed = false;
    std::vector<bool> seen(rows.size(), false);
    for (std::size_t index = 0; index < order.size(); ++index) {
        const auto oldIndex = static_cast<std::size_t>(order[index]);
        if (oldIndex >= rows.size() || seen[oldIndex]) {
            return std::nullopt;
        }
        seen[oldIndex] = true;
        changed = changed || oldIndex != index;
    }
    if (!changed) {
        return std::nullopt;
    }
    auto result = Json::array();
    for (const int index : order) {
        result.push_back(rows[static_cast<std::size_t>(index)]);
    }
    return result;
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
            if (cursor + width > kRegisterAddressLimit) {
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

void ModbusViewModel::markSaved() {
    if (dirty_) {
        savedSlaves_ = slaves_;
        dirty_ = false;
    }
}

void ModbusViewModel::updateDirty() {
    // Only slaves are editable; writeTimeout is replaced on load.
    dirty_ = slaves_ != savedSlaves_;
}

void ModbusViewModel::loadSettings(const Json& payload) {
    writeTimeout_ = payload.value("writeTimeout", 30);
    slaves_ = payload.at("slaves");
    activeSlave_ = slaves_.empty() ? -1 : 0;
    savedSlaves_ = slaves_;
    dirty_ = false;
}

bool SlaveDeviceBinding::allows(std::string_view id) const {
    return !mixed && deviceId && equalAsciiIgnoringCase(*deviceId, id);
}

static SlaveDeviceBinding slaveDeviceBinding(const Json& slave) {
    const auto& points = slave.at("points");
    const auto explicitId = slave.find("deviceId");
    const auto* id = explicitId != slave.end() ? &explicitId->get_ref<const std::string&>()
        : points.empty()                       ? nullptr
                                               : &points.front().at("deviceId").get_ref<const std::string&>();
    const SlaveDeviceBinding binding{ id };
    const bool mixed = std::ranges::any_of(points, [&binding](const Json& point) {
        return !binding.allows(point.at("deviceId").get_ref<const std::string&>());
    });
    return mixed ? SlaveDeviceBinding{ nullptr, true } : binding;
}

SlaveDeviceBinding ModbusViewModel::activeDeviceBinding() const {
    return activeSlave_ < 0 ? SlaveDeviceBinding{} : slaveDeviceBinding(activeSlave());
}

bool ModbusViewModel::setDeviceStates(const Json& gatewayState) {
    const auto states = gatewayState.find("deviceStates");
    if (!gatewayState.value("ready", false) || states == gatewayState.end() || !states->is_object()) {
        return !std::exchange(deviceStates_, Json{}).is_null();
    }
    if (deviceStates_ == *states) {
        return false;
    }
    deviceStates_ = *states;
    return true;
}

SlavePresentation ModbusViewModel::describeSlave(const Json& slave) const {
    const auto binding = slaveDeviceBinding(slave);
    if (binding.mixed) {
        return { "设备绑定冲突", {} };
    }
    if (!binding.deviceId) {
        return { "未绑定设备", {} };
    }
    const auto id = toLowerAscii(*binding.deviceId);
    const auto state = deviceStates_.find(id);
    if (state == deviceStates_.end() && !deviceStates_.is_null()) {
        return { "设备不可用", {} };
    }
    auto name = state != deviceStates_.end() ? state->value("name", "") : "";
    if (name.empty()) {
        if (const auto catalogName = deviceNames_.find(id); catalogName != deviceNames_.end()) {
            name = catalogName->second;
        }
    }
    auto status = "状态未知";
    if (state != deviceStates_.end()) {
        if (const auto online = state->find("online"); online != state->end() && online->is_boolean()) {
            status = online->get<bool>() ? "在线" : "离线";
        }
    }
    return { name.empty() ? "设备名称未获取" : std::move(name), status };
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
    deviceStates_ = nullptr;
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
    const auto lower = toLowerAscii(keyword);
    std::vector<int> indices;
    for (std::size_t i = 0; i < devices_.size(); ++i) {
        const auto& device = devices_[i];
        if (!lower.empty()) {
            const auto haystack = toLowerAscii(device.value("name", "") + " " + device.value("device_code", "") + " " + device.at("id").get_ref<const std::string&>());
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
    if (activeSlave_ < 0) {
        return {};
    }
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
            return { std::move(address), port, unit, {} };
        }
    }
    throw std::invalid_argument("当前监听地址与端口的 1~247 站号已全部占用");
}

void ModbusViewModel::saveSlave(bool editing, SlaveDraft draft) {
    if (draft.address.empty()) {
        throw std::invalid_argument("请选择监听 IPv4 地址");
    }
    validateListenIpv4(draft.address);
    if (draft.port < 1 || draft.port > 65535) {
        throw std::invalid_argument("TCP 监听端口必须在 1~65535 之间");
    }
    if (draft.unit < 1 || draft.unit > 247) {
        throw std::invalid_argument("Modbus 站号必须在 1~247 之间");
    }
    if (editing && !activePoints().empty()) {
        if (!draft.deviceId.empty() && !activeDeviceBinding().allows(draft.deviceId)) {
            throw std::invalid_argument("请先删除现有映射，再更换平台设备");
        }
    } else if (draft.deviceId.empty()) {
        throw std::invalid_argument("请选择平台设备");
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
        slave["address"] = std::move(draft.address);
        slave["port"] = draft.port;
        slave["unit"] = draft.unit;
        if (!draft.deviceId.empty() && !activeDeviceBinding().allows(draft.deviceId)) {
            slave["deviceId"] = std::move(draft.deviceId);
        }
    } else {
        if (slaves_.size() >= 64) {
            throw std::invalid_argument("最多配置 64 个 Modbus 从站");
        }
        auto created = makeDefaultSlave(static_cast<int>(slaves_.size()) + 1, std::move(draft.address), draft.port, draft.unit);
        created["deviceId"] = std::move(draft.deviceId);
        slaves_.push_back(std::move(created));
        activeSlave_ = static_cast<int>(slaves_.size()) - 1;
    }
    updateDirty();
}

void ModbusViewModel::removeActiveSlave() {
    slaves_.erase(slaves_.begin() + activeSlave_);
    activeSlave_ = slaves_.empty() ? -1 : std::min(activeSlave_, static_cast<int>(slaves_.size()) - 1);
    updateDirty();
}

bool ModbusViewModel::switchSlave(int index) {
    if (index < 0 || static_cast<std::size_t>(index) >= slaves_.size() || index == activeSlave_) {
        return false;
    }
    activeSlave_ = index;
    return true;
}

bool ModbusViewModel::reorderSlaves(const std::vector<int>& order) {
    auto reordered = reorderedRows(slaves_, order);
    if (!reordered) {
        return false;
    }
    activeSlave_ = static_cast<int>(std::ranges::find(order, activeSlave_) - order.begin());
    slaves_ = std::move(*reordered);
    updateDirty();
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
    if (!binding.deviceId) {
        throw std::invalid_argument("请先编辑从站并选择平台设备");
    }
    if (pointsDevice_.empty() || pointIndex < 0 || static_cast<std::size_t>(pointIndex) >= devicePoints_.size()) {
        throw std::invalid_argument("请选择设备点位");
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
    if (!(writable ? isLosslessWritableRegisterType(item, typeIndex) : isLosslessRegisterType(item, typeIndex))) {
        throw std::invalid_argument("寄存器数据类型无法无损表示平台点位的原始数据类型");
    }
    if (writable && !isWritableArea(areaIndex)) {
        throw std::invalid_argument("仅线圈和保持寄存器允许配置写入");
    }
    auto operation = writable ? operations.at(static_cast<std::size_t>(operationIndex)).at("id").get<std::string>() : std::string{};
    auto& pts = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    const auto area = kAreas[static_cast<std::size_t>(areaIndex)];
    const auto type = kTypes[static_cast<std::size_t>(typeIndex)];
    if (editIndex >= 0) {
        const auto& previous = pts.at(static_cast<std::size_t>(editIndex));
        if (equalAsciiIgnoringCase(previous.at("deviceId").get_ref<const std::string&>(), pointsDevice_) &&
            previous.at("elementId") == item.at("id") && previous.value("mqttMessageId", "") == operation &&
            previous.at("area").get_ref<const std::string&>() == area && previous.at("type").get_ref<const std::string&>() == type &&
            previous.value("readable", true) == readable && previous.value("writable", false) == writable) {
            return editIndex;
        }
    }
    const auto& device = editIndex < 0 ? pointsDevice_ : pts.at(static_cast<std::size_t>(editIndex)).at("deviceId").get_ref<const std::string&>();
    auto candidate = mappingEntry(device, item.at("id").get_ref<const std::string&>(), { areaIndex, typeIndex, readable, writable, operation }, 0);
    if (editIndex < 0) {
        if (pts.size() >= kMaxMappingsPerSlave) {
            throw std::invalid_argument("单个从站最多配置 2048 个点位映射");
        }
        std::size_t totalPoints = 0;
        for (const auto& slave : slaves_) {
            totalPoints += slave.at("points").size();
        }
        if (totalPoints >= kMaxTotalMappings) {
            throw std::invalid_argument("所有从站合计最多映射 4096 个点位");
        }
    }
    if (!readable) {
        if (editIndex < 0) {
            const int address = nextAutoAddress(kAreas[static_cast<std::size_t>(areaIndex)], false);
            if (address + typeWidth(kTypes[static_cast<std::size_t>(typeIndex)]) > kRegisterAddressLimit) {
                throw std::invalid_argument("寄存器地址超出 0~65535 范围");
            }
            candidate["address"] = address;
            const int selected = static_cast<int>(pts.size());
            pts.push_back(std::move(candidate));
            updateDirty();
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
    updateDirty();
    return selected;
}

std::vector<int> ModbusViewModel::unmappedPointIndices() const {
    if (!activeDeviceBinding().allows(pointsDevice_)) {
        return {};
    }
    std::set<std::string_view> seen;
    for (const auto& point : activePoints()) {
        seen.insert(point.at("elementId").get_ref<const std::string&>());
    }
    std::vector<int> indices;
    for (std::size_t i = 0; i < devicePoints_.size(); ++i) {
        if (seen.insert(devicePoints_[i].at("id").get_ref<const std::string&>()).second) {
            indices.push_back(static_cast<int>(i));
        }
    }
    return indices;
}

AutoMappingResult ModbusViewModel::autoMapPoints(std::optional<std::span<const int>> selection) {
    const auto binding = activeDeviceBinding();
    if (running_ || !binding.allows(pointsDevice_)) {
        throw std::invalid_argument("请先停止网关并加载当前从站绑定设备的点位");
    }

    auto& points = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    struct RegisterSpace {
        int readableEnd = 0;
        int firstWriteOnly = kRegisterAddressLimit;
        int end = 0;
    };
    std::array<RegisterSpace, kAreas.size()> spaces;
    for (const auto& point : points) {
        const int area = areaIndexOf(point.at("area").get_ref<const std::string&>());
        if (area < 0) {
            throw std::invalid_argument("寄存器区无效");
        }
        auto& space = spaces[static_cast<std::size_t>(area)];
        const int address = point.at("address").get<int>();
        const int end = address + typeWidth(point.at("type").get_ref<const std::string&>());
        space.end = std::max(space.end, end);
        if (point.value("readable", true)) {
            space.readableEnd = std::max(space.readableEnd, end);
        } else {
            space.firstWriteOnly = std::min(space.firstWriteOnly, address);
        }
    }
    const auto total = std::accumulate(slaves_.begin(), slaves_.end(), std::size_t{ 0 }, [](std::size_t count, const Json& slave) {
        return count + slave.at("points").size();
    });
    const auto candidates = unmappedPointIndices();
    std::vector<bool> requested(devicePoints_.size(), !selection.has_value());
    if (selection) {
        for (const int index : *selection) {
            if (index < 0 || static_cast<std::size_t>(index) >= devicePoints_.size()) {
                throw std::invalid_argument("所选点位已变化，请重新选择");
            }
            requested[static_cast<std::size_t>(index)] = true;
        }
    }
    auto additions = Json::array();
    AutoMappingResult result;
    for (const bool readable : { true, false }) {
        for (const int index : candidates) {
            const auto position = static_cast<std::size_t>(index);
            const auto& point = devicePoints_[position];
            if (!requested[position] || point.value("readable", true) != readable) {
                continue;
            }
            const auto& id = point.at("id").get_ref<const std::string&>();
            const auto source = classifyPointType(point);
            const auto& operations = point.at("operations");
            if (id.empty() || source.kind == TypeKind::unknown || points.size() + result.added >= kMaxMappingsPerSlave ||
                total + result.added >= kMaxTotalMappings) {
                ++result.skipped;
                continue;
            }
            const int type = source.preferredIndex;
            const bool writable = operations.size() == 1 && isLosslessWritableRegisterType(point, type);
            if (!readable && !writable) {
                ++result.skipped;
                continue;
            }
            const int area = (source.kind == TypeKind::boolean ? 0 : 2) + !writable;
            auto& space = spaces[static_cast<std::size_t>(area)];
            const int address = readable ? space.readableEnd : space.end;
            const int end = address + typeWidth(kTypes[static_cast<std::size_t>(type)]);
            if (end > (readable ? space.firstWriteOnly : kRegisterAddressLimit)) {
                ++result.skipped;
                continue;
            }
            const std::string_view operation = writable ? std::string_view{ operations.front().at("id").get_ref<const std::string&>() } : std::string_view{};
            additions.push_back(mappingEntry(pointsDevice_, id, { area, type, readable, writable, operation }, address));
            if (readable) {
                space.readableEnd = end;
            }
            space.end = std::max(space.end, end);
            ++result.added;
        }
    }
    if (!additions.empty()) {
        Json updated = points;
        updated.insert(updated.end(), additions.begin(), additions.end());
        points = std::move(updated);
        updateDirty();
    }
    return result;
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
    updateDirty();
}

int ModbusViewModel::movePoint(int selectedIndex, int delta) {
    const auto& pts = activePoints();
    const int target = selectedIndex + delta;
    if (selectedIndex < 0 || target == selectedIndex || target < 0 || static_cast<std::size_t>(target) >= pts.size()) {
        return selectedIndex;
    }
    std::vector<int> order(pts.size());
    std::iota(order.begin(), order.end(), 0);
    std::swap(order[static_cast<std::size_t>(selectedIndex)], order[static_cast<std::size_t>(target)]);
    reorderPoints(order);
    return target;
}

void ModbusViewModel::reorderPoints(const std::vector<int>& order) {
    auto& pts = slaves_.at(static_cast<std::size_t>(activeSlave_)).at("points");
    auto reordered = reorderedRows(pts, order);
    if (!reordered) {
        return;
    }
    recalculateAddresses(*reordered);
    pts = std::move(*reordered);
    updateDirty();
}

} // namespace modbus_server::gui
