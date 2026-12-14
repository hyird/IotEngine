#pragma once

#include <array>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "../../../common/json.h"

namespace modbus_server::gui {

using iotvpn::Json;

inline constexpr std::array<std::string_view, 4> kAreas{ "coil", "discreteInput", "holding", "input" };
inline constexpr std::array<std::string_view, 4> kAreaLabels{ "0x 线圈", "1x 离散输入", "4x 保持寄存器", "3x 输入寄存器" };
inline constexpr std::array<std::string_view, 9> kTypes{ "BOOL", "INT16", "UINT16", "INT32", "UINT32", "FLOAT32", "INT64", "UINT64", "FLOAT64" };

int typeWidth(std::string_view type);
bool isBitArea(int areaIndex);
bool isWritableArea(int areaIndex);
int areaIndexOf(std::string_view area);
std::string areaLabel(std::string_view area);
std::string formatAddressRange(int address, std::string_view type);
std::string toLowerAscii(std::string_view text);
std::optional<std::pair<int, int>> matchRegisterForSourceType(std::string_view rawType, bool hasOperations);
bool isLosslessRegisterType(const Json& source, int typeIndex);
bool isLosslessWritableRegisterType(const Json& source, int typeIndex);
Json makeDefaultSlave(int index, std::string address = "127.0.0.1", int port = 502, int unit = 1);

struct SlaveDraft {
    std::string address = "127.0.0.1";
    int port = 502;
    int unit = 1;
    std::string deviceId;
};

struct SlaveDeviceBinding {
    const std::string* deviceId = nullptr;
    bool mixed = false;

    bool allows(std::string_view id) const;
};

struct AutoMappingResult {
    std::size_t added = 0;
    std::size_t skipped = 0;
};

struct SlavePresentation {
    std::string name;
    std::string status;
};

class ModbusViewModel {
  public:
    int writeTimeout() const { return writeTimeout_; }

    const Json& slaves() const { return slaves_; }

    int activeSlaveIndex() const { return activeSlave_; }

    const Json& activeSlave() const { return slaves_.at(static_cast<std::size_t>(activeSlave_)); }

    const Json& activePoints() const { return activeSlave().at("points"); }

    SlaveDeviceBinding activeDeviceBinding() const;

    const Json& devices() const { return devices_; }

    const Json& devicePoints() const { return devicePoints_; }

    const std::string& pointsDevice() const { return pointsDevice_; }

    bool loggedIn() const { return loggedIn_; }

    bool running() const { return running_; }

    bool loaded() const { return loaded_; }

    bool dirty() const { return dirty_; }

    void setSessionState(bool loaded, bool loggedIn, bool running);

    void markSaved();

    Json settings() const;
    void loadSettings(const Json& payload);

    void setDevices(Json catalog);
    bool setDeviceStates(const Json& gatewayState);
    SlavePresentation describeSlave(const Json& slave) const;
    void setDevicePoints(std::string deviceId, Json catalog);
    void clearCatalog();

    std::string displayDeviceName(const std::string& deviceId) const;
    std::string displayPointName(const std::string& deviceId, const std::string& elementId) const;
    std::vector<int> filterDevices(std::string_view keyword) const;
    static int indexOf(const Json& entries, std::string_view id);

    SlaveDraft suggestNewSlave() const;
    void saveSlave(bool editing, SlaveDraft draft);
    void removeActiveSlave();
    bool switchSlave(int index);
    bool reorderSlaves(const std::vector<int>& order);

    int nextAutoAddress(std::string_view area, bool readable, int editIndex = -1) const;
    int savePoint(int editIndex, int pointIndex, int areaIndex, int typeIndex, bool readable, bool writable, int operationIndex);
    std::vector<int> unmappedPointIndices() const;
    AutoMappingResult autoMapPoints(std::optional<std::span<const int>> selection = std::nullopt);
    void removePoint(int index);
    int movePoint(int selectedIndex, int delta);
    void reorderPoints(const std::vector<int>& order);

  private:
    void updateDirty();

    int writeTimeout_ = 30;
    Json slaves_ = Json::array();
    Json savedSlaves_ = Json::array();
    int activeSlave_ = -1;
    Json devices_ = Json::array();
    Json devicePoints_ = Json::array();
    Json deviceStates_;
    std::map<std::string, std::string> deviceNames_;
    std::map<std::string, std::string> pointNames_;
    std::string pointsDevice_;
    bool loggedIn_ = false;
    bool running_ = false;
    bool loaded_ = false;
    bool dirty_ = false;
};

} // namespace modbus_server::gui
