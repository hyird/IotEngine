#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

#include "../modbus_server/winui/viewmodels/modbus_viewmodel.h"

using namespace modbus_server::gui;
using iotvpn::Json;

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename Fn>
void expectThrows(Fn&& fn, const char* message) {
    try {
        fn();
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error(message);
}

const std::string kDev1 = "10000000-0000-4000-8000-000000000001";
const std::string kDev1Mixed = "10000000-0000-4000-8000-00000000000A";
const std::string kDev1Lower = "10000000-0000-4000-8000-00000000000a";
const std::string kDev2 = "20000000-0000-4000-8000-000000000002";
const std::string kOp1 = "30000000-0000-4000-8000-000000000001";

Json catalogPoint(std::string_view id, std::string_view type) {
    return { { "id", id }, { "dataType", type }, { "operations", Json::array() } };
}

void testHelpers() {
    require(typeWidth("BOOL") == 1 && typeWidth("INT16") == 1 && typeWidth("UINT16") == 1, "1-word widths");
    require(typeWidth("INT32") == 2 && typeWidth("UINT32") == 2 && typeWidth("FLOAT32") == 2, "2-word widths");
    require(typeWidth("INT64") == 4 && typeWidth("UINT64") == 4 && typeWidth("FLOAT64") == 4, "4-word widths");
    require(isBitArea(0) && isBitArea(1) && !isBitArea(2) && !isBitArea(3), "bit areas");
    require(isWritableArea(0) && !isWritableArea(1) && isWritableArea(2) && !isWritableArea(3), "writable areas");
    require(areaIndexOf("coil") == 0 && areaIndexOf("discreteInput") == 1 && areaIndexOf("holding") == 2 && areaIndexOf("input") == 3 && areaIndexOf("unknown") == -1, "areaIndexOf");
    require(formatAddressRange(5, "UINT16") == "5" && formatAddressRange(5, "UINT32") == "5~6" && formatAddressRange(5, "FLOAT64") == "5~8", "formatAddressRange");
    require(toLowerAscii("AbC-123") == "abc-123", "toLowerAscii");

    require(matchRegisterForSourceType("bool", true) == std::pair{ 0, 0 }, "bool writable");
    require(matchRegisterForSourceType("bool", false) == std::pair{ 1, 0 }, "bool readonly");
    require(matchRegisterForSourceType("  float32 ", true) == std::pair{ 2, 5 }, "float32 writable");
    require(matchRegisterForSourceType(" USInt ", false) == std::pair{ 3, 2 }, "unsigned byte alias suggested as UINT16");
    require(!matchRegisterForSourceType("", false).has_value(), "empty type");
    require(!matchRegisterForSourceType("UNKNOWN_XYZ", true).has_value(), "unknown type");
}

void testLosslessDomains() {
    struct Case {
        std::string_view type;
        unsigned readable;
        unsigned writable;
    };

    const Case cases[]{
        { "BIT", 1U << 0, 1U << 0 },
        { "SINT", (1U << 1) | (1U << 3) | (1U << 5) | (1U << 6) | (1U << 8), 0 },
        { "BYTE", 0x1FE, 0 },
        { "INT16", (1U << 1) | (1U << 3) | (1U << 5) | (1U << 6) | (1U << 8), 1U << 1 },
        { "UINT16", 0x1FC, 1U << 2 },
        { "dint", (1U << 3) | (1U << 6) | (1U << 8), 1U << 3 },
        { "dword", (1U << 4) | (1U << 6) | (1U << 7) | (1U << 8), 1U << 4 },
        { " REAL ", (1U << 5) | (1U << 8), 1U << 5 },
        { "LINT", 1U << 6, 1U << 6 },
        { "LWORD", 1U << 7, 1U << 7 },
        { "LREAL", 1U << 8, 1U << 8 },
        { "DOUBLE", 1U << 8, 1U << 8 },
        { "NUMBER", 0, 0 },
        { "DECIMAL", 0, 0 },
        { "BCD", 0, 0 },
        { "BCD_SIGNED", 0, 0 },
        { "BCD16", 0, 0 },
        { "BCD32", 0, 0 },
        { "STRING", 0, 0 },
        { "", 0, 0 },
    };
    for (const auto& [type, readable, writable] : cases) {
        const auto source = catalogPoint("value", type);
        for (int i = 0; i < static_cast<int>(kTypes.size()); ++i) {
            require(isLosslessRegisterType(source, i) == ((readable & (1U << i)) != 0), "read domain mismatch");
            require(isLosslessWritableRegisterType(source, i) == ((writable & (1U << i)) != 0), "write domain mismatch");
        }
        const auto suggestion = matchRegisterForSourceType(type, false);
        require(suggestion ? isLosslessRegisterType(source, suggestion->second) : readable == 0, "suggestion must match validation");
    }
    require(!isLosslessRegisterType(Json::object(), 8), "missing type rejected");
    require(!isLosslessRegisterType({ { "dataType", 64 } }, 8), "non-string type rejected");

    ModbusViewModel vm;
    vm.saveSlave(false, { "127.0.0.1", 502, 1, kDev1 });
    vm.setDevicePoints(kDev1, Json::array({
                                  catalogPoint("double", "DOUBLE"),
                                  { { "id", "missing" }, { "operations", Json::array() } },
                                  { { "id", "float" }, { "dataType", "FLOAT32" }, { "operations", Json::array({ { { "id", "" } } }) } },
                              }));
    vm.markSaved();
    expectThrows([&] {
        vm.savePoint(-1, 0, 2, 5, true, false, -1);
    },
                 "reject FLOAT64 narrowing on add");
    expectThrows([&] {
        vm.savePoint(-1, 1, 2, 8, true, false, -1);
    },
                 "reject missing type on add");
    require(!vm.dirty() && vm.activePoints().empty(), "failed adds do not change configuration");
    vm.savePoint(-1, 2, 2, 8, true, false, -1);
    vm.markSaved();
    expectThrows([&] {
        vm.savePoint(0, 2, 2, 8, true, true, 0);
    },
                 "reject widening for writable point");
    require(!vm.dirty() && vm.activePoints()[0].at("writable") == false, "failed edit does not enable writes");
    vm.savePoint(0, 2, 2, 5, true, true, 0);
    require(vm.dirty() && vm.activePoints()[0].at("writable") == true, "equal domain enables writes");
}

void testBindingAndDirtyBaseline() {
    ModbusViewModel vm;
    vm.loadSettings({ { "writeTimeout", 46 }, { "slaves", Json::array() } });
    require(vm.activeSlaveIndex() == -1 && !vm.dirty(), "empty saved config has no selection or changes");
    expectThrows([&] {
        vm.saveSlave(false, vm.suggestNewSlave());
    },
                 "bind a device before adding a slave");
    auto draft = vm.suggestNewSlave();
    draft.deviceId = kDev1Mixed;
    vm.saveSlave(false, draft);
    require(vm.activeDeviceBinding().allows(kDev1Lower), "new slave binds device before maps");
    vm.removeActiveSlave();
    require(vm.activeSlaveIndex() == -1 && !vm.dirty(), "removing added slave restores empty baseline");

    auto legacy = makeDefaultSlave(1);
    legacy["points"] = Json::array({
        { { "deviceId", kDev1Mixed }, { "elementId", "first" }, { "area", "holding" }, { "type", "UINT16" }, { "address", 6 }, { "writable", false } },
        { { "deviceId", kDev1Lower }, { "elementId", "second" }, { "area", "holding" }, { "type", "UINT16" }, { "address", 7 }, { "writable", false } },
    });
    vm.loadSettings({ { "slaves", Json::array({ legacy }) } });
    require(vm.activeDeviceBinding().allows(kDev1Lower), "legacy UUIDs differing only in case bind one device");
    draft.deviceId = kDev1Lower;
    vm.saveSlave(true, draft);
    require(!vm.dirty() && !vm.activeSlave().contains("deviceId"), "unchanged legacy settings don't write an explicit binding");
    vm.setDevicePoints(kDev1Lower, Json::array({ catalogPoint("first", "UINT16") }));
    vm.savePoint(0, 0, 2, 2, true, false, -1);
    require(!vm.dirty() && vm.activePoints()[0].at("address") == 6, "unchanged legacy point preserves gaps and casing");

    legacy["points"][1]["deviceId"] = kDev2;
    vm.loadSettings({ { "slaves", Json::array({ legacy }) } });
    require(vm.activeDeviceBinding().mixed, "legacy points from different devices are mixed");
    expectThrows([&] {
        vm.savePoint(-1, 0, 2, 2, true, false, -1);
    },
                 "mixed slave rejects additional maps");
    vm.removePoint(1);
    require(vm.activeDeviceBinding().allows(kDev1Lower), "removing conflicting map restores inferred binding");
    draft.deviceId = kDev2;
    expectThrows([&] {
        vm.saveSlave(true, draft);
    },
                 "remaining map prevents rebinding");
    vm.removePoint(0);
    vm.saveSlave(true, draft);
    require(vm.activeDeviceBinding().allows(kDev2), "empty legacy slave can be rebound");
    vm.markSaved();
    vm.saveSlave(true, draft);
    vm.setDevicePoints(kDev2, Json::array({ catalogPoint("new", "UINT16") }));
    require(!vm.dirty(), "reapplying endpoint and refreshing catalog leave saved baseline clean");
    vm.savePoint(-1, 0, 2, 2, true, false, -1);
    require(vm.dirty(), "adding a map changes the saved config");
    vm.markSaved();
    vm.savePoint(0, 0, 2, 4, true, false, -1);
    require(vm.dirty(), "widening saved register type changes config");
    vm.savePoint(0, 0, 2, 2, true, false, -1);
    require(!vm.dirty(), "reverting register type restores saved config");
    draft.unit++;
    vm.saveSlave(true, draft);
    require(vm.dirty(), "editing endpoint changes config");
    draft.unit--;
    vm.saveSlave(true, draft);
    require(!vm.dirty(), "reverting endpoint restores saved config");
}

void testCatalogAndMixedCaseLookup() {
    ModbusViewModel vm;
    vm.setDevices(Json::array({
        { { "id", kDev1Mixed }, { "name", "一号水泵" }, { "device_code", "PUMP-01" } },
        { { "id", kDev2 }, { "name", "二号传感器" }, { "device_code", "SENS-02" } },
    }));
    vm.setDevicePoints(kDev1Mixed, Json::array({
        { { "id", "temp" }, { "name", "温度" }, { "dataType", "FLOAT32" }, { "readable", true }, { "operations", Json::array() } },
    }));
    require(vm.displayDeviceName(kDev1Lower) == "一号水泵", "case-insensitive device name lookup");
    require(vm.displayPointName(kDev1Lower, "temp") == "温度", "case-insensitive point name lookup");
    require(vm.displayPointName(kDev1Lower, "missing") == "missing", "fallback point name");
    require(vm.filterDevices("pump").size() == 1 && vm.filterDevices("pump")[0] == 0, "filterDevices case-insensitive");
    require(vm.filterDevices("sens-02").size() == 1 && vm.filterDevices("sens-02")[0] == 1, "filterDevices by code");

    // Replacing devices must clear stale device & point name caches.
    vm.setDevices(Json::array({
        { { "id", kDev2 }, { "name", "新设备" }, { "device_code", "NEW-02" } },
    }));
    require(vm.displayDeviceName(kDev1Lower) != "一号水泵", "setDevices must clear stale deviceNames_");
    require(vm.displayPointName(kDev1Lower, "temp") == "temp", "setDevices must clear stale pointNames_");
    require(vm.displayDeviceName(kDev2) == "新设备", "new device name present");

    vm.clearCatalog();
    require(vm.devices().empty() && vm.devicePoints().empty() && vm.pointsDevice().empty(), "clearCatalog");
}

void testSlaveValidationAndSuggestWrap() {
    ModbusViewModel vm;
    vm.saveSlave(false, { "127.0.0.1", 502, 1, kDev1 });
    expectThrows([&] { vm.saveSlave(true, { "224.0.0.1", 502, 1 }); }, "reject multicast");
    expectThrows([&] { vm.saveSlave(true, { "255.255.255.255", 502, 1 }); }, "reject broadcast");
    expectThrows([&] { vm.saveSlave(true, { "0.1.2.3", 502, 1 }); }, "reject 0.x.x.x");
    expectThrows([&] { vm.saveSlave(true, { "01.2.3.4", 502, 1 }); }, "reject leading zero octet");
    expectThrows([&] { vm.saveSlave(true, { "127.0.0.1", 0, 1 }); }, "reject port 0");
    expectThrows([&] { vm.saveSlave(true, { "127.0.0.1", 65536, 1 }); }, "reject port 65536");
    expectThrows([&] { vm.saveSlave(true, { "127.0.0.1", 502, 0 }); }, "reject unit 0");
    expectThrows([&] { vm.saveSlave(true, { "127.0.0.1", 502, 248 }); }, "reject unit 248");

    // Valid edit to unit 247, then suggestNewSlave wraps cleanly to unit 1.
    vm.saveSlave(true, { "127.0.0.1", 1502, 247, kDev1 });
    const auto wrapped = vm.suggestNewSlave();
    require(wrapped.port == 1502 && wrapped.unit == 1 && wrapped.address == "127.0.0.1", "suggestNewSlave wrap 247 -> 1");

    // Duplicate (address, port, unit) rejected
    expectThrows([&] {
        vm.saveSlave(false, { "127.0.0.1", 1502, 247, kDev1 });
    },
                 "reject duplicate slave");
    // Mixing wildcard 0.0.0.0 with specific IP on same port rejected
    expectThrows([&] {
        vm.saveSlave(false, { "0.0.0.0", 1502, 2, kDev1 });
    },
                 "reject wildcard/specific IP mix");

    // Valid wildcard on different port
    vm.saveSlave(false, { "0.0.0.0", 1503, 1, kDev1 });
    require(vm.slaves().size() == 2 && vm.activeSlaveIndex() == 1, "added second slave");
    expectThrows([&] {
        vm.saveSlave(false, { "10.0.0.1", 1503, 2, kDev1 });
    },
                 "reject specific IP on wildcard port");

    vm.removeActiveSlave();
    require(vm.slaves().size() == 1 && vm.activeSlaveIndex() == 0, "removed slave");
    vm.removeActiveSlave();
    require(vm.slaves().empty() && vm.activeSlaveIndex() == -1, "removed last slave");

    // 64 slave cap
    for (int i = 1; i <= 64; ++i) {
        vm.saveSlave(false, { "127.0.0.1", 1502, i, kDev1 });
    }
    require(vm.slaves().size() == 64, "64 slaves allowed");
    expectThrows([&] {
        vm.saveSlave(false, { "127.0.0.1", 1502, 65, kDev1 });
    },
                 "reject 65th slave");
}

void testAutomaticMappingsAndSlaveOrder() {
    ModbusViewModel vm;
    vm.saveSlave(false, { "127.0.0.1", 502, 1, kDev1 });
    vm.saveSlave(false, { "127.0.0.1", 502, 2, kDev2 });
    require(vm.switchSlave(0), "select first slave");
    auto command = catalogPoint("command", "UINT32");
    command["readable"] = false;
    command["operations"].push_back({ { "id", kOp1 } });
    auto setting = catalogPoint("setting", "UINT16");
    setting["operations"].push_back({ { "id", "" } });
    auto ambiguous = setting;
    ambiguous["id"] = "ambiguous";
    ambiguous["operations"].push_back({ { "id", kOp1 } });
    auto ambiguousCommand = ambiguous;
    ambiguousCommand["id"] = "ambiguousCommand";
    ambiguousCommand["readable"] = false;
    auto coil = setting;
    coil["id"] = "coil";
    coil["dataType"] = "BOOL";
    const auto catalog = Json::array({ catalogPoint("existing", "UINT16"), command, setting,
                                     catalogPoint("flag", "BOOL"), ambiguous, ambiguousCommand,
                                     catalogPoint("decimal", "BCD"), coil });
    vm.setDevicePoints(kDev1, catalog);
    vm.savePoint(-1, 0, 2, 2, true, false, -1);
    auto saved = vm.settings();
    saved["slaves"][0]["points"][0]["address"] = 12;
    vm.loadSettings(saved);

    const auto result = vm.autoMapPoints();
    const auto& mappings = vm.activePoints();
    require(result.added == 5 && result.skipped == 2 && vm.dirty(), "map supported points and report skipped ones");
    require(mappings.at(0) == saved.at("slaves").at(0).at("points").at(0), "preserve existing address and mapping");
    require(mappings.at(1).at("area") == "holding" && mappings.at(1).at("address") == 13 &&
            mappings.at(1).at("type") == "UINT16" && mappings.at(1).at("writable") == true, "map a writable word");
    require(mappings.at(2).at("area") == "discreteInput" && mappings.at(2).at("type") == "BOOL", "map a read-only bit");
    require(mappings.at(3).at("area") == "input" && mappings.at(3).at("writable") == false, "ambiguous operation stays read-only");
    require(mappings.at(4).at("area") == "coil" && mappings.at(4).at("address") == 0, "map a writable bit");
    require(mappings.at(5).at("address") == 14 && mappings.at(5).at("type") == "UINT32" &&
            mappings.at(5).at("mqttMessageId") == kOp1 && mappings.at(5).at("readable") == false, "command follows readable range");

    vm.markSaved();
    require(vm.autoMapPoints().added == 0 && !vm.dirty(), "repeating automatic mapping does not modify settings");
    const auto beforeReorder = vm.slaves();
    require(!vm.reorderSlaves({ 0, 1 }) && !vm.reorderSlaves({ 0, 0 }) && !vm.dirty(), "reject identity and duplicate permutations");
    require(vm.reorderSlaves({ 1, 0 }) && vm.activeSlaveIndex() == 1 && vm.dirty(), "reorder and keep the selected slave");
    require(vm.slaves().at(0) == beforeReorder.at(1) && vm.slaves().at(1) == beforeReorder.at(0), "keep full configuration of each slave");
    ModbusViewModel reloaded;
    reloaded.loadSettings(vm.settings());
    require(reloaded.slaves() == vm.slaves(), "persist the slave order");
    require(vm.switchSlave(0), "select the other slave");
    expectThrows([&] { vm.autoMapPoints(); }, "reject a catalog from a different slave");
}

void testPointsCommandsMoveAndReorder() {
    ModbusViewModel vm;
    vm.saveSlave(false, { "127.0.0.1", 502, 1, kDev1 });
    vm.setDevices(Json::array({
        { { "id", kDev1 }, { "name", "设备1" }, { "device_code", "D1" } },
        { { "id", kDev2 }, { "name", "设备2" }, { "device_code", "D2" } },
    }));
    vm.setDevicePoints(kDev1, Json::array({
        { { "id", "p1" }, { "name", "P1" }, { "dataType", "UINT16" }, { "readable", true }, { "operations", Json::array({ { { "id", "" }, { "name", "Write" } } }) } },
        { { "id", "p2" }, { "name", "P2" }, { "dataType", "UINT32" }, { "readable", true }, { "operations", Json::array() } },
        { { "id", "c1" }, { "name", "C1" }, { "dataType", "BOOL" }, { "readable", true }, { "operations", Json::array({ { { "id", "" }, { "name", "Write" } } }) } },
        { { "id", "cmd1" }, { "name", "CMD1" }, { "dataType", "UINT16" }, { "readable", false }, { "operations", Json::array({ { { "id", kOp1 }, { "name", "启动" } } }) } },
        { { "id", "cmd2" }, { "name", "CMD2" }, { "dataType", "UINT32" }, { "readable", false }, { "operations", Json::array({ { { "id", kOp1 }, { "name", "启动" } } }) } },
    }));

    // Add readable holding p1 (addr 0, width 1), p2 (addr 1..2, width 2), readable coil c1 (addr 0)
    require(vm.savePoint(-1, 0, 2, 2, true, true, 0) == 0, "add p1");
    require(vm.savePoint(-1, 1, 2, 4, true, false, -1) == 1, "add p2");
    require(vm.savePoint(-1, 2, 0, 0, true, true, 0) == 2, "add c1");
    // Add write-only commands cmd1 (addr 3) and cmd2 (addr 4..5)
    require(vm.savePoint(-1, 3, 2, 2, false, true, 0) == 3, "add cmd1");
    require(vm.savePoint(-1, 4, 2, 4, false, true, 0) == 4, "add cmd2");

    // Validation rejections
    expectThrows([&] { vm.savePoint(-1, 3, 2, 2, true, false, -1); }, "write-only point cannot be readable");
    expectThrows([&] { vm.savePoint(-1, 3, 2, 2, false, false, 0); }, "write-only must be writable");
    expectThrows([&] { vm.savePoint(-1, 3, 3, 2, false, true, 0); }, "write-only cannot use input area");
    expectThrows([&] { vm.savePoint(-1, 3, 2, 2, false, true, -1); }, "write-only requires valid operation");
    expectThrows([&] { vm.savePoint(-1, 0, 99, 2, true, false, -1); }, "invalid area index");
    expectThrows([&] { vm.savePoint(-1, 0, 2, 99, true, false, -1); }, "invalid type index");

    // Cross-device binding rejected on same slave
    vm.setDevicePoints(kDev2, Json::array({
        { { "id", "other" }, { "name", "Other" }, { "dataType", "UINT16" }, { "readable", true }, { "operations", Json::array() } },
    }));
    expectThrows([&] { vm.savePoint(-1, 0, 2, 2, true, false, -1); }, "reject second device on bound slave");

    // Verify addresses before move
    require(vm.activePoints()[0].at("address") == 0 && vm.activePoints()[1].at("address") == 1, "initial readable addresses");
    require(vm.activePoints()[3].at("address") == 3 && vm.activePoints()[4].at("address") == 4, "initial command addresses");

    // Move p2 ahead of p1 (same area=holding, same readable=true) -> p2 becomes addr 0..1, p1 becomes addr 2
    require(vm.movePoint(1, -1) == 0, "move p2 up");
    require(vm.activePoints()[0].at("elementId") == "p2" && vm.activePoints()[0].at("address") == 0, "p2 now at 0");
    require(vm.activePoints()[1].at("elementId") == "p1" && vm.activePoints()[1].at("address") == 2, "p1 now at 2");
    // Coil untouched
    require(vm.activePoints()[2].at("address") == 0, "coil address untouched");
    // Commands still at 3 and 4
    require(vm.activePoints()[3].at("address") == 3 && vm.activePoints()[4].at("address") == 4, "commands untouched");

    // Move across area boundary (p1 at index 1 holding <-> c1 at index 2 coil): should NOT corrupt addresses
    require(vm.movePoint(1, 1) == 2, "move p1 past coil");
    require(vm.activePoints()[1].at("elementId") == "c1" && vm.activePoints()[1].at("address") == 0, "c1 still at 0");
    require(vm.activePoints()[2].at("elementId") == "p1" && vm.activePoints()[2].at("address") == 2, "p1 still at 2");

    // Identity reorderPoints must be a no-op and not flip dirty_
    vm.markSaved();
    vm.reorderPoints({ 0, 1, 2, 3, 4 });
    require(!vm.dirty(), "identity reorderPoints must not mark dirty");

    // Reorder commands cmd2 before cmd1
    vm.reorderPoints({ 0, 1, 2, 4, 3 });
    require(vm.dirty(), "real reorderPoints marks dirty");
    require(vm.activePoints()[3].at("elementId") == "cmd2" && vm.activePoints()[3].at("address") == 3, "cmd2 now at 3..4");
    require(vm.activePoints()[4].at("elementId") == "cmd1" && vm.activePoints()[4].at("address") == 5, "cmd1 now at 5");
    vm.reorderPoints({ 0, 1, 2, 4, 3 });
    require(!vm.dirty(), "reversing reorder restores saved config");

    auto sparse = vm.settings();
    sparse["slaves"][0]["points"][1]["address"] = 10; // Coil area still has a legacy gap.
    sparse["slaves"][0]["points"][2]["address"] = 11;
    vm.loadSettings(sparse);
    require(vm.movePoint(1, 1) == 2 && vm.activePoints()[2].at("address") == 0 && vm.activePoints()[1].at("address") == 2 && vm.dirty(), "button movement across areas repacks addresses");
    vm.loadSettings(sparse);
    vm.reorderPoints({ 0, 3, 1, 2, 4 });
    require(vm.activePoints()[1].at("elementId") == "cmd1" && vm.activePoints()[1].at("address") == 3 && vm.activePoints()[2].at("address") == 0 && vm.activePoints()[3].at("address") == 2 && vm.dirty(), "dragging across access groups still repacks the areas and keeps readable addresses before commands");
}

void testPointLimitsAndOverflow() {
    ModbusViewModel vm;
    vm.setDevices(Json::array({ { { "id", kDev1 }, { "name", "D1" }, { "device_code", "D1" } } }));
    Json pts = Json::array();
    pts.push_back({ { "id", "pt" }, { "name", "PT" }, { "dataType", "UINT16" }, { "readable", true }, { "operations", Json::array() } });
    vm.setDevicePoints(kDev1, pts);

    // Seed 2048 points in slave 1 via loadSettings, verify 2049th is rejected.
    Json slave1 = makeDefaultSlave(1, "127.0.0.1", 502, 1);
    for (int i = 0; i < 2048; ++i) {
        slave1["points"].push_back({
            { "deviceId", kDev1 }, { "elementId", "e" + std::to_string(i) },
            { "area", "holding" }, { "address", i }, { "type", "UINT16" }, { "writable", false },
        });
    }
    Json slave2 = makeDefaultSlave(2, "127.0.0.1", 502, 2);
    for (int i = 0; i < 2048; ++i) {
        slave2["points"].push_back({
            { "deviceId", kDev1 }, { "elementId", "f" + std::to_string(i) },
            { "area", "holding" }, { "address", i }, { "type", "UINT16" }, { "writable", false },
        });
    }
    Json slave3 = makeDefaultSlave(3, "127.0.0.1", 502, 3);
    slave3["deviceId"] = kDev1;
    vm.loadSettings({ { "writeTimeout", 30 }, { "slaves", Json::array({ slave1, slave2, slave3 }) } });

    // Slave 1 at 2048 cap -> adding point throws
    expectThrows([&] { vm.savePoint(-1, 0, 2, 2, true, false, -1); }, "reject >2048 points on single slave");
    // Slave 3 empty, but total is already 4096 -> adding point throws
    require(vm.switchSlave(2), "switch to slave 3");
    expectThrows([&] { vm.savePoint(-1, 0, 2, 2, true, false, -1); }, "reject >4096 total points across slaves");
}

} // namespace

int main() {
    try {
        testHelpers();
        testLosslessDomains();
        testBindingAndDirtyBaseline();
        testCatalogAndMixedCaseLookup();
        testSlaveValidationAndSuggestWrap();
        testAutomaticMappingsAndSlaveOrder();
        testPointsCommandsMoveAndReorder();
        testPointLimitsAndOverflow();
        std::cout << "PASS ModbusViewModel unit tests\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL: " << error.what() << '\n';
        return 1;
    }
}
