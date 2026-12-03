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
const std::string kDev1Upper = "10000000-0000-4000-8000-000000000001";
const std::string kDev1Mixed = "10000000-0000-4000-8000-00000000000A";
const std::string kDev1Lower = "10000000-0000-4000-8000-00000000000a";
const std::string kDev2 = "20000000-0000-4000-8000-000000000002";
const std::string kOp1 = "30000000-0000-4000-8000-000000000001";
const std::string kOp2 = "30000000-0000-4000-8000-000000000002";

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
    require(matchRegisterForSourceType("BCD_SIGNED", false) == std::pair{ 3, 8 }, "bcd_signed readonly");
    require(!matchRegisterForSourceType("", false).has_value(), "empty type");
    require(!matchRegisterForSourceType("UNKNOWN_XYZ", true).has_value(), "unknown type");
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
    // UTF-8 byte length > 64 rejected (22 Chinese chars = 66 bytes)
    std::string tooLongChinese;
    for (int i = 0; i < 22; ++i) {
        tooLongChinese += "测";
    }
    expectThrows([&] { vm.saveSlave(true, { tooLongChinese, "127.0.0.1", 502, 1 }); }, "reject >64-byte UTF-8 name");
    expectThrows([&] { vm.saveSlave(true, { "ok", "224.0.0.1", 502, 1 }); }, "reject multicast");
    expectThrows([&] { vm.saveSlave(true, { "ok", "255.255.255.255", 502, 1 }); }, "reject broadcast");
    expectThrows([&] { vm.saveSlave(true, { "ok", "0.1.2.3", 502, 1 }); }, "reject 0.x.x.x");
    expectThrows([&] { vm.saveSlave(true, { "ok", "01.2.3.4", 502, 1 }); }, "reject leading zero octet");
    expectThrows([&] { vm.saveSlave(true, { "ok", "127.0.0.1", 0, 1 }); }, "reject port 0");
    expectThrows([&] { vm.saveSlave(true, { "ok", "127.0.0.1", 65536, 1 }); }, "reject port 65536");
    expectThrows([&] { vm.saveSlave(true, { "ok", "127.0.0.1", 502, 0 }); }, "reject unit 0");
    expectThrows([&] { vm.saveSlave(true, { "ok", "127.0.0.1", 502, 248 }); }, "reject unit 248");

    // Valid edit to unit 247, then suggestNewSlave wraps cleanly to unit 1.
    vm.saveSlave(true, { "边缘站", "127.0.0.1", 1502, 247 });
    const auto wrapped = vm.suggestNewSlave();
    require(wrapped.port == 1502 && wrapped.unit == 1 && wrapped.address == "127.0.0.1", "suggestNewSlave wrap 247 -> 1");

    // Duplicate (address, port, unit) rejected
    expectThrows([&] { vm.saveSlave(false, { "dup", "127.0.0.1", 1502, 247 }); }, "reject duplicate slave");
    // Mixing wildcard 0.0.0.0 with specific IP on same port rejected
    expectThrows([&] { vm.saveSlave(false, { "wild", "0.0.0.0", 1502, 2 }); }, "reject wildcard/specific IP mix");

    // Valid wildcard on different port
    vm.saveSlave(false, { "wildcard", "0.0.0.0", 1503, 1 });
    require(vm.slaves().size() == 2 && vm.activeSlaveIndex() == 1, "added second slave");
    expectThrows([&] { vm.saveSlave(false, { "mix2", "10.0.0.1", 1503, 2 }); }, "reject specific IP on wildcard port");

    // Cannot delete last remaining slave
    vm.removeActiveSlave();
    require(vm.slaves().size() == 1 && vm.activeSlaveIndex() == 0, "removed slave");
    expectThrows([&] { vm.removeActiveSlave(); }, "cannot remove last slave");

    // 64 slave cap
    for (int i = 2; i <= 64; ++i) {
        vm.saveSlave(false, { "s" + std::to_string(i), "127.0.0.1", 1502, i });
    }
    require(vm.slaves().size() == 64, "64 slaves allowed");
    expectThrows([&] { vm.saveSlave(false, { "s65", "127.0.0.1", 1502, 65 }); }, "reject 65th slave");
}

void testPointsCommandsMoveAndReorder() {
    ModbusViewModel vm;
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
        testCatalogAndMixedCaseLookup();
        testSlaveValidationAndSuggestWrap();
        testPointsCommandsMoveAndReorder();
        testPointLimitsAndOverflow();
        std::cout << "PASS ModbusViewModel unit tests (helpers, catalog, slave limits, points, commands, move/reorder, 2048/4096 caps)\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL: " << error.what() << '\n';
        return 1;
    }
}
