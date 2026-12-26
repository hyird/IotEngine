#include <array>
#include <cstdio>
#include <functional>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"
#include "service/features/derived/derived.protocol.h"
#include "service/modules/protocol/config/write.internal.h"
#include "service/modules/protocol/derived/derived.service.h"
#include "service/modules/protocol/external_io/external_io.service.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/protocol/validation/validation.service.h"

namespace {

using service::protocol::ProtocolDerivedService;
using service::protocol::ProtocolValidationService;

constexpr std::string_view kPhysical = "00000000-0000-4000-8000-000000000001";
constexpr std::string_view kDerived = "00000000-0000-4000-8000-000000000002";
constexpr std::string_view kPoint = "00000000-0000-7000-8000-000000000003";

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

// 返回 16004/400 拒绝文案；接受时返回 std::nullopt。
template <typename T>
std::optional<std::string> outcome(const service::common::Result<T>& result) {
    if (result) {
        return std::nullopt;
    }
    const auto& error = result.error();
    require(error.code == 16004 && error.status == 400, "rejection used the wrong error code: " + std::to_string(error.code) + " " + error.message);
    return error.message;
}

struct ConfigCase {
    std::string protocol;
    std::string config;
    bool complete;
    std::optional<std::string> expected;
};

void check(const ConfigCase& item) {
    const auto& text = item.config;
    const auto config = ruvia::json_value::parse(text).value();
    const auto actual = outcome(
        ProtocolValidationService::validateConfig(service::collector::mqtt::reportPort(), item.protocol, config, item.complete)
    );
    require(actual == item.expected, item.protocol + (item.complete ? " create " : " patch ") + text + " => " + actual.value_or("accepted") + ", expected " + item.expected.value_or("accepted"));
}

std::string replaced(std::string text, std::string_view from, std::string_view to) {
    const auto position = text.find(from);
    require(position != std::string::npos, "fixture token missing: " + std::string(from));
    return text.replace(position, from.size(), to);
}

const std::optional<std::string> kAccepted;

// ---- 公共字段 ----
void testCommonFields() {
    const std::string base = R"({"storagePolicy":"report","responseMode":"M3","funcs":[]})";
    const std::string conversion = "原生点位不支持倍率和偏移，请使用派生值表达式";
    for (const auto& item : std::vector<ConfigCase>{
             { "SL651", base, true, kAccepted },
             { "SL651", "[]", true, "config 必须是对象" },
             { "SL651", R"({"registers":[{"scale":2}]})", false, conversion },
             { "SL651", R"({"areas":[{"offset":null}]})", false, conversion },
             { "SL651", R"({"areas":[{"offset":1,"offset":null}]})", false, conversion },
             { "SL651", R"({"points":[1,{"offset":1}]})", false, conversion },
             { "SL651", R"({"registers":5,"points":[1]})", false, kAccepted },
             { "SL651", R"({"storageInterval":5})", false, "配置不允许 storageInterval，请使用 storageIntervalSeconds" },
             { "SL651", R"({"storageInterval":null})", false, "配置不允许 storageInterval，请使用 storageIntervalSeconds" },
             { "SL651", R"({"storagePolicy":"daily"})", false, "配置的 storagePolicy 无效" },
             { "SL651", R"({"storagePolicy":5})", false, "配置的 storagePolicy 无效" },
             { "SL651", R"({"storagePolicy":null})", false, "配置的 storagePolicy 无效" },
             { "SL651", R"({"responseMode":"M3","funcs":[]})", true, "配置的 storagePolicy 不能为空" },
             { "SL651", R"({"responseMode":"M3"})", false, kAccepted },
             { "SL651", R"({"deviceParameters":[]})", false, "固有属性请在设备管理中配置" },
             { "SL651", R"({"deviceParameters":null})", false, "固有属性请在设备管理中配置" },
             { "SL651", R"({"parameters":"x"})", false, "固有属性定义须为数组" },
             { "SL651", R"({"parameters":[{"name":"a"}]})", false, "固有属性定义须为数组" },
             { "SL651", R"({"parameters":[{"name":"a","dataType":"INT"}]})", false, "固有属性类型无效" },
             { "SL651", R"({"parameters":[{"name":" a","dataType":"STRING"}]})", false, "固有属性名须唯一且为 1–100 字节，不能有首尾空格" },
             { "SL651", R"({"parameters":[{"name":"a","dataType":"STRING"},{"name":"a","dataType":"JSON"}]})", false, "固有属性名须唯一且为 1–100 字节，不能有首尾空格" },
             { "SL651", R"({"parameters":[{"name":"a","dataType":"STRING"}],"unknownField":{"kept":true}})", false, kAccepted },
             // 顶层重复键以最后一次出现为准；parameters 仍按整体公共契约解析，重复即无效。
             { "SL651", R"({"storagePolicy":"daily","storagePolicy":"report"})", false, kAccepted },
             { "SL651", R"({"storagePolicy":"report","storagePolicy":"daily"})", false, "配置的 storagePolicy 无效" },
             { "SL651", R"({"parameters":[],"parameters":[]})", false, "固有属性定义须为数组" },
         }) {
        check(item);
    }
}

// ---- 基础设置时间字段：全部协议同一规则 ----
void testTimingFields() {
    const std::string readInterval = "采集间隔 readInterval 须为 1-3600 秒整数";
    const std::string fastDuration = "写入后快读时长 commandFastReadDuration 须为 0-3600 秒整数";
    const std::string fastInterval = "快读间隔 commandFastReadInterval 须为 1-3600 秒整数";
    const std::string storageInterval = "存储间隔 storageIntervalSeconds 须为 0-86400 秒整数";
    for (const std::string protocol : { "SL651", "Modbus", "S7", "MC", "FINS", "DLT645", "MQTT", "ExternalIO" }) {
        // MC/FINS/DLT645 的 PATCH 也必须携带完整连接与点位，时间字段规则与其他协议相同。
        const bool industrial = protocol == "MC" || protocol == "FINS" || protocol == "DLT645";
        for (auto item : std::vector<ConfigCase>{
                 { protocol, R"({"storageIntervalSeconds":0})", false, kAccepted },
                 { protocol, R"({"storageIntervalSeconds":86400})", false, kAccepted },
                 { protocol, R"({"storageIntervalSeconds":36e2})", false, kAccepted },
                 { protocol, R"({"storageIntervalSeconds":86401})", false, storageInterval },
                 { protocol, R"({"storageIntervalSeconds":-1})", false, storageInterval },
                 { protocol, R"({"storageIntervalSeconds":1.5})", false, storageInterval },
                 { protocol, R"({"storageIntervalSeconds":1.0})", false, storageInterval },
                 { protocol, R"({"storageIntervalSeconds":"60"})", false, storageInterval },
                 { protocol, R"({"storageIntervalSeconds":null})", false, storageInterval },
                 { protocol, R"({"storageInterval":60,"storageIntervalSeconds":60})", false, "配置不允许 storageInterval，请使用 storageIntervalSeconds" },
                 { protocol, R"({"readInterval":1,"commandFastReadDuration":0,"commandFastReadInterval":1})", false, kAccepted },
                 { protocol, R"({"readInterval":3600,"commandFastReadDuration":3600,"commandFastReadInterval":3600})", false, kAccepted },
                 { protocol, R"({"readInterval":"10"})", false, kAccepted },
                 { protocol, R"({"readInterval":"\u0031\u0030"})", false, kAccepted },
                 { protocol, R"({"readInterval":true})", false, readInterval },
                 { protocol, R"({"readInterval":"000010"})", false, readInterval },
                 { protocol, R"({"readInterval":0,"readInterval":36e2})", false, kAccepted },
                 { protocol, R"({"readInterval":0})", false, readInterval },
                 { protocol, R"({"readInterval":3601})", false, readInterval },
                 { protocol, R"({"readInterval":1.5})", false, readInterval },
                 { protocol, R"({"readInterval":null})", false, readInterval },
                 { protocol, R"({"readInterval":"1e1"})", false, readInterval },
                 { protocol, R"({"readInterval":5,"readInterval":0})", false, readInterval },
                 { protocol, R"({"readInterval":0,"readInterval":5})", false, kAccepted },
                 { protocol, R"({"commandFastReadDuration":-1})", false, fastDuration },
                 { protocol, R"({"commandFastReadDuration":3601})", false, fastDuration },
                 { protocol, R"({"commandFastReadInterval":0})", false, fastInterval },
                 { protocol, R"({"commandFastReadInterval":3601})", false, fastInterval },
                 { protocol, R"({"commandFastReadInterval":null})", false, fastInterval },
             }) {
            if (industrial) {
                item.config.insert(1, R"("connection":{},"points":[],)");
            }
            check(item);
        }
    }
}

// ---- SL651 ----
void testSl651() {
    const std::string guide = R"({"position":"2019","encode":"BCD","length":3,"digits":1})";
    const std::string offset = R"({"positionMode":"OFFSET","encode":"BCD","digits":0,"length":1,"position":0})";
    const auto config = [](std::string_view function) {
        return R"({"storagePolicy":"report","responseMode":"M3","funcs":[)" + std::string(function) + "]}";
    };
    const auto withElement = [&](std::string_view element) {
        return config(R"({"funcCode":"E1","dir":"UP","elements":[)" + std::string(element) + "]}");
    };
    const std::string invalid = "SL651 配置无效";
    const std::string definition = "SL651 引导符、长度或小数位不符合数据定义";
    for (const auto& item : std::vector<ConfigCase>{
             { "SL651", withElement(guide), true, kAccepted },
             { "SL651", withElement(offset), true, kAccepted },
             { "SL651", R"({"storagePolicy":"report","funcs":[]})", true, invalid },
             { "SL651", R"({"storagePolicy":"report","responseMode":"M1"})", true, invalid },
             { "SL651", R"({"responseMode":"M9"})", false, invalid },
             { "SL651", R"({"responseMode":3})", false, invalid },
             { "SL651", R"({"funcs":{}})", false, invalid },
             { "SL651", R"({"funcs":[{"funcCode":5}]})", false, invalid },
             { "SL651", config(R"({"dir":"UP"})"), true, definition },
             { "SL651", config(R"({"funcCode":"E"})"), true, definition },
             { "SL651", config(R"({"funcCode":"G1"})"), true, definition },
             { "SL651", config(R"({"funcCode":"E1","dir":"LEFT"})"), true, definition },
             { "SL651", withElement(replaced(guide, R"("encode":"BCD")", R"("encode":"BIN")")), true, definition },
             { "SL651", withElement(replaced(guide, R"("encode":"BCD",)", "")), true, definition },
             { "SL651", withElement(replaced(guide, R"(,"digits":1)", "")), true, definition },
             { "SL651", withElement(replaced(guide, R"("digits":1)", R"("digits":8)")), true, definition },
             { "SL651", withElement(replaced(guide, R"("length":3)", R"("length":"3")")), true, definition },
             { "SL651", withElement(replaced(guide, R"("length":3)", R"("length":4)")), true, definition },
             { "SL651", withElement(replaced(guide, "2019", "ZZ19")), true, definition },
             { "SL651", withElement(replaced(guide, "2019", "FF19")), true, definition },
             { "SL651", withElement(R"({"position":"F0F0","encode":"HEX","length":5,"digits":0})"), true, kAccepted },
             { "SL651", withElement(R"({"position":"F0F0","encode":"HEX","length":6,"digits":0})"), true, definition },
             { "SL651", withElement(R"({"position":"2019","guideHex":"2019","encode":"BCD","length":3,"digits":1})"), true, definition },
             { "SL651", withElement(R"({"positionMode":"OFFSET","position":0,"byteOffset":0,"encode":"BCD","length":1,"digits":0})"), true, definition },
             { "SL651", withElement(R"({"positionMode":"RELATIVE","encode":"BCD","digits":0,"length":1})"), true, definition },
             { "SL651", withElement(replaced(offset, R"("position":0)", R"("position":1e3)")), true, kAccepted },
             { "SL651", withElement(replaced(offset, R"("position":0)", R"("position":8388607)")), true, kAccepted },
             { "SL651", withElement(replaced(replaced(offset, R"("position":0)", R"("position":8388607)"), R"("length":1)", R"("length":2)")), true, definition },
             { "SL651", withElement(replaced(offset, R"("position":0)", R"("position":-1)")), true, definition },
             { "SL651", withElement(replaced(offset, R"("position":0)", R"("position":0.5)")), true, definition },
             { "SL651", withElement(replaced(offset, R"("position":0)", R"("position":"1")")), true, definition },
             { "SL651", withElement(replaced(offset, R"("position":0)", R"("position":1e100)")), true, definition },
             { "SL651", withElement(replaced(offset, R"("position":0)", R"("position":null)")), true, invalid },
             { "SL651", withElement(replaced(offset, R"("length":1)", R"("length":0)")), true, definition },
             { "SL651", withElement(replaced(offset, R"("length":1)", R"("length":1.5)")), true, definition },
             { "SL651", withElement(replaced(offset, R"("encode":"BCD",)", "")), true, definition },
         }) {
        check(item);
    }
}

// ---- Modbus ----
void testModbus() {
    const std::string registerJson = R"({"id":"r1","name":"t","registerType":"HOLDING_REGISTER","dataType":"UINT16","address":0,"quantity":1})";
    const auto config = [](std::string_view extra, std::string_view entry) {
        return R"({"storagePolicy":"report","byteOrder":"BIG_ENDIAN",)" + std::string(extra) + R"("registers":[)" + std::string(entry) + "]}";
    };
    const auto withRegister = [&](std::string_view from, std::string_view to) {
        return config("", replaced(registerJson, from, to));
    };
    const std::string registerInvalid = "Modbus 寄存器配置无效";
    for (const auto& item : std::vector<ConfigCase>{
             { "Modbus", config("", registerJson), true, kAccepted },
             { "Modbus", R"({"readInterval":5})", false, kAccepted },
             { "Modbus", R"({"storagePolicy":"report","registers":[]})", true, "Modbus 配置的 byteOrder 无效" },
             { "Modbus", R"({"byteOrder":"MIDDLE"})", false, "Modbus 配置的 byteOrder 无效" },
             { "Modbus", R"({"byteOrder":1})", false, "Modbus 配置的 byteOrder 无效" },
             { "Modbus", R"({"storagePolicy":"report","byteOrder":"BIG_ENDIAN"})", true, "Modbus 配置的 registers 必须是数组" },
             { "Modbus", R"({"registers":{}})", false, "Modbus 配置的 registers 必须是数组" },
             { "Modbus", R"({"registers":null})", false, "Modbus 配置的 registers 必须是数组" },
             { "Modbus", R"({"registers":[{"name":5}]})", false, "Modbus 配置的 registers 必须是数组" },
             { "Modbus", R"({"registers":[{"writable":"yes"}]})", false, "Modbus 配置的 registers 必须是数组" },
             { "Modbus", R"({"packet":[]})", false, "Modbus 配置的 packet 必须是对象" },
             { "Modbus", R"({"packet":{"mergeGap":null}})", false, "Modbus 配置的 packet 必须是对象" },
             { "Modbus", R"({"packet":{"mergeGap":2001}})", false, "Modbus 配置的 packet.mergeGap 无效" },
             { "Modbus", R"({"packet":{"mergeGap":"5","maxQuantity":125}})", false, kAccepted },
             { "Modbus", R"({"packet":{"maxQuantity":126}})", false, "Modbus 配置的 packet.maxQuantity 无效" },
             { "Modbus", R"({"packet":{"maxQuantity":0}})", false, "Modbus 配置的 packet.maxQuantity 无效" },
             { "Modbus", R"({"pollInterval":1})", false, "Modbus 配置不允许 pollInterval，请使用 readInterval" },
             { "Modbus", R"({"pollInterval":null})", false, "Modbus 配置不允许 pollInterval，请使用 readInterval" },
             { "Modbus", withRegister(R"("id":"r1")", R"("id":"")"), true, registerInvalid },
             { "Modbus", withRegister(R"("id":"r1",)", ""), true, registerInvalid },
             { "Modbus", withRegister(R"("name":"t",)", ""), true, registerInvalid },
             { "Modbus", withRegister("HOLDING_REGISTER", "MEMORY"), true, registerInvalid },
             { "Modbus", withRegister("UINT16", "STRING"), true, registerInvalid },
             { "Modbus", withRegister(R"("address":0)", R"("address":65536)"), true, registerInvalid },
             { "Modbus", withRegister(R"("address":0)", R"("address":"0")"), true, registerInvalid },
             { "Modbus", withRegister(R"(,"quantity":1)", ""), true, registerInvalid },
             { "Modbus", withRegister(R"("quantity":1)", R"("quantity":5)"), true, registerInvalid },
             { "Modbus", withRegister(R"("quantity":1)", R"("quantity":1,"byteOrder":"MIDDLE")"), true, "Modbus 寄存器 byteOrder 无效" },
             { "Modbus", withRegister(R"("quantity":1)", R"("quantity":1,"decimals":9)"), true, "Modbus 寄存器 decimals 无效" },
             { "Modbus", withRegister(R"("quantity":1)", R"("quantity":1,"decimals":"-1")"), true, kAccepted },
             { "Modbus", withRegister(R"("quantity":1)", R"("quantity":1,"decimals":-2)"), true, "Modbus 寄存器 decimals 无效" },
         }) {
        check(item);
    }
}

// ---- S7 ----
void testS7() {
    const std::string area = R"({"id":"a1","name":"t","area":"DB","dbNumber":1,"start":0,"size":1})";
    const auto config = [](std::string_view extra, std::string_view entry) {
        return R"({"storagePolicy":"report","plcModel":"S7-1200",)" + std::string(extra) + R"("connection":{},"areas":[)" + std::string(entry) + "]}";
    };
    const auto withArea = [&](std::string_view from, std::string_view to) {
        return config("", replaced(area, from, to));
    };
    const std::string invalid = "S7 配置无效";
    const std::string areaInvalid = "S7 寄存器配置无效";
    for (const auto& item : std::vector<ConfigCase>{
             { "S7", config("", area), true, kAccepted },
             { "S7", R"({"readInterval":"5"})", false, kAccepted },
             { "S7", R"({"storagePolicy":"report","connection":{},"areas":[]})", true, invalid },
             { "S7", R"({"storagePolicy":"report","plcModel":"S7-300","areas":[]})", true, invalid },
             { "S7", R"({"storagePolicy":"report","plcModel":"S7-300","connection":{}})", true, invalid },
             { "S7", R"({"plcModel":"S7-999"})", false, invalid },
             { "S7", R"({"connection":"tcp"})", false, invalid },
             { "S7", R"({"areas":{}})", false, invalid },
             { "S7", R"({"connection":{"probeMode":"FAST"}})", false, invalid },
             { "S7", R"({"connection":{"handshakeTimeout":999}})", false, invalid },
             { "S7", R"({"connection":{"handshakeTimeout":30000.0000000000000001}})", false, invalid },
             { "S7", R"({"connection":{"handshakeTimeout":1000.5,"directProbeTimeout":3e4}})", false, kAccepted },
             { "S7", R"({"connection":{"directProbeTimeout":"2000"}})", false, invalid },
             { "S7", R"({"pollInterval":5})", false, "S7 配置不允许 pollInterval，请使用 readInterval" },
             { "S7", R"({"pollInterval":null})", false, "S7 配置不允许 pollInterval，请使用 readInterval" },
             { "S7", withArea(R"("id":"a1")", R"("id":"")"), true, areaInvalid },
             { "S7", withArea(R"("name":"t",)", ""), true, areaInvalid },
             { "S7", withArea(R"("area":"DB")", R"("area":"XX")"), true, areaInvalid },
             { "S7", withArea(R"("size":1)", R"("size":1,"dataType":"CHAR")"), true, areaInvalid },
             { "S7", withArea(R"("start":0,)", ""), true, areaInvalid },
             { "S7", withArea(R"("start":0)", R"("start":-1)"), true, areaInvalid },
             { "S7", withArea(R"("start":0)", R"("start":2147483648)"), true, areaInvalid },
             { "S7", withArea(R"("size":1)", R"("size":0)"), true, areaInvalid },
             { "S7", withArea(R"("size":1)", R"("size":1,"startBit":8)"), true, areaInvalid },
             { "S7", withArea(R"("size":1)", R"("size":1,"decimals":9)"), true, areaInvalid },
             { "S7", withArea(R"("dbNumber":1,)", ""), true, areaInvalid },
             { "S7", withArea(R"("dbNumber":1)", R"("dbNumber":0)"), true, areaInvalid },
             { "S7", config("", R"({"id":"a1","name":"t","area":"V","start":0,"size":1})"), true, kAccepted },
             { "S7", R"({"areas":[{"id":5}]})", false, invalid },
         }) {
        check(item);
    }
}

// ---- MC / FINS / DLT645 ----
std::string industrial(std::string_view connection, std::string_view point, std::string_view extra = {}) {
    return R"({"storagePolicy":"report",)" + std::string(extra) + R"("connection":)" + std::string(connection) + R"(,"points":[)" + std::string(point) + "]}";
}

std::string uuidPoint(std::string_view fields) {
    return R"({"id":")" + std::string(kPoint) + R"(","name":"p",)" + std::string(fields) + "}";
}

void testMc() {
    const std::string point = uuidPoint(R"("dataType":"INT16","area":"D","address":0)");
    const auto withPoint = [&](std::string_view from, std::string_view to) {
        return industrial("{}", replaced(point, from, to));
    };
    const std::string invalid = "协议连接或点位配置无效";
    const std::string readInterval = "采集间隔 readInterval 须为 1-3600 秒整数";
    const std::string connection = "MC/SLMP 连接参数无效";
    const std::string pointInvalid = "协议点位配置无效，请检查地址、类型、长度、唯一标识及写入认证";
    std::string many;
    for (int index = 0; index < 257; ++index) {
        char id[37];
        std::snprintf(id, sizeof(id), "00000000-0000-7000-8000-%012d", index);
        many += std::string(index ? "," : "") + R"({"id":")" + id + R"(","name":"p","dataType":"INT16","area":"D","address":0})";
    }
    for (const auto& item : std::vector<ConfigCase>{
             { "MC", industrial(R"({"frame":"3E"})", point, R"("readInterval":10,)"), true, kAccepted },
             { "MC", R"({"storagePolicy":"report","points":[]})", true, invalid },
             { "MC", R"({"readInterval":5})", false, invalid },
             { "MC", R"({"storagePolicy":"report","connection":{}})", true, invalid },
             { "MC", R"({"connection":"tcp","points":[]})", false, invalid },
             { "MC", R"({"connection":{},"points":{}})", false, invalid },
             { "MC", industrial("{}", point, R"("readInterval":0,)"), true, readInterval },
             { "MC", industrial("{}", point, R"("readInterval":"10",)"), true, kAccepted },
             { "MC", industrial("{}", point, R"("readInterval":1e1,)"), true, kAccepted },
             { "MC", industrial("{}", point, R"("readInterval":"1e1",)"), true, readInterval },
             { "MC", industrial("{}", point, R"("commandFastReadDuration":3601,)"), true, "写入后快读时长 commandFastReadDuration 须为 0-3600 秒整数" },
             { "MC", industrial("{}", point, R"("commandFastReadDuration":0,)"), true, kAccepted },
             { "MC", industrial("{}", point, R"("commandFastReadInterval":0,)"), true, "快读间隔 commandFastReadInterval 须为 1-3600 秒整数" },
             { "MC", industrial(R"({"frame":"5E"})", point), true, connection },
             { "MC", industrial(R"({"network":256})", point), true, connection },
             { "MC", industrial(R"({"network":"1"})", point), true, connection },
             { "MC", industrial(R"({"moduleIo":65536})", point), true, connection },
             { "MC", industrial(R"({"monitoringTimer":0})", point), true, connection },
             { "MC", industrial(R"({"network":null})", point), true, invalid },
             { "MC", withPoint(kPoint, "not-a-uuid"), true, pointInvalid },
             { "MC", industrial("{}", point + "," + point), true, pointInvalid },
             { "MC", withPoint(R"("name":"p")", R"("name":"")"), true, pointInvalid },
             { "MC", withPoint(R"("dataType":"INT16",)", ""), true, pointInvalid },
             { "MC", withPoint("INT16", "STRING"), true, pointInvalid },
             { "MC", withPoint(R"("area":"D")", R"("area":"D","unit":"123456789012345678901234567890123")"), true, pointInvalid },
             { "MC", withPoint(R"("area":"D",)", ""), true, pointInvalid },
             { "MC", withPoint(R"("area":"D")", R"("area":"CIO")"), true, pointInvalid },
             { "MC", withPoint(R"("area":"D")", R"("area":"D","byteOrder":"MIDDLE")"), true, pointInvalid },
             { "MC", withPoint(R"("area":"D")", R"("area":"D","decimals":9)"), true, pointInvalid },
             { "MC", withPoint(R"(,"address":0)", ""), true, pointInvalid },
             { "MC", withPoint(R"("address":0)", R"("address":16777215)"), true, kAccepted },
             { "MC", industrial("{}", uuidPoint(R"("dataType":"INT32","area":"D","address":16777215)")), true, pointInvalid },
             { "MC", industrial("{}", uuidPoint(R"("dataType":"BOOL","area":"D","address":0)")), true, pointInvalid },
             { "MC", industrial("{}", uuidPoint(R"("dataType":"INT16","area":"M","address":16777200)")), true, kAccepted },
             { "MC", industrial("{}", uuidPoint(R"("dataType":"INT16","area":"M","address":16777201)")), true, pointInvalid },
             { "MC", withPoint(R"("address":0)", R"("address":0,"writable":"yes")"), true, invalid },
             { "MC", industrial("{}", many), true, pointInvalid },
         }) {
        check(item);
    }
}

void testFins() {
    const std::string point = uuidPoint(R"("dataType":"INT16","area":"D","address":0)");
    const std::string route = "FINS 路由参数无效";
    const std::string pointInvalid = "协议点位配置无效，请检查地址、类型、长度、唯一标识及写入认证";
    for (const auto& item : std::vector<ConfigCase>{
             { "FINS", industrial(R"({"destinationNetwork":127,"sourceNode":254,"sourceUnit":255})", point), true, kAccepted },
             { "FINS", industrial(R"({"destinationNetwork":128})", point), true, route },
             { "FINS", industrial(R"({"sourceNode":255})", point), true, route },
             { "FINS", industrial(R"({"destinationUnit":256})", point), true, route },
             { "FINS", industrial("{}", uuidPoint(R"("dataType":"INT16","area":"M","address":0)")), true, pointInvalid },
             { "FINS", industrial("{}", uuidPoint(R"("dataType":"INT16","area":"D","address":65536)")), true, pointInvalid },
             { "FINS", industrial("{}", uuidPoint(R"("dataType":"INT32","area":"D","address":65535)")), true, pointInvalid },
             { "FINS", industrial("{}", uuidPoint(R"("dataType":"INT16","area":"D","address":0,"bit":1)")), true, pointInvalid },
             { "FINS", industrial("{}", uuidPoint(R"("dataType":"BOOL","area":"CIO","address":65535,"bit":15)")), true, kAccepted },
             { "FINS", industrial("{}", uuidPoint(R"("dataType":"BOOL","area":"CIO","address":0,"bit":16)")), true, pointInvalid },
             { "FINS", industrial("{}", uuidPoint(R"("dataType":"INT16","area":"D","address":0,"decimals":-2)")), true, pointInvalid },
             // 其他工业协议字段保持类型约束，但不按本协议取值规则校验。
             { "FINS", industrial(R"({"frame":5})", point), true, "协议连接或点位配置无效" },
             { "FINS", industrial(R"({"frame":"5E","version":"2010"})", point), true, kAccepted },
             { "FINS", industrial("{}", uuidPoint(R"("dataType":"INT16","area":"D","address":0,"identifier":5)")), true, "协议连接或点位配置无效" },
             { "MC", industrial(R"({"version":5})", uuidPoint(R"("dataType":"INT16","area":"D","address":0)")), true, "协议连接或点位配置无效" },
             { "MC", industrial(R"({"destinationNetwork":null})", uuidPoint(R"("dataType":"INT16","area":"D","address":0)")), true, "协议连接或点位配置无效" },
             { "MC", industrial("{}", uuidPoint(R"("dataType":"INT16","area":"D","address":0,"length":null)")), true, "协议连接或点位配置无效" },
         }) {
        check(item);
    }
}

void testDlt645() {
    const std::string point = uuidPoint(R"("dataType":"BCD","identifier":"00000000","length":4,"digits":2)");
    const auto withPoint = [&](std::string_view connection, std::string_view from, std::string_view to) {
        return industrial(connection, replaced(point, from, to));
    };
    const std::string connection = "DL/T645 版本或唤醒字节数无效";
    const std::string authentication = "DL/T645 写入认证字段必须为空或 8 位十六进制";
    const std::string pointInvalid = "协议点位配置无效，请检查地址、类型、长度、唯一标识及写入认证";
    const std::string writable = R"({"writePassword":"00000000","operatorCode":"00000000"})";
    for (const auto& item : std::vector<ConfigCase>{
             { "DLT645", industrial(R"({"version":"2007","wakeupBytes":4})", point, R"("readInterval":30,)"), true, kAccepted },
             { "DLT645", industrial(R"({"version":"2010"})", point), true, connection },
             { "DLT645", industrial(R"({"wakeupBytes":5})", point), true, connection },
             { "DLT645", industrial(R"({"writePassword":"123"})", point), true, authentication },
             { "DLT645", industrial(R"({"operatorCode":"ZZZZZZZZ"})", point), true, authentication },
             { "DLT645", industrial(R"({"writePassword":"","operatorCode":""})", point), true, kAccepted },
             { "DLT645", industrial(R"({"frame":"5E","destinationNetwork":999})", point), true, kAccepted },
             { "DLT645", industrial(R"({"network":null})", point), true, "协议连接或点位配置无效" },
             { "DLT645", withPoint("{}", R"("digits":2)", R"("digits":2,"bit":null)"), true, "协议连接或点位配置无效" },
             { "DLT645", withPoint("{}", R"("digits":2)", R"("digits":2,"area":"XX","address":"x")"), true, kAccepted },
             { "DLT645", withPoint("{}", R"("identifier":"00000000")", R"("identifier":"0000")"), true, pointInvalid },
             { "DLT645", withPoint(R"({"version":"1997"})", R"("identifier":"00000000")", R"("identifier":"0000")"), true, kAccepted },
             { "DLT645", withPoint("{}", R"("identifier":"00000000")", R"("identifier":"ZZZZZZZZ")"), true, pointInvalid },
             { "DLT645", withPoint("{}", R"("identifier":"00000000",)", ""), true, pointInvalid },
             { "DLT645", withPoint("{}", "BCD", "INT16"), true, pointInvalid },
             { "DLT645", withPoint("{}", R"("length":4)", R"("length":9)"), true, pointInvalid },
             { "DLT645", industrial("{}", replaced(replaced(point, "BCD", "HEX"), R"("length":4)", R"("length":200)")), true, kAccepted },
             { "DLT645", industrial("{}", replaced(replaced(point, "BCD", "HEX"), R"("length":4)", R"("length":201)")), true, pointInvalid },
             { "DLT645", withPoint("{}", R"(,"length":4)", ""), true, pointInvalid },
             { "DLT645", withPoint("{}", R"("digits":2)", R"("digits":9)"), true, pointInvalid },
             { "DLT645", withPoint("{}", R"("digits":2)", R"("digits":2,"writable":true)"), true, pointInvalid },
             { "DLT645", industrial(writable, replaced(replaced(point, "BCD", "HEX"), R"("length":4)", R"("length":38,"writable":true)")), true, kAccepted },
             { "DLT645", industrial(writable, replaced(replaced(point, "BCD", "HEX"), R"("length":4)", R"("length":39,"writable":true)")), true, pointInvalid },
             { "DLT645", industrial(R"({"version":"1997","writePassword":"00000000"})", replaced(replaced(replaced(point, "BCD", "HEX"), R"("identifier":"00000000")", R"("identifier":"0000")"), R"("length":4)", R"("length":44,"writable":true)")), true, kAccepted },
         }) {
        check(item);
    }
}

// ---- MQTT ----
void testMqtt() {
    const std::string point = R"({"id":")" + std::string(kPoint) + R"(","name":"温度","field":"temperature","dataType":"DOUBLE"})";
    const auto config = [&](std::string_view extra, std::string_view entry) {
        return R"({"identityProperty":"serial","parameters":[{"name":"serial","dataType":"STRING"}],"storagePolicy":"report","topic":"devices",)" + std::string(extra) + R"("points":[)" + std::string(entry) + "]}";
    };
    const auto withPoint = [&](std::string_view from, std::string_view to) {
        return config("", replaced(point, from, to));
    };
    const auto withTopic = [&](std::string_view topic) {
        return R"({"identityProperty":"serial","parameters":[{"name":"serial","dataType":"STRING"}],"storagePolicy":"report","topic":")" + std::string(topic) + R"(","points":[)" + point + "]}";
    };
    const std::string pointInvalid = "MQTT 点位名称、标识、JSON 字段或类型无效";
    for (const auto& item : std::vector<ConfigCase>{
             { "MQTT", config("", point), true, kAccepted },
             { "MQTT", R"({"qos":7,"topic":"a/#/b"})", false, kAccepted },
             { "MQTT", R"({"identityProperty":"serial","parameters":[{"name":"serial","dataType":"STRING"}],"storagePolicy":"report","points":[]})", true, "MQTT Topic 过滤器无效" },
             { "MQTT", withTopic("a/#/b"), true, "MQTT Topic 过滤器无效" },
             { "MQTT", config(R"("qos":0,)", point), true, "MQTT 订阅 QoS 必须是 1 或 2" },
             { "MQTT", config(R"("qos":2,)", point), true, kAccepted },
             { "MQTT", config(R"("qos":3,)", point), true, "MQTT 订阅 QoS 必须是 1 或 2" },
             { "MQTT", config(R"("qos":"1",)", point), true, "MQTT 配置字段类型无效" },
             { "MQTT", config(R"("payloadFormat":"xml",)", point), true, "MQTT 负载格式或设备识别方式无效" },
             { "MQTT", config(R"("identitySource":"header",)", point), true, "MQTT 负载格式或设备识别方式无效" },
             { "MQTT", config(R"("identitySource":"payload",)", point), true, "负载识别需要设备标识字段" },
             { "MQTT", config(R"("topicDeviceSegment":1025,)", point), true, "Topic 设备标识段号无效" },
             { "MQTT", config(R"("recordLength":-1,)", point), true, "二进制记录长度无效" },
             { "MQTT", config(R"("delimiter":"",)", point), true, "分隔符长度须为 1 到 8 字节" },
             { "MQTT", config(R"("timeFormat":"rfc",)", point), true, "时间格式无效" },
             { "MQTT", config(R"("payloadFormat":"text","recordsPath":"/a",)", replaced(point, "temperature", "1")), true, "记录路径仅用于 JSON" },
             { "MQTT", config(R"("commandTopic":"cmd/+",)", point), true, "MQTT 指令 Topic 无效" },
             { "MQTT", R"({"identityProperty":"serial","parameters":[{"name":"serial","dataType":"STRING"}],"storagePolicy":"report","topic":"devices"})", true, "MQTT 点位配置无效" },
             { "MQTT", withPoint(kPoint, "not-a-uuid"), true, pointInvalid },
             { "MQTT", withPoint("DOUBLE", "INT"), true, pointInvalid },
             { "MQTT", withPoint(R"("name":"温度")", R"("name":"")"), true, pointInvalid },
             { "MQTT", config("", point + "," + replaced(point, kPoint, "00000000-0000-7000-8000-000000000004")), true, pointInvalid },
             { "MQTT", config("", point + "," + replaced(replaced(point, kPoint, "00000000-0000-7000-8000-000000000004"), "temperature", "humidity")), true, "MQTT 点位名称重复" },
             { "MQTT", withPoint(R"("dataType":"DOUBLE")", R"("dataType":"DOUBLE","unit":"123456789012345678901234567890123")"), true, "MQTT 点位单位过长" },
             { "MQTT", withPoint(R"("dataType":"DOUBLE")", R"("dataType":"DOUBLE","writable":true)"), true, "可写 MQTT 点位需要指令 Topic" },
             { "MQTT", withPoint(R"("dataType":"DOUBLE")", R"("dataType":"DOUBLE","enumValues":[{"input":"a","output":"1"},{"input":"a","output":"2"}])"), true, "枚举原值、转换值须唯一且符合点位类型" },
             { "MQTT", config(R"("commandTopic":"cmd","commands":[],)", point), true, "控制消息最多 32 条，且不能与旧版单条控制配置同时使用" },
             { "MQTT", withTopic("devices/+"), true, "通配 Topic 需要从 Topic 或负载识别设备" },
             { "MQTT", replaced(withTopic("devices/+"), R"("topic":)", R"("identitySource":"topic","topic":)"), true, kAccepted },
             { "MQTT", config(R"("registers":[{"scale":1}],)", point), true, "原生点位不支持倍率和偏移，请使用派生值表达式" },
             { "MQTT", replaced(config("", point), R"("topic":"devices",)", R"("topic":"devices","topic":"devices",)"), true, "MQTT 配置字段类型无效" },
         }) {
        check(item);
    }

    // 第二条消息未指定设备字段，不能继承第一条的字段，也不能使用根配置的旧路径。
    const std::string reports = R"({
        "identityProperty":"serial","parameters":[{"name":"serial","dataType":"STRING"}],"storagePolicy":"report",
        "topic":"invalid/#/root","timeSource":"payload","points":[{"id":"00000000-0000-7000-8000-000000000003","name":"温度","dataType":"DOUBLE"}],
        "reports":[
            {"id":"00000000-0000-4000-8000-000000000001","name":"A","topic":"devices/a","identitySource":"payload","deviceCodeField":"/serial",
             "reportTemplate":"{\"temp\":\"$point:温度\"}","pointFields":[{"pointId":"00000000-0000-7000-8000-000000000003","field":"/temp"}]},
            {"id":"00000000-0000-4000-8000-000000000002","name":"B","topic":"devices/b","qos":1,
             "reportTemplate":"{\"serial\":\"$point:温度\"}","pointFields":[{"pointId":"00000000-0000-7000-8000-000000000003","field":"/serial"}]}
        ]})";
    check({ "MQTT", reports, true, kAccepted });
    check({ "MQTT", replaced(reports, R"("reports":)", R"("qos":0,"reports":)"), true, "MQTT 订阅 QoS 必须是 1 或 2" });
    check({ "MQTT", replaced(reports, R"("qos":1)", R"("qos":0)"), true, "MQTT 订阅 QoS 必须是 1 或 2" });
    check({ "MQTT", replaced(reports, R"("qos":1)", R"("qos":2)"), true, kAccepted });
    check({ "MQTT", replaced(reports, R"("qos":1)", R"("qos":3)"), true, "MQTT 订阅 QoS 必须是 1 或 2" });
}

// ---- 派生点 ----
std::string derivedConfig(std::string_view points, std::string_view extra = {}) {
    return R"({"registers":[{"id":")" + std::string(kPhysical) + R"("}],)" + std::string(extra) + R"("derivedPoints":[)" + std::string(points) + "]}";
}

std::string derivedPoint(std::string_view id = kDerived, std::string_view inputId = kPhysical) {
    return R"({"id":")" + std::string(id) + R"(","name":"d","kind":"expression","valueType":"number","expression":"p * 2","inputs":[{"alias":"p","pointId":")" + std::string(inputId) + R"("}]})";
}

void checkDerived(const std::string& config, const std::optional<std::string>& expected) {
    const auto value = ruvia::json_value::parse(config).value();
    const auto actual = outcome(ProtocolDerivedService::validateDerivedPoints(service::derived::pointPort(), value));
    require(actual == expected, "derived " + config + " => " + actual.value_or("accepted") + ", expected " + expected.value_or("accepted"));
}

void testDerivedPoints() {
    const auto point = derivedPoint();
    const auto with = [&](std::string_view from, std::string_view to) {
        return derivedConfig(replaced(point, from, to));
    };
    const std::string window = R"({"id":")" + std::string(kDerived) + R"(","name":"avg","kind":"average","valueType":"number","windowSeconds":60,"sourceAlias":"p","inputs":[{"alias":"p","pointId":")" + std::string(kPhysical) + R"("}]})";
    std::string tooMany, inputs;
    for (int index = 0; index < 33; ++index) {
        char id[37];
        std::snprintf(id, sizeof(id), "00000000-0000-4000-8000-%012d", index + 100);
        tooMany += (index ? "," : "") + derivedPoint(id);
    }
    for (int index = 0; index < 17; ++index) {
        inputs += std::string(index ? "," : "") + R"({"alias":"v)" + std::to_string(index) + R"(","pointId":")" + std::string(kPhysical) + R"("})";
    }
    {
        // 独立解析拥有输入，后续校验不依赖原文分配器。
        const auto acceptedText = derivedConfig(point);
        const auto accepted = ruvia::json_value::parse(acceptedText).value();
        const auto acceptedResult = ProtocolDerivedService::validateDerivedPoints(service::derived::pointPort(), accepted);
        require(acceptedResult && *acceptedResult, "configured derived points must be reported");
        const std::string emptyText = R"({"registers":[]})";
        const auto empty = ruvia::json_value::parse(emptyText).value();
        const auto emptyResult = ProtocolDerivedService::validateDerivedPoints(service::derived::pointPort(), empty);
        require(emptyResult && !*emptyResult, "configuration without derived points must not require edge support");
    }
    {
        const std::string deviceText = R"({"derivedPoints":[)" + derivedPoint(kDerived, kPoint) + "]}";
        const std::string protocolText = R"({"registers":[{"id":")" + std::string(kPhysical) + R"("}]})";
        const std::string ioText = R"({"points":[{"id":")" + std::string(kPoint) + R"("}]})";
        const auto device = ruvia::json_value::parse(deviceText).value();
        const std::array sources{ ruvia::json_value::parse(protocolText).value(), ruvia::json_value::parse(ioText).value() };
        const auto deviceResult = ProtocolDerivedService::validateDerivedPoints(service::derived::pointPort(), device, sources);
        require(deviceResult && *deviceResult, "device-level derived point must resolve an IO point from another source");
        const std::string conflictingText = R"({"points":[{"id":")" + std::string(kPhysical) + R"("}]})";
        const std::array conflictingSources{ ruvia::json_value::parse(protocolText).value(), ruvia::json_value::parse(conflictingText).value() };
        const auto conflict = outcome(ProtocolDerivedService::validateDerivedPoints(service::derived::pointPort(), device, conflictingSources));
        require(conflict == "不同采集来源的点位标识不能重复", "duplicate source ids must be rejected by protocol validation");
    }
    const std::vector<std::pair<std::string, std::optional<std::string>>> cases{
        { derivedConfig(window), kAccepted },
        { derivedConfig(replaced(point, R"("expression":"p * 2")", R"("expression":"p * 2","sourceAlias":"this alias is longer than thirty two bytes")")), kAccepted },
        { R"({"funcs":[{"dir":"UP","elements":[{"id":")" + std::string(kPhysical) + R"("}]}],"derivedPoints":[)" + derivedPoint() + "]}", kAccepted },
        { R"({"derivedPoints":{}})", "derivedPoints 必须是数组" },
        { R"({"derivedPoints":null})", "derivedPoints 必须是数组" },
        { R"({"derivedPoints":[1]})", "派生点最多 32 个" },
        { derivedConfig(tooMany), "派生点最多 32 个" },
        { with(R"("name":"d")", R"("name":5)"), "派生点字段无效" },
        { with(R"("name":"d")", R"("name":"d","visible":null)"), "派生点字段无效" },
        { with(R"("id":")" + std::string(kDerived) + R"(",)", ""), "派生点字段无效: id" },
        { with(kDerived, ""), "派生点字段无效: id" },
        { with(kDerived, "derived"), "派生点标识无效或重复" },
        { derivedConfig(point + "," + replaced(point, "p * 2", "p * 3")), "派生点标识无效或重复" },
        { with(R"("name":"d",)", ""), "派生点字段无效: name" },
        { with(R"("name":"d")", R"("name":"")"), "派生点字段无效: name" },
        { with(R"("name":"d")", R"("name":"d","unit":"123456789012345678901234567890123")"), "派生点字段无效: unit" },
        { with(R"("name":"d")", R"("name":"d","unitMode":"")"), "派生点字段无效: unitMode" },
        { with(R"("name":"d")", R"("name":"d","unitMode":"auto")"), "单位模式无效" },
        { with(R"("kind":"expression",)", ""), "派生点字段无效: kind" },
        { with(R"("kind":"expression")", R"("kind":"sum")"), "派生点计算类型无效" },
        { with(R"("valueType":"number",)", ""), "派生点字段无效: valueType" },
        { with(R"("valueType":"number")", R"("valueType":"text")"), "派生点结果类型无效" },
        { with(R"("valueType":"number")", R"("valueType":"number","dataType":"INT8")"), kAccepted },
        { with(R"("valueType":"number")", R"("valueType":"number","dataType":"UINT8","rounding":"truncate")"), kAccepted },
        { with(R"("valueType":"number")", R"("valueType":"number","dataType":"FLOAT64")"), kAccepted },
        { with(R"("valueType":"number")", R"("valueType":"number","dataType":"DOUBLE")"), "派生点数据类型无效" },
        { with(R"("valueType":"number")", R"("valueType":"number","dataType":"BOOL")"), "派生点数据类型与结果类型不一致" },
        { with(R"("valueType":"number")", R"("valueType":"boolean","dataType":"INT16")"), "派生点数据类型与结果类型不一致" },
        { with(R"("valueType":"number")", R"("valueType":"number","rounding":"round")"), "只有整数派生点可以设置四舍五入或截断" },
        { with(R"("valueType":"number")", R"("valueType":"number","dataType":"FLOAT32","rounding":"truncate")"), "只有整数派生点可以设置四舍五入或截断" },
        { with(R"("valueType":"number")", R"("valueType":"number","dataType":null)"), "派生点字段无效" },
        { with(R"("valueType":"number")", R"("valueType":"number","dataType":"INT16","rounding":"floor")"), "派生点整数处理方式无效" },
        { with(R"(,"expression":"p * 2")", ""), "派生点字段无效: expression" },
        { with(R"("name":"d")", R"("name":"d","windowSeconds":0)"), "派生点时间参数无效: windowSeconds" },
        { with(R"("name":"d")", R"("name":"d","maxAgeSeconds":86401)"), "派生点时间参数无效: maxAgeSeconds" },
        { derivedConfig(replaced(window, R"("windowSeconds":60,)", "")), "窗口派生点需要时间窗口和数值结果类型" },
        { derivedConfig(replaced(window, R"("valueType":"number")", R"("valueType":"boolean")")), "窗口派生点需要时间窗口和数值结果类型" },
        { derivedConfig(replaced(window, R"("sourceAlias":"p",)", "")), "派生点字段无效: sourceAlias" },
        { derivedConfig(replaced(window, R"("sourceAlias":"p")", R"("sourceAlias":"z")")), "窗口计算的输入点未绑定" },
        { with(R"(,"inputs":[{"alias":"p","pointId":")" + std::string(kPhysical) + R"("}])", ""), "派生点必须绑定输入点" },
        { with(R"([{"alias":"p","pointId":")" + std::string(kPhysical) + R"("}])", "[]"), "派生点必须绑定输入点" },
        { with(R"([{"alias":"p","pointId":")" + std::string(kPhysical) + R"("}])", "[" + inputs + "]"), "派生点输入绑定无效" },
        { with(R"("alias":"p",)", ""), "派生点字段无效: alias" },
        { with(R"("pointId":")" + std::string(kPhysical) + R"(")", R"("pointId":"x")"), "派生点输入绑定无效" },
        { with(R"("alias":"p")", R"("alias":"p + q")"), "派生点输入绑定无效" },
        { with(R"({"alias":"p","pointId":")" + std::string(kPhysical) + R"("})", R"({"alias":"p","pointId":")" + std::string(kPhysical) + R"("},{"alias":"p","pointId":")" + std::string(kPhysical) + R"("})"), "派生点输入绑定无效" },
        { with("p * 2", "p * q"), "公式包含未绑定变量: q" },
        { with(R"("name":"d")", R"("name":"d","unitMode":"conditional")"), "条件单位必须设置规则，固定单位不得保留条件" },
        { with(R"("name":"d")", R"("name":"d","unitRules":[{"condition":"p > 1","unit":"k"}])"), "条件单位必须设置规则，固定单位不得保留条件" },
        { with(R"("name":"d")", R"("name":"d","unitMode":"conditional","unitRules":[{"unit":"k"}])"), "派生点字段无效: condition" },
        { with(R"("name":"d")", R"("name":"d","unitMode":"conditional","unitRules":[{"condition":"q > 1"}])"), "单位条件包含未绑定变量: q" },
        { with(R"("name":"d")", R"("name":"d","unitMode":"conditional","unitRules":[{"condition":"p > 1","unit":"123456789012345678901234567890123"}])"), "派生点字段无效: unit" },
        { with(R"("name":"d")", R"("name":"d","unitMode":"conditional","unitRules":[{"condition":"p>1"},{"condition":"p>1"},{"condition":"p>1"},{"condition":"p>1"},{"condition":"p>1"},{"condition":"p>1"},{"condition":"p>1"},{"condition":"p>1"},{"condition":"p>1"}])"), "单位条件最多 8 条" },
        { derivedConfig(derivedPoint(kPhysical)), "派生点标识不能与采集点重复" },
        { derivedConfig(derivedPoint(kDerived, "00000000-0000-4000-8000-000000000099")), "派生点引用的采集点不存在或不是上行点" },
        { R"({"funcs":[{"dir":"DOWN","elements":[{"id":")" + std::string(kPhysical) + R"("}]}],"derivedPoints":[)" + derivedPoint() + "]}", "派生点引用的采集点不存在或不是上行点" },
        { derivedConfig(derivedPoint(kDerived, kPoint) + "," + derivedPoint(kPoint, kDerived)), "派生点存在循环依赖" },
        { derivedConfig(point, R"("pointVisibility":"hidden",)"), "点位显示设置必须是标识到布尔值的映射" },
        { derivedConfig(point, R"("pointVisibility":null,)"), "点位显示设置必须是标识到布尔值的映射" },
        { derivedConfig(point, R"("pointVisibility":{"x":true},)"), "点位显示设置必须是标识到布尔值的映射" },
        { derivedConfig(point, R"("pointVisibility":{")" + std::string(kPhysical) + R"(":1},)"), "点位显示设置必须是标识到布尔值的映射" },
        { derivedConfig(point, R"("pointVisibility":{")" + std::string(kPhysical) + R"(":false},)"), kAccepted },
        { derivedConfig(point, R"("pointVisibility":"hidden","pointVisibility":{},)"), kAccepted },
    };
    for (const auto& [config, expected] : cases) {
        checkDerived(config, expected);
    }
}

void testExternalIo() {
    const auto migrated = service::protocol::ProtocolExternalIoService::externalIoConfigJson(
        ruvia::json_value::parse(R"({"points":[],"vendor\"key":[null,{"value":1.234567890123456789e+30}],"unused":null})").value()
    );
    const auto model = migrated.get<std::string>("edgeNodeModel").take_value();
    const auto vendor = migrated.get<ruvia::json_value>("vendor\"key").take_value();
    const auto unused = migrated.get<ruvia::json_value>("unused").take_value();
    require(model && *model == service::protocol::kLegacyExternalIoModel, "legacy IO model not exposed");
    require(vendor && vendor->view() == R"([null,{"value":1.234567890123456789e+30}])" && unused && unused->is_null(), "legacy IO migration changed dynamic values");

    const std::string point = R"({"id":"00000000-0000-4000-8000-000000000001","name":"输入","kind":"DI","channel":"di0"})";
    check({ "ExternalIO", R"({"storagePolicy":"report","points":[]})", true, kAccepted });
    check({ "ExternalIO", R"({"storagePolicy":"report","points":[)" + point + "]}", true, kAccepted });
    check({ "ExternalIO", R"({"storagePolicy":"report"})", true, "外部 IO 点位配置无效" });
    check({ "ExternalIO", R"({"storagePolicy":"report","points":[)" + point + "," + point + "]}", true, "外部 IO 点位标识重复" });
    check({ "ExternalIO", R"({"storagePolicy":"report","points":[{"id":"not-a-uuid","name":"输入","kind":"DI","channel":"di0"}]})", true, "外部 IO 点位标识无效" });
    check({ "ExternalIO", R"({"storagePolicy":"report","points":[{"id":"00000000-0000-4000-8000-000000000001","name":"输入","kind":"AO","channel":"di0"}]})", true, "外部 IO 点位类型无效" });
    check({ "ExternalIO", R"({"storagePolicy":"report","points":[{"id":"00000000-0000-4000-8000-000000000001","name":"电流","kind":"AI","channel":"AI0","unit":"uA"}]})", true, kAccepted });
    check({ "ExternalIO", R"({"storagePolicy":"report","points":[{"id":"00000000-0000-4000-8000-000000000001","name":"电流","kind":"AI","channel":"AI0","unit":"mA"}]})", true, kAccepted });
    check({ "ExternalIO", R"({"storagePolicy":"report","points":[{"id":"00000000-0000-4000-8000-000000000001","name":"电流","kind":"AI","channel":"AI0","unit":"A"}]})", true, "AI 单位须为 mA 或旧版 uA，DI 和 DO 不设置单位" });
}

// ---- 请求模型 ----
void testCreateConfiguration() {
    using service::protocol::CreateProtocolBody;
    using service::protocol::internal::configurationForInsert;

    auto body = ruvia::parse_json<CreateProtocolBody>(R"({"protocol":"SL651","name":"test","config":{"storagePolicy":"report","responseMode":"M3","funcs":[]}})").value();
    const auto defaults = configurationForInsert(body);
    require(defaults.get<"enabled">() && defaults.is_null<"remark">(), "omitted create fields must enable the protocol and clear the remark");

    body.set<"enabled">(false).set<"remark">("assigned");
    const auto assigned = configurationForInsert(body);
    require(!assigned.get<"enabled">() && assigned.get<"remark">() == "assigned", "create lost assigned fields missing from the input");

    const auto legacy = configurationForInsert(ruvia::parse_json<CreateProtocolBody>(R"({"protocol":"ExternalIO","name":"io","enabled":null,"remark":"","config":{"storagePolicy":"report","points":[],"vendor":1.234567890123456789e+30}})").value());
    const auto config = ruvia::json_object_view::parse(legacy.get<"config">()).value();
    const auto vendor = config.get<ruvia::json_value>("vendor").take_value();
    require(legacy.get<"enabled">() && legacy.is_null<"remark">(), "null enabled and empty remark were not normalized");
    require(config.get<std::string>("edgeNodeModel").take_value() == service::protocol::kLegacyExternalIoModel && vendor && vendor->view() == "1.234567890123456789e+30", "insert lost the legacy IO model upgrade or changed vendor precision");

    const auto disabled = configurationForInsert(ruvia::parse_json<CreateProtocolBody>(R"({"protocol":"ExternalIO","name":"io","enabled":false,"remark":"keep","config":{"storagePolicy":"report","points":[]}})").value());
    require(!disabled.get<"enabled">() && disabled.get<"remark">() == "keep", "legacy IO upgrade overrode explicit create values");
}

void testUpdateBodyTypes() {
    for (const auto text : { R"({"name":5})", R"({"protocol":1})" }) {
        const auto parsed = ruvia::parse_json<service::protocol::UpdateProtocolBody>(text);
        require(!parsed.has_value(), "non-string update fields must not parse");
        require(parsed.error().code() == ruvia::model_parse_error::code_type::invalid_format, "non-string update fields lost their parse error");
    }
    const auto cleared = ruvia::parse_json<service::protocol::UpdateProtocolBody>(R"({"remark":null,"config":{"readInterval":5}})").value();
    require(cleared.is_null<"remark">() && cleared.get<"config">(), "update remark must be nullable and config kept as raw JSON");
}

} // namespace

int main() {
    try {
        testCommonFields();
        testTimingFields();
        testSl651();
        testModbus();
        testS7();
        testMc();
        testFins();
        testDlt645();
        testMqtt();
        testDerivedPoints();
        testExternalIo();
        testCreateConfiguration();
        testUpdateBodyTypes();
        std::cout << "protocol service tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "protocol service test failed: " << error.what() << '\n';
        return 1;
    }
}
