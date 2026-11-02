#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include "service/features/sync/sync.types.h"
#include "service/modules/sync/sync.types.h"

namespace {

void require(bool value, const char* reason) {
    if (!value) {
        throw std::runtime_error(reason);
    }
}

std::string rejected(auto operation) {
    try {
        (void)operation();
    } catch (const std::invalid_argument& error) {
        return error.what();
    }
    throw std::runtime_error("invalid data sync input accepted");
}

std::string convert(std::string_view expression, const service::sync::SourceValue& source, std::string_view dataType) {
    const auto parsed = service::sync::ruleExpression(expression);
    return service::sync::targetValue(parsed, expression, source, dataType);
}

void testSourceValues() {
    using service::sync::sourceValue;
    const auto values = R"json({"values":{
        "number":{"value":2500,"unit":"kPa"},
        "fraction":{"value":2.50},
        "text":{"value":"12.5"},
        "word":{"value":"RUN"},
        "flag":{"value":true},
        "stale":{"value":null,"quality":"stale"},
        "scalar":7
    }})json";
    require(sourceValue(values, "number")->text == "2500" && *sourceValue(values, "number")->number == 2500, "numeric sample was not parsed");
    require(sourceValue(values, "fraction")->text == "2.5", "numeric text was not canonicalized");
    require(*sourceValue(values, "text")->number == 12.5, "numeric string sample was not treated as a number");
    require(!sourceValue(values, "word")->number && sourceValue(values, "word")->text == "RUN", "text sample lost its value");
    require(sourceValue(values, "flag")->text == "1" && *sourceValue(values, "flag")->number == 1, "boolean sample was not mapped to 1");
    require(!sourceValue(values, "stale"), "null value must not be a sample");
    require(!sourceValue(values, "missing"), "absent point must not be a sample");
    require(sourceValue(values, "scalar")->text == "7", "bare scalar point was not read");
    require(!sourceValue(R"({"values":{}})", "number"), "empty values produced a sample");
}

void testOrderingAndDeadband() {
    using service::sync::changedBeyondDeadband;
    using service::sync::newerThan;
    using service::sync::ProcessedSample;
    using service::sync::sourceValueFromText;
    require(newerThan({}, 1, "a"), "first sample must be processed");
    const ProcessedSample processed{ 1000, "00000000-0000-7000-8000-000000000005" };
    require(!newerThan(processed, 999, "00000000-0000-7000-8000-000000000009"), "late sample was not skipped");
    require(!newerThan(processed, 1000, "00000000-0000-7000-8000-000000000005"), "replayed sample was not skipped");
    require(!newerThan(processed, 1000, "00000000-0000-7000-8000-000000000004"), "same-time older message was not skipped");
    require(newerThan(processed, 1000, "00000000-0000-7000-8000-000000000006"), "same-time newer message was skipped");
    require(newerThan(processed, 1001, "00000000-0000-7000-8000-000000000001"), "newer sample was skipped");

    require(changedBeyondDeadband(std::nullopt, sourceValueFromText("5"), 10), "first value must establish the baseline");
    require(!changedBeyondDeadband(std::string("10"), sourceValueFromText("10"), 0), "unchanged value triggered a write");
    require(changedBeyondDeadband(std::string("10"), sourceValueFromText("10.001"), 0), "zero deadband must react to any change");
    require(!changedBeyondDeadband(std::string("10"), sourceValueFromText("10.5"), 0.5), "change equal to deadband triggered a write");
    require(!changedBeyondDeadband(std::string("10"), sourceValueFromText("9.6"), 0.5), "change inside deadband triggered a write");
    require(changedBeyondDeadband(std::string("10"), sourceValueFromText("10.6"), 0.5), "change beyond deadband was ignored");
    require(changedBeyondDeadband(std::string("RUN"), sourceValueFromText("STOP"), 100), "text change was ignored");
    require(!changedBeyondDeadband(std::string("RUN"), sourceValueFromText("RUN"), 0), "unchanged text triggered a write");
    require(changedBeyondDeadband(std::string("RUN"), sourceValueFromText("1"), 100), "text to number change was ignored");
}

void testConversion() {
    using service::sync::sourceValueFromText;
    require(convert("x", sourceValueFromText("12.5"), "DOUBLE") == "12.5", "identity formula changed a double");
    require(convert("x * 2 + 1", sourceValueFromText("20"), "UINT16") == "41", "formula result was not written");
    require(convert("x / 3", sourceValueFromText("10"), "INT16") == "3", "integer target was not rounded");
    require(convert("x * -1", sourceValueFromText("2.5"), "INT32") == "-3", "negative half did not round away from zero");
    require(convert("x > 10", sourceValueFromText("11"), "BOOL") == "1", "boolean target was not 1");
    require(convert("x", sourceValueFromText("0"), "BOOL") == "0", "boolean target was not 0");
    require(convert("x", sourceValueFromText("true"), "BOOL") == "1", "boolean source was not mapped");
    require(convert("x * 0.1", sourceValueFromText("2500"), "FLOAT32") == "250", "float target was not formatted");
    require(convert("x", sourceValueFromText("-0"), "DOUBLE") == "0", "negative zero leaked into a command");
    require(convert("x", sourceValueFromText("RUN"), "STRING") == "RUN", "text identity was not written to a string point");
    require(convert("x", sourceValueFromText("4294967295"), "UINT32") == "4294967295", "uint32 maximum rejected");
    require(convert("round(x)", sourceValueFromText("12.4"), "BCD") == "12", "unknown numeric target type was not written as decimal");

    require(rejected([] {
                return convert("x", sourceValueFromText("70000"), "UINT16");
            }).find("UINT16") != std::string::npos,
            "uint16 overflow accepted");
    require(!rejected([] {
                 return convert("x", sourceValueFromText("-1"), "UINT8");
             }).empty(),
            "unsigned underflow accepted");
    require(!rejected([] {
                 return convert("x / (x - 1)", sourceValueFromText("1"), "DOUBLE");
             }).empty(),
            "division by zero accepted");
    require(!rejected([] {
                 return convert("x * 2", sourceValueFromText("RUN"), "STRING");
             }).empty(),
            "text source accepted by a numeric formula");
    require(!rejected([] {
                 return convert("x", sourceValueFromText("RUN"), "UINT16");
             }).empty(),
            "text written to a numeric point");
    require(!rejected([] {
                 return service::sync::ruleExpression("x + y");
             }).empty(),
            "second variable accepted");
    require(!rejected([] {
                 return service::sync::ruleExpression("42");
             }).empty(),
            "formula without x accepted");
    require(!rejected([] {
                 return service::sync::ruleExpression("x +");
             }).empty(),
            "malformed formula accepted");
}

void testIdentity() {
    using service::sync::idempotencyKey;
    const auto key = idempotencyKey("rule", "1", "message");
    require(service::common::isUuid(key), "idempotency key is not a UUID");
    require(key == idempotencyKey("rule", "1", "message"), "idempotency key is not deterministic");
    require(key != idempotencyKey("rule", "2", "message"), "rule revision did not change the key");
    require(key != idempotencyKey("rule", "1", "other"), "source message did not change the key");
    require(key != idempotencyKey("other", "1", "message"), "rule did not change the key");
    require(service::sync::commandActor("rule") == "data-sync:rule", "command actor changed");
}

void testCycles() {
    using service::sync::SyncPropagationGraph;
    SyncPropagationGraph graph;
    // A.p → B.q（已有规则），B 的派生点 B.d 依赖 B.q。
    graph.ruleTargets[{ "A", "p" }].push_back({ "B", "q" });
    graph.derivedDependents[{ "B", "q" }].push_back({ "B", "d" });
    // 新规则 B.q → A.p 会回到起点。
    require(graph.reaches({ "A", "p" }, { "B", "q" }), "direct cycle was not detected");
    // 新规则 B.d → A.p：A.p 写入 → B.q → B.d，成环。
    require(graph.reaches({ "A", "p" }, { "B", "d" }), "cycle through a derived point was not detected");
    // 新规则 B.q → C.r 不成环。
    require(!graph.reaches({ "C", "r" }, { "B", "q" }), "acyclic rule was rejected");
    // 同设备点位之间的规则：A.x → A.y 不成环。
    require(!graph.reaches({ "A", "y" }, { "A", "x" }), "same-device rule was rejected");
    graph.ruleTargets[{ "C", "r" }].push_back({ "C", "s" });
    graph.ruleTargets[{ "C", "s" }].push_back({ "B", "q" });
    // 长链：B.d → C.r → C.s → B.q → B.d。
    require(graph.reaches({ "C", "r" }, { "B", "d" }), "multi-hop cycle was not detected");
}

} // namespace

int main() {
    try {
        testSourceValues();
        testOrderingAndDeadband();
        testConversion();
        testIdentity();
        testCycles();
        std::cout << "data sync rules passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
