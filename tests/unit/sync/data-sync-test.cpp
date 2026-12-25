#include <chrono>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "service/common/telemetry/frame.message.h"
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

service::collector::ElementDefinition element(std::string_view dataType, std::int64_t length = 0, std::int64_t digits = 0, std::string_view encoding = {}) {
    service::collector::ElementDefinition result;
    result.id = "point";
    result.name = "point";
    result.dataType = dataType;
    result.length = length;
    result.digits = digits;
    // 与配置解码一致：DL/T645 的编码即数据类型。
    result.encoding = encoding.empty() && (dataType == "BCD" || dataType == "BCD_SIGNED" || dataType == "HEX") ? dataType : encoding;
    result.size = dataType == "STRING" ? 8 : 0;
    result.writable = true;
    return result;
}

service::sync::TargetWrite write(std::string_view expression, const service::sync::SourceValue& source, const service::collector::ElementDefinition& target, service::sync::WriteLimits limits = {}) {
    const auto parsed = service::sync::ruleExpression(expression);
    return service::sync::targetValue(parsed, expression, source, target, limits);
}

std::string convert(std::string_view expression, const service::sync::SourceValue& source, std::string_view dataType) {
    return write(expression, source, element(dataType)).value;
}

void testSourceValues() {
    const auto sourceValue = [](std::string_view token) {
        auto frame = std::make_shared<service::message::telemetry::Frame>();
        frame->append(token);
        return service::sync::sourceValue({ std::move(frame), 0 });
    };
    require(sourceValue("2500")->text == "2500" && *sourceValue("2500")->number == 2500, "numeric sample was not parsed");
    require(sourceValue("2.50")->text == "2.5", "numeric text was not canonicalized");
    require(*sourceValue(R"("12.5")")->number == 12.5, "numeric string sample was not treated as a number");
    const auto positive = service::sync::sourceValueFromText(" \t+1.25e2 ");
    require(positive.number == 125 && positive.text == "125", "signed exponential sample lost its numeric value");
    for (const auto text : { "+", "12.5V", "inf", "NaN", "1e999" }) {
        const auto sample = service::sync::sourceValueFromText(text);
        require(!sample.number && sample.text == text, "invalid numeric sample was not preserved as text");
    }
    require(!sourceValue(R"("RUN")")->number && sourceValue(R"("RUN")")->text == "RUN", "text sample lost its value");
    require(sourceValue(R"("a\"b")")->text == "a\"b", "escaped text sample kept its JSON form");
    require(sourceValue("true")->text == "1" && *sourceValue("true")->number == 1 && sourceValue("false")->text == "0", "boolean sample was not mapped to 0/1");
    require(!sourceValue("null"), "null value must not be a sample");
    require(!sourceValue(R"({"raw":7})") && !sourceValue("[7]"), "structured value became a scalar command");
}

void testDeadband() {
    using service::sync::changedBeyondDeadband;
    using service::sync::sourceValueFromText;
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

void testLatestSource() {
    using service::sync::sourceValueFromText;
    service::sync::SourceQueue values;
    const auto sample = [&](std::string_view value, const std::string& id) {
        values.compare(sourceValueFromText(value), id, 5);
    };

    values.confirm("20", 5);
    sample("40", "rise");
    sample("25", "return");
    require(!values.pending(), "return to the deadband left an obsolete write queued");

    sample("40", "rise");
    auto attempt = values.take();
    sample("22", "return");
    values.confirm(std::move(attempt.source.text), 5);
    require(values.pending(), "return during submission was lost against the previous baseline");
    attempt = values.take();
    require(attempt.source.text == "22" && attempt.frameId == "return", "recovery used the wrong sample");

    // 锁内实际基线是 25，22 不写；随后到达的 29 也在 25 的死区内。
    sample("29", "next");
    values.confirm("25", 5);
    require(!values.pending(), "skipped candidate replaced the locked baseline");

    sample("40", "failed");
    attempt = values.take();
    sample("26", "recovery");
    values.retry(std::move(attempt));
    require(values.pending(), "database failure lost the recovery sample");
    attempt = values.take();
    require(attempt.frameId == "recovery", "failed submission overwrote a newer sample");
    values.retry(std::move(attempt));
    sample("25", "after-failure");
    require(values.pending(), "unknown commit outcome reused the old baseline");
    attempt = values.take();
    values.retry(std::move(attempt));
    require(values.take().frameId == "after-failure", "retry without a newer sample lost the source frame");

    values.confirm("25", 5);
    sample("40", "before-lock");
    values.forget();
    sample("25", "waiting-for-lock");
    require(values.pending() && values.take().frameId == "waiting-for-lock", "a return during lock acquisition bypassed the database baseline");
}

void testRecordedSource() {
    using service::sync::sourceValueFromText;
    service::sync::SourceQueue values;
    const auto sample = [&](std::string_view text, const std::string& frame) {
        values.compare(sourceValueFromText(text), frame, 5);
    };
    require(!values.recorded(""), "an empty string was mistaken for an existing snapshot");
    sample("20", "start");
    auto first = values.take();
    values.confirm(std::move(first.source.text), 5);
    sample("23", "inside");
    require(!values.pending() && values.recorded("23") && !values.recorded("20"), "deadband replaced the snapshot with the command baseline");
    sample("26", "outside");
    sample("26.0", "duplicate");
    auto pending = values.take();
    require(pending.frameId == "outside", "an equal pending sample replaced its idempotency key");
    sample("26", "in-flight");
    require(!values.pending() && values.recorded("26"), "an equal in-flight sample queued a second submission");
    values.retry(std::move(pending));
    sample("+26", "backoff");
    pending = values.take();
    require(pending.frameId == "outside", "retry lost the original source frame");
    sample("20", "return");
    values.confirm(std::move(pending.source.text), 5);
    require(values.recorded("20") && values.pending() && values.take().frameId == "return", "a later confirmation erased the return snapshot");
}

void testSubmissionWindow() {
    using namespace std::chrono_literals;
    using service::sync::Rule;
    using Window = service::sync::SubmissionWindow;
    const Rule first{ "a", "source", "in", "busy", "one" };
    const Rule sibling{ "b", "source", "in", "busy", "two" };
    const Rule independent{ "c", "source", "in", "free", "one" };
    const Rule newcomer{ "d", "source", "in", "new", "one" };
    Window::Slot a{ first }, b{ sibling }, c{ independent }, d{ newcomer };
    Window window;
    const Window::Time now{};
    window.update(b, true, now);
    window.update(a, true, now);
    window.update(c, true, now);
    require(window.take(now).rule == &first, "same-target submission order changed");
    require(window.take(now).rule == &independent, "a busy sibling prevented an independent submission");
    window.update(d, true, now + 1ms);
    require(!window.take(now + 1ms).rule, "waiting transactions were not counted against capacity");
    window.finish(c, true, false, now + 2ms);
    require(window.take(now + 2ms).rule == &newcomer, "a hot rule starved a new target while another lock was held");
    window.finish(a, true, true, now + 3ms);
    require(window.take(now + 3ms).rule == &independent, "one retry blocked an independent ready rule");
    window.finish(c, false, false, now + 4ms);
    const auto delayed = window.take(now + 4ms);
    require(!delayed.rule && delayed.deadline && *delayed.deadline > now + 4ms, "a sibling bypassed the target's delayed head");
    window.update(a, true, now + 5ms);
    require(window.take(now + 5ms).deadline == delayed.deadline, "an update moved the retry deadline");
    require(window.take(*delayed.deadline).rule == &first, "a retry missed its own deadline");
    window.finish(a, true, true, *delayed.deadline);
    window.update(a, false, *delayed.deadline);
    require(window.take(*delayed.deadline).rule == &sibling, "removing a delayed rule left the target reserved");
    window.finish(b, false, false, *delayed.deadline);
    window.finish(d, false, false, *delayed.deadline);
    require(!window.take(*delayed.deadline).deadline, "an idle window retained a retry timer");
}

void testConversion() {
    using service::sync::sourceValueFromText;
    require(convert("x", sourceValueFromText("12.5"), "DOUBLE") == "12.5", "identity formula changed a double");
    require(convert("x", sourceValueFromText("0.1"), "LREAL") == "0.1", "LREAL was not written unchanged");
    require(convert("x * 2 + 1", sourceValueFromText("20"), "UINT16") == "41", "formula result was not written");
    require(convert("x / 3", sourceValueFromText("10"), "INT16") == "3", "integer target was not rounded");
    require(convert("x * -1", sourceValueFromText("2.5"), "INT32") == "-3", "negative half did not round away from zero");
    require(convert("x", sourceValueFromText("127.4"), "INT8") == "127", "INT8 maximum rejected");
    require(convert("x", sourceValueFromText("255"), "BYTE") == "255", "BYTE alias rejected");
    require(convert("x", sourceValueFromText("65535"), "WORD") == "65535", "WORD alias rejected");
    require(convert("x", sourceValueFromText("4294967295"), "DWORD") == "4294967295", "DWORD alias rejected");
    require(convert("x", sourceValueFromText("-9007199254740992"), "INT64") == "-9007199254740992", "INT64 lost precision");
    require(convert("x > 10", sourceValueFromText("11"), "BOOL") == "1", "boolean target was not 1");
    require(convert("x", sourceValueFromText("0"), "BOOL") == "0", "boolean target was not 0");
    require(convert("x", sourceValueFromText("-0.5"), "BOOL") == "1", "non-zero was not written as true");
    require(convert("x", sourceValueFromText("true"), "BOOL") == "1", "boolean source was not mapped");
    require(convert("x * 0.1", sourceValueFromText("2500"), "FLOAT32") == "250", "float target was not formatted");
    require(convert("x", sourceValueFromText("0.1"), "FLOAT") == "0.1", "float narrowing changed the shortest text");
    require(convert("x", sourceValueFromText("1.5"), "REAL") == "1.5", "REAL was not treated as float");
    require(convert("x", sourceValueFromText("-0"), "DOUBLE") == "0", "negative zero leaked into a command");
    require(convert("x", sourceValueFromText("RUN"), "STRING") == "RUN", "text identity was not written to a string point");
    require(convert("x * 2", sourceValueFromText("21"), "STRING") == "42", "number was not written as string text");
    require(convert("x", sourceValueFromText("4294967295"), "UINT32") == "4294967295", "uint32 maximum rejected");

    // DL/T645 BCD：值为工程值，按点位小数位四舍五入，并能被下发编码器按长度打包。
    const auto bcd = element("BCD", 4, 2);
    const auto bcdValue = write("x / 3", sourceValueFromText("100"), bcd).value;
    require(bcdValue == "33.33", "BCD value was not rounded to point digits");
    require(service::collector::command::encodeDlt645Bcd(bcdValue, 4, 2, false) == 0x3333, "BCD value was not encodable");
    require(write("x", sourceValueFromText("0.004"), bcd).value == "0.00", "BCD zero was not padded to digits");
    require(write("x", sourceValueFromText("999999.99"), bcd).value == "999999.99", "BCD maximum rejected");
    require(write("x", sourceValueFromText("12"), element("BCD", 2, 0)).value == "12", "integer BCD changed");
    const auto signedBcd = element("BCD_SIGNED", 2, 1);
    const auto negative = write("x", sourceValueFromText("-12.34"), signedBcd).value;
    require(negative == "-12.3", "signed BCD was not rounded");
    require(service::collector::command::encodeDlt645Bcd(negative, 2, 1, true) == 0x8123, "signed BCD was not encodable");
    require(write("x", sourceValueFromText("799.9"), signedBcd).value == "799.9", "signed BCD maximum rejected");
    require(write("x", sourceValueFromText("-0.01"), signedBcd).value == "0.0", "signed BCD negative zero kept its sign");
    require(rejected([&] {
                return write("x", sourceValueFromText("-1"), bcd);
            }).find("负数") != std::string::npos,
            "negative unsigned BCD accepted");
    require(!rejected([&] {
                 return write("x", sourceValueFromText("1000000"), bcd);
             }).empty(),
            "BCD overflow accepted");
    require(!rejected([&] {
                 return write("x", sourceValueFromText("999999.996"), bcd);
             }).empty(),
            "BCD rounding overflow accepted");
    require(!rejected([&] {
                 return write("x", sourceValueFromText("800"), signedBcd);
             }).empty(),
            "signed BCD sign bit overflow accepted");

    // HEX：非负整数按点位字节长度输出定宽大写十六进制。
    require(write("x", sourceValueFromText("255"), element("HEX", 2)).value == "00FF", "HEX was not padded to point length");
    require(write("x", sourceValueFromText("4095.6"), element("HEX", 2)).value == "1000", "HEX value was not rounded");
    require(!rejected([&] {
                 return write("x", sourceValueFromText("65536"), element("HEX", 2));
             }).empty(),
            "HEX overflow accepted");
    require(!rejected([&] {
                 return write("x", sourceValueFromText("-1"), element("HEX", 2));
             }).empty(),
            "negative HEX accepted");

    // SL651 要素编码：BCD 按小数位、HEX 按长度。
    require(write("x", sourceValueFromText("-1.25"), element("", 3, 2, "BCD")).value == "-1.25", "SL651 signed BCD rejected");
    require(write("x", sourceValueFromText("26"), element("", 1, 0, "HEX")).value == "1A", "SL651 HEX not formatted");
    require(!rejected([&] {
                 return write("x", sourceValueFromText("10000"), element("", 2, 0, "BCD"));
             }).empty(),
            "SL651 BCD overflow accepted");

    require(rejected([] {
                return convert("x", sourceValueFromText("70000"), "UINT16");
            }).find("UINT16") != std::string::npos,
            "uint16 overflow accepted");
    require(!rejected([] {
                 return convert("x", sourceValueFromText("-1"), "UINT8");
             }).empty(),
            "unsigned underflow accepted");
    require(!rejected([] {
                 return convert("x", sourceValueFromText("128"), "INT8");
             }).empty(),
            "INT8 overflow accepted");
    require(!rejected([] {
                 return convert("x", sourceValueFromText("1e39"), "FLOAT32");
             }).empty(),
            "float overflow accepted");
    require(!rejected([] {
                 return convert("x", sourceValueFromText("123456789"), "STRING");
             }).empty(),
            "string longer than the point size accepted");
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

// 上下限在类型转换前截断：边界值不算限幅，截断后再做类型范围检查。
void testLimits() {
    using service::sync::sourceValueFromText;
    const service::sync::WriteLimits limits{ .lower = 0.0, .upper = 100.0 };
    const auto above = write("x * 2", sourceValueFromText("60"), element("DOUBLE"), limits);
    require(above.value == "100" && above.clamped, "value above the upper limit was not clamped");
    const auto below = write("x", sourceValueFromText("-5"), element("UINT16"), limits);
    require(below.value == "0" && below.clamped, "value below the lower limit was not clamped before type checks");
    const auto edge = write("x", sourceValueFromText("100"), element("DOUBLE"), limits);
    require(edge.value == "100" && !edge.clamped, "value equal to the limit was reported as clamped");
    const auto inside = write("x", sourceValueFromText("12.6"), element("INT16"), limits);
    require(inside.value == "13" && !inside.clamped, "value inside the limits changed");
    const auto lowerOnly = write("x", sourceValueFromText("-3"), element("INT16"), { .lower = -1.0 });
    require(lowerOnly.value == "-1" && lowerOnly.clamped, "lower-only limit was ignored");
    const auto upperOnly = write("x", sourceValueFromText("1e9"), element("DOUBLE"), { .upper = 5.5 });
    require(upperOnly.value == "5.5" && upperOnly.clamped, "upper-only limit was ignored");
    const auto unlimited = write("x", sourceValueFromText("1e9"), element("DOUBLE"));
    require(unlimited.value == "1e+09" && !unlimited.clamped, "missing limits changed the value");
    const auto clampedBcd = write("x", sourceValueFromText("-7"), element("BCD", 2, 1), { .lower = 0.5 });
    require(clampedBcd.value == "0.5" && clampedBcd.clamped, "BCD sign check ran before clamping");
    require(!rejected([] {
                 return write("x", sourceValueFromText("70000"), element("UINT16"), { .upper = 80000.0 });
             }).empty(),
            "type range was not checked after clamping");
    const auto text = write("x", sourceValueFromText("RUN"), element("STRING"), limits);
    require(text.value == "RUN" && !text.clamped, "limits were applied to text");
}

// 同步规则由平台计算，可使用全部函数；定义域错误本次不写并给出原因。
void testExtendedFunctions() {
    using service::sync::sourceValueFromText;
    require(convert("dec2bcd(x)", sourceValueFromText("1234"), "UINT16") == "4660", "dec2bcd result changed");
    require(convert("round(scale(x, 4, 20, 0, 100), 1)", sourceValueFromText("12.34"), "DOUBLE") == "52.1", "scale/round result changed");
    require(convert("bit(x, 3) + shl(bitand(x, 3), 4)", sourceValueFromText("11"), "INT16") == "49", "bit operations result changed");
    require(rejected([] {
                return write("bcd2dec(x)", sourceValueFromText("26"), element("INT16"));
            }).starts_with("公式计算失败："),
            "BCD domain error must fail the write with its reason");
    require(rejected([] {
                return write("ln(x)", sourceValueFromText("0"), element("DOUBLE"));
            }).starts_with("公式计算失败："),
            "logarithm domain error must fail the write with its reason");
}

void testIdentity() {
    using service::sync::idempotencyKey;
    const auto key = idempotencyKey("rule", "1", "message");
    require(ruvia::uuid::try_parse(key).has_value(), "idempotency key is not a UUID");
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
        testDeadband();
        testLatestSource();
        testRecordedSource();
        testSubmissionWindow();
        testConversion();
        testLimits();
        testIdentity();
        testExtendedFunctions();
        testCycles();
        std::cout << "data sync rules passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
