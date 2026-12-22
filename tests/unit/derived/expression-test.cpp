#include <cmath>
#include <cstdint>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <numbers>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "service/utils/expression.h"

namespace {
using service::utils::Expression;

void require(bool value, const std::string& reason) {
    if (!value) {
        throw std::runtime_error(reason);
    }
}

double evaluate(std::string_view text, const std::map<std::string, double, std::less<>>& inputs = {}) {
    const auto resolve = [&inputs](std::string_view name) {
        return inputs.at(std::string(name));
    };
    return Expression(text).evaluate(resolve);
}

void equal(std::string_view text, double expected, const std::map<std::string, double, std::less<>>& inputs = {}) {
    const auto actual = evaluate(text, inputs);
    require(actual == expected, std::string(text) + " = " + std::to_string(actual) + ", expected " + std::to_string(expected));
}

void near(std::string_view text, double expected) {
    const auto actual = evaluate(text);
    require(std::abs(actual - expected) <= 1e-12 * (std::max)(1.0, std::abs(expected)), std::string(text) + " = " + std::to_string(actual) + ", expected " + std::to_string(expected));
}

void domain(std::string_view text, std::string_view reason) {
    try {
        (void)evaluate(text);
    } catch (const std::domain_error& error) {
        require(std::string_view(error.what()).find(reason) != std::string_view::npos, std::string(text) + " failed with: " + error.what());
        return;
    }
    throw std::runtime_error(std::string(text) + " must be a domain error");
}

void invalid(std::string_view text) {
    try {
        (void)Expression(text);
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error(std::string(text) + " must be rejected by the parser");
}

void level(std::string_view text, unsigned expected, std::vector<std::string_view> above = {}) {
    const Expression expression(text);
    require(expression.requiredFunctionLevel() == expected, std::string(text) + " has level " + std::to_string(expression.requiredFunctionLevel()));
    require(expression.functionsAbove(Expression::kBasicFunctionLevel) == above, std::string(text) + " lists the wrong functions above level 1");
    require(expression.functionsAbove(expression.requiredFunctionLevel()).empty(), std::string(text) + " lists functions within its own level");
}

void basicSemantics() {
    equal("2 + 3 * 4 == 14 && !false", 1);
    equal("if(x > 10, x * 2, 1 / 0)", 24, { { "x", 12 } });
    equal("x < 0 || 1 / 0", 1, { { "x", -1 } });
    equal("x > 0 && 1 / 0", 0, { { "x", -1 } });
    equal("min(3, -2) + max(3, -2) + abs(-4) + sqrt(9)", 8);
    equal("round(2.5) + round(-2.5)", 0);
    equal("-x + +x", 0, { { "x", 3 } });
    equal("7 % 4", 3);
    equal("1 +\n 2", 3);
    domain("1 / 0", "除数");
    domain("1 % 0", "除数");
    domain("sqrt(-1)", "开平方");
    domain("1e308 * 10", "溢出");
    try {
        const auto nonFinite = [](std::string_view) {
            return std::nan("");
        };
        (void)Expression("x").evaluate(nonFinite);
        throw std::runtime_error("a non-finite input must be rejected");
    } catch (const std::domain_error& error) {
        require(std::string_view(error.what()).find("有限") != std::string_view::npos, "non-finite input reason changed");
    }
    invalid("");
    invalid(std::string(513, '1'));
    invalid("1 +");
    invalid("unknown(1)");
    invalid("pi(1)");
    invalid("true(1)");
}

void mathFunctions() {
    near("pi", std::numbers::pi);
    equal("pow(2, 10)", 1024);
    equal("pow(-2, 3)", -8);
    equal("pow(4, 0.5)", 2);
    equal("pow(0, 0)", 1);
    domain("pow(-8, 1 / 3)", "非整数次幂");
    domain("pow(0, -1)", "0 的负数次幂");
    domain("pow(10, 400)", "溢出");
    near("exp(1)", std::numbers::e);
    equal("exp(0)", 1);
    domain("exp(1000)", "溢出");
    equal("ln(1)", 0);
    near("ln(exp(2))", 2);
    domain("ln(0)", "大于 0");
    domain("ln(-1)", "大于 0");
    equal("log10(1000)", 3);
    domain("log10(0)", "大于 0");
    equal("floor(-2.5)", -3);
    equal("ceil(-2.5)", -2);
    equal("trunc(-2.7)", -2);
    equal("trunc(2.7)", 2);
    equal("sign(-3) + sign(0) * 10 + sign(0.1) * 100", 99);
    equal("round(3.14159, 2)", 3.14);
    equal("round(-2.5, 0)", -3);
    equal("round(1234.5678, 1)", 1234.6);
    equal("round(2.5, 15)", 2.5);
    equal("round(1e300, 3)", 1e300);
    domain("round(1, 16)", "0 到 15");
    domain("round(1, -1)", "0 到 15");
    domain("round(1, 1.5)", "0 到 15");
    invalid("round()");
    invalid("round(1, 2, 3)");
    invalid("pow(1)");
}

void trigonometry() {
    equal("sin(0)", 0);
    near("sin(pi / 2)", 1);
    near("cos(pi)", -1);
    near("tan(pi / 4)", 1);
    near("asin(1)", std::numbers::pi / 2);
    near("acos(-1)", std::numbers::pi);
    near("atan(1)", std::numbers::pi / 4);
    near("atan2(1, -1)", 3 * std::numbers::pi / 4);
    equal("atan2(0, 0)", 0);
    domain("asin(1.5)", "-1 到 1");
    domain("acos(-1.01)", "-1 到 1");
    invalid("atan2(1)");
}

void engineering() {
    equal("clamp(5, 0, 10)", 5);
    equal("clamp(-5, 0, 10)", 0);
    equal("clamp(15, 0, 10)", 10);
    equal("clamp(3, 3, 3)", 3);
    domain("clamp(5, 10, 0)", "下限不能大于上限");
    equal("scale(12, 4, 20, 0, 100)", 50);
    equal("scale(4, 4, 20, 0, 100)", 0);
    equal("scale(24, 4, 20, 0, 100)", 125);
    equal("scale(0, 4, 20, 0, 100)", -25);
    equal("scale(5, 0, 10, 100, 0)", 50);
    domain("scale(5, 1, 1, 0, 10)", "不能相等");
    domain("scale(1e308, -1e308, 1, 0, 1e308)", "溢出");
    equal("between(5, 0, 10)", 1);
    equal("between(0, 0, 10) + between(10, 0, 10)", 2);
    equal("between(11, 0, 10)", 0);
    equal("between(5, 10, 0)", 0);
    invalid("scale(1, 2, 3, 4)");
    invalid("scale(1, 2, 3, 4, 5, 6)");
    invalid("clamp(1, 2)");
}

void bits() {
    equal("bit(5, 0)", 1);
    equal("bit(5, 1)", 0);
    equal("bit(5, 2)", 1);
    equal("bit(9007199254740991, 52)", 1);
    domain("bit(5, 53)", "0 到 52");
    domain("bit(-1, 0)", "0 到 2^53-1");
    domain("bit(1.5, 0)", "0 到 2^53-1");
    domain("bit(9007199254740992, 0)", "0 到 2^53-1");
    equal("bitand(12, 10)", 8);
    equal("bitor(12, 10)", 14);
    equal("bitxor(12, 10)", 6);
    equal("bitxor(9007199254740991, 1)", 9007199254740990);
    domain("bitand(-1, 1)", "bitand");
    domain("bitor(1, 0.5)", "bitor");
    domain("bitxor(1, 9007199254740992)", "bitxor");
    equal("shl(1, 4)", 16);
    equal("shl(1, 52)", 4503599627370496);
    equal("shl(0, 100)", 0);
    equal("shl(4503599627370495, 1)", 9007199254740990);
    domain("shl(1, 53)", "超过 2^53-1");
    domain("shl(4503599627370496, 1)", "超过 2^53-1");
    domain("shl(1, -1)", "0 到 2^53-1");
    equal("shr(256, 4)", 16);
    equal("shr(7, 1)", 3);
    equal("shr(9007199254740991, 53)", 0);
    equal("shr(9007199254740991, 9007199254740991)", 0);
    domain("shr(1.5, 1)", "0 到 2^53-1");
    invalid("bit(1)");
}

void bcdValues() {
    equal("bcd2dec(4660)", 1234); // 0x1234
    equal("bcd2dec(153)", 99);    // 0x99
    equal("bcd2dec(0)", 0);
    domain("bcd2dec(26)", "0 到 9"); // 0x1A
    domain("bcd2dec(-1)", "0 到 2^53-1");
    domain("bcd2dec(1.5)", "0 到 2^53-1");
    equal("dec2bcd(1234)", 4660);
    equal("dec2bcd(99)", 153);
    equal("dec2bcd(0)", 0);
    equal("bcd2dec(dec2bcd(19999999999999))", 19999999999999);
    domain("dec2bcd(20000000000000)", "超过 2^53-1");
    domain("dec2bcd(-1)", "0 到 2^53-1");
    domain("dec2bcd(12.5)", "0 到 2^53-1");
}

void levels() {
    level("1", 1);
    level("if(x > 1, min(x, 2), max(abs(x), sqrt(x))) + round(x) + true - false", 1);
    level("round(x, 2)", 2, { "round(a, n)" });
    level("round(x) + round(x, 1) + pi + pow(x, 2) + pow(x, 3)", 2, { "round(a, n)", "pi", "pow" });
    for (const auto* text : { "pow(x, 2)", "exp(x)", "ln(x)", "log10(x)", "floor(x)", "ceil(x)", "trunc(x)", "sign(x)", "sin(x)", "cos(x)", "tan(x)", "asin(x)", "acos(x)", "atan(x)", "atan2(x, 1)", "clamp(x, 0, 1)", "scale(x, 0, 1, 0, 1)", "between(x, 0, 1)", "bit(x, 1)", "bitand(x, 1)", "bitor(x, 1)", "bitxor(x, 1)", "shl(x, 1)", "shr(x, 1)", "bcd2dec(x)", "dec2bcd(x)", "pi" }) {
        const Expression expression(text);
        require(expression.requiredFunctionLevel() == Expression::kExtendedFunctionLevel, std::string(text) + " must need level 2");
        require(expression.functionsAbove(Expression::kBasicFunctionLevel).size() == 1, std::string(text) + " must name its function");
    }
    require(Expression::reservedName("true") && Expression::reservedName("false") && Expression::reservedName("pi") && !Expression::reservedName("x") && !Expression::reservedName("sin"), "constant names must be reserved and nothing else");
    // A variable that shares a function name stays a variable.
    const Expression variable("sin + pow");
    require(variable.variables() == std::vector<std::string>{ "sin", "pow" } && variable.requiredFunctionLevel() == 1, "function names without a call must remain variables");
    // The node limit and the length limit are unchanged.
    std::string chain = "x";
    for (int i = 0; i < 63; ++i) {
        chain += "+x";
    }
    (void)Expression(chain);
    invalid(chain + "+x");
}

service::utils::ExprValue evalTyped(std::string_view text, const std::map<std::string, service::utils::ExprValue, std::less<>>& inputs = {}) {
    const auto resolve = [&inputs](std::string_view name) {
        return inputs.at(std::string(name));
    };
    return Expression(text).evaluateValue(resolve);
}

void emptyResolver() {
    const Expression skipped("if(true, 1, x)");
    require(skipped.evaluate({}) == 1, "short circuit must not require a resolver");
    require(std::get<std::int64_t>(skipped.evaluateValue({})) == 1, "typed short circuit must not require a resolver");
    const Expression variable("x");
    try {
        (void)variable.evaluate({});
        throw std::runtime_error("empty numeric resolver must throw on lookup");
    } catch (const std::bad_function_call&) {
    }
    try {
        (void)variable.evaluateValue({});
        throw std::runtime_error("empty typed resolver must throw on lookup");
    } catch (const std::bad_function_call&) {
    }
}

void typedSemantics() {
    using service::utils::ExprValue;
    // 64-bit integers above 2^53 preserve exact precision.
    require(std::get<bool>(evalTyped("9007199254740992 == 9007199254740993")) == false, "64-bit inequality lost precision");
    require(std::get<std::int64_t>(evalTyped("9007199254740992 + 1")) == 9007199254740993LL, "64-bit int64 addition failed");
    require(std::get<std::uint64_t>(evalTyped("18446744073709551615 - 5")) == 18446744073709551610ULL, "uint64 subtraction failed");
    require(std::get<std::int64_t>(evalTyped("-9223372036854775808")) == (std::numeric_limits<std::int64_t>::min)(), "INT64_MIN literal failed");
    require(std::get<std::int64_t>(evalTyped("x * 2 + 1", { { "x", std::int64_t{ 1000000000000LL } } })) == 2000000000001LL, "int64 variable arithmetic failed");

    // Exact cross-type ordering between int64, uint64 and double.
    require(std::get<bool>(evalTyped("i > 9007199254740992.0", { { "i", std::int64_t{ 9007199254740993LL } } })), "int64 > double precision check failed");
    require(std::get<bool>(evalTyped("i < u", { { "i", std::int64_t{ -1 } }, { "u", std::uint64_t{ 1 } } })), "int64(-1) < uint64(1) failed");
    require(std::get<bool>(evalTyped("u > 9223372036854775807", { { "u", (std::numeric_limits<std::uint64_t>::max)() } })), "uint64 max comparison failed");
    require(std::get<bool>(evalTyped("u < 18446744073709551616.0", { { "u", (std::numeric_limits<std::uint64_t>::max)() } })), "uint64 < 2^64 double check failed");

    // 64-bit bitwise and 16-digit BCD.
    require(std::get<std::uint64_t>(evalTyped("shl(u, 63)", { { "u", std::uint64_t{ 1 } } })) == (std::uint64_t{ 1 } << 63), "64-bit shl failed");
    require(std::get<std::int64_t>(evalTyped("bit(u, 63)", { { "u", std::uint64_t{ 1 } << 63 } })) == 1, "64-bit bit(..., 63) failed");
    require(std::get<std::uint64_t>(evalTyped("bitand(u, 255)", { { "u", (std::numeric_limits<std::uint64_t>::max)() } })) == 255ULL, "64-bit bitand failed");
    require(std::get<std::uint64_t>(evalTyped("shr(u, 63)", { { "u", (std::numeric_limits<std::uint64_t>::max)() } })) == 1ULL, "64-bit shr failed");
    require(std::get<std::uint64_t>(evalTyped("bcd2dec(dec2bcd(u))", { { "u", std::uint64_t{ 9999999999999999ULL } } })) == 9999999999999999ULL, "64-bit 16-digit BCD round-trip failed");

    // Bool and string values, plus EdgeNode capability exclusion for string literals.
    require(std::get<bool>(evalTyped("status == \"alarm\" && active == true", { { "status", std::string("alarm") }, { "active", true } })), "typed bool/string predicate failed");
    require(std::get<std::string>(evalTyped("if(active, \"a\\\"b\", \"off\")", { { "active", true } })) == "a\"b", "string escape literal failed");
    require(Expression("status == \"ok\"").requiredFunctionLevel() > Expression::kExtendedFunctionLevel, "string literal must require level above EdgeNode 2");

    // Checked overflow errors.
    for (const auto* expr : { "9223372036854775807 + 1", "18446744073709551615 + 1", "-9223372036854775807 - 2", "10000000000 * 10000000000" }) {
        bool threw = false;
        try {
            (void)evalTyped(expr);
        } catch (const std::domain_error&) {
            threw = true;
        }
        require(threw, std::string("overflow expression did not throw: ") + expr);
    }
}
} // namespace

int main() {
    try {
        basicSemantics();
        mathFunctions();
        trigonometry();
        engineering();
        bits();
        bcdValues();
        levels();
        emptyResolver();
        typedSemantics();
        std::cout << "expression tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
