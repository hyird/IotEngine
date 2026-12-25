#include "service/utils/expression.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <numbers>
#include <stdexcept>
#include <utility>

#include <ruvia/decimal_text.h>

namespace service::utils {

struct Expression::Impl final {

    static constexpr unsigned kBasicFunctionLevel = 1;
    static constexpr unsigned kExtendedFunctionLevel = 2;

    explicit Impl(std::string_view text) : text_(text) {
        if (text.empty() || text.size() > kMaxLength) {
            fail();
        }
        root_ = parse(0, 0);
        space();
        if (position_ != text_.size()) {
            fail();
        }
        text_ = {};
    }

    const std::vector<std::string>& variables() const { return variables_; }

    // Constant names (true, false, pi) are reserved: they never parse as variables,
    // so they cannot name a variable binding.
    static bool reservedName(std::string_view name) {
        return std::any_of(kConstants.begin(), kConstants.end(), [&](const Constant& constant) {
            return constant.name == name;
        });
    }

    // Lowest function level able to evaluate this expression.
    unsigned requiredFunctionLevel() const {
        unsigned level = kBasicFunctionLevel;
        for (const auto& [name, required] : features_) {
            level = (std::max)(level, required);
        }
        return level;
    }

    // Functions and constants needing a level above `level`, in order of first
    // use; the two-argument round is named "round(a, n)".
    std::vector<std::string_view> functionsAbove(unsigned level) const {
        std::vector<std::string_view> names;
        for (const auto& [name, required] : features_) {
            if (required > level) {
                names.push_back(name);
            }
        }
        return names;
    }

    double evaluate(ruvia::function_ref<double(std::string_view)> resolve) const {
        return value(root_, resolve);
    }

    [[nodiscard]] ExprValue evaluateValue(ruvia::function_ref<ExprValue(std::string_view)> resolve) const {
        return valueTyped(root_, resolve);
    }

    enum class Operation : std::uint8_t {
        Number,
        Boolean,
        String,
        Variable,
        Not,
        Negate,
        Identity,
        Or,
        And,
        Equal,
        NotEqual,
        Less,
        Greater,
        LessEqual,
        GreaterEqual,
        Add,
        Subtract,
        Multiply,
        Divide,
        Modulo,
        If,
        Min,
        Max,
        Abs,
        Sqrt,
        Round,
        Pow,
        Exp,
        Ln,
        Log10,
        Floor,
        Ceil,
        Trunc,
        Sign,
        Sin,
        Cos,
        Tan,
        Asin,
        Acos,
        Atan,
        Atan2,
        Clamp,
        Scale,
        Between,
        Bit,
        BitAnd,
        BitOr,
        BitXor,
        Shl,
        Shr,
        Bcd2Dec,
        Dec2Bcd,
    };

    struct Function {
        std::string_view name;
        Operation operation;
        std::uint8_t minimum;
        std::uint8_t maximum;
        std::uint8_t level;
    };

    struct Binary {
        std::string_view symbol;
        Operation operation;
        int precedence;
    };

    static constexpr std::size_t kMaxLength = 512;
    static constexpr std::size_t kMaxNodes = 128;
    static constexpr unsigned kMaxDepth = 24;
    static constexpr std::size_t kMaxArguments = 5;
    // Bit and BCD functions work on integers a double represents exactly.
    static constexpr std::uint64_t kMaxInteger = (std::uint64_t{ 1 } << 53) - 1;

    static constexpr std::array kFunctions{
        Function{ "if", Operation::If, 3, 3, 1 },
        Function{ "min", Operation::Min, 2, 2, 1 },
        Function{ "max", Operation::Max, 2, 2, 1 },
        Function{ "abs", Operation::Abs, 1, 1, 1 },
        Function{ "sqrt", Operation::Sqrt, 1, 1, 1 },
        // round(a) is level 1; round(a, n) is level 2 (see call()).
        Function{ "round", Operation::Round, 1, 2, 1 },
        Function{ "pow", Operation::Pow, 2, 2, 2 },
        Function{ "exp", Operation::Exp, 1, 1, 2 },
        Function{ "ln", Operation::Ln, 1, 1, 2 },
        Function{ "log10", Operation::Log10, 1, 1, 2 },
        Function{ "floor", Operation::Floor, 1, 1, 2 },
        Function{ "ceil", Operation::Ceil, 1, 1, 2 },
        Function{ "trunc", Operation::Trunc, 1, 1, 2 },
        Function{ "sign", Operation::Sign, 1, 1, 2 },
        Function{ "sin", Operation::Sin, 1, 1, 2 },
        Function{ "cos", Operation::Cos, 1, 1, 2 },
        Function{ "tan", Operation::Tan, 1, 1, 2 },
        Function{ "asin", Operation::Asin, 1, 1, 2 },
        Function{ "acos", Operation::Acos, 1, 1, 2 },
        Function{ "atan", Operation::Atan, 1, 1, 2 },
        Function{ "atan2", Operation::Atan2, 2, 2, 2 },
        Function{ "clamp", Operation::Clamp, 3, 3, 2 },
        Function{ "scale", Operation::Scale, 5, 5, 2 },
        Function{ "between", Operation::Between, 3, 3, 2 },
        Function{ "bit", Operation::Bit, 2, 2, 2 },
        Function{ "bitand", Operation::BitAnd, 2, 2, 2 },
        Function{ "bitor", Operation::BitOr, 2, 2, 2 },
        Function{ "bitxor", Operation::BitXor, 2, 2, 2 },
        Function{ "shl", Operation::Shl, 2, 2, 2 },
        Function{ "shr", Operation::Shr, 2, 2, 2 },
        Function{ "bcd2dec", Operation::Bcd2Dec, 1, 1, 2 },
        Function{ "dec2bcd", Operation::Dec2Bcd, 1, 1, 2 },
    };

    struct Constant {
        std::string_view name;
        double value;
        std::uint8_t level;
    };

    static constexpr std::array kConstants{
        Constant{ "true", 1.0, 1 },
        Constant{ "false", 0.0, 1 },
        Constant{ "pi", std::numbers::pi, 2 },
    };

    // Two-character operators first: the first prefix match wins.
    static constexpr std::array kBinaries{
        Binary{ "||", Operation::Or, 0 },
        Binary{ "&&", Operation::And, 1 },
        Binary{ "==", Operation::Equal, 2 },
        Binary{ "!=", Operation::NotEqual, 2 },
        Binary{ "<=", Operation::LessEqual, 3 },
        Binary{ ">=", Operation::GreaterEqual, 3 },
        Binary{ "<", Operation::Less, 3 },
        Binary{ ">", Operation::Greater, 3 },
        Binary{ "+", Operation::Add, 4 },
        Binary{ "-", Operation::Subtract, 4 },
        Binary{ "*", Operation::Multiply, 5 },
        Binary{ "/", Operation::Divide, 5 },
        Binary{ "%", Operation::Modulo, 5 },
    };

    enum class LiteralKind : std::uint8_t {
        Double = 0,
        Int64,
        Uint64,
    };

    // Node indexes and variable indexes are below kMaxNodes and fit one byte.
    struct Node {
        Operation operation{};
        LiteralKind literalKind{ LiteralKind::Double };
        std::uint8_t count{};
        std::uint8_t variable{};
        std::array<std::uint8_t, kMaxArguments> arguments{};
        double number{};
        std::uint64_t unsignedValue{};
    };

    [[noreturn]] static void fail() { throw std::invalid_argument("表达式无效或超过复杂度限制"); }

    void space() {
        while (position_ < text_.size() && std::string_view(" \t\r\n").find(text_[position_]) != std::string_view::npos) {
            ++position_;
        }
    }

    bool take(std::string_view token) {
        space();
        if (!text_.substr(position_).starts_with(token)) {
            return false;
        }
        position_ += token.size();
        return true;
    }

    std::size_t add(Node node) {
        if (nodes_.size() >= kMaxNodes) {
            fail();
        }
        nodes_.push_back(node);
        return nodes_.size() - 1;
    }

    void use(std::string_view name, unsigned level) {
        if (std::find(features_.begin(), features_.end(), std::pair{ name, level }) == features_.end()) {
            features_.emplace_back(name, level);
        }
    }

    std::size_t call(const Function& function, unsigned depth) {
        Node node{ .operation = function.operation };
        node.arguments[node.count++] = static_cast<std::uint8_t>(parse(0, depth + 1));
        while (take(",")) {
            if (node.count == kMaxArguments) {
                fail();
            }
            node.arguments[node.count++] = static_cast<std::uint8_t>(parse(0, depth + 1));
        }
        if (!take(")") || node.count < function.minimum || node.count > function.maximum) {
            fail();
        }
        if (function.operation == Operation::Round && node.count == 2) {
            use("round(a, n)", kExtendedFunctionLevel);
        } else {
            use(function.name, function.level);
        }
        return add(node);
    }

    std::size_t atom(unsigned depth) {
        if (depth > kMaxDepth) {
            fail();
        }
        if (take("(")) {
            auto node = parse(0, depth + 1);
            if (!take(")")) {
                fail();
            }
            return node;
        }
        for (const auto [symbol, operation] : { std::pair{ "!", Operation::Not }, std::pair{ "-", Operation::Negate }, std::pair{ "+", Operation::Identity } }) {
            if (take(symbol)) {
                Node node{ .operation = operation, .count = 1 };
                node.arguments[0] = static_cast<std::uint8_t>(atom(depth + 1));
                return add(node);
            }
        }
        space();
        if (position_ < text_.size() && (text_[position_] == '"' || text_[position_] == '\'')) {
            const char quote = text_[position_++];
            std::string literal;
            bool closed = false;
            while (position_ < text_.size()) {
                const char ch = text_[position_++];
                if (ch == quote) {
                    closed = true;
                    break;
                }
                if (ch == '\\') {
                    if (position_ >= text_.size()) {
                        fail();
                    }
                    const char esc = text_[position_++];
                    switch (esc) {
                        case '\\':
                        case '"':
                        case '\'':
                            literal.push_back(esc);
                            break;
                        case 'n':
                            literal.push_back('\n');
                            break;
                        case 'r':
                            literal.push_back('\r');
                            break;
                        case 't':
                            literal.push_back('\t');
                            break;
                        default:
                            fail();
                    }
                } else {
                    literal.push_back(ch);
                }
            }
            if (!closed || strings_.size() >= kMaxNodes) {
                fail();
            }
            const auto index = static_cast<std::uint8_t>(strings_.size());
            strings_.push_back(std::move(literal));
            use("string", kExtendedFunctionLevel + 1U);
            return add({ .operation = Operation::String, .variable = index });
        }
        auto start = position_;
        while (position_ < text_.size()) {
            const auto c = text_[position_];
            if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' ||
                  (position_ > start && c >= '0' && c <= '9'))) {
                break;
            }
            ++position_;
        }
        if (position_ != start) {
            const auto name = text_.substr(start, position_ - start);
            const auto constant = std::find_if(kConstants.begin(), kConstants.end(), [&](const Constant& item) {
                return item.name == name;
            });
            if (constant != kConstants.end()) {
                use(constant->name, constant->level);
                if (name == "true" || name == "false") {
                    return add({
                        .operation = Operation::Boolean,
                        .number = constant->value,
                        .unsignedValue = constant->value != 0.0 ? 1ULL : 0ULL,
                    });
                }
                return add({ .operation = Operation::Number, .number = constant->value });
            }
            if (take("(")) {
                const auto function = std::find_if(kFunctions.begin(), kFunctions.end(), [&](const Function& item) {
                    return item.name == name;
                });
                if (function == kFunctions.end()) {
                    fail();
                }
                return call(*function, depth);
            }
            auto variable = std::find(variables_.begin(), variables_.end(), name);
            if (variable == variables_.end()) {
                if (variables_.size() >= kMaxNodes) {
                    fail();
                }
                variable = variables_.emplace(variables_.end(), name);
            }
            return add({ .operation = Operation::Variable, .variable = static_cast<std::uint8_t>(variable - variables_.begin()) });
        }
        double number{};
        const auto [end, error] = std::from_chars(text_.data() + position_, text_.data() + text_.size(), number);
        if (error != std::errc{} || end == text_.data() + position_ || !std::isfinite(number)) {
            fail();
        }
        const std::string_view token(text_.data() + position_, static_cast<std::size_t>(end - (text_.data() + position_)));
        position_ = static_cast<std::size_t>(end - text_.data());
        if (const auto integerVal = ruvia::parse_integer<std::uint64_t>(token)) {
            const auto kind = *integerVal <= static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)())
                ? LiteralKind::Int64
                : LiteralKind::Uint64;
            return add({
                .operation = Operation::Number,
                .literalKind = kind,
                .number = number,
                .unsignedValue = *integerVal,
            });
        }
        return add({ .operation = Operation::Number, .literalKind = LiteralKind::Double, .number = number });
    }

    std::size_t parse(int minimum, unsigned depth) {
        auto left = atom(depth);
        for (;;) {
            space();
            const auto binary = std::find_if(kBinaries.begin(), kBinaries.end(), [&](const Binary& item) {
                return text_.substr(position_).starts_with(item.symbol);
            });
            if (binary == kBinaries.end() || binary->precedence < minimum) {
                break;
            }
            position_ += binary->symbol.size();
            const auto right = parse(binary->precedence + 1, depth + 1);
            Node node{ .operation = binary->operation, .count = 2 };
            node.arguments[0] = static_cast<std::uint8_t>(left);
            node.arguments[1] = static_cast<std::uint8_t>(right);
            left = add(node);
        }
        return left;
    }

    static std::uint64_t integer(double value, std::string_view function) {
        if (!(value >= 0 && value <= static_cast<double>(kMaxInteger) && std::trunc(value) == value)) {
            throw std::domain_error(std::string(function) + " 的参数必须是 0 到 2^53-1 的整数");
        }
        return static_cast<std::uint64_t>(value);
    }

    static double roundDigits(double value, double digits) {
        static constexpr std::array<double, 16> kPowers{ 1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15 };
        if (!(digits >= 0 && digits < static_cast<double>(kPowers.size()) && std::trunc(digits) == digits)) {
            throw std::domain_error("round 的小数位数必须是 0 到 15 的整数");
        }
        const auto power = kPowers[static_cast<std::size_t>(digits)];
        const auto scaled = value * power;
        // From 2^52 on a double has no fractional part, so value is already exact.
        return std::abs(scaled) >= 4503599627370496.0 ? value : std::round(scaled) / power;
    }

    static double compute(const Node& node, const std::array<double, kMaxArguments>& a) {
        switch (node.operation) {
            case Operation::Not:
                return a[0] == 0;
            case Operation::Negate:
                return -a[0];
            case Operation::Identity:
                return a[0];
            case Operation::Equal:
                return a[0] == a[1];
            case Operation::NotEqual:
                return a[0] != a[1];
            case Operation::Less:
                return a[0] < a[1];
            case Operation::Greater:
                return a[0] > a[1];
            case Operation::LessEqual:
                return a[0] <= a[1];
            case Operation::GreaterEqual:
                return a[0] >= a[1];
            case Operation::Add:
                return a[0] + a[1];
            case Operation::Subtract:
                return a[0] - a[1];
            case Operation::Multiply:
                return a[0] * a[1];
            case Operation::Divide:
            case Operation::Modulo:
                if (a[1] == 0) {
                    throw std::domain_error("除数不能为零");
                }
                return node.operation == Operation::Divide ? a[0] / a[1] : std::fmod(a[0], a[1]);
            case Operation::Min:
                return (std::min)(a[0], a[1]);
            case Operation::Max:
                return (std::max)(a[0], a[1]);
            case Operation::Abs:
                return std::abs(a[0]);
            case Operation::Sqrt:
                if (a[0] < 0) {
                    throw std::domain_error("负数不能开平方");
                }
                return std::sqrt(a[0]);
            case Operation::Round:
                return node.count == 1 ? std::round(a[0]) : roundDigits(a[0], a[1]);
            case Operation::Pow:
                if (a[0] == 0 && a[1] < 0) {
                    throw std::domain_error("0 的负数次幂无定义");
                }
                if (a[0] < 0 && std::trunc(a[1]) != a[1]) {
                    throw std::domain_error("负数的非整数次幂无定义");
                }
                return std::pow(a[0], a[1]);
            case Operation::Exp:
                return std::exp(a[0]);
            case Operation::Ln:
            case Operation::Log10:
                if (a[0] <= 0) {
                    throw std::domain_error("对数的参数必须大于 0");
                }
                return node.operation == Operation::Ln ? std::log(a[0]) : std::log10(a[0]);
            case Operation::Floor:
                return std::floor(a[0]);
            case Operation::Ceil:
                return std::ceil(a[0]);
            case Operation::Trunc:
                return std::trunc(a[0]);
            case Operation::Sign:
                return a[0] > 0 ? 1.0 : a[0] < 0 ? -1.0
                                                 : 0.0;
            case Operation::Sin:
                return std::sin(a[0]);
            case Operation::Cos:
                return std::cos(a[0]);
            case Operation::Tan:
                return std::tan(a[0]);
            case Operation::Asin:
            case Operation::Acos:
                if (a[0] < -1 || a[0] > 1) {
                    throw std::domain_error("反正弦与反余弦的参数必须在 -1 到 1 之间");
                }
                return node.operation == Operation::Asin ? std::asin(a[0]) : std::acos(a[0]);
            case Operation::Atan:
                return std::atan(a[0]);
            case Operation::Atan2:
                return std::atan2(a[0], a[1]);
            case Operation::Clamp:
                if (a[1] > a[2]) {
                    throw std::domain_error("clamp 的下限不能大于上限");
                }
                return std::clamp(a[0], a[1], a[2]);
            case Operation::Scale:
                if (a[1] == a[2]) {
                    throw std::domain_error("scale 的输入下限与上限不能相等");
                }
                return a[3] + (a[0] - a[1]) * (a[4] - a[3]) / (a[2] - a[1]);
            case Operation::Between:
                return a[1] <= a[0] && a[0] <= a[2];
            case Operation::Bit: {
                const auto x = integer(a[0], "bit");
                const auto n = integer(a[1], "bit");
                if (n > 52) {
                    throw std::domain_error("bit 的位序号必须是 0 到 52 的整数");
                }
                return static_cast<double>((x >> n) & 1U);
            }
            case Operation::BitAnd:
                return static_cast<double>(integer(a[0], "bitand") & integer(a[1], "bitand"));
            case Operation::BitOr:
                return static_cast<double>(integer(a[0], "bitor") | integer(a[1], "bitor"));
            case Operation::BitXor:
                return static_cast<double>(integer(a[0], "bitxor") ^ integer(a[1], "bitxor"));
            case Operation::Shl: {
                const auto x = integer(a[0], "shl");
                const auto n = integer(a[1], "shl");
                if (x == 0) {
                    return 0;
                }
                if (n > 52 || x > (kMaxInteger >> n)) {
                    throw std::domain_error("shl 的结果超过 2^53-1");
                }
                return static_cast<double>(x << n);
            }
            case Operation::Shr: {
                const auto x = integer(a[0], "shr");
                const auto n = integer(a[1], "shr");
                return n > 52 ? 0.0 : static_cast<double>(x >> n);
            }
            case Operation::Bcd2Dec: {
                auto x = integer(a[0], "bcd2dec");
                std::uint64_t result = 0;
                for (std::uint64_t weight = 1; x != 0; x >>= 4, weight *= 10) {
                    if ((x & 0xFU) > 9) {
                        throw std::domain_error("bcd2dec 的每个半字节必须是 0 到 9");
                    }
                    result += (x & 0xFU) * weight;
                }
                return static_cast<double>(result);
            }
            case Operation::Dec2Bcd: {
                auto x = integer(a[0], "dec2bcd");
                std::uint64_t result = 0;
                for (unsigned shift = 0; x != 0; x /= 10, shift += 4) {
                    result |= (x % 10) << shift;
                }
                if (result > kMaxInteger) {
                    throw std::domain_error("dec2bcd 的结果超过 2^53-1");
                }
                return static_cast<double>(result);
            }
            case Operation::Number:
            case Operation::Boolean:
            case Operation::String:
            case Operation::Variable:
            case Operation::Or:
            case Operation::And:
            case Operation::If:
                break;
        }
        throw std::logic_error("expression node is evaluated lazily");
    }

    double value(std::size_t index, ruvia::function_ref<double(std::string_view)> resolve) const {
        const auto& node = nodes_[index];
        switch (node.operation) {
            case Operation::Number:
            case Operation::Boolean:
                return node.number;
            case Operation::String:
                throw std::domain_error("数值表达式不支持字符串常量");
            case Operation::Variable: {
                if (!resolve) {
                    throw std::bad_function_call();
                }
                const auto result = resolve(variables_[node.variable]);
                if (!std::isfinite(result)) {
                    throw std::domain_error("输入不是有限数值");
                }
                return result;
            }
            case Operation::If:
                return value(node.arguments[value(node.arguments[0], resolve) != 0 ? 1 : 2], resolve);
            case Operation::And:
                return value(node.arguments[0], resolve) != 0 && value(node.arguments[1], resolve) != 0;
            case Operation::Or:
                return value(node.arguments[0], resolve) != 0 || value(node.arguments[1], resolve) != 0;
            default:
                break;
        }
        std::array<double, kMaxArguments> arguments{};
        for (std::size_t i = 0; i < node.count; ++i) {
            arguments[i] = value(node.arguments[i], resolve);
        }
        const auto result = compute(node, arguments);
        if (!std::isfinite(result)) {
            throw std::domain_error("计算结果溢出");
        }
        return result;
    }

    static bool isTruthyTyped(const ExprValue& v) {
        return std::visit(
            [](const auto& item) -> bool {
                using T = std::decay_t<decltype(item)>;
                if constexpr (std::is_same_v<T, bool>) {
                    return item;
                } else if constexpr (std::is_same_v<T, std::int64_t> || std::is_same_v<T, std::uint64_t>) {
                    return item != 0;
                } else if constexpr (std::is_same_v<T, double>) {
                    if (!std::isfinite(item)) {
                        throw std::domain_error("输入不是有限数值");
                    }
                    return item != 0.0;
                } else {
                    return !item.empty();
                }
            },
            v
        );
    }

    static double toDoubleTyped(const ExprValue& v) {
        return std::visit(
            [](const auto& item) -> double {
                using T = std::decay_t<decltype(item)>;
                if constexpr (std::is_same_v<T, bool>) {
                    return item ? 1.0 : 0.0;
                } else if constexpr (std::is_same_v<T, std::int64_t> || std::is_same_v<T, std::uint64_t>) {
                    return static_cast<double>(item);
                } else if constexpr (std::is_same_v<T, double>) {
                    if (!std::isfinite(item)) {
                        throw std::domain_error("输入不是有限数值");
                    }
                    return item;
                } else {
                    throw std::domain_error("字符串不支持数值运算");
                }
            },
            v
        );
    }

    static std::uint64_t toUint64Exact(const ExprValue& v, std::string_view function) {
        return std::visit(
            [function](const auto& item) -> std::uint64_t {
                using T = std::decay_t<decltype(item)>;
                if constexpr (std::is_same_v<T, std::uint64_t>) {
                    return item;
                } else if constexpr (std::is_same_v<T, std::int64_t>) {
                    if (item < 0) {
                        throw std::domain_error(std::string(function) + " 的参数必须是非负整数");
                    }
                    return static_cast<std::uint64_t>(item);
                } else if constexpr (std::is_same_v<T, double>) {
                    if (!(item >= 0.0 && item <= static_cast<double>(kMaxInteger) && std::trunc(item) == item)) {
                        throw std::domain_error(std::string(function) + " 的浮点参数必须是 0 到 2^53-1 的整数");
                    }
                    return static_cast<std::uint64_t>(item);
                } else {
                    throw std::domain_error(std::string(function) + " 不支持当前参数类型");
                }
            },
            v
        );
    }

    static ExprValue normalizeNumericBool(const ExprValue& v) {
        if (const auto* b = std::get_if<bool>(&v)) {
            return *b ? std::int64_t{ 1 } : std::int64_t{ 0 };
        }
        return v;
    }

    static std::partial_ordering compareIntDouble(std::int64_t i, double d) {
        if (!std::isfinite(d)) {
            throw std::domain_error("输入不是有限数值");
        }
        constexpr double kMinInt64AsDouble = -9223372036854775808.0;       // exact -2^63
        constexpr double kMaxInt64PlusOneAsDouble = 9223372036854775808.0; // exact 2^63
        if (d < kMinInt64AsDouble) {
            return std::partial_ordering::greater;
        }
        if (d >= kMaxInt64PlusOneAsDouble) {
            return std::partial_ordering::less;
        }
        const double truncD = std::trunc(d);
        const auto di = static_cast<std::int64_t>(truncD);
        if (i < di) {
            return std::partial_ordering::less;
        }
        if (i > di) {
            return std::partial_ordering::greater;
        }
        const double frac = d - truncD;
        return 0.0 <=> frac;
    }

    static std::partial_ordering compareUintDouble(std::uint64_t u, double d) {
        if (!std::isfinite(d)) {
            throw std::domain_error("输入不是有限数值");
        }
        constexpr double kMaxUint64PlusOneAsDouble = 18446744073709551616.0; // exact 2^64
        if (d < 0.0) {
            return std::partial_ordering::greater;
        }
        if (d >= kMaxUint64PlusOneAsDouble) {
            return std::partial_ordering::less;
        }
        const double truncD = std::trunc(d);
        const auto du = static_cast<std::uint64_t>(truncD);
        if (u < du) {
            return std::partial_ordering::less;
        }
        if (u > du) {
            return std::partial_ordering::greater;
        }
        const double frac = d - truncD;
        return 0.0 <=> frac;
    }

    static std::partial_ordering compareTyped(const ExprValue& rawLhs, const ExprValue& rawRhs) {
        const auto* ls = std::get_if<std::string>(&rawLhs);
        const auto* rs = std::get_if<std::string>(&rawRhs);
        if (ls != nullptr || rs != nullptr) {
            if (ls == nullptr || rs == nullptr) {
                throw std::domain_error("数据类型不支持比较");
            }
            return *ls <=> *rs;
        }
        const auto lhs = normalizeNumericBool(rawLhs);
        const auto rhs = normalizeNumericBool(rawRhs);
        return std::visit(
            [](const auto& a, const auto& b) -> std::partial_ordering {
                using A = std::decay_t<decltype(a)>;
                using B = std::decay_t<decltype(b)>;
                if constexpr (std::is_same_v<A, std::string> || std::is_same_v<B, std::string> || std::is_same_v<A, bool> || std::is_same_v<B, bool>) {
                    throw std::domain_error("数据类型不支持比较");
                } else if constexpr (std::is_same_v<A, double> && std::is_same_v<B, double>) {
                    return a <=> b;
                } else if constexpr (std::is_same_v<A, double> && std::is_same_v<B, std::int64_t>) {
                    const auto ord = compareIntDouble(b, a);
                    return ord < 0 ? std::partial_ordering::greater : ord > 0 ? std::partial_ordering::less
                                                                              : std::partial_ordering::equivalent;
                } else if constexpr (std::is_same_v<A, std::int64_t> && std::is_same_v<B, double>) {
                    return compareIntDouble(a, b);
                } else if constexpr (std::is_same_v<A, double> && std::is_same_v<B, std::uint64_t>) {
                    const auto ord = compareUintDouble(b, a);
                    return ord < 0 ? std::partial_ordering::greater : ord > 0 ? std::partial_ordering::less
                                                                              : std::partial_ordering::equivalent;
                } else if constexpr (std::is_same_v<A, std::uint64_t> && std::is_same_v<B, double>) {
                    return compareUintDouble(a, b);
                } else if constexpr (std::is_integral_v<A> && std::is_integral_v<B>) {
                    if (std::cmp_less(a, b)) {
                        return std::partial_ordering::less;
                    }
                    if (std::cmp_greater(a, b)) {
                        return std::partial_ordering::greater;
                    }
                    return std::partial_ordering::equivalent;
                }
            },
            lhs,
            rhs
        );
    }

    static std::uint64_t absMagnitude(std::int64_t value) noexcept {
        return value < 0 ? (std::uint64_t{ 0 } - static_cast<std::uint64_t>(value)) : static_cast<std::uint64_t>(value);
    }

    static ExprValue signedFromMagnitude(bool negative, std::uint64_t magnitude, bool preferUnsigned) {
        if (!negative) {
            if (preferUnsigned || magnitude > static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)())) {
                return magnitude;
            }
            return static_cast<std::int64_t>(magnitude);
        }
        if (magnitude == 0) {
            return std::int64_t{ 0 };
        }
        constexpr std::uint64_t kInt64MinMag = static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)()) + 1ULL;
        if (magnitude > kInt64MinMag) {
            throw std::domain_error("计算结果溢出");
        }
        if (magnitude == kInt64MinMag) {
            return (std::numeric_limits<std::int64_t>::min)();
        }
        return -static_cast<std::int64_t>(magnitude);
    }

    static ExprValue addIntegral(const ExprValue& lhs, const ExprValue& rhs) {
        if (const auto* la = std::get_if<std::int64_t>(&lhs)) {
            if (const auto* rb = std::get_if<std::int64_t>(&rhs)) {
                if ((*rb > 0 && *la > (std::numeric_limits<std::int64_t>::max)() - *rb) ||
                    (*rb < 0 && *la < (std::numeric_limits<std::int64_t>::min)() - *rb)) {
                    throw std::domain_error("计算结果溢出");
                }
                return static_cast<std::int64_t>(*la + *rb);
            }
            const auto ru = std::get<std::uint64_t>(rhs);
            if (*la >= 0) {
                const auto lu = static_cast<std::uint64_t>(*la);
                if (ru > (std::numeric_limits<std::uint64_t>::max)() - lu) {
                    throw std::domain_error("计算结果溢出");
                }
                return static_cast<std::uint64_t>(lu + ru);
            }
            const auto absLa = absMagnitude(*la);
            if (ru >= absLa) {
                return static_cast<std::uint64_t>(ru - absLa);
            }
            return signedFromMagnitude(true, absLa - ru, false);
        }
        const auto lu = std::get<std::uint64_t>(lhs);
        if (const auto* rb = std::get_if<std::int64_t>(&rhs)) {
            return addIntegral(rhs, lhs);
        }
        const auto ru = std::get<std::uint64_t>(rhs);
        if (ru > (std::numeric_limits<std::uint64_t>::max)() - lu) {
            throw std::domain_error("计算结果溢出");
        }
        return static_cast<std::uint64_t>(lu + ru);
    }

    static ExprValue subIntegral(const ExprValue& lhs, const ExprValue& rhs) {
        if (const auto* la = std::get_if<std::int64_t>(&lhs)) {
            if (const auto* rb = std::get_if<std::int64_t>(&rhs)) {
                if ((*rb < 0 && *la > (std::numeric_limits<std::int64_t>::max)() + *rb) ||
                    (*rb > 0 && *la < (std::numeric_limits<std::int64_t>::min)() + *rb)) {
                    throw std::domain_error("计算结果溢出");
                }
                return static_cast<std::int64_t>(*la - *rb);
            }
            const auto ru = std::get<std::uint64_t>(rhs);
            if (*la >= 0) {
                const auto lu = static_cast<std::uint64_t>(*la);
                if (lu >= ru) {
                    return static_cast<std::uint64_t>(lu - ru);
                }
                return signedFromMagnitude(true, ru - lu, false);
            }
            const auto absLa = absMagnitude(*la);
            if (ru > (std::numeric_limits<std::uint64_t>::max)() - absLa) {
                throw std::domain_error("计算结果溢出");
            }
            return signedFromMagnitude(true, absLa + ru, false);
        }
        const auto lu = std::get<std::uint64_t>(lhs);
        if (const auto* rb = std::get_if<std::int64_t>(&rhs)) {
            if (*rb >= 0) {
                const auto ru = static_cast<std::uint64_t>(*rb);
                if (lu >= ru) {
                    return static_cast<std::uint64_t>(lu - ru);
                }
                return signedFromMagnitude(true, ru - lu, false);
            }
            const auto absRb = absMagnitude(*rb);
            if (absRb > (std::numeric_limits<std::uint64_t>::max)() - lu) {
                throw std::domain_error("计算结果溢出");
            }
            return static_cast<std::uint64_t>(lu + absRb);
        }
        const auto ru = std::get<std::uint64_t>(rhs);
        if (lu >= ru) {
            return static_cast<std::uint64_t>(lu - ru);
        }
        return signedFromMagnitude(true, ru - lu, false);
    }

    static ExprValue mulIntegral(const ExprValue& lhs, const ExprValue& rhs) {
        auto decompose = [](const ExprValue& v) -> std::pair<bool, std::uint64_t> {
            if (const auto* i = std::get_if<std::int64_t>(&v)) {
                return { *i < 0, absMagnitude(*i) };
            }
            return { false, std::get<std::uint64_t>(v) };
        };
        const auto [negA, magA] = decompose(lhs);
        const auto [negB, magB] = decompose(rhs);
        if (magA == 0 || magB == 0) {
            return std::holds_alternative<std::uint64_t>(lhs) || std::holds_alternative<std::uint64_t>(rhs)
                ? ExprValue{ std::uint64_t{ 0 } }
                : ExprValue{ std::int64_t{ 0 } };
        }
        if (magB > (std::numeric_limits<std::uint64_t>::max)() / magA) {
            throw std::domain_error("计算结果溢出");
        }
        const auto mag = magA * magB;
        const bool neg = negA != negB;
        if (!neg && !std::holds_alternative<std::uint64_t>(lhs) && !std::holds_alternative<std::uint64_t>(rhs) &&
            mag > static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)())) {
            throw std::domain_error("计算结果溢出");
        }
        return signedFromMagnitude(neg, mag, std::holds_alternative<std::uint64_t>(lhs) || std::holds_alternative<std::uint64_t>(rhs));
    }

    static ExprValue divIntegral(const ExprValue& lhs, const ExprValue& rhs) {
        auto decompose = [](const ExprValue& v) -> std::pair<bool, std::uint64_t> {
            if (const auto* i = std::get_if<std::int64_t>(&v)) {
                return { *i < 0, absMagnitude(*i) };
            }
            return { false, std::get<std::uint64_t>(v) };
        };
        const auto [negA, magA] = decompose(lhs);
        const auto [negB, magB] = decompose(rhs);
        if (magB == 0) {
            throw std::domain_error("除数不能为零");
        }
        if (magA % magB != 0) {
            return toDoubleTyped(lhs) / toDoubleTyped(rhs);
        }
        const bool neg = (magA != 0) && (negA != negB);
        const auto q = magA / magB;
        const bool preferUnsigned = std::holds_alternative<std::uint64_t>(lhs) || std::holds_alternative<std::uint64_t>(rhs);
        if (!neg && !preferUnsigned && q > static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)())) {
            throw std::domain_error("计算结果溢出");
        }
        return signedFromMagnitude(neg, q, preferUnsigned);
    }

    static ExprValue modIntegral(const ExprValue& lhs, const ExprValue& rhs) {
        auto decompose = [](const ExprValue& v) -> std::pair<bool, std::uint64_t> {
            if (const auto* i = std::get_if<std::int64_t>(&v)) {
                return { *i < 0, absMagnitude(*i) };
            }
            return { false, std::get<std::uint64_t>(v) };
        };
        const auto [negA, magA] = decompose(lhs);
        const auto [negB, magB] = decompose(rhs);
        (void)negB;
        if (magB == 0) {
            throw std::domain_error("除数不能为零");
        }
        const auto rem = magA % magB;
        const bool preferUnsigned = std::holds_alternative<std::uint64_t>(lhs) || std::holds_alternative<std::uint64_t>(rhs);
        return signedFromMagnitude(negA && rem != 0, rem, preferUnsigned);
    }

    static ExprValue computeTyped(const Node& node, const std::array<ExprValue, kMaxArguments>& a) {
        switch (node.operation) {
            case Operation::Not:
                return !isTruthyTyped(a[0]);
            case Operation::Negate: {
                if (std::holds_alternative<std::string>(a[0])) {
                    throw std::domain_error("字符串不支持算术运算");
                }
                const auto v = normalizeNumericBool(a[0]);
                if (const auto* d = std::get_if<double>(&v)) {
                    return -(*d);
                }
                if (const auto* i = std::get_if<std::int64_t>(&v)) {
                    if (*i == (std::numeric_limits<std::int64_t>::min)()) {
                        throw std::domain_error("计算结果溢出");
                    }
                    return static_cast<std::int64_t>(-(*i));
                }
                return signedFromMagnitude(true, std::get<std::uint64_t>(v), false);
            }
            case Operation::Identity: {
                if (std::holds_alternative<std::string>(a[0])) {
                    throw std::domain_error("字符串不支持算术运算");
                }
                return normalizeNumericBool(a[0]);
            }
            case Operation::Equal:
                return compareTyped(a[0], a[1]) == 0;
            case Operation::NotEqual:
                return compareTyped(a[0], a[1]) != 0;
            case Operation::Less:
                return compareTyped(a[0], a[1]) < 0;
            case Operation::Greater:
                return compareTyped(a[0], a[1]) > 0;
            case Operation::LessEqual:
                return compareTyped(a[0], a[1]) <= 0;
            case Operation::GreaterEqual:
                return compareTyped(a[0], a[1]) >= 0;
            case Operation::Add:
            case Operation::Subtract:
            case Operation::Multiply:
            case Operation::Divide:
            case Operation::Modulo: {
                if (std::holds_alternative<std::string>(a[0]) || std::holds_alternative<std::string>(a[1])) {
                    throw std::domain_error("字符串不支持算术运算");
                }
                const auto lhs = normalizeNumericBool(a[0]);
                const auto rhs = normalizeNumericBool(a[1]);
                if (std::holds_alternative<double>(lhs) || std::holds_alternative<double>(rhs)) {
                    const double dl = toDoubleTyped(lhs);
                    const double dr = toDoubleTyped(rhs);
                    if (node.operation == Operation::Divide || node.operation == Operation::Modulo) {
                        if (dr == 0.0) {
                            throw std::domain_error("除数不能为零");
                        }
                        const double out = node.operation == Operation::Divide ? dl / dr : std::fmod(dl, dr);
                        if (!std::isfinite(out)) {
                            throw std::domain_error("计算结果溢出");
                        }
                        return out;
                    }
                    const double out = node.operation == Operation::Add ? dl + dr
                        : node.operation == Operation::Subtract         ? dl - dr
                                                                        : dl * dr;
                    if (!std::isfinite(out)) {
                        throw std::domain_error("计算结果溢出");
                    }
                    return out;
                }
                switch (node.operation) {
                    case Operation::Add:
                        return addIntegral(lhs, rhs);
                    case Operation::Subtract:
                        return subIntegral(lhs, rhs);
                    case Operation::Multiply:
                        return mulIntegral(lhs, rhs);
                    case Operation::Divide:
                        return divIntegral(lhs, rhs);
                    case Operation::Modulo:
                        return modIntegral(lhs, rhs);
                    default:
                        break;
                }
                break;
            }
            case Operation::Min:
            case Operation::Max: {
                const auto lhs = normalizeNumericBool(a[0]);
                const auto rhs = normalizeNumericBool(a[1]);
                const auto ord = compareTyped(lhs, rhs);
                const bool takeLeft = node.operation == Operation::Min ? (ord <= 0) : (ord >= 0);
                return takeLeft ? lhs : rhs;
            }
            case Operation::Abs: {
                if (std::holds_alternative<std::string>(a[0])) {
                    throw std::domain_error("字符串不支持算术运算");
                }
                const auto v = normalizeNumericBool(a[0]);
                if (const auto* d = std::get_if<double>(&v)) {
                    return std::abs(*d);
                }
                if (const auto* u = std::get_if<std::uint64_t>(&v)) {
                    return *u;
                }
                const auto i = std::get<std::int64_t>(v);
                if (i == (std::numeric_limits<std::int64_t>::min)()) {
                    return absMagnitude(i);
                }
                return static_cast<std::int64_t>(i < 0 ? -i : i);
            }
            case Operation::Floor:
            case Operation::Ceil:
            case Operation::Trunc: {
                if (std::holds_alternative<std::string>(a[0])) {
                    throw std::domain_error("字符串不支持算术运算");
                }
                const auto v = normalizeNumericBool(a[0]);
                if (std::holds_alternative<std::int64_t>(v) || std::holds_alternative<std::uint64_t>(v)) {
                    return v;
                }
                const double d = std::get<double>(v);
                return node.operation == Operation::Floor ? std::floor(d)
                    : node.operation == Operation::Ceil   ? std::ceil(d)
                                                          : std::trunc(d);
            }
            case Operation::Round: {
                if (node.count == 1 && (std::holds_alternative<std::int64_t>(a[0]) || std::holds_alternative<std::uint64_t>(a[0]) || std::holds_alternative<bool>(a[0]))) {
                    return normalizeNumericBool(a[0]);
                }
                const double v = toDoubleTyped(a[0]);
                return node.count == 1 ? std::round(v) : roundDigits(v, toDoubleTyped(a[1]));
            }
            case Operation::Sign: {
                if (std::holds_alternative<std::string>(a[0])) {
                    throw std::domain_error("字符串不支持算术运算");
                }
                const auto ord = compareTyped(normalizeNumericBool(a[0]), ExprValue{ std::int64_t{ 0 } });
                return std::int64_t{ ord > 0 ? 1 : ord < 0 ? -1
                                                           : 0 };
            }
            case Operation::Clamp: {
                const auto val = normalizeNumericBool(a[0]);
                const auto lo = normalizeNumericBool(a[1]);
                const auto hi = normalizeNumericBool(a[2]);
                if (compareTyped(lo, hi) > 0) {
                    throw std::domain_error("clamp 的下限不能大于上限");
                }
                if (compareTyped(val, lo) < 0) {
                    return lo;
                }
                if (compareTyped(val, hi) > 0) {
                    return hi;
                }
                return val;
            }
            case Operation::Between:
                return compareTyped(a[1], a[0]) <= 0 && compareTyped(a[0], a[2]) <= 0;
            case Operation::Bit: {
                const auto x = toUint64Exact(a[0], "bit");
                const auto n = toUint64Exact(a[1], "bit");
                if (n > 63ULL) {
                    throw std::domain_error("bit 的位序号必须是 0 到 63 的整数");
                }
                const auto bit = (x >> n) & 1ULL;
                return std::int64_t{ bit != 0 ? 1 : 0 };
            }
            case Operation::BitAnd:
            case Operation::BitOr:
            case Operation::BitXor: {
                const auto* fn = node.operation == Operation::BitAnd ? "bitand" : node.operation == Operation::BitOr ? "bitor"
                                                                                                                     : "bitxor";
                const auto x = toUint64Exact(a[0], fn);
                const auto y = toUint64Exact(a[1], fn);
                const auto res = node.operation == Operation::BitAnd ? (x & y)
                    : node.operation == Operation::BitOr             ? (x | y)
                                                                     : (x ^ y);
                const bool preferUnsigned = std::holds_alternative<std::uint64_t>(a[0]) || std::holds_alternative<std::uint64_t>(a[1]);
                if (preferUnsigned || res > static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)())) {
                    return res;
                }
                return static_cast<std::int64_t>(res);
            }
            case Operation::Shl: {
                const auto x = toUint64Exact(a[0], "shl");
                const auto n = toUint64Exact(a[1], "shl");
                const bool preferUnsigned = std::holds_alternative<std::uint64_t>(a[0]);
                if (x == 0ULL) {
                    return preferUnsigned ? ExprValue{ std::uint64_t{ 0 } } : ExprValue{ std::int64_t{ 0 } };
                }
                if (n > 63ULL || x > ((std::numeric_limits<std::uint64_t>::max)() >> n)) {
                    throw std::domain_error("shl 的结果超过 64 位无符号整数上限");
                }
                const auto res = x << n;
                if (preferUnsigned || res > static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)())) {
                    return res;
                }
                return static_cast<std::int64_t>(res);
            }
            case Operation::Shr: {
                const auto x = toUint64Exact(a[0], "shr");
                const auto n = toUint64Exact(a[1], "shr");
                const auto res = n > 63ULL ? std::uint64_t{ 0 } : (x >> n);
                const bool preferUnsigned = std::holds_alternative<std::uint64_t>(a[0]);
                if (preferUnsigned || res > static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)())) {
                    return res;
                }
                return static_cast<std::int64_t>(res);
            }
            case Operation::Bcd2Dec: {
                auto x = toUint64Exact(a[0], "bcd2dec");
                std::uint64_t result = 0;
                for (std::uint64_t weight = 1; x != 0; x >>= 4, weight *= 10ULL) {
                    if ((x & 0xFULL) > 9ULL) {
                        throw std::domain_error("bcd2dec 的每个半字节必须是 0 到 9");
                    }
                    result += (x & 0xFULL) * weight;
                }
                const bool preferUnsigned = std::holds_alternative<std::uint64_t>(a[0]);
                if (preferUnsigned || result > static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)())) {
                    return result;
                }
                return static_cast<std::int64_t>(result);
            }
            case Operation::Dec2Bcd: {
                auto x = toUint64Exact(a[0], "dec2bcd");
                if (x > 9999999999999999ULL) {
                    throw std::domain_error("dec2bcd 的输入不能超过 16 位十进制数");
                }
                std::uint64_t result = 0;
                for (unsigned shift = 0; x != 0; x /= 10ULL, shift += 4U) {
                    result |= (x % 10ULL) << shift;
                }
                const bool preferUnsigned = std::holds_alternative<std::uint64_t>(a[0]);
                if (preferUnsigned || result > static_cast<std::uint64_t>((std::numeric_limits<std::int64_t>::max)())) {
                    return result;
                }
                return static_cast<std::int64_t>(result);
            }
            default: {
                std::array<double, kMaxArguments> doubles{};
                for (std::size_t i = 0; i < node.count; ++i) {
                    doubles[i] = toDoubleTyped(a[i]);
                }
                const double result = compute(node, doubles);
                if (!std::isfinite(result)) {
                    throw std::domain_error("计算结果溢出");
                }
                return result;
            }
        }
        throw std::logic_error("expression node is evaluated lazily");
    }

    ExprValue valueTyped(std::size_t index, ruvia::function_ref<ExprValue(std::string_view)> resolve) const {
        const auto& node = nodes_[index];
        switch (node.operation) {
            case Operation::Number:
                if (node.literalKind == LiteralKind::Int64) {
                    return static_cast<std::int64_t>(node.unsignedValue);
                }
                if (node.literalKind == LiteralKind::Uint64) {
                    return node.unsignedValue;
                }
                return node.number;
            case Operation::Boolean:
                return node.unsignedValue != 0;
            case Operation::String:
                return strings_[node.variable];
            case Operation::Variable: {
                if (!resolve) {
                    throw std::bad_function_call();
                }
                auto result = resolve(variables_[node.variable]);
                if (const auto* d = std::get_if<double>(&result); d && !std::isfinite(*d)) {
                    throw std::domain_error("输入不是有限数值");
                }
                return result;
            }
            case Operation::If:
                return valueTyped(node.arguments[isTruthyTyped(valueTyped(node.arguments[0], resolve)) ? 1 : 2], resolve);
            case Operation::And:
                return isTruthyTyped(valueTyped(node.arguments[0], resolve)) &&
                    isTruthyTyped(valueTyped(node.arguments[1], resolve));
            case Operation::Or:
                return isTruthyTyped(valueTyped(node.arguments[0], resolve)) ||
                    isTruthyTyped(valueTyped(node.arguments[1], resolve));
            default:
                break;
        }
        std::array<ExprValue, kMaxArguments> arguments{};
        for (std::size_t i = 0; i < node.count; ++i) {
            arguments[i] = valueTyped(node.arguments[i], resolve);
        }
        return computeTyped(node, arguments);
    }

    std::string_view text_;
    std::size_t position_{};
    std::size_t root_{};
    std::vector<Node> nodes_;
    std::vector<std::string> variables_;
    std::vector<std::string> strings_;
    std::vector<std::pair<std::string_view, unsigned>> features_;
};

Expression::Expression(std::string_view text) : impl_(std::make_shared<const Impl>(text)) {}

const std::vector<std::string>& Expression::variables() const {
    return impl_->variables();
}

bool Expression::reservedName(std::string_view name) {
    return Impl::reservedName(name);
}

unsigned Expression::requiredFunctionLevel() const {
    return impl_->requiredFunctionLevel();
}

std::vector<std::string_view> Expression::functionsAbove(unsigned level) const {
    return impl_->functionsAbove(level);
}

double Expression::evaluate(ruvia::function_ref<double(std::string_view)> resolve) const {
    return impl_->evaluate(resolve);
}

ExprValue Expression::evaluateValue(ruvia::function_ref<ExprValue(std::string_view)> resolve) const {
    return impl_->evaluateValue(resolve);
}

} // namespace service::utils
