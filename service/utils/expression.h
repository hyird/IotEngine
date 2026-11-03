#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <numbers>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace service::utils {

// Bounded, side-effect-free numeric expressions. No scripts or external calls.
// Function level 1 is the original library every derived-point capable EdgeNode
// evaluates; level 2 adds the extended library. Firmware reports the level it
// implements, so the levels and every function's semantics are a wire contract
// (docs/native_points.md).
class Expression final {
  public:
    static constexpr unsigned kBasicFunctionLevel = 1;
    static constexpr unsigned kExtendedFunctionLevel = 2;

    explicit Expression(std::string_view text) : text_(text) {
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

    double evaluate(const std::function<double(std::string_view)>& resolve) const {
        return value(root_, resolve);
    }

  private:
    enum class Operation : std::uint8_t {
        Number,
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

    // Node indexes and variable indexes are below kMaxNodes and fit one byte.
    struct Node {
        Operation operation{};
        std::uint8_t count{};
        std::uint8_t variable{};
        std::array<std::uint8_t, kMaxArguments> arguments{};
        double number{};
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
                variable = variables_.emplace(variables_.end(), name);
            }
            return add({ .operation = Operation::Variable, .variable = static_cast<std::uint8_t>(variable - variables_.begin()) });
        }
        double number{};
        const auto [end, error] = std::from_chars(text_.data() + position_, text_.data() + text_.size(), number);
        if (error != std::errc{} || end == text_.data() + position_ || !std::isfinite(number)) {
            fail();
        }
        position_ = static_cast<std::size_t>(end - text_.data());
        return add({ .operation = Operation::Number, .number = number });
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
            case Operation::Variable:
            case Operation::Or:
            case Operation::And:
            case Operation::If:
                break;
        }
        throw std::logic_error("expression node is evaluated lazily");
    }

    double value(std::size_t index, const std::function<double(std::string_view)>& resolve) const {
        const auto& node = nodes_[index];
        switch (node.operation) {
            case Operation::Number:
                return node.number;
            case Operation::Variable: {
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

    std::string_view text_;
    std::size_t position_{};
    std::size_t root_{};
    std::vector<Node> nodes_;
    std::vector<std::string> variables_;
    std::vector<std::pair<std::string_view, unsigned>> features_;
};
} // namespace service::utils
