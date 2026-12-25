#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <ruvia/decimal_text.h>
#include <ruvia/json_value.h>

#include "service/common/telemetry/frame.message.h"
#include "service/features/collector/collector.protocol.h"
#include "service/utils/crypto.h"
#include "service/utils/expression.h"
#include "service/utils/text.h"

namespace service::sync {

// 一条启用规则的路由；表达式、上下限与修订时间在规则行锁内重新读取。
struct Rule {
    std::string id;
    std::string sourceDeviceId;
    std::string sourcePointId;
    std::string targetDeviceId;
    std::string targetPointId;
};

// 规则写入上下限：均可空；公式结果在类型转换前截断到 [lower, upper]。
struct WriteLimits {
    std::optional<double> lower;
    std::optional<double> upper;
};

struct RuleDefinition {
    std::string expression;
    double deadband{};
    WriteLimits limits;
    std::string revision;
};

// 源点位的一次有效取值：数值（含布尔 1/0 与严格数值文本）或文本；text 为规则行中保存的规范文本。
struct SourceValue {
    std::string text;
    std::optional<double> number;
};

inline std::string formatNumber(double value) {
    if (value == 0) {
        return "0";
    }
    std::array<char, 64> buffer{};
    const auto [end, error] = std::to_chars(buffer.data(), buffer.data() + buffer.size(), value);
    if (error != std::errc{}) {
        throw std::invalid_argument("数值无法格式化");
    }
    return std::string(buffer.data(), end);
}

inline std::optional<double> parseNumber(std::string_view raw) {
    const auto text = service::utils::trim(raw);
    if (text.empty()) {
        return std::nullopt;
    }
    if (text == "true") {
        return 1.0;
    }
    if (text == "false") {
        return 0.0;
    }
    auto number = std::string_view(text);
    if (number.starts_with('+')) {
        number.remove_prefix(1);
    }
    return ruvia::parse_finite_float<double>(number);
}

inline SourceValue sourceValueFromText(std::string_view text) {
    if (const auto number = parseNumber(text)) {
        return SourceValue{ formatNumber(*number), number };
    }
    return SourceValue{ std::string(text), std::nullopt };
}

// 缺失、null 或非标量取值不触发同步。
inline std::optional<SourceValue> sourceValue(const message::telemetry::Reading& reading) {
    const auto token = reading.value();
    switch (token.front()) {
        case 't':
            return SourceValue{ "1", 1.0 };
        case 'f':
            return SourceValue{ "0", 0.0 };
        case '"': {
            const auto value = ruvia::json_value::parse(token).value();
            const auto text = value.get<ruvia::model_string>().value();
            return sourceValueFromText(text.view());
        }
        case 'n':
        case '{':
        case '[':
            return std::nullopt;
        default:
            return sourceValueFromText(token);
    }
}

// 相对上次已同步源值的变化判定：数值按死区（0 表示任何变化），非数值按文本不等；无基线时总是同步。
inline bool changedBeyondDeadband(const std::optional<std::string>& synced, const SourceValue& next, double deadband) {
    if (!synced) {
        return true;
    }
    const auto previous = parseNumber(*synced);
    if (previous && next.number) {
        const auto delta = std::abs(*next.number - *previous);
        return deadband == 0 ? delta != 0 : delta > deadband;
    }
    return *synced != next.text;
}

// 每条规则只保留一个待办。取走候选后提交结果未知，期间的回落值也要保留。
class SourceQueue final {
  public:
    struct Candidate final {
        SourceValue source;
        std::string frameId;
    };

    [[nodiscard]] bool pending() const noexcept { return latest_.has_value(); }

    // 最近落库的源值不一定是下发基线：死区内、等锁和提交期间都可能不同。
    [[nodiscard]] bool recorded(std::string_view text) const noexcept { return stored_ && *stored_ == text; }

    void forget() noexcept { synced_.reset(); }

    void compare(SourceValue source, std::string frameId, double deadband) {
        if (recorded(source.text)) {
            return;
        }
        stored_ = source.text;
        if (changedBeyondDeadband(synced_, source, deadband)) {
            latest_.emplace(std::move(source), std::move(frameId));
        } else {
            latest_.reset();
        }
    }

    [[nodiscard]] Candidate take() {
        synced_.reset();
        auto value = std::move(*latest_);
        latest_.reset();
        return value;
    }

    void retry(Candidate candidate) {
        if (!latest_) {
            latest_ = std::move(candidate);
        }
    }

    void confirm(std::string synced, double deadband) {
        synced_ = std::move(synced);
        if (latest_ && !changedBeyondDeadband(synced_, latest_->source, deadband)) {
            latest_.reset();
        }
    }

  private:
    std::optional<std::string> stored_;
    std::optional<std::string> synced_;
    std::optional<Candidate> latest_;
};

// Worker 内每条规则至多登记一次。按首次就绪时间、同批规则 ID 选取；
// 只有同一目标需要等前一条完成，退避保留目标顺序但不占并发名额。
class SubmissionWindow final {
  public:
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;

    struct Slot final {
        const Rule& rule;
        std::optional<Time> due{};
        std::chrono::milliseconds delay{};
        bool running{};
    };

    struct Next final {
        const Rule* rule{};
        std::optional<Time> deadline{};
    };

    // 在途对象由下发协程持有，目录换绑或交出设备也不能提前释放其目标。
    bool update(Slot& slot, bool pending, Time now) {
        if (slot.running || pending == slot.due.has_value()) {
            return false;
        }
        if (pending) {
            slot.due = now;
            waiting_.emplace(Key{ now, slot.rule.id }, &slot);
            return running_ < kCapacity && !held_.contains(slot.rule.targetDeviceId);
        }
        waiting_.erase(Key{ *slot.due, slot.rule.id });
        slot.due.reset();
        if (slot.delay.count()) {
            held_.erase(slot.rule.targetDeviceId);
            slot.delay = {};
            return true;
        }
        return false;
    }

    [[nodiscard]] Next take(Time now) {
        if (running_ == kCapacity) {
            return {};
        }
        for (auto it = waiting_.begin(); it != waiting_.end(); ++it) {
            auto& slot = *it->second;
            if (*slot.due > now) {
                return { .deadline = slot.due };
            }
            const auto [owner, inserted] = held_.try_emplace(slot.rule.targetDeviceId, &slot);
            if (!inserted && owner->second != &slot) {
                continue;
            }
            waiting_.erase(it);
            slot.due.reset();
            slot.running = true;
            ++running_;
            return { .rule = &slot.rule };
        }
        return {};
    }

    void finish(Slot& slot, bool pending, bool retry, Time now) {
        slot.running = false;
        --running_;
        if (pending && retry) {
            slot.delay = slot.delay.count() ? std::min(slot.delay * 2, std::chrono::milliseconds(5000)) : std::chrono::milliseconds(100);
        } else {
            held_.erase(slot.rule.targetDeviceId);
            slot.delay = {};
        }
        if (pending) {
            update(slot, true, now + slot.delay);
        }
    }

  private:
    // 本地 PG 池至少有两个连接，不把大量等锁的事务压进池的等待队列。
    static constexpr std::size_t kCapacity = 2;
    using Key = std::pair<Time, std::string_view>;
    std::map<Key, Slot*> waiting_;
    std::map<std::string_view, Slot*> held_;
    std::size_t running_{};
};

// 规则公式：可解析且唯一变量为 x。
inline service::utils::Expression ruleExpression(std::string_view text) {
    service::utils::Expression expression(text);
    if (expression.variables().size() != 1 || expression.variables().front() != "x") {
        throw std::invalid_argument("公式必须且只能引用变量 x");
    }
    return expression;
}

// 一次写入：命令要素值文本与公式结果是否被上下限截断。
struct TargetWrite {
    std::string value;
    bool clamped{};
};

namespace detail {

struct IntegerRange {
    std::string_view type;
    double minimum;
    double maximum;
};

// 与指令下发 validateValue 的整数类型集合一致（BYTE/WORD/DWORD 为 UINT8/16/32 的别名）。
inline constexpr std::array<IntegerRange, 11> kIntegerRanges{ {
    { "INT8", -128.0, 127.0 },
    { "UINT8", 0.0, 255.0 },
    { "BYTE", 0.0, 255.0 },
    { "INT16", -32768.0, 32767.0 },
    { "UINT16", 0.0, 65535.0 },
    { "WORD", 0.0, 65535.0 },
    { "INT32", -2147483648.0, 2147483647.0 },
    { "UINT32", 0.0, 4294967295.0 },
    { "DWORD", 0.0, 4294967295.0 },
    { "INT64", -9223372036854775808.0, 9223372036854774784.0 },
    { "UINT64", 0.0, 18446744073709549568.0 },
} };

inline std::string outOfRange(std::string_view type) {
    return "计算结果超出目标点位 " + std::string(type) + " 的取值范围";
}

// 整数部分与 digits 位小数组成的十进制文本（magnitude 已按 10^digits 缩放）。
inline std::string scaledDecimal(std::uint64_t magnitude, std::int64_t digits, bool negative) {
    auto text = std::to_string(magnitude);
    if (digits > 0) {
        const auto width = static_cast<std::size_t>(digits);
        if (text.size() <= width) {
            text.insert(0, width + 1 - text.size(), '0');
        }
        text.insert(text.size() - width, 1, '.');
    }
    return negative && magnitude != 0 ? "-" + text : text;
}

// DL/T645 BCD：工程值按 digits 位小数四舍五入，由下发编码器按 length 字节打包；负数只能写 BCD_SIGNED。
inline std::string bcdText(double value, const service::collector::ElementDefinition& element) {
    const bool signedValue = element.dataType == "BCD_SIGNED";
    if (element.length < 1 || element.length > 8 || element.digits < 0 || element.digits > 8) {
        throw std::invalid_argument("目标点位 BCD 长度或小数位无效");
    }
    const auto scaled = std::round(std::abs(value) * std::pow(10.0, static_cast<double>(element.digits)));
    const bool negative = value < 0 && scaled != 0;
    if (negative && !signedValue) {
        throw std::invalid_argument("负数不能写入无符号 BCD 点位");
    }
    // 与 encodeDlt645Bcd 相同的位数上限：有符号时最高位为符号位。
    auto limit = std::pow(10.0, static_cast<double>(element.length * 2));
    if (signedValue) {
        limit = limit / 10 * 8;
    }
    if (!(scaled < limit)) {
        throw std::invalid_argument("计算结果超出目标点位 BCD 位数（" + std::to_string(element.length) + " 字节，" + std::to_string(element.digits) + " 位小数）");
    }
    return scaledDecimal(static_cast<std::uint64_t>(scaled), element.digits, negative);
}

// SL651 BCD 要素：工程值按 digits 位小数四舍五入；负数占用一个字节的符号位。
inline std::string sl651BcdText(double value, const service::collector::ElementDefinition& element) {
    if (element.digits < 0 || element.digits > 7 || element.length < 1 || element.length > 31) {
        throw std::invalid_argument("目标点位 BCD 长度或小数位无效");
    }
    const auto scaled = std::round(std::abs(value) * std::pow(10.0, static_cast<double>(element.digits)));
    const bool negative = value < 0 && scaled != 0;
    const auto length = element.length - (negative ? 1 : 0);
    if (length == 0 || !(scaled < std::pow(10.0, static_cast<double>(length * 2))) || scaled > 18446744073709549568.0) {
        throw std::invalid_argument("计算结果超出目标点位 BCD 位数（" + std::to_string(element.length) + " 字节，" + std::to_string(element.digits) + " 位小数）");
    }
    return scaledDecimal(static_cast<std::uint64_t>(scaled), element.digits, negative);
}

// HEX 要素：四舍五入为非负整数，按 length 字节输出定宽大写十六进制。
inline std::string hexText(double value, std::int64_t length) {
    const auto rounded = std::round(value);
    const auto width = static_cast<std::size_t>(std::max<std::int64_t>(1, length)) * 2;
    if (rounded < 0) {
        throw std::invalid_argument("负数不能写入 HEX 点位");
    }
    if (!(rounded < 18446744073709551616.0) || (width < 16 && rounded >= std::pow(16.0, static_cast<double>(width)))) {
        throw std::invalid_argument("计算结果超出目标点位 HEX 长度（" + std::to_string(width / 2) + " 字节）");
    }
    auto number = static_cast<std::uint64_t>(rounded);
    std::string text(width, '0');
    for (auto position = width; position > 0 && number != 0; --position) {
        text[position - 1] = ruvia::upper_hex_digit(static_cast<int>(number % 16));
        number /= 16;
    }
    return text;
}

inline std::string floatText(double value, std::string_view dataType) {
    const auto narrowed = static_cast<float>(value);
    if (!std::isfinite(narrowed)) {
        throw std::invalid_argument(outOfRange(dataType));
    }
    if (narrowed == 0) {
        return "0";
    }
    std::array<char, 64> buffer{};
    const auto [end, error] = std::to_chars(buffer.data(), buffer.data() + buffer.size(), narrowed);
    if (error != std::errc{}) {
        throw std::invalid_argument("数值无法格式化");
    }
    return std::string(buffer.data(), end);
}

// 数值按目标要素定义生成指令要素值文本（与手动下发提交的值格式相同）。
inline std::string formatTarget(double value, const service::collector::ElementDefinition& element) {
    if (!std::isfinite(value)) {
        throw std::invalid_argument("计算结果不是有限数值");
    }
    const std::string_view type = element.dataType;
    if (type == "BOOL") {
        return value != 0 ? "1" : "0";
    }
    for (const auto& range : kIntegerRanges) {
        if (range.type != type) {
            continue;
        }
        const auto rounded = std::round(value);
        if (rounded < range.minimum || rounded > range.maximum) {
            throw std::invalid_argument(outOfRange(type));
        }
        if (range.minimum < 0) {
            return std::to_string(static_cast<std::int64_t>(rounded));
        }
        return std::to_string(static_cast<std::uint64_t>(rounded));
    }
    if (type == "FLOAT" || type == "FLOAT32" || type == "REAL") {
        return floatText(value, type);
    }
    if (type == "BCD" || type == "BCD_SIGNED") {
        return bcdText(value, element);
    }
    if (type == "HEX") {
        return hexText(value, element.length);
    }
    if (type == "DOUBLE" || type == "LREAL" || type == "STRING") {
        return formatNumber(value);
    }
    if (element.encoding == "BCD") {
        return sl651BcdText(value, element);
    }
    if (!element.encoding.empty()) {
        return hexText(value, element.length);
    }
    return formatNumber(value);
}

} // namespace detail

inline double clampToLimits(double value, const WriteLimits& limits, bool& clamped) {
    if (limits.lower && value < *limits.lower) {
        clamped = true;
        return *limits.lower;
    }
    if (limits.upper && value > *limits.upper) {
        clamped = true;
        return *limits.upper;
    }
    return value;
}

// 公式求值 → 上下限截断 → 按目标要素类型转换；最终值再经指令下发的 validateValue 校验，与手动下发同一契约。
// 非数值源值只允许以恒等公式 x 原样写入 STRING 点位（不应用上下限）。
inline TargetWrite targetValue(const service::utils::Expression& expression, std::string_view expressionText, const SourceValue& source, const service::collector::ElementDefinition& target, const WriteLimits& limits) {
    TargetWrite write;
    if (!source.number) {
        if (service::utils::trim(expressionText) != "x" || target.dataType != "STRING") {
            throw std::invalid_argument("源值不是数值，只能以公式 x 写入字符串点位");
        }
        write.value = source.text;
    } else {
        double result{};
        try {
            const auto resolve = [&source](std::string_view) {
                return *source.number;
            };
            result = expression.evaluate(resolve);
        } catch (const std::domain_error& error) {
            throw std::invalid_argument(std::string("公式计算失败：") + error.what());
        }
        if (!std::isfinite(result)) {
            throw std::invalid_argument("计算结果不是有限数值");
        }
        write.value = detail::formatTarget(clampToLimits(result, limits, write.clamped), target);
    }
    try {
        service::collector::command::validateValue(target, write.value);
    } catch (const std::invalid_argument& error) {
        throw std::invalid_argument(std::string("目标点位拒绝写入值 ") + write.value + "：" + error.what());
    }
    return write;
}

// 由规则、规则修订与源消息确定的命令幂等键（UUID 形式）；同一样本重放得到同一指令请求。
inline std::string idempotencyKey(std::string_view ruleId, std::string_view revision, std::string_view messageId) {
    const auto hash = service::utils::sha256Hex("data-sync:" + std::string(ruleId) + ":" + std::string(revision) + ":" + std::string(messageId));
    return hash.substr(0, 8) + '-' + hash.substr(8, 4) + "-5" + hash.substr(13, 3) + "-8" + hash.substr(17, 3) + '-' + hash.substr(20, 12);
}

inline std::string commandActor(std::string_view ruleId) {
    return "data-sync:" + std::string(ruleId);
}

} // namespace service::sync
