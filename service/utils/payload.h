#pragma once

#include <bit>
#include <charconv>
#include <chrono>
#include <cmath>
#include <optional>
#include <span>
#include <string>
#include <variant>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/decimal_text.h>

#include "service/common/types/timestamp.h"
#include "service/utils/json.h"

namespace service::utils {

using PayloadScalar = std::variant<std::string, double, bool>;

template <typename Visitor>
inline void visitPayloadParts(std::string_view input, std::string_view delimiter, Visitor&& visitor) {
    if (delimiter.empty()) {
        throw std::invalid_argument("分隔符不能为空");
    }
    for (;;) {
        const auto position = input.find(delimiter);
        visitor(input.substr(0, position));
        if (position == std::string_view::npos) {
            return;
        }
        input.remove_prefix(position + delimiter.size());
    }
}

inline std::vector<std::string_view> splitPayload(std::string_view input, std::string_view delimiter) {
    std::vector<std::string_view> result;
    visitPayloadParts(input, delimiter, [&](std::string_view part) {
        result.push_back(part);
    });
    return result;
}

inline std::size_t payloadIndex(std::string_view input) {
    const auto index = ruvia::parse_integer<std::size_t>(input);
    if (!index || (input.size() > 1 && input.front() == '0') || *index > 1048576) {
        throw std::invalid_argument("字段索引或偏移无效");
    }
    return *index;
}

struct BinaryPayloadField {
    std::size_t offset, length;
    std::string_view encoding;
    bool littleEndian;

    explicit BinaryPayloadField(std::string_view selector) {
        const auto parts = splitPayload(selector, ":");
        if (parts.size() != 3 && parts.size() != 4) {
            throw std::invalid_argument("二进制字段格式为 偏移:长度:编码:字节序");
        }
        offset = payloadIndex(parts[0]);
        length = payloadIndex(parts[1]);
        encoding = parts[2];
        littleEndian = parts.size() == 4 && parts[3] == "LE";
        if (!length || offset + length > 1048576 ||
            (parts.size() == 4 && parts[3] != "BE" && parts[3] != "LE") ||
            (encoding != "UINT" && encoding != "INT" && encoding != "FLOAT" && encoding != "UTF8" && encoding != "HEX") ||
            ((encoding == "UINT" || encoding == "INT") && length != 1 && length != 2 && length != 4) ||
            (encoding == "FLOAT" && length != 4 && length != 8)) {
            throw std::invalid_argument("二进制字段长度、编码或字节序无效");
        }
    }
};

inline std::string payloadScalarText(const PayloadScalar& value) {
    if (const auto* text = std::get_if<std::string>(&value)) {
        return *text;
    }
    if (const auto* flag = std::get_if<bool>(&value)) {
        return *flag ? "true" : "false";
    }
    char buffer[64];
    const auto parsed = std::to_chars(buffer, buffer + sizeof(buffer), std::get<double>(value));
    if (parsed.ec != std::errc{}) {
        throw std::invalid_argument("数值无法表示");
    }
    return { buffer, parsed.ptr };
}

inline std::string payloadScalarText(PayloadScalar&& value) {
    if (auto* text = std::get_if<std::string>(&value)) {
        return std::move(*text);
    }
    return payloadScalarText(value);
}

inline std::string payloadScalarJson(const PayloadScalar& value) {
    if (const auto* text = std::get_if<std::string>(&value)) {
        return ruvia::to_json(ruvia::model_string(*text));
    }
    if (const auto* flag = std::get_if<bool>(&value)) {
        return ruvia::to_json(*flag);
    }
    return ruvia::to_json(std::get<double>(value));
}

inline std::optional<double> payloadNumber(const PayloadScalar& value) {
    if (const auto* number = std::get_if<double>(&value)) {
        return std::isfinite(*number) ? std::optional(*number) : std::nullopt;
    }
    const auto* text = std::get_if<std::string>(&value);
    return text ? ruvia::parse_finite_float<double>(*text) : std::nullopt;
}

inline std::optional<PayloadScalar> convertPayloadValue(PayloadScalar input, std::string_view type) {
    if (type == "STRING") {
        return PayloadScalar{ payloadScalarText(std::move(input)) };
    }
    if (type == "BOOL") {
        const auto text = payloadScalarText(std::move(input));
        if (text == "true" || text == "1") {
            return PayloadScalar{ true };
        }
        if (text == "false" || text == "0") {
            return PayloadScalar{ false };
        }
        return std::nullopt;
    }
    const auto number = payloadNumber(input);
    if (!number) {
        return std::nullopt;
    }
    return PayloadScalar{ *number };
}

inline std::optional<std::int64_t> payloadTimestamp(const PayloadScalar& value, std::string_view format, std::string_view timezone) {
    if (format != "iso8601") {
        const auto number = payloadNumber(value);
        const auto ms = number ? *number * (format == "unix_s" ? 1000 : 1) : -1;
        if (!std::isfinite(ms) || ms < 0 || ms > 253402300799999.0) {
            return std::nullopt;
        }
        return static_cast<std::int64_t>(ms);
    }
    const auto* text = std::get_if<std::string>(&value);
    if (!text || timezone.size() != 6 || (timezone[0] != '+' && timezone[0] != '-') || timezone[3] != ':') {
        return std::nullopt;
    }
    const auto hours = ruvia::parse_integer<unsigned>(timezone.substr(1, 2));
    const auto minutes = ruvia::parse_integer<unsigned>(timezone.substr(4, 2));
    if (!hours || !minutes || *hours > 14 || *minutes > 59) {
        return std::nullopt;
    }
    const int zoneMinutes = static_cast<int>(*hours * 60 + *minutes) * (timezone[0] == '-' ? -1 : 1);
    const auto time = service::common::parseUtcTimestampMicros(*text, zoneMinutes);
    if (!time) {
        return std::nullopt;
    }
    const auto ms = std::chrono::floor<std::chrono::milliseconds>(*time).time_since_epoch().count();
    return ms >= 0 && ms <= 253402300799999LL ? std::optional<std::int64_t>(ms) : std::nullopt;
}

// A record borrows its token or bytes for the duration of field extraction.
class PayloadRecord {
  public:
    explicit PayloadRecord(const ruvia::json_value& json) : json_(&json) {}

    PayloadRecord(ruvia::json_value&&) = delete;

    explicit PayloadRecord(std::string_view bytes) : input_(bytes) {}

    PayloadRecord(std::string_view text, std::string_view delimiter) : columns_(splitPayload(text, delimiter)) {}

    std::optional<PayloadScalar> field(std::string_view selector) const {
        if (json_) {
            std::optional<PayloadScalar> result;
            visitJsonField(*json_, selector, [&](const ruvia::json_value& value) {
                if (value.is_string()) {
                    if (auto text = value.get<ruvia::model_string>()) {
                        result.emplace(std::move(*text).take_string());
                    }
                } else if (value.is_boolean()) {
                    result = value.get<bool>();
                } else if (value.is_number()) {
                    result = value.get<double>();
                }
            });
            return result;
        }
        if (!columns_.empty()) {
            const auto index = payloadIndex(selector);
            return index < columns_.size() ? std::optional(PayloadScalar{ std::string(columns_[index]) }) : std::nullopt;
        }
        const BinaryPayloadField field(selector);
        if (field.offset + field.length > input_.size()) {
            return std::nullopt;
        }
        const auto bytes = input_.substr(field.offset, field.length);
        if (field.encoding == "UTF8") {
            return PayloadScalar{ std::string(bytes.substr(0, bytes.find('\0'))) };
        }
        if (field.encoding == "HEX") {
            std::string result;
            ruvia::append_upper_hex(result, bytes);
            return PayloadScalar{ std::move(result) };
        }
        std::uint64_t value = 0;
        for (std::size_t i = 0; i < bytes.size(); ++i) {
            value = (value << 8) | static_cast<unsigned char>(bytes[field.littleEndian ? bytes.size() - i - 1 : i]);
        }
        double number;
        if (field.encoding == "FLOAT") {
            number = field.length == 4 ? static_cast<double>(std::bit_cast<float>(static_cast<std::uint32_t>(value))) : std::bit_cast<double>(value);
        } else if (field.encoding == "INT" && (value & (std::uint64_t{ 1 } << (field.length * 8 - 1)))) {
            number = static_cast<double>(static_cast<std::int64_t>(value) - (std::int64_t{ 1 } << (field.length * 8)));
        } else {
            number = static_cast<double>(value);
        }
        return std::isfinite(number) ? std::optional(PayloadScalar{ number }) : std::nullopt;
    }

  private:
    const ruvia::json_value* json_ = nullptr;
    std::string_view input_;
    std::vector<std::string_view> columns_;
};

// One borrowed payload per publication. All matching subscriptions and command
// responses share its lazy JSON index, including the result of a failed parse.
class PayloadMessage {
  public:
    explicit PayloadMessage(std::string_view input) : input_(input) {}

    const ruvia::json_value& json(const char* error = "JSON 无效") & {
        if (!parsed_) {
            parsed_.emplace(ruvia::json_value::parse(input_));
        }
        if (!*parsed_) {
            throw std::invalid_argument(error);
        }
        return **parsed_;
    }

    template <typename Visitor>
    void visitRecords(std::string_view format, std::string_view recordsPath, std::string_view recordDelimiter, std::size_t recordLength, std::string_view delimiter, Visitor&& visitor) {
        constexpr std::size_t maxRecords = 256;
        std::size_t count = 0;
        const auto emit = [&](const PayloadRecord& record) {
            if (++count > maxRecords) {
                throw std::invalid_argument("单条消息最多 256 条设备记录");
            }
            visitor(record);
        };
        if (format == "json") {
            constexpr auto invalid = "JSON 无效或记录路径不存在";
            const bool found = visitJsonField(json(invalid), recordsPath, [&](const ruvia::json_value& records) {
                if (records.is_array()) {
                    (void)records.for_each_element([&](const ruvia::json_value& record) {
                        emit(PayloadRecord(record));
                        return true;
                    });
                } else {
                    emit(PayloadRecord(records));
                }
            });
            if (!found) {
                throw std::invalid_argument(invalid);
            }
        } else if (format == "text") {
            visitPayloadParts(input_, recordDelimiter, [&](std::string_view row) {
                if (!row.empty()) {
                    emit(PayloadRecord(row, delimiter));
                }
            });
        } else if (format == "binary") {
            if (!recordLength) {
                recordLength = input_.size();
            }
            if (!recordLength || input_.size() % recordLength || input_.size() / recordLength > maxRecords) {
                throw std::invalid_argument("二进制记录长度不匹配");
            }
            for (std::size_t i = 0; i < input_.size(); i += recordLength) {
                visitor(PayloadRecord(input_.substr(i, recordLength)));
            }
        } else {
            throw std::invalid_argument("负载格式无效");
        }
    }

  private:
    std::string_view input_;
    std::optional<decltype(ruvia::json_value::parse(input_))> parsed_;
};

inline void writeBinaryPayloadField(std::string& output, std::vector<bool>& occupied, std::string_view selector, const PayloadScalar& input) {
    const BinaryPayloadField field(selector);
    output.resize(std::max(output.size(), field.offset + field.length), '\0');
    occupied.resize(output.size());
    for (std::size_t i = field.offset; i < field.offset + field.length; ++i) {
        if (occupied[i]) {
            throw std::invalid_argument("指令二进制字段重叠");
        }
        occupied[i] = true;
    }
    const auto text = payloadScalarText(input);
    if (field.encoding == "UTF8") {
        if (text.size() > field.length) {
            throw std::invalid_argument("指令文本超出二进制字段长度");
        }
        output.replace(field.offset, text.size(), text);
        return;
    }
    if (field.encoding == "HEX") {
        if (text.size() != field.length * 2) {
            throw std::invalid_argument("指令 HEX 长度不匹配");
        }
        auto destination = std::as_writable_bytes(std::span(output).subspan(field.offset, field.length));
        if (!ruvia::decode_hex(text, destination)) {
            throw std::invalid_argument("指令 HEX 无效");
        }
        return;
    }
    const auto number = std::holds_alternative<bool>(input) ? std::optional<double>(std::get<bool>(input) ? 1 : 0) : payloadNumber(input);
    if (!number) {
        throw std::invalid_argument("指令数值无效");
    }
    std::uint64_t value;
    if (field.encoding == "FLOAT") {
        if (field.length == 4 && !std::isfinite(static_cast<float>(*number))) {
            throw std::invalid_argument("指令 FLOAT 溢出");
        }
        value = field.length == 4 ? static_cast<std::uint64_t>(std::bit_cast<std::uint32_t>(static_cast<float>(*number))) : std::bit_cast<std::uint64_t>(*number);
    } else {
        const auto bits = field.length * 8;
        const auto minimum = field.encoding == "INT" ? -std::ldexp(1.0, static_cast<int>(bits - 1)) : 0;
        const auto maximum = std::ldexp(1.0, static_cast<int>(bits - (field.encoding == "INT" ? 1 : 0))) - 1;
        if (*number < minimum || *number > maximum || std::trunc(*number) != *number) {
            throw std::invalid_argument("指令整数超出范围或含小数");
        }
        value = static_cast<std::uint64_t>(static_cast<std::int64_t>(*number));
    }
    for (std::size_t i = 0; i < field.length; ++i) {
        output[field.offset + (field.littleEndian ? i : field.length - i - 1)] = static_cast<char>((value >> (i * 8)) & 255);
    }
}

} // namespace service::utils
